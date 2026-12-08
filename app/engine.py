"""DHCP 核心状态机：领址 / 续租 / 释放 / 借址 / 重连对账。

一致性约定：
- 联通时每次写操作成功后 best-effort 推送租约给对端；
- 断联时只发自己持有(holder=本端)的地址，同一 IP 的有效租约至多一份；
- 重连对账按 (version, mac) 归并租约，split-brain 取高版本并记日志。

借址并发约定（本文件重点）：
- 引擎锁 ``self._lock`` 只保护 SQLite 状态这类短临界区；向对端借址是慢网络操作，
  期间释放引擎锁，使其它终端的续租 ACK 不被慢借址阻塞；
- 借址前、借址后各检查一次本端可发地址与终端租约：借址期间释放/过期空出的
  本端地址可直接使用；借址成功但发起终端已有有效租约时 OFFER 沿用该租约，
  借来的空闲地址留在本端可发池；
- 借址失败时再次检查届时本端可发地址，确无地址才回 NAK；
- 任何时刻地址的“占用决策”都在引擎锁内完成，多个终端同时等借址也不会拿到同一地址。
"""
from __future__ import annotations

import asyncio
import itertools
from collections import deque

from . import config
from .clock import SimClock
from .storage import LeaseStore
from .sync_client import SyncClient, SyncUnavailable

# NAK 原因码（同时给出中文说明）
REASONS = {
    "POOL_EXHAUSTED": "本端持有地址已全部分配，且同步链路断开（或对端借址失败），无法向对端借址",
    "PEER_EXHAUSTED": "本端地址用完，向对端借址失败：对端也没有空闲地址",
    "NOT_HOLDER": "该地址不由本端持有，且同步链路断开，无法处理",
    "NAK_UNKNOWN_LEASE": "没有可识别的有效租约，无法续租，请重新领址",
    "NAK_EXPIRED": "租约已过期，请重新领址",
    "NAK_TAKEN": "请求的地址已被其它终端占用",
    "NAK_BAD_IP": "请求的地址不在共享地址池中",
}


class Engine:
    def __init__(self, store: LeaseStore, clock: SimClock, sync: SyncClient):
        self.store = store
        self.clock = clock
        self.sync = sync
        self.server_id = config.SERVER_ID
        self.peer_id = "B" if self.server_id == "A" else "A"
        self.ttl = config.LEASE_TTL
        self._lock = asyncio.Lock()
        self._events: deque[dict] = deque(maxlen=100)
        self._seq = itertools.count(1)
        #: 慢借址注入：对端 internal_borrow 被服务前先 sleep 这么多秒（0=关闭）
        self._borrow_delay: float = config.BORROW_DELAY_SECONDS
        #: 借址故障注入：本端作为出借方时直接让 /internal/borrow 失败（演练借址失败回退）
        self._borrow_fault: bool = False
        #: 当前正在等待对端借址应答的请求数（观测用）
        self.borrow_in_flight: int = 0

    def log(self, kind: str, detail: str) -> None:
        self._events.appendleft(
            {"seq": next(self._seq), "sim_now": self.clock.now(), "kind": kind, "detail": detail}
        )

    # ---------- 基础判定 ----------
    def _is_active(self, lease: dict) -> bool:
        return lease["expires_at"] > self.clock.now()

    def _active_leased_ips(self) -> set[str]:
        return {l["ip"] for l in self.store.all_leases() if self._is_active(l)}

    def _available_ips(self) -> list[str]:
        """本端当前可发：holder=本端 且 无有效租约。"""
        leased = self._active_leased_ips()
        return sorted(ip for ip in self.store.held_ips() if ip not in leased)

    def pool_snapshot(self) -> dict:
        now = self.clock.now()
        leased = self._active_leased_ips()
        addresses = []
        for row in self.store.list_addresses():
            addresses.append(
                {
                    "ip": row["ip"],
                    "owner": row["owner"],
                    "holder": row["holder"],
                    "held_here": row["holder"] == self.server_id,
                    "leased": row["ip"] in leased,
                }
            )
        return {
            "server_id": self.server_id,
            "sim_now": now,
            "available": sorted(ip for ip in self.store.held_ips() if ip not in leased),
            "addresses": addresses,
            "borrow_in_flight": self.borrow_in_flight,
            "borrow_delay_seconds": self._borrow_delay,
            "leases": [
                {
                    **l,
                    "active": l["expires_at"] > now,
                    "remaining": max(0, l["expires_at"] - now),
                }
                for l in self.store.all_leases()
            ],
        }

    # ---------- 同步开关 ----------
    async def set_link(self, online: bool) -> dict:
        with self.store.lock():
            self.store.set_kv("link_online", "1" if online else "0")
        self.log("LINK", f"同步链路已{'恢复' if online else '断开'}")
        if online:
            try:
                await self.reconcile()
            except SyncUnavailable as exc:
                self.log("RECONCILE_FAIL", str(exc))
        return {"link_online": online}

    def link_online(self) -> bool:
        return self.store.get_kv("link_online") != "0"

    def set_borrow_delay(self, seconds: float) -> dict:
        """运行期注入慢借址延迟（演练用），返回当前生效值。"""
        self._borrow_delay = max(0.0, float(seconds))
        self.log("BORROW_DELAY", f"本端应答借址前延迟 {self._borrow_delay:.3f}s")
        return {"borrow_delay_seconds": self._borrow_delay}

    def set_borrow_fault(self, enabled: bool) -> dict:
        """运行期注入/解除借址故障：开启后本端应答 /internal/borrow 直接报错。"""
        self._borrow_fault = bool(enabled)
        self.log("BORROW_FAULT", f"借址故障注入 {'开启' if enabled else '解除'}")
        return {"borrow_fault": self._borrow_fault}

    async def _push_lease(self, lease: dict) -> None:
        """联通时把单条租约 best-effort 推给对端（在引擎锁外调用，避免慢网络阻塞并发）。"""
        if not self.link_online():
            return
        try:
            await asyncio.to_thread(
                self.sync.reconcile,
                server_id=self.server_id,
                leases=[lease],
                addresses=self.store.list_addresses(),
            )
        except SyncUnavailable as exc:
            self.log("SYNC_FAIL", f"租约推送失败（本地仍已确认）: {exc}")

    def _save_lease(self, lease: dict) -> None:
        with self.store.lock():
            self.store.upsert_lease(
                lease["mac"], lease["ip"], lease["expires_at"],
                lease["server_id"], lease["version"],
            )

    # ---------- 借址（慢操作，调用期间不持引擎锁） ----------
    async def _borrow_from_peer(self, wanted_ip: str | None = None) -> str | None:
        """向对端借一个空闲地址。

        只做一次内部 HTTP（慢操作在 ``to_thread`` 中执行，不持引擎锁）；
        拿到结果后在引擎锁内把 holder 改成本端。返回 None 表示对端无空闲地址，
        抛 SyncUnavailable 表示链路/网络失败。
        """
        self.borrow_in_flight += 1
        try:
            result = await asyncio.to_thread(
                self.sync.borrow, server_id=self.server_id, wanted_ip=wanted_ip
            )
        finally:
            self.borrow_in_flight -= 1
        ip = result.get("ip")
        if not ip:
            return None
        async with self._lock:
            with self.store.lock():
                self.store.hold_address(ip, self.server_id)
        self.log("BORROW", f"向 {self.peer_id} 借到空闲地址 {ip}")
        return ip

    # ---------- DISCOVER ----------
    async def discover(self, mac: str) -> dict:
        now = self.clock.now()
        lease_to_push: dict | None = None

        # ---- 快路径（短临界区）：有效租约直接重确认 / 本端有空闲直接发放，均不借址 ----
        async with self._lock:
            now = self.clock.now()
            existing = self.store.get_lease(mac)
            if existing and self._is_active(existing):
                # 已有有效租约：DISCOVER 直接续租该地址（RFC 重新确认语义），
                # 即使本端可发地址为空、正有其它请求在等借址，也立即确认，不排队借址。
                existing["expires_at"] = now + self.ttl
                existing["version"] += 1
                existing["server_id"] = self.server_id
                self._save_lease(existing)
                lease_to_push = dict(existing)
                self.log("DISCOVER", f"{mac} 已有有效租约，重确认 {existing['ip']}（不触发借址）")
                result = {"ok": True, "ip": existing["ip"],
                          "expires_at": existing["expires_at"], "lease_ttl": self.ttl, "reason": None}
            else:
                local_free = self._available_ips()
                if local_free:
                    # 本端仍有可发地址（含借址等待期间刚被释放/过期空出的地址），直接发
                    ip = local_free[0]
                    lease = {
                        "mac": mac, "ip": ip, "expires_at": now + self.ttl,
                        "server_id": self.server_id,
                        "version": (existing["version"] + 1) if existing else 1,
                    }
                    self._save_lease(lease)
                    lease_to_push = dict(lease)
                    self.log("DISCOVER", f"{mac} 领到本端地址 {ip}，到期模拟时刻 {lease['expires_at']}")
                    result = {"ok": True, "ip": ip,
                              "expires_at": lease["expires_at"], "lease_ttl": self.ttl, "reason": None}
                else:
                    result = None  # 标记需要进入慢借址路径

        if result is not None:
            await self._push_lease(lease_to_push)
            return result

        # ---- 慢路径：本端耗尽，借址期间释放引擎锁，续租等快请求照常处理 ----
        if not self.link_online():
            # 断联不允许借址；再查一次可发集合，确无地址才 NAK
            async with self._lock:
                local_free = self._available_ips()
                if local_free:
                    lease, result = self._take_local_lease(mac, local_free[0])
                    self.log("BORROW_FALLBACK", f"{mac} 改用借址期间空出的本端地址 {lease['ip']}")
                else:
                    lease, result = None, None
            if lease is not None:
                await self._push_lease(lease)
                return result
            self.log("DISCOVER_NAK", f"{mac} 领址失败: {REASONS['POOL_EXHAUSTED']}")
            return self._nak("POOL_EXHAUSTED", mac, log=False)

        self.log("BORROW_WAIT", f"{mac} 等待对端 {self.peer_id} 借址应答（期间续租不阻塞）")
        try:
            borrowed = await self._borrow_from_peer()
        except SyncUnavailable as exc:
            self.log("SYNC_FAIL", str(exc))
            return await self._discover_after_borrow_failure(mac, "POOL_EXHAUSTED")
        if borrowed is None:
            return await self._discover_after_borrow_failure(mac, "PEER_EXHAUSTED")

        # ---- 借址应答到达：重新在锁内核对状态 ----
        async with self._lock:
            now = self.clock.now()
            existing = self.store.get_lease(mac)
            if existing and self._is_active(existing):
                # 借址等待期间该终端已通过续租/其它路径持有有效租约：
                # OFFER 沿用该租约，借来的地址不用、留在本端可发池
                existing["expires_at"] = now + self.ttl
                existing["version"] += 1
                existing["server_id"] = self.server_id
                self._save_lease(existing)
                lease_to_push = dict(existing)
                self.log(
                    "BORROW_SPARED",
                    f"{mac} 借址返回 {borrowed} 时已有有效租约 {existing['ip']}，"
                    f"OFFER 沿用租约；{borrowed} 未使用，留本端可发池",
                )
                result = {"ok": True, "ip": existing["ip"],
                          "expires_at": existing["expires_at"], "lease_ttl": self.ttl, "reason": None}
            elif borrowed in self._available_ips():
                lease = {"mac": mac, "ip": borrowed, "expires_at": now + self.ttl,
                         "server_id": self.server_id,
                         "version": (existing["version"] + 1) if existing else 1}
                self._save_lease(lease)
                lease_to_push = dict(lease)
                self.log("DISCOVER", f"{mac} 使用借来的地址 {borrowed}，到期模拟时刻 {lease['expires_at']}")
                result = {"ok": True, "ip": borrowed,
                          "expires_at": lease["expires_at"], "lease_ttl": self.ttl, "reason": None}
            else:
                # 防御性兜底：借来的地址在等待期间已被占用（正常并发下不会发生），
                # 从届时本端可发集合另选
                local_free = self._available_ips()
                if not local_free:
                    self.log("DISCOVER_NAK", f"{mac} 借址 {borrowed} 已被占用且无其它可发地址")
                    return self._nak("POOL_EXHAUSTED", mac, log=False)
                ip = local_free[0]
                lease = {"mac": mac, "ip": ip, "expires_at": now + self.ttl,
                         "server_id": self.server_id,
                         "version": (existing["version"] + 1) if existing else 1}
                self._save_lease(lease)
                lease_to_push = dict(lease)
                self.log("BORROW_FALLBACK", f"{mac} 借用地址 {borrowed} 已占用，改领本端地址 {ip}")
                result = {"ok": True, "ip": ip,
                          "expires_at": lease["expires_at"], "lease_ttl": self.ttl, "reason": None}

        await self._push_lease(lease_to_push)
        return result

    def _take_local_lease(self, mac: str, ip: str) -> tuple[dict, dict]:
        """占用一个本端可发地址并落租约（调用方必须已持有引擎锁）。"""
        now = self.clock.now()
        existing = self.store.get_lease(mac)
        lease = {"mac": mac, "ip": ip, "expires_at": now + self.ttl,
                 "server_id": self.server_id,
                 "version": (existing["version"] + 1) if existing else 1}
        self._save_lease(lease)
        result = {"ok": True, "ip": ip, "expires_at": lease["expires_at"],
                  "lease_ttl": self.ttl, "reason": None}
        return lease, result

    async def _discover_take_local(self, mac: str, ip: str) -> dict:
        """借址路径中改用本端可发地址发放（自带引擎锁）。"""
        async with self._lock:
            lease, result = self._take_local_lease(mac, ip)
        self.log("BORROW_FALLBACK", f"{mac} 改用借址期间空出的本端地址 {ip}")
        await self._push_lease(lease)
        return result

    async def _discover_after_borrow_failure(self, mac: str, reason: str) -> dict:
        """借址失败：用届时本端可发地址再试，仍无地址才按原规则 NAK。"""
        async with self._lock:
            local_free = self._available_ips()
            if local_free:
                lease, result = self._take_local_lease(mac, local_free[0])
            else:
                lease, result = None, None
        if lease is not None:
            self.log("BORROW_FALLBACK", f"{mac} 借址失败，改领届时本端可发地址 {lease['ip']}")
            await self._push_lease(lease)
            return result
        self.log("DISCOVER_NAK", f"{mac} 借址失败且本端无地址: {REASONS[reason]}")
        return self._nak(reason, mac, log=False)

    # ---------- REQUEST ----------
    async def request(self, mac: str, requested_ip: str | None = None) -> dict:
        """REQUEST：校验 DISCOVER 给出的地址 / 携带 requested-ip 的请求。

        借址只可能发生在“指定一个由对端持有的地址”时；该慢操作同样在引擎锁外执行，
        借址等待期间本端地址若被释放并回到可发集合，REQUEST 可直接确认它。
        """
        now = self.clock.now()
        lease_to_push: dict | None = None
        pending_borrow_ip: str | None = None  # 非空表示需要锁外定向借址

        async with self._lock:
            now = self.clock.now()
            existing = self.store.get_lease(mac)
            target = requested_ip or (existing["ip"] if existing else None)
            if target is None:
                return self._nak("NAK_UNKNOWN_LEASE", mac)

            addr = self.store.get_address(target)
            if addr is None:
                return self._nak("NAK_BAD_IP", mac)

            lease_on_ip = self.store.get_lease_by_ip(target)
            if lease_on_ip and lease_on_ip["mac"] != mac and self._is_active(lease_on_ip):
                return self._nak("NAK_TAKEN", mac)

            if existing and existing["ip"] == target:
                # 同终端同地址：有效则确认、过期则重新发放，全程本端锁内完成
                existing["expires_at"] = now + self.ttl
                existing["version"] += 1
                existing["server_id"] = self.server_id
                self._save_lease(existing)
                lease_to_push = dict(existing)
                if self._is_active(existing):
                    self.log("REQUEST", f"{mac} 确认租约 {target}")
                else:
                    self.log("REQUEST", f"{mac} 过期租约重新发放 {target}")
                result = self._ack(existing)
            elif addr["holder"] == self.server_id:
                # 目标地址本端持有且无有效占用：包含“刚空出的本端地址经 REQUEST 确认”
                lease = {"mac": mac, "ip": target, "expires_at": now + self.ttl,
                         "server_id": self.server_id, "version": 1}
                self._save_lease(lease)
                lease_to_push = dict(lease)
                self.log("REQUEST", f"{mac} 确认本端可发地址 {target}")
                result = self._ack(lease)
            elif not self.link_online():
                return self._nak("NOT_HOLDER", mac)
            else:
                # 目标地址在对端手里：记录后到锁外做定向借址（慢操作不阻塞并发）
                pending_borrow_ip = target
                result = None

        if result is not None:
            await self._push_lease(lease_to_push)
            return result

        # ---- 锁外定向借址 ----
        self.log("BORROW_WAIT", f"{mac} REQUEST 定向等待对端借址 {pending_borrow_ip}")
        try:
            borrowed = await self._borrow_from_peer(wanted_ip=pending_borrow_ip)
        except SyncUnavailable as exc:
            self.log("SYNC_FAIL", str(exc))
            return await self._request_after_borrow_failure(mac, pending_borrow_ip)

        async with self._lock:
            now = self.clock.now()
            # 借址等待期间目标地址可能已被释放/回归本端，统一按届时状态判定
            addr = self.store.get_address(pending_borrow_ip)
            lease_on_ip = self.store.get_lease_by_ip(pending_borrow_ip)
            if lease_on_ip and lease_on_ip["mac"] != mac and self._is_active(lease_on_ip):
                return self._nak("NAK_TAKEN", mac)
            if borrowed != pending_borrow_ip and not (
                addr and addr["holder"] == self.server_id
            ):
                # 对端给不出该定向地址
                return self._nak("NOT_HOLDER", mac)
            lease = {"mac": mac, "ip": pending_borrow_ip, "expires_at": now + self.ttl,
                     "server_id": self.server_id, "version": 1}
            self._save_lease(lease)
            lease_to_push = dict(lease)
            result = self._ack(lease)
        self.log("REQUEST", f"{mac} 定向借址后新确认 {pending_borrow_ip}")
        await self._push_lease(lease_to_push)
        return result

    async def _request_after_borrow_failure(self, mac: str, target: str) -> dict:
        """定向借址失败：若目标在等待期间已回归本端可发池则确认，否则 NAK。"""
        lease: dict | None = None
        async with self._lock:
            addr = self.store.get_address(target)
            lease_on_ip = self.store.get_lease_by_ip(target)
            held_here = bool(addr and addr["holder"] == self.server_id)
            taken = bool(lease_on_ip and lease_on_ip["mac"] != mac and self._is_active(lease_on_ip))
            if held_here and not taken:
                now = self.clock.now()
                lease = {"mac": mac, "ip": target, "expires_at": now + self.ttl,
                         "server_id": self.server_id, "version": 1}
                self._save_lease(lease)
        if lease is not None:
            self.log("BORROW_FALLBACK", f"{mac} 定向借址失败，目标 {target} 已回归本端，直接确认")
            await self._push_lease(lease)
            return self._ack(lease)
        return self._nak("NOT_HOLDER", mac)

    # ---------- RENEW ----------
    async def renew(self, mac: str) -> dict:
        """DHCPRENEW：断联期间在任一侧确认的租约，重连后可在任一侧续租。

        纯本端短操作，即使有其它终端正在等待慢借址应答，也立即在锁内完成并回 ACK。
        """
        async with self._lock:
            lease = self.store.get_lease(mac)
            if lease is None:
                return self._nak("NAK_UNKNOWN_LEASE", mac)
            now = self.clock.now()
            lease["expires_at"] = now + self.ttl
            lease["version"] += 1
            lease["server_id"] = self.server_id
            self._save_lease(lease)
            pushed = dict(lease)
        self.log("RENEW", f"{mac} 在 {self.server_id} 侧续租 {lease['ip']} 至 {lease['expires_at']}")
        await self._push_lease(pushed)
        return self._ack(lease)

    async def release(self, mac: str) -> dict:
        async with self._lock:
            lease = self.store.get_lease(mac)
            if lease is None:
                self.log("RELEASE", f"{mac} 无租约，忽略")
                return {"ok": True, "released": None}
            with self.store.lock():
                self.store.delete_lease(mac)
            stale = None
            if self.link_online():
                stale = dict(lease, expires_at=0, version=lease["version"] + 1, tombstone=1)
        self.log("RELEASE", f"{mac} 释放 {lease['ip']}，地址回到可发集合（可被借址等待中的终端使用）")
        # 通知对端删除（联通时），tombstone=1 显式表示释放；锁外推送，不阻塞借址等待者
        if stale is not None:
            await self._push_lease(stale)
        return {"ok": True, "released": lease["ip"]}

    def _ack(self, lease: dict) -> dict:
        return {"ok": True, "ip": lease["ip"], "expires_at": lease["expires_at"],
                "lease_ttl": self.ttl, "reason": None}

    def _nak(self, reason: str, mac: str, log: bool = True) -> dict:
        if log:
            self.log("NAK", f"{mac} 被拒: {REASONS.get(reason, reason)}")
        return {"ok": False, "ip": None, "expires_at": None, "lease_ttl": None,
                "reason": reason, "reason_text": REASONS.get(reason, reason)}

    # ---------- 对端内部接口的服务端实现 ----------
    def internal_borrow(self, requester: str, wanted_ip: str | None = None) -> dict:
        # 慢借址注入点：延迟放在出借方，模拟对端应答缓慢（由 HTTP 层在工作线程中调用）
        if self._borrow_delay > 0:
            import time
            time.sleep(self._borrow_delay)
        with self.store.lock():
            free = self._available_ips()
            if wanted_ip is not None:
                if wanted_ip not in free:
                    return {"ip": None}
                ip = wanted_ip
            else:
                if not free:
                    return {"ip": None}
                ip = free[0]
            self.store.hold_address(ip, requester)
        self.log("LEND", f"把空闲地址 {ip} 借给 {requester}")
        return {"ip": ip}

    def internal_return(self, ip: str, requester: str) -> dict:
        addr = self.store.get_address(ip)
        if addr and addr["holder"] == requester:
            with self.store.lock():
                self.store.hold_address(ip, self.server_id)
            self.log("RETURN", f"{requester} 归还 {ip}")
        return {"ok": True}

    def internal_reconcile(self, peer_leases: list[dict], peer_addresses: list[dict]) -> dict:
        """合并对端数据；返回本端全量数据供对端反向合并。"""
        merged_notes: list[str] = []
        with self.store.lock():
            # 1) 地址持有关系并集
            #    保护规则：本端若有该 IP 的有效租约（如借址后已发放），持有关系不被旧视图覆盖
            active_ip_holders = {l["ip"] for l in self.store.all_leases() if self._is_active(l)}
            for row in peer_addresses:
                local = self.store.get_address(row["ip"])
                if local is None:
                    self.store.hold_address(row["ip"], row["holder"])
                elif local["holder"] != row["holder"]:
                    if local["ip"] in active_ip_holders and local["holder"] == self.server_id:
                        # 本端正在使用该地址，保留本端持有；待租约释放/过期后再回归属方
                        continue
                    self.store.hold_address(row["ip"], row["holder"])

            # 2) 租约按 version 归并
            for incoming in peer_leases:
                if incoming.get("tombstone") or incoming.get("expires_at", 0) == 0:
                    # 对端释放通知（tombstone）
                    local = self.store.get_lease(incoming["mac"])
                    if local and local["version"] <= incoming["version"]:
                        self.store.delete_lease(incoming["mac"])
                        merged_notes.append(f"同步删除 {incoming['mac']} 的租约")
                    continue
                local = self.store.get_lease(incoming["mac"])
                if local is None or incoming["version"] > local["version"]:
                    self.store.upsert_lease(
                        incoming["mac"], incoming["ip"], incoming["expires_at"],
                        incoming["server_id"], incoming["version"],
                    )
                elif incoming["version"] == local["version"] and incoming["ip"] != local["ip"]:
                    # 同版本不同 IP（理论上不会出现，防御性处理）
                    winner = incoming if incoming["mac"] >= local["mac"] else local
                    self.store.upsert_lease(
                        winner["mac"], winner["ip"], winner["expires_at"],
                        winner["server_id"], winner["version"],
                    )

            # 3) split-brain 检测：同一 IP 上出现两份不同 mac 的有效租约
            by_ip: dict[str, list[dict]] = {}
            for lease in self.store.all_leases():
                if self._is_active(lease):
                    by_ip.setdefault(lease["ip"], []).append(lease)
            for ip, holders in by_ip.items():
                if len(holders) > 1:
                    holders.sort(key=lambda l: (-l["version"], l["mac"]))
                    keep, drop = holders[0], holders[1:]
                    for d in drop:
                        self.store.delete_lease(d["mac"])
                        merged_notes.append(
                            f"split-brain: {ip} 同时租给 {keep['mac']}/{d['mac']}，"
                            f"保留高版本 {keep['mac']}(v{keep['version']})"
                        )

            snapshot = {"leases": self.store.all_leases(), "addresses": self.store.list_addresses()}
        if merged_notes:
            for note in merged_notes:
                self.log("RECONCILE", note)
        self.log("RECONCILE", f"已并入对端 {len(peer_leases)} 条租约")
        return snapshot

    async def reconcile(self) -> dict:
        if not self.link_online():
            return {"ok": False, "detail": "链路断开"}
        with self.store.lock():
            payload_leases = self.store.all_leases()
            payload_addresses = self.store.list_addresses()
        snapshot = await asyncio.to_thread(
            self.sync.reconcile,
            server_id=self.server_id,
            leases=payload_leases,
            addresses=payload_addresses,
        )
        self.internal_reconcile(snapshot["leases"], snapshot["addresses"])
        return {"ok": True}

    def events(self, limit: int = 30) -> list[dict]:
        return list(self._events)[:limit]
