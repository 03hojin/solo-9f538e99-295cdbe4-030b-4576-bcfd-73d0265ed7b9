"""引擎级双机一致性测试：用两个真实 Engine 实例 + 内存假同步客户端，不依赖网络。"""
from __future__ import annotations

import asyncio
import time

import pytest

from app.clock import SimClock
from app.engine import Engine
from app.storage import LeaseStore
from app.sync_client import SyncUnavailable

POOL = [f"10.0.0.{i}" for i in range(11, 21)]
OWNED_A = POOL[:5]
OWNED_B = POOL[5:]


class FakeSync:
    """把对端 engine 直连起来，online=False 时模拟链路断开。

    额外演练注入：
    - delay: 借址应答前 sleep 秒数（模拟慢借址，在线程池里执行不阻塞事件循环）；
    - borrow_fail: True 时借址直接抛 SyncUnavailable；
    - borrow_empty: True 时对端始终返回无空闲地址。
    """

    def __init__(self, peer: Engine, online: dict, controls: dict | None = None):
        self.peer = peer
        self.online = online
        self.controls = controls if controls is not None else {}

    def _check(self):
        if not self.online["v"]:
            raise SyncUnavailable("链路断开（演练注入）")

    def borrow(self, *, server_id, wanted_ip=None):
        self._check()
        delay = self.controls.get("delay", 0)
        if delay:
            time.sleep(delay)  # 慢应答（含慢失败）先于结果生效，保证交错窗口
        if self.controls.get("borrow_fail"):
            raise SyncUnavailable("借址链路故障（演练注入）")
        if self.controls.get("borrow_empty"):
            return {"ip": None}
        return self.peer.internal_borrow(server_id, wanted_ip)

    def return_address(self, *, ip, server_id):
        self._check()
        return self.peer.internal_return(ip, server_id)

    def reconcile(self, *, server_id, leases, addresses):
        self._check()
        return self.peer.internal_reconcile(leases, addresses)


@pytest.fixture
def pair(tmp_path):
    online = {"v": True}
    controls: dict = {}
    clock_a = SimClock()
    clock_b = SimClock()
    store_a = LeaseStore(str(tmp_path / "a.db"), "A", POOL, OWNED_A)
    store_b = LeaseStore(str(tmp_path / "b.db"), "B", POOL, OWNED_B)
    eng_a = Engine(store_a, clock_a, None)  # type: ignore[arg-type]
    eng_b = Engine(store_b, clock_b, None)  # type: ignore[arg-type]
    eng_a.sync = FakeSync(eng_b, online, controls)
    eng_b.sync = FakeSync(eng_a, online, controls)
    eng_a.ttl = eng_b.ttl = 120
    return eng_a, eng_b, online, controls


def _run(coro):
    return asyncio.run(coro)


def test_initial_split(pair):
    a, b, _, _ = pair
    assert len(a.pool_snapshot()["available"]) == 5
    assert len(b.pool_snapshot()["available"]) == 5


def test_borrow_when_exhausted(pair):
    a, b, _, _ = pair
    # A 的 5 个地址发完
    for i in range(5):
        r = _run(a.discover(f"02:00:00:00:01:{i:02x}"))
        assert r["ok"] and r["ip"] in OWNED_A
    assert a.pool_snapshot()["available"] == []
    # 第 6 个：联通，向 B 借
    r = _run(a.discover("02:00:00:00:01:99"))
    assert r["ok"] and r["ip"] in OWNED_B
    assert r["ip"] in a.store.held_ips()
    # B 侧该地址已不再可发
    assert r["ip"] not in b.pool_snapshot()["available"]


def test_partition_both_allocate_no_duplicate_active_lease(pair):
    a, b, online, _ = pair
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))

    # 各发各的 5 个
    a_macs = [f"02:00:00:aa:00:{i:02x}" for i in range(1, 6)]
    b_macs = [f"02:00:00:bb:00:{i:02x}" for i in range(1, 6)]
    a_ips, b_ips = set(), set()
    for mac in a_macs:
        r = _run(a.discover(mac))
        assert r["ok"]
        a_ips.add(r["ip"])
    for mac in b_macs:
        r = _run(b.discover(mac))
        assert r["ok"]
        b_ips.add(r["ip"])
    assert a_ips == set(OWNED_A)
    assert b_ips == set(OWNED_B)
    assert a_ips.isdisjoint(b_ips)

    # 两边都耗尽：断联借不到 -> NAK
    r = _run(a.discover("02:00:00:cc:00:01"))
    assert not r["ok"] and r["reason"] == "POOL_EXHAUSTED"
    r = _run(b.discover("02:00:00:cc:00:02"))
    assert not r["ok"] and r["reason"] == "POOL_EXHAUSTED"


def test_reconnect_renew_lease_from_other_side(pair):
    a, b, online, _ = pair
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    r = _run(b.discover("02:00:00:dd:00:01"))
    assert r["ok"]
    ip = r["ip"]

    # 重连对账
    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())

    lease_on_a = a.store.get_lease("02:00:00:dd:00:01")
    assert lease_on_a is not None and lease_on_a["ip"] == ip
    # 在 A 侧续租 B 侧发的租约
    rn = _run(a.renew("02:00:00:dd:00:01"))
    assert rn["ok"] and rn["ip"] == ip
    _run(b.reconcile())
    assert b.store.get_lease("02:00:00:dd:00:01")["version"] == lease_on_a["version"] + 1


def test_expired_address_can_be_reissued(pair):
    a, b, _, _ = pair
    r = _run(a.discover("02:00:00:ee:00:01"))
    ip = r["ip"]
    a.clock.advance(200)  # TTL 120，已过期
    assert not a._is_active(a.store.get_lease("02:00:00:ee:00:01"))
    # 过期地址回到可发集合
    assert ip in a.pool_snapshot()["available"]
    # 重新发放给新终端
    r2 = _run(a.discover("02:00:00:ee:00:02"))
    assert r2["ok"] and r2["ip"] == ip
    active = [l for l in a.store.all_leases() if a._is_active(l)]
    assert len([l for l in active if l["ip"] == ip]) == 1


def test_same_ip_single_active_lease_under_renewal(pair):
    a, b, _, _ = pair
    r = _run(a.discover("02:00:00:ff:00:01"))
    ip = r["ip"]
    for _ in range(3):
        _run(a.renew("02:00:00:ff:00:01"))
    active = [l for l in a.store.all_leases() if a._is_active(l) and l["ip"] == ip]
    assert len(active) == 1 and active[0]["mac"] == "02:00:00:ff:00:01"


def test_release_makes_address_available_and_syncs(pair):
    a, b, _, _ = pair
    mac = "02:00:00:10:00:01"
    _run(a.discover(mac))
    _run(a.release(mac))
    assert a.store.get_lease(mac) is None
    _run(b.reconcile())
    assert b.store.get_lease(mac) is None


def test_borrowed_address_not_revoked_by_periodic_reconcile(pair):
    """回归：借址并发放后，周期性全量对账不得把持有关系抢回出借方。"""
    a, b, _, _ = pair
    for i in range(5):
        _run(a.discover(f"02:00:00:30:00:{i:02x}"))
    r = _run(a.discover("02:00:00:30:00:05"))
    assert r["ok"] and r["ip"] in OWNED_B
    borrowed = r["ip"]
    assert a.store.get_address(borrowed)["holder"] == "A"
    # 模拟多次周期性双向对账
    for _ in range(3):
        _run(a.reconcile())
        _run(b.reconcile())
    assert a.store.get_address(borrowed)["holder"] == "A"
    assert borrowed in a.store.held_ips()
    assert borrowed not in b._available_ips()


def test_partition_leases_merge_on_reconnect(pair):
    a, b, online, _ = pair
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    _run(a.discover("02:00:00:20:00:01"))
    _run(b.discover("02:00:00:20:00:02"))
    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())
    _run(b.reconcile())
    assert a.store.get_lease("02:00:00:20:00:02") is not None
    assert b.store.get_lease("02:00:00:20:00:01") is not None


def test_cross_side_renew_blocked_in_partition_allowed_after_reconnect(pair):
    a, b, online, _ = pair
    # 先断链，再让 B 在断联期间发放（A 此时不可能有该租约视图）
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    r = _run(b.discover("02:00:00:21:00:01"))
    assert r["ok"]
    # 断联后 A 侧没有该租约视图，续租被拒
    rn = _run(a.renew("02:00:00:21:00:01"))
    assert not rn["ok"] and rn["reason"] == "NAK_UNKNOWN_LEASE"
    # 重连对账后即可在 A 侧续租
    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())
    rn = _run(a.renew("02:00:00:21:00:01"))
    assert rn["ok"] and rn["ip"] == r["ip"]


# ---------------------------------------------------------------------------
# 慢借址流程改造专项（需求：续租先回包 / 借址晚到 / 借址失败 / 并发不重址）
# ---------------------------------------------------------------------------

def _exhaust_a(a):
    """发完 A 自有的 5 个地址。"""
    macs = [f"02:00:00:40:00:{i:02x}" for i in range(1, 6)]
    for mac in macs:
        r = _run(a.discover(mac))
        assert r["ok"] and r["ip"] in OWNED_A
    assert a.pool_snapshot()["available"] == []
    return macs


def test_active_lease_discover_never_borrows_when_pool_exhausted(pair):
    """池耗尽时，持有效租约的终端 DISCOVER 直接重确认，不进入借址等待。"""
    a, b, _, controls = pair
    macs = _exhaust_a(a)
    controls["delay"] = 0.3
    before = b.pool_snapshot()["available"]
    assert a.borrow_in_flight == 0
    r = _run(a.discover(macs[0]))  # 已有有效租约
    assert r["ok"] and r["ip"] == a.store.get_lease(macs[0])["ip"]
    assert a.borrow_in_flight == 0
    # 对端可发集合原样未动，说明没有发起借址
    assert b.pool_snapshot()["available"] == before


def test_renew_ack_returns_before_slow_borrow_completes(pair):
    """慢借址进行中，持有效租约终端的续租 ACK 必须先于借址应答返回。"""
    a, b, _, controls = pair
    macs = _exhaust_a(a)
    renew_mac = macs[0]
    controls["delay"] = 0.5  # B 应答借址前等 0.5s

    async def scenario():
        import time
        t0 = time.monotonic()
        discover_task = asyncio.create_task(a.discover("02:00:00:41:00:01"))
        await asyncio.sleep(0.1)  # 确保 DISCOVER 已进入借址等待
        assert a.borrow_in_flight == 1
        t_renew_start = time.monotonic()
        rn = await a.renew(renew_mac)
        renew_elapsed = time.monotonic() - t_renew_start
        d = await discover_task
        total = time.monotonic() - t0
        return rn, d, renew_elapsed, total

    rn, d, renew_elapsed, total = _run(scenario())
    assert rn["ok"] and rn["ip"] == a.store.get_lease(renew_mac)["ip"]
    assert d["ok"] and d["ip"] in OWNED_B  # 借址最终成功
    # 续租是短临界区操作，远快于 0.5s 的慢借址，且先于整个 DISCOVER 完成
    assert renew_elapsed < 0.3
    assert renew_elapsed < total


def test_request_confirms_freed_local_address_while_borrow_waits(pair):
    """借址等待期间空出的本端地址，可经 REQUEST 立即确认给等待中的终端。"""
    a, b, _, controls = pair
    macs = _exhaust_a(a)
    freed_ip = a.store.get_lease(macs[1])["ip"]
    controls["delay"] = 0.5
    new_mac = "02:00:00:42:00:01"

    async def scenario():
        discover_task = asyncio.create_task(a.discover(new_mac))
        await asyncio.sleep(0.1)
        # 另一终端释放，本端地址刚空出
        rel = await a.release(macs[1])
        assert rel["released"] == freed_ip
        # 等待中的新终端经 REQUEST 确认这个刚空出的本端地址
        req = await a.request(new_mac, freed_ip)
        d = await discover_task  # 借址随后才返回
        return req, d

    req, d = _run(scenario())
    assert req["ok"] and req["ip"] == freed_ip
    # 借址返回时该终端已有有效租约：OFFER 沿用租约地址
    assert d["ok"] and d["ip"] == freed_ip
    # 借来但没用上的空闲地址留在本端可发池
    available = a.pool_snapshot()["available"]
    borrowed = [ip for ip in available if ip in OWNED_B]
    assert len(borrowed) == 1
    # 该终端始终只有一份有效租约
    active = [l for l in a.store.all_leases() if a._is_active(l) and l["mac"] == new_mac]
    assert len(active) == 1 and active[0]["ip"] == freed_ip


def test_borrow_failure_falls_back_to_freed_local_address(pair):
    """借址失败但等待期间本端空出地址：不回 NAK，改用届时本端可发地址。"""
    a, b, _, controls = pair
    macs = _exhaust_a(a)
    freed_ip = a.store.get_lease(macs[2])["ip"]
    controls["delay"] = 0.3
    controls["borrow_fail"] = True
    new_mac = "02:00:00:43:00:01"

    async def scenario():
        task = asyncio.create_task(a.discover(new_mac))
        await asyncio.sleep(0.1)
        await a.release(macs[2])
        return await task

    r = _run(scenario())
    assert r["ok"] and r["ip"] == freed_ip
    assert a.store.get_lease(new_mac)["ip"] == freed_ip


def test_borrow_failure_with_no_local_address_returns_nak(pair):
    """借址失败且届时本端仍无可发地址：按原规则回 NAK。"""
    a, b, _, controls = pair
    _exhaust_a(a)
    controls["borrow_fail"] = True
    r = _run(a.discover("02:00:00:44:00:01"))
    assert not r["ok"] and r["reason"] == "POOL_EXHAUSTED"


def test_peer_exhausted_returns_nak(pair):
    """对端也没有空闲地址：PEER_EXHAUSTED。"""
    a, b, _, _ = pair
    _exhaust_a(a)
    # B 自己也把地址发完
    for i in range(5):
        assert _run(b.discover(f"02:00:00:45:00:{i:02x}"))["ok"]
    r = _run(a.discover("02:00:00:45:00:99"))
    assert not r["ok"] and r["reason"] == "PEER_EXHAUSTED"


def test_concurrent_borrowers_never_get_same_address(pair):
    """多个终端同时等借址：同一地址不能发给两台，且每个终端都拿到独立地址。"""
    a, b, _, controls = pair
    _exhaust_a(a)  # A 耗尽，B 还有 5 个
    controls["delay"] = 0.05  # 放大交错窗口

    async def scenario():
        macs = [f"02:00:00:46:00:{i:02x}" for i in range(1, 6)]
        results = await asyncio.gather(*(a.discover(m) for m in macs))
        return macs, results

    macs, results = _run(scenario())
    ips = [r["ip"] for r in results]
    assert all(r["ok"] for r in results)
    assert len(set(ips)) == 5                      # 无重复发放
    assert set(ips) <= set(OWNED_B)               # 都来自对端
    for mac, ip in zip(macs, ips):
        assert a.store.get_lease(mac)["ip"] == ip
    # 全库有效租约按 IP 去重后数量不变：同一 IP 至多一份有效租约
    active_ips = [l["ip"] for l in a.store.all_leases() if a._is_active(l)]
    assert len(active_ips) == len(set(active_ips)) == 10
    # B 的 5 个地址全部借走，再来一台只能 NAK
    r = _run(a.discover("02:00:00:46:00:99"))
    assert not r["ok"] and r["reason"] == "PEER_EXHAUSTED"


def test_targeted_request_borrows_peer_held_address(pair):
    """REQUEST 指定对端持有的地址：定向借址后确认。"""
    a, b, _, _ = pair
    target = OWNED_B[0]
    r = _run(a.request("02:00:00:47:00:01", target))
    assert r["ok"] and r["ip"] == target
    assert a.store.get_address(target)["holder"] == "A"
    assert target not in b.pool_snapshot()["available"]


def test_targeted_request_borrow_failure_then_local_return_confirms(pair):
    """定向借址失败：等待期间目标地址回归本端可发池则直接 ACK，否则 NAK。"""
    a, b, _, controls = pair
    target = OWNED_B[1]
    controls["delay"] = 0.3
    controls["borrow_fail"] = True

    async def scenario_nak():
        return await a.request("02:00:00:48:00:01", target)

    r = _run(scenario_nak())
    assert not r["ok"] and r["reason"] == "NOT_HOLDER"

    # 等待期间模拟对账把 holder 视图带回本端（地址回归本端可发池）
    controls["borrow_fail"] = False
    controls["delay"] = 0.3

    async def scenario_ack():
        task = asyncio.create_task(a.request("02:00:00:48:00:02", target))
        await asyncio.sleep(0.1)
        async with a._lock:
            a.store.hold_address(target, a.server_id)
        controls["borrow_fail"] = True  # 借址仍失败，但本端已可发
        return await task

    r = _run(scenario_ack())
    assert r["ok"] and r["ip"] == target
    assert a.store.get_lease("02:00:00:48:00:02")["ip"] == target


def test_released_address_reused_by_next_local_discover(pair):
    """释放后地址立即回到可发集合，后续 DISCOVER 不必借址直接发放。"""
    a, b, _, controls = pair
    macs = _exhaust_a(a)
    controls["delay"] = 0.3  # 若误入借址路径会变慢，借此佐证走的是本端快路径
    freed_ip = a.store.get_lease(macs[3])["ip"]
    _run(a.release(macs[3]))
    assert freed_ip in a.pool_snapshot()["available"]
    r = _run(a.discover("02:00:00:49:00:01"))
    assert r["ok"] and r["ip"] == freed_ip
    assert b.pool_snapshot()["available"] == sorted(OWNED_B)


def test_partition_recheck_uses_address_freed_during_wait(pair):
    """断联下池耗尽后，本端空出地址，DISCOVER 经二次检查直接发放而非 NAK（不发生锁重入死锁）。"""
    a, b, online, _ = pair
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    macs = _exhaust_a(a)
    freed_ip = a.store.get_lease(macs[4])["ip"]
    new_mac = "02:00:00:4a:00:01"

    # 池耗尽时新终端本应 NAK
    nak = _run(a.discover("02:00:00:4a:00:99"))
    assert not nak["ok"] and nak["reason"] == "POOL_EXHAUSTED"
    # 释放一个本端地址后，二次检查命中可发集合，直接发放
    _run(a.release(macs[4]))
    r = _run(a.discover(new_mac))
    assert r["ok"] and r["ip"] == freed_ip

    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
