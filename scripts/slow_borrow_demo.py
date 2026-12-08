#!/usr/bin/env python3
"""本地 UDP 慢借址演示（真实 UDP 报文 + 真实双服务器进程）。

前置：两台服务已启动（bash scripts/run_local.sh 或 docker compose up）
  A: HTTP 9101 / UDP 6767    B: HTTP 9102 / UDP 6768

演示三段流程：
  1. 续租先回包：A 池耗尽后新终端 DISCOVER 触发对 B 的慢借址；
     借址等待期间，持有效租约终端的续租 ACK 先返回；借址晚到后
     OFFER 沿用该终端已确认的租约，借来未用的地址留在 A 可发池。
  2. 借址失败回退：出借方故障时，等待期间本端空出的地址救急；
     仍无地址才按原规则回 NAK。
  3. 并发借址不重址：多个终端同时等借址，拿到的地址两两不同。

可用环境变量覆盖入口：A_HTTP/B_HTTP/A_UDP/B_UDP/SYNC_TIMEOUT。
"""
from __future__ import annotations

import asyncio
import os
import sys
import time

import httpx

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from app import dhcp_codec as codec  # noqa: E402
from scripts import udp_probe  # noqa: E402

A_HTTP = os.environ.get("A_HTTP", "http://127.0.0.1:9101")
B_HTTP = os.environ.get("B_HTTP", "http://127.0.0.1:9102")
A_UDP = tuple(os.environ.get("A_UDP", "127.0.0.1:6767").split(":"))
A_UDP = (A_UDP[0], int(A_UDP[1]))
SYNC_TIMEOUT = float(os.environ.get("SYNC_TIMEOUT", "3.0"))
SLOW_SECONDS = float(os.environ.get("SLOW_SECONDS", "1.0"))

PASS, FAIL = "✅", "❌"
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"  {PASS if ok else FAIL} {name}" + (f" — {detail}" if detail else ""))


def post(base: str, path: str, payload: dict | None = None, timeout: float = 10.0) -> dict:
    r = httpx.post(base + path, json=payload or {}, timeout=timeout)
    r.raise_for_status()
    return r.json()


def get(base: str, path: str) -> dict:
    return httpx.get(base + path, timeout=5).json()


def line(title: str) -> None:
    print(f"\n=== {title} ===")


def safe_release(server: tuple, mac: str) -> None:
    """清理用释放：个别 ACK 丢失不影响演练结论，忽略超时。"""
    try:
        udp_probe.release(server, mac)
    except OSError:
        pass


def available(base: str) -> list[str]:
    return get(base, "/status")["available"]


async def _udp(coro_factory):
    """UDP 阻塞调用放到线程，便于与其它协程并发交错。"""
    return await asyncio.to_thread(coro_factory)


async def part1_renew_first() -> None:
    line("1) 慢借址期间续租 ACK 先回包、借址晚到沿用租约、未用地址留池")
    # 确保链路在线、关闭故障，并把 B 的借址应答调慢
    post(A_HTTP, "/control/link", {"online": True})
    post(B_HTTP, "/control/link", {"online": True})
    post(B_HTTP, "/control/borrow-fault", {"enabled": False})
    post(B_HTTP, "/control/borrow-delay", {"seconds": SLOW_SECONDS})

    # 发完 A 当前全部可发地址（A 池耗尽，下一台必须借址）
    init_free = available(A_HTTP)
    print(f"  A 初始可发 {len(init_free)} 个: {init_free}")
    hold_macs: list[str] = []
    for i, ip in enumerate(init_free):
        mac = f"02:00:cc:01:{i:02x}:01"
        offer, ack = udp_probe.full_handshake(A_UDP, mac)
        assert offer == ack == ip, (offer, ack, ip)
        hold_macs.append(mac)
    check("A 自有可发地址全部占用", available(A_HTTP) == [])

    renew_mac = hold_macs[0]
    renew_ip = get(A_HTTP, f"/dhcp/lease/{renew_mac}")["lease"]["ip"]
    new_mac = "02:00:cc:01:99:01"

    t0 = time.monotonic()
    discover_task = asyncio.create_task(
        _udp(lambda: udp_probe.discover_udp(A_UDP, new_mac))
    )
    await asyncio.sleep(0.2)  # 等 DISCOVER 进入借址等待
    in_flight = get(A_HTTP, "/status")["borrow_in_flight"]
    check("DISCOVER 已进入借址等待", in_flight >= 1, f"borrow_in_flight={in_flight}")

    t_renew = time.monotonic()
    rn_pkt = await _udp(lambda: udp_probe.renew(A_UDP, renew_mac))
    renew_elapsed = time.monotonic() - t_renew
    check("续租先收到 ACK", rn_pkt["msg_type"] == codec.MSG_ACK
          and rn_pkt["yiaddr"] == renew_ip,
          f"续租 {renew_mac} -> {rn_pkt['msg_name']} {rn_pkt['yiaddr']}，耗时 {renew_elapsed:.2f}s")

    # 释放续租终端的本端地址，发起 DISCOVER 的终端在借址返回前经 REQUEST 确认它，
    # 于是借址晚到时该终端已持有有效租约
    await _udp(lambda: udp_probe.release(A_UDP, renew_mac))
    ack_pkt = await _udp(lambda: udp_probe.request_udp(A_UDP, new_mac, renew_ip))
    check("等待中的终端借址返回前经 REQUEST 确认刚空出的本端地址",
          ack_pkt["msg_type"] == codec.MSG_ACK and ack_pkt["yiaddr"] == renew_ip,
          f"REQUEST -> {ack_pkt['msg_name']} {ack_pkt['yiaddr']}")

    offer_pkt = await discover_task
    total = time.monotonic() - t0
    check("续租 ACK 不被慢借址阻塞（明显早于借址应答）",
          renew_elapsed < SLOW_SECONDS * 0.8 and renew_elapsed < total,
          f"续租 {renew_elapsed:.2f}s vs 借址全程 {total:.2f}s")
    check("借址晚到后 OFFER 沿用该终端有效租约",
          offer_pkt["msg_type"] == codec.MSG_OFFER and offer_pkt["yiaddr"] == renew_ip,
          f"{new_mac} OFFER -> {offer_pkt['yiaddr']}（租约地址 {renew_ip}）")

    pool_a = available(A_HTTP)
    spare_borrowed = [ip for ip in pool_a if ip in {f"10.0.0.{i}" for i in range(16, 21)}]
    check("借来未用的空闲地址留在 A 可发池", len(spare_borrowed) == 1,
          f"A 可发池含借来地址 {spare_borrowed}")
    lease = get(A_HTTP, f"/dhcp/lease/{new_mac}")["lease"]
    check("发起 DISCOVER 的终端只有一份有效租约且地址正确",
          lease is not None and lease["ip"] == renew_ip and lease["active"])

    # 复位 B 延迟
    post(B_HTTP, "/control/borrow-delay", {"seconds": 0})
    # 清理：释放本演示占用的租约（renew_mac 已在前面释放），归还可发池
    for mac in hold_macs[1:] + [new_mac]:
        safe_release(A_UDP, mac)


async def part2_borrow_failure() -> None:
    line("2) 借址失败：等待期间空出的本端地址救急，仍无地址才 NAK")
    post(B_HTTP, "/control/borrow-fault", {"enabled": False})
    # 延迟让借址请求在途，再打开故障：故障检查在 sleep 之前，必须先开故障后发 DISCOVER
    post(B_HTTP, "/control/borrow-delay", {"seconds": SLOW_SECONDS})
    init_free = available(A_HTTP)
    hold_macs: list[str] = []
    for i, ip in enumerate(init_free):
        mac = f"02:00:cc:02:{i:02x}:01"
        offer, ack = udp_probe.full_handshake(A_UDP, mac)
        assert offer == ack == ip
        hold_macs.append(mac)
    check("A 再次耗尽", available(A_HTTP) == [])

    # 2a. 出借方故障 + 等待期间释放一个本端地址 -> 回退使用该地址
    post(B_HTTP, "/control/borrow-fault", {"enabled": True})
    freed_mac = hold_macs[0]
    freed_ip = get(A_HTTP, f"/dhcp/lease/{freed_mac}")["lease"]["ip"]
    fallback_mac = "02:00:cc:02:99:01"

    task = asyncio.create_task(
        _udp(lambda: udp_probe.discover_udp(A_UDP, fallback_mac))
    )
    await asyncio.sleep(0.2)
    in_flight = get(A_HTTP, "/status")["borrow_in_flight"]
    check("第二个 DISCOVER 同样进入借址等待", in_flight >= 1, f"borrow_in_flight={in_flight}")
    rel_pkt = await _udp(lambda: udp_probe.release(A_UDP, freed_mac))
    offer_pkt = await task
    check("释放报文得到 ACK", rel_pkt["msg_type"] == codec.MSG_ACK)
    check("借址失败后用届时本端可发地址，不回 NAK",
          offer_pkt["msg_type"] == codec.MSG_OFFER and offer_pkt["yiaddr"] == freed_ip,
          f"OFFER -> {offer_pkt['msg_name']} {offer_pkt['yiaddr']}")

    # 2b. 仍然无地址 -> 按原规则 NAK
    nak_pkt = await _udp(lambda: udp_probe.discover_udp(A_UDP, "02:00:cc:02:99:02"))
    check("本端仍无地址时按原规则回 NAK", nak_pkt["msg_type"] == codec.MSG_NAK,
          f"收到 {nak_pkt['msg_name']}")

    post(B_HTTP, "/control/borrow-fault", {"enabled": False})
    post(B_HTTP, "/control/borrow-delay", {"seconds": 0})
    for mac in hold_macs[1:] + [fallback_mac]:
        safe_release(A_UDP, mac)


async def part3_concurrent() -> None:
    line("3) 多个终端同时等借址：同一地址不发给两台")
    post(B_HTTP, "/control/borrow-delay", {"seconds": 0.3})
    init_free = available(A_HTTP)
    for i, ip in enumerate(init_free):
        mac = f"02:00:cc:03:{i:02x}:01"
        offer, ack = udp_probe.full_handshake(A_UDP, mac)
        assert offer == ack == ip
    b_free = available(B_HTTP)
    n = min(3, len(b_free))
    print(f"  A 已耗尽，B 可发 {len(b_free)} 个；{n} 台新终端并发 DISCOVER")
    macs = [f"02:00:cc:03:99:{i:02x}" for i in range(1, n + 1)]
    pkts = await asyncio.gather(*(
        _udp(lambda m=m: udp_probe.discover_udp(A_UDP, m)) for m in macs
    ))
    ips = [p["yiaddr"] for p in pkts]
    check("全部收到 OFFER", all(p["msg_type"] == codec.MSG_OFFER for p in pkts),
          str(ips))
    check("并发借址地址两两不同", len(set(ips)) == len(ips), f"OFFER 集合 {sorted(set(ips))}")
    active_ips = [l["ip"] for l in get(A_HTTP, "/status")["leases"] if l["active"]]
    check("同一 IP 至多一份有效租约", len(active_ips) == len(set(active_ips)))

    post(B_HTTP, "/control/borrow-delay", {"seconds": 0})
    for mac in macs:
        safe_release(A_UDP, mac)
    # 清理本段占用
    for i in range(len(init_free)):
        safe_release(A_UDP, f"02:00:cc:03:{i:02x}:01")


async def main() -> int:
    print(f"慢借址演示（A={A_HTTP} UDP={A_UDP}，慢应答 {SLOW_SECONDS}s，同步超时 {SYNC_TIMEOUT}s）")
    await part1_renew_first()
    await part2_borrow_failure()
    await part3_concurrent()

    line("演示结论")
    failed = [r for r in results if not r[1]]
    for name, ok, detail in results:
        print(f"  {PASS if ok else FAIL} {name}" + (f" — {detail}" if detail else ""))
    print(f"\n合计 {len(results)} 项检查，通过 {len(results) - len(failed)}，失败 {len(failed)}")
    print("可在 http://localhost:9000/a/docs 与 /b/docs（本机直跑则 :9101/:9102/docs）"
          "查看 /status 中的 leases、available 与 borrow_in_flight。")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
