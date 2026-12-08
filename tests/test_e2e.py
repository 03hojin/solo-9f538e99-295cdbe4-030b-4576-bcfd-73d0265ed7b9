"""端到端测试：真实 uvicorn 双进程 + 真实 UDP 报文（DISCOVER/OFFER/REQUEST/ACK）。"""
from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

from app import dhcp_codec as codec
from scripts.udp_probe import (
    discover_udp, full_handshake, release, renew, request_udp,
)

ROOT = Path(__file__).resolve().parents[1]
A_HTTP, B_HTTP = "http://127.0.0.1:9101", "http://127.0.0.1:9102"
A_UDP, B_UDP = ("127.0.0.1", 6767), ("127.0.0.1", 6768)


def _wait_healthy(base: str, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = httpx.get(base + "/health", timeout=1)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"{base} 未在 {timeout}s 内就绪")


@pytest.fixture(scope="module")
def servers(tmp_path_factory):
    data_dir = tmp_path_factory.mktemp("dhcp-data")
    log_dir = tmp_path_factory.mktemp("dhcp-logs")
    # 子进程需要继承当前解释器可见的全部路径（本机依赖装在独立 target 目录时尤其重要）
    extra_paths = [p for p in sys.path if p and p not in ("", ".")]
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT), *extra_paths])
    common = {
        "LEASE_TTL": "120",
        "SYNC_TIMEOUT": "10",  # 慢借址测试需要容纳秒级延迟
    }
    procs = []
    logs = []
    for sid, port, udp, peer, db in [
        ("A", 9101, 6767, B_HTTP, "a.db"),
        ("B", 9102, 6768, A_HTTP, "b.db"),
    ]:
        e = env | common | {
            "SERVER_ID": sid,
            "PEER_API": peer,
            "UDP_PORT": str(udp),
            "DB_PATH": str(data_dir / db),
            "SERVER_IP": f"10.0.0.{1 if sid == 'A' else 2}",
        }
        log_f = open(log_dir / f"server-{sid.lower()}.log", "w")
        logs.append(log_f)
        procs.append(subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(port)],
            cwd=ROOT, env=e, stdout=log_f, stderr=subprocess.STDOUT, text=True,
        ))
    try:
        _wait_healthy(A_HTTP)
        _wait_healthy(B_HTTP)
        yield
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        for f in logs:
            f.close()


def _post(base, path, payload=None):
    return httpx.post(base + path, json=payload or {}, timeout=5).json()


def _get(base, path):
    return httpx.get(base + path, timeout=5).json()


def test_01_udp_full_handshake_and_borrow(servers):
    # A 先通过真实 UDP 发完自己的 5 个地址
    for i in range(1, 6):
        mac = f"02:00:00:e2:00:{i:02x}"
        offer, ack = full_handshake(A_UDP, mac)
        assert offer == ack and offer.startswith("10.0.0.1")
    # 第 6 个走 UDP，应触发向 B 借址
    offer, ack = full_handshake(A_UDP, "02:00:00:e2:00:06")
    assert offer == ack
    held_by_a = {row["ip"] for row in _get(A_HTTP, "/status")["addresses"] if row["held_here"]}
    assert ack in held_by_a


def test_02_partition_allocate_and_nak(servers):
    _post(A_HTTP, "/control/link", {"online": False})
    _post(B_HTTP, "/control/link", {"online": False})
    # 断联：A 已无地址（5 自有 + 1 借出均在用），领址失败原因可读
    r = _post(A_HTTP, "/dhcp/discover", {"mac": "02:00:00:e2:00:aa"})
    assert r["ok"] is False and r["reason"] == "POOL_EXHAUSTED"
    assert "无法向对端借址" in r["reason_text"]

    # 断联：B 还能发自己掌握的（被借走 1 个，剩 4 个）
    for i in range(7, 11):
        r = _post(B_HTTP, "/dhcp/discover", {"mac": f"02:00:00:e2:00:{i:02x}"})
        assert r["ok"]
    r = _post(B_HTTP, "/dhcp/discover", {"mac": "02:00:00:e2:00:bb"})
    assert r["ok"] is False and r["reason"] == "POOL_EXHAUSTED"

    # 断联期间 B 再确认一个新租约，供重连续租测试（先释放一个腾出地址）
    _post(B_HTTP, "/dhcp/release", {"mac": "02:00:00:e2:00:07"})
    r = _post(B_HTTP, "/dhcp/discover", {"mac": "02:00:00:e2:00:dd"})
    assert r["ok"]


def test_03_clock_advance_expiry_and_reissue(servers):
    _post(A_HTTP, "/control/advance", {"seconds": 200})
    _post(B_HTTP, "/control/advance", {"seconds": 200})
    # 全部租约过期（TTL 120）
    for side in (A_HTTP, B_HTTP):
        assert all(not l["active"] for l in _get(side, "/status")["leases"])
    # 过期地址可重新发放
    r = _post(A_HTTP, "/dhcp/discover", {"mac": "02:00:00:e2:00:cc"})
    assert r["ok"] and r["lease_ttl"] == 120


def test_04_reconnect_reconcile_and_cross_side_renew(servers):
    _post(A_HTTP, "/control/link", {"online": True})
    _post(B_HTTP, "/control/link", {"online": True})
    time.sleep(1.5)  # 等后台对账
    # B 侧断联期间发的租约在 A 侧可见并可续租（HTTP + 真实 UDP 两种方式）
    lease = _get(A_HTTP, "/dhcp/lease/02:00:00:e2:00:dd")["lease"]
    assert lease is not None
    r = _post(A_HTTP, "/dhcp/renew", {"mac": "02:00:00:e2:00:dd"})
    assert r["ok"]
    pkt = renew(A_UDP, "02:00:00:e2:00:dd")
    assert pkt["msg_type"] == codec.MSG_ACK
    # 同一 IP 至多一份有效租约
    status = _get(A_HTTP, "/status")
    active_ips = [l["ip"] for l in status["leases"] if l["active"]]
    assert len(active_ips) == len(set(active_ips))


def test_05_udp_release(servers):
    mac = "02:00:00:e2:00:01"
    before = _get(A_HTTP, f"/dhcp/lease/{mac}")["lease"]
    assert before is not None
    pkt = release(A_UDP, mac)
    assert pkt["msg_type"] == codec.MSG_ACK
    assert _get(A_HTTP, f"/dhcp/lease/{mac}")["lease"] is None


def test_06_internal_endpoints_blocked_while_partitioned(servers):
    _post(A_HTTP, "/control/link", {"online": False})
    r = httpx.post(A_HTTP + "/internal/borrow", json={"server_id": "B"}, timeout=5)
    assert r.status_code == 503
    _post(A_HTTP, "/control/link", {"online": True})


def test_07_available_list_reflects_state(servers):
    sa = _get(A_HTTP, "/status")
    _get(B_HTTP, "/status")  # 两侧 /status 均应可访问
    assert "available" in sa and isinstance(sa["available"], list)
    # 可发集合中的地址确实没有有效租约
    leased = {l["ip"] for l in sa["leases"] if l["active"]}
    assert set(sa["available"]).isdisjoint(leased)
    # 失败原因字典完整可读
    assert "POOL_EXHAUSTED" in sa["reasons"]


# ---------------------------------------------------------------------------
# 慢借址流程改造的真实 UDP 端到端验证（续租先回包 / 借址晚到 / 借址失败 / 并发不重址）
# ---------------------------------------------------------------------------

def _exhaust_a_over_udp(prefix: str) -> list[str]:
    """通过真实 UDP 发完 A 当前全部可发地址，返回占用终端的 MAC 列表。"""
    free = _get(A_HTTP, "/status")["available"]
    macs = []
    for i, _ip in enumerate(free):
        mac = f"02:00:eb:{prefix}:{i:02x}:01"
        offer, ack = full_handshake(A_UDP, mac)
        assert offer == ack and offer != "NAK"
        macs.append(mac)
    assert _get(A_HTTP, "/status")["available"] == []
    return macs


def _reset_drill_state() -> None:
    """用例间复位：解除故障/延迟/断链，释放两侧全部有效租约，恢复初始可发集合。"""
    for base in (A_HTTP, B_HTTP):
        _post(base, "/control/borrow-fault", {"enabled": False})
        _post(base, "/control/borrow-delay", {"seconds": 0})
        _post(base, "/control/link", {"online": True})
    time.sleep(0.3)  # 等后台对账收敛 holder 视图
    for base, udp in ((A_HTTP, A_UDP), (B_HTTP, B_UDP)):
        macs = [l["mac"] for l in _get(base, "/status")["leases"] if l["active"]]
        for mac in macs:
            release(udp, mac)
    assert _get(A_HTTP, "/status")["available"], "复位后 A 应恢复可发地址"


def test_08_udp_slow_borrow_renew_ack_first_and_spare_address_pooled(servers):
    _reset_drill_state()
    # B 作为出借方，借址应答延迟 0.8s
    _post(B_HTTP, "/control/borrow-delay", {"seconds": 0.8})
    macs = _exhaust_a_over_udp("08")
    renew_mac = macs[0]
    renew_ip = _get(A_HTTP, f"/dhcp/lease/{renew_mac}")["lease"]["ip"]
    new_mac = "02:00:eb:08:99:01"

    async def scenario():
        t0 = time.monotonic()
        discover_task = asyncio.create_task(asyncio.to_thread(discover_udp, A_UDP, new_mac))
        await asyncio.sleep(0.2)
        assert _get(A_HTTP, "/status")["borrow_in_flight"] >= 1
        # 借址等待期间，持有效租约终端的续租 ACK 立即返回
        t_renew = time.monotonic()
        rn = await asyncio.to_thread(renew, A_UDP, renew_mac)
        renew_elapsed = time.monotonic() - t_renew
        # 同时释放一个本端地址，等待中的新终端经 REQUEST 确认该地址（获得有效租约）
        await asyncio.to_thread(release, A_UDP, renew_mac)
        ack = await asyncio.to_thread(request_udp, A_UDP, new_mac, renew_ip)
        offer = await discover_task  # 借址随后才晚到
        total = time.monotonic() - t0
        return rn, ack, offer, renew_elapsed, total

    rn, ack, offer, renew_elapsed, total = asyncio.run(scenario())
    # 续租 ACK 先于慢借址应答返回，且不被 0.8s 延迟阻塞
    assert rn["msg_type"] == codec.MSG_ACK and rn["yiaddr"] == renew_ip
    assert renew_elapsed < 0.5 < total
    # 新终端在借址返回前已持有有效租约
    assert ack["msg_type"] == codec.MSG_ACK and ack["yiaddr"] == renew_ip
    # 借址晚到：OFFER 沿用该终端已有租约，而不是使用借来的地址
    assert offer["msg_type"] == codec.MSG_OFFER and offer["yiaddr"] == renew_ip
    # 借来但没用上的空闲地址留在 A 可发池（10.0.0.16-20 归 B，A 自有为 11-15）
    available_a = _get(A_HTTP, "/status")["available"]
    assert len(available_a) == 1 and available_a[0] in {
        f"10.0.0.{i}" for i in range(16, 21)}
    # 该终端只有一份有效租约
    leases = [l for l in _get(A_HTTP, "/status")["leases"]
              if l["mac"] == new_mac and l["active"]]
    assert len(leases) == 1 and leases[0]["ip"] == renew_ip

    _post(B_HTTP, "/control/borrow-delay", {"seconds": 0})
    for mac in macs[1:] + [new_mac]:
        release(A_UDP, mac)


def test_09_udp_borrow_failure_fallback_then_nak(servers):
    _reset_drill_state()
    # 故障在发起前打开（路由先检查故障再 sleep）；延迟保证借址请求在途，
    # 使本端释放能在失败应答返回前发生
    _post(B_HTTP, "/control/borrow-delay", {"seconds": 1.0})
    _post(B_HTTP, "/control/borrow-fault", {"enabled": True})
    macs = _exhaust_a_over_udp("09")
    freed_mac = macs[0]
    freed_ip = _get(A_HTTP, f"/dhcp/lease/{freed_mac}")["lease"]["ip"]
    fallback_mac = "02:00:eb:09:99:01"

    async def scenario():
        task = asyncio.create_task(asyncio.to_thread(discover_udp, A_UDP, fallback_mac))
        await asyncio.sleep(0.25)
        assert _get(A_HTTP, "/status")["borrow_in_flight"] >= 1
        await asyncio.to_thread(release, A_UDP, freed_mac)
        return await task

    # 借址失败，但等待期间本端空出地址 -> 用届时本端可发地址
    offer = asyncio.run(scenario())
    assert offer["msg_type"] == codec.MSG_OFFER and offer["yiaddr"] == freed_ip
    # 仍无地址才按原规则 NAK
    nak = discover_udp(A_UDP, "02:00:eb:09:99:02")
    assert nak["msg_type"] == codec.MSG_NAK

    _post(B_HTTP, "/control/borrow-fault", {"enabled": False})
    _post(B_HTTP, "/control/borrow-delay", {"seconds": 0})
    for mac in macs[1:] + [fallback_mac]:
        release(A_UDP, mac)


def test_10_udp_concurrent_borrowers_get_distinct_addresses(servers):
    _reset_drill_state()
    _post(B_HTTP, "/control/borrow-delay", {"seconds": 0.3})
    _exhaust_a_over_udp("0a")
    b_free = _get(B_HTTP, "/status")["available"]
    n = min(3, len(b_free))
    macs = [f"02:00:eb:0a:99:{i:02x}" for i in range(1, n + 1)]

    async def scenario():
        return await asyncio.gather(*(
            asyncio.to_thread(discover_udp, A_UDP, m) for m in macs
        ))

    pkts = asyncio.run(scenario())
    ips = [p["yiaddr"] for p in pkts]
    assert all(p["msg_type"] == codec.MSG_OFFER for p in pkts)
    assert len(set(ips)) == n  # 同一地址不会发给两台
    for mac, ip in zip(macs, ips):
        assert _get(A_HTTP, f"/dhcp/lease/{mac}")["lease"]["ip"] == ip
    active_ips = [l["ip"] for l in _get(A_HTTP, "/status")["leases"] if l["active"]]
    assert len(active_ips) == len(set(active_ips))

    _post(B_HTTP, "/control/borrow-delay", {"seconds": 0})
    for lease in _get(A_HTTP, "/status")["leases"]:
        if lease["mac"].startswith("02:00:eb:0a:") and lease["active"]:
            release(A_UDP, lease["mac"])
