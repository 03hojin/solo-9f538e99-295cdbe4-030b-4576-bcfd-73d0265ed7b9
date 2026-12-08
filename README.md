# DHCPv4 双服务器断链演练平台

模拟「装机网两台 DHCPv4 服务器同步链路中断、两侧仍要接新设备」的本地演练环境。
两台服务器共享一个小地址池、各自用独立 SQLite 记租约；通过 FastAPI 控制台选服务器、
经真实 UDP 收发 DHCPv4 风格报文完成领址/续租，并可断开/恢复同步链路、推进模拟时钟。

## 1. 架构与实现

```
                         ┌─────────────────────── portal (nginx, :9000)
                         │   /a/docs -> server-a   /b/docs -> server-b
   浏览器 /docs 选服务器 ─┘
 ┌──────────────────────────────┐        内部 HTTP 同步（借址/对账，可断开）
 │ server-a                     │◄──────────────────────────────────►┌──────────────┐
 │  FastAPI 控制台  :8000       │                                     │ server-b     │
 │  UDP DHCP 服务  :6767/udp    │        真实 UDP DHCPv4 报文          │ 同左 :6767   │
 │  SQLite /data/dhcp-a.db      │ ◄──────── 新设备/客户端 ─────────►  │ 独立 db      │
 └──────────────────────────────┘                                     └──────────────┘
```

### 模块

| 文件 | 职责 |
| --- | --- |
| `app/dhcp_codec.py` | RFC 2131/2132 风格 BOOTP/DHCP 二进制报文编解码（236 字节定长头 + magic cookie + TLV options），支持 DISCOVER/OFFER/REQUEST/ACK/NAK/RELEASE |
| `app/udp_server.py` | asyncio datagram endpoint，真实 UDP socket 收发包，复用与 HTTP 完全相同的引擎状态机 |
| `app/engine.py` | 核心状态机：领址、续租、释放、借址、断联发放、重连对账、split-brain 仲裁、事件日志；慢借址在引擎锁外执行，续租不被阻塞 |
| `app/storage.py` | SQLite 持久层：`leases`（租约，含 version）、`addresses`（owner/holder 持有关系）、`kv`（链路开关等） |
| `app/clock.py` | 模拟时钟，默认冻结，只随 `/control/advance` 推进 |
| `app/sync_client.py` | 对端内部 HTTP 客户端，断链/不可达统一抛 `SyncUnavailable`，超时由 `SYNC_TIMEOUT` 配置 |
| `app/main.py` | FastAPI：控制台 API、演练控制 API、内部同步接口（断链时返回 503，故障注入时 500） |
| `scripts/dhcp_client.py` | 纯标准库 UDP 客户端，可手工实跑四类消息（`--timeout` 可调） |
| `scripts/udp_probe.py` | UDP 单步/握手小工具，供场景脚本与测试复用 |
| `scripts/slow_borrow_demo.py` | **本地 UDP 慢借址演示**：续租先回包、借址晚到沿用租约、借址失败回退、并发不重址 |
| `scripts/run_scenario.py` | 端到端场景脚本（HTTP 控制 + 真实 UDP 握手） |
| `tests/` | 36 项测试：报文编解码 5 + 引擎双机一致性/慢借址 21 + 真实双进程 UDP 端到端 10 |

### 地址池与一致性规则

- 共享池 10 个地址 `10.0.0.11–10.0.0.20`，初始 A/B 各持 5 个（`OWNED` 环境变量可改）。
- **联通借址（慢操作不阻塞续租）**：本端持有地址全部占用、且新终端无有效租约时，向对端
  `POST /internal/borrow` 借一个空闲地址，地址 holder 改为本端；被借地址在对端立即从可发集合消失。
  借址是网络慢操作，**期间不持引擎锁**，因此其它终端的续租 ACK 会先于借址应答返回。
- **借址应答到达后的二次核对（均在引擎锁内完成）**：
  - 发起 DISCOVER 的终端若在等待期间已取得有效租约（如经 REQUEST 确认了刚空出的本端地址），
    OFFER **沿用该租约地址**；借来但没用上的空闲地址**留在本端可发池**，不退回、不浪费。
  - 借址等待期间被释放/过期而空出的本端地址，可直接经 **REQUEST 确认**（不必等借址）。
  - 借址失败（链路故障或对端无空闲）时，再次检查**届时本端可发地址**：有则用本端地址发放，
    确无地址才按原规则回 NAK（`POOL_EXHAUSTED` / `PEER_EXHAUSTED`）。
- **并发借址不重址**：地址的占用决策全部在引擎锁内串行完成；多个终端同时等待借址时，
  同一地址绝不会发给两台（`tests` 中有并发专项回归）。
- **断联发放**：链路开关断开后内部接口直接 503，每侧只能发 `holder=本端` 的地址；
  两侧初始地址不重叠，因此同一地址在断联期至多一份有效租约。本端耗尽时返回 NAK，
  原因码 `POOL_EXHAUSTED`（附中文说明）。
- **重连对账**：恢复链路时（及此后每 5 秒心跳）双向全量对账——
  租约按 `version` 归并（续租单调递增），释放用 tombstone 标记同步删除；
  若检测到同一 IP 存在两份不同 MAC 的有效租约（split-brain），保留高版本并记录事件。
- **借址保护**：已借出且存在有效租约的地址，其 holder 不会被周期性对账的旧视图抢回。
- **过期重发**：模拟时钟推进超过 TTL（默认 120 模拟秒）后租约标为过期，
  地址立即回到可发集合，可重新发放给新终端；过期记录保留在库中便于审计。
- **任一侧续租**：重连对账后，断联期间在对端确认的租约在本侧同样可见、可续租。

### 主要 API（两侧各一份，见 `/docs`）

- 观测：`GET /status`（可发地址 `available`、全量地址/租约、借址在途数 `borrow_in_flight`、
  失败原因字典、事件日志）、`GET /health`
- DHCP（与 UDP 同一状态机，便于无 socket 环境演练）：`/dhcp/discover|request|renew|release`
- 控制：`POST /control/link`（断/连同步链路）、`POST /control/advance`（推进模拟时钟）、
  `POST /control/reconcile`、`GET /control/events`、
  `POST /control/borrow-delay`（注入慢借址延迟秒数）、`POST /control/borrow-fault`（注入/解除借址故障）
- 内部（不出现在 docs，断链时 503、故障注入时 500）：`/internal/borrow|return|reconcile`

## 2. 启动方式

### 方式一：Docker Compose（推荐，交付要求）

```bash
docker compose up --build
```

| 入口 | 地址 |
| --- | --- |
| 统一门户（在两台 /docs 间切换） | http://localhost:9000/a/docs 、 http://localhost:9000/b/docs |
| 服务器 A 控制台 | http://localhost:9101/docs |
| 服务器 B 控制台 | http://localhost:9102/docs |
| A 的 UDP 端口 | 宿主 `6767/udp` -> 容器 `6767` |
| B 的 UDP 端口 | 宿主 `6768/udp` -> 容器 `6767` |

两个 SQLite 库分别保存在命名卷 `data-a`、`data-b` 中，互不共享文件。

### 方式二：本机直接运行（无 Docker 时）

```bash
pip install -r requirements.txt
bash scripts/run_local.sh          # A: HTTP 9101/UDP 6767，B: HTTP 9102/UDP 6768
python scripts/run_scenario.py     # 另开终端跑端到端场景
```

### 本地 UDP 慢借址演示

双实例启动后（本机直跑或 Compose 均可），另开终端运行：

```bash
# 本机直跑（SYNC_TIMEOUT 需大于慢应答时长，run_local.sh 默认 2s，演示前可设大）
SYNC_TIMEOUT=10 bash scripts/run_local.sh           # 终端 1
SLOW_SECONDS=1.0 SYNC_TIMEOUT=10 \
  python scripts/slow_borrow_demo.py                # 终端 2
```

演示用真实 UDP 报文分三段验证借址改造（全部检查项通过时退出码 0）：

1. **续租先回包 + 借址晚到**：A 池耗尽后新终端 DISCOVER 进入对 B 的慢借址等待；
   等待期间持有效租约终端的续租 ACK 几十毫秒内先返回；新终端经 REQUEST 确认刚空出的本端地址后，
   晚到的借址 OFFER 沿用该租约，借来未用的地址（如 `10.0.0.16`）留在 A 可发池。
2. **借址失败回退**：出借方故障注入后，等待期间释放的本端地址救急（回 OFFER 而非 NAK）；
   本端仍无地址时才按原规则回 NAK。
3. **并发借址不重址**：3 台终端同时 DISCOVER，拿到的 OFFER 地址两两不同，同一 IP 至多一份有效租约。

也可不经脚本，直接用控制接口手工注入慢应答/故障后配合 `scripts/dhcp_client.py` 观察：

```bash
curl -X POST localhost:9102/control/borrow-delay -H 'Content-Type: application/json' -d '{"seconds":1.5}'
curl -X POST localhost:9102/control/borrow-fault -H 'Content-Type: application/json' -d '{"enabled":true}'
```

### 手工 UDP 实跑

```bash
python scripts/dhcp_client.py full    --server 127.0.0.1 --port 6767 --mac 02:00:00:00:00:01
python scripts/dhcp_client.py renew   --server 127.0.0.1 --port 6767 --mac 02:00:00:00:00:01
python scripts/dhcp_client.py release --server 127.0.0.1 --port 6767 --mac 02:00:00:00:00:01
# 收到 NAK 时进程退出码为 2
```

## 3. 实测记录（本机，2026-12-08）

环境无 Docker，采用方式二实测；测试共 **36 项全部通过**（连续多轮稳定）
（`pytest tests/`：编解码 5、引擎一致性/慢借址 21、真实双 uvicorn 进程 + 真实 UDP 端到端 10）。
`scripts/slow_borrow_demo.py` 实跑 **16 项检查全部通过**。

慢借址改造关键验证（真实 UDP，`SLOW_SECONDS=1.0`）：

1. **续租先回包**：A 池耗尽、新终端 DISCOVER 进入借址等待（`borrow_in_flight=1`）期间，
   持有效租约终端的续租 ACK 约 0.03s 返回，而整个借址 DISCOVER 约 1.06s 才完成——续租不被慢借址阻塞。
2. **借址晚到沿用租约 + 未用地址留池**：等待中的终端经 REQUEST 确认刚释放的本端地址 `.11` 后，
   晚到的 OFFER 沿用 `.11` 而非借来的 `.16`；`.16` 未被使用，保留在 A 的 `available` 可发池中。
3. **借址失败回退**：出借方故障注入（`/internal/borrow` 返回 500）后，等待期间释放的本端地址救急，
   终端收到 OFFER 而非 NAK；本端仍无地址时第二台终端收到二进制 NAK。
4. **并发借址不重址**：3 台终端同时 DISCOVER，OFFER 为 3 个互不相同的对端地址，全库同一 IP 仅一份有效租约。

原有场景（`scripts/run_scenario.py` 覆盖，仍全部通过）：

1. **联通借址（真实 UDP 四步握手）**：A 发完自有 5 个地址（.11–.15）后，
   第 6 台设备 DISCOVER 经 UDP 从 B 借到 `.16`，OFFER/ACK 一致；B 可发集合立即减 1。
2. **断联各自发放**：`/control/link {"online":false}` 后，A 再领址收到
   `NAK POOL_EXHAUSTED「本端持有地址已全部分配，且同步链路断开，无法向对端借址」`；
   B 继续独立发完剩余 4 个地址后同样 NAK，两侧发放 IP 集合互不相交。
3. **模拟时钟推进 200s（TTL=120）**：两侧全部租约变过期，地址回到可发集合并成功重新发放。
4. **重连对账 + 跨侧续租**：恢复链路后两侧租约均合并为 10 条；断联期间 B 侧发放的租约，
   重连后在 A 侧 HTTP 续租与 UDP REQUEST 续租均成功返回 ACK。
5. **单有效租约校验**：全量扫描有效租约 IP，无重复地址。
6. **真实 UDP NAK**：填满 B 后对其 UDP 发 DISCOVER，收到二进制 NAK 报文，客户端退出码 2。
7. **借址保护回归**：周期性全量对账不会把借出地址 holder 抢回出借方
   （回归测试 `test_borrowed_address_not_revoked_by_periodic_reconcile`）。

## 4. 待补项 / 已知简化

- **DHCP 报文是 RFC 子集**：只实现 6 类消息与 4 个选项（50/51/53/54），
  未实现广播标志、DHCPDECLINE/INFORM、option 82、FQDN 等；RELEASE 按演练需要回 ACK（RFC 规定不回应）。
- **时钟为单侧独立模拟时钟**：两侧时钟需分别 advance，未做 NTP 式时钟同步或漂移模拟。
- **split-brain 仲裁策略简单**：同 IP 冲突按 version 取高、再按 MAC 字典序兜底，
  未实现 RFC 2131 的冲突探测（免费 ARP/DECLINE 闭环）。
- **借址不自动归还**：地址随 holder 转移，释放租约后 holder 不变；借来未用的地址会留在本端可发池，
  已有 `/internal/return` 接口但未编排自动回收策略。
- **无鉴权**：控制台与内部接口默认信任网络，生产化需加认证与网络隔离。
- **持久化与并发**：SQLite 单文件 + 进程内 asyncio 锁，借址占用决策串行化保证不重址，
  但仅适用单机演练，未压测高并发；多进程/多副本部署需换用带行锁的存储。
- **慢借址/故障为演练注入**：`borrow-delay`/`borrow-fault` 是教学用故障开关，生产实现应替换为真实超时/熔断。
- Compose 文件因当前环境无 Docker 仅做了 YAML 结构与环境变量核对，未在本机实际 `docker compose up`；
  同等流程已用本机双 uvicorn 进程 + 真实 UDP 完整验证。
