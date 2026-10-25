# 51 · Gateway 无状态化架构方案（修订版：凭据租约 + 可迁移排水）

> **状态**：方案修订定稿，待分阶段实施与压测验收
> **日期**：2026-09-02
> **前置阅读**：`AGENTS.md` §1/§2/§4；`docs/refactor/44-chat-stateless-architecture-and-implementation.md`；`docs/refactor/46-chat-broadcast-batch-merge-plan.md`；`docs/refactor/49-chat-reliability-hardening-plan.md`
> **行号基准**：本文引用的行号基于 2026-09-02 工作区版本（含未提交改动），执行时以符号名为准、行号为辅。
> **修订说明**：本版废弃「跨实例恢复 AES/seq 的 Session Ticket」；改为在线凭据租约、每次连接重新协商 AES；排水改为 capability-gated 的 make-before-break，修正 token 300s、玩家误登出、group/实例代际、停机超时和旧客户端兼容问题。

---

## 0. 文档定位

回答一个问题并给出可执行的工程方案：**gateway 能否做到无状态？**

结论先行：

| 层级 | 定义 | 现状 | 本方案 |
|---|---|---|---|
| **Tier 0 业务无状态** | 网关不持有订阅、玩家数据等业务语义状态 | ✅ 已达成（doc/44、doc/46） | 维持，禁止业务状态回流 |
| **Tier 1 运维无状态**（实例 = cattle） | 任意实例可 kill / 滚动发布；客户端经健康 LB 在秒级恢复 | ⚠️ 未闭环 | **P1 + P2 + P3 必做** |
| **Tier 2 认证连续性** | 长连接存活多久都能在实例丢失后重新认证；新连接使用新 AES/seq | ❌ token 首次 CONFIRM 后仅剩 300s | **P2 在线凭据租约补齐** |
| **Tier 3 物理连接无状态** | WS/TCP 连接跨进程迁移 | ❌ 物理不可能 | 不做（Envoy/Nginx 同样不做，不属于「状态」） |

**本方案坚持零 `playmore.rpc` DSL 改动、零 EventBus 新地址、每消息热路径零新增网络 IO。**
跨进程控制继续复用现有 `RpcRequest`/etcd；客户端能力协商只增加 WS 控制帧。实例代际随现有
`ServiceInstance.metadata` 与 `RpcRequest.body` 传递，不新增 RPC 方法。

---

## 1. P0 · 部署前提与设计输入【必做】

```
                    ┌────────────────────────────────────────────┐
                    │  客户端（h5-client，仓库外）                  │
                    │  静态配置：LB 地址（或 DNS 多记录）             │
                    └──────────────┬─────────────────────────────┘
                                   │ WSS / WS（二进制帧）
                    ┌──────────────▼─────────────────────────────┐
                    │  主动健康检查的 L4/L7 LB（SLA 模式）             │
                    │  DNS 多记录仅作 best-effort，不承诺 5s SLA       │
                    └──────┬──────────────────┬──────────────────┘
                           │                  │
                 ┌─────────▼──────┐  ┌────────▼───────┐
                 │ gateway #1     │  │ gateway #N     │   ← 本方案目标：实例=cattle
                 │  WS :8081      │  │  WS :8081      │
                 │  gRPC :50060   │  │  gRPC :50060   │
                 │  metrics :9091 │  │  metrics :9091 │
                 └───┬────────▲───┘  └───┬────────▲───┘
             Cast(RpcRequest)│            │        │asyncMessage / batchAsyncMessage
                     │       └── disconnect(ACK) ──┘        │
                 ┌───▼──────────────────────────────────────▼───┐
                 │ game #m（etcd：/playmore/services/game/{group}/…）│
                 │ chat（订阅语义收敛于此，doc/44/46）              │
                 └───────────────────────┬───────────────────────┘
                                         │ token / session
                                 ┌───────▼───────┐   ┌────────┐
                                 │ Redis 公共缓存  │   │  etcd  │
                                 └───────────────┘   └────────┘
```

**生产前提（不满足则本文的 P99≤5s 目标不成立）**：
1. SLA 模式必须使用主动健康检查的 LB；DNS 多记录必须由客户端实现地址轮换、连接超时和坏地址淘汰，只按 best-effort 验收。
2. LB 主动检查 `GET /readyz`：间隔 ≤2s、连续 2 次失败摘除；WSS 场景使用 HTTPS 检查或 LB 内部明文后端。
   还必须实测后端进程退出时 LB 会关闭对应前端 WS；若只停止新调度而保留半死既有流，
   `kill -9` 之外的主机黑洞恢复上限取决于客户端心跳 watchdog，不得沿用 5s SLO。
3. 至少 2 个网关实例，且剩余 N−1 实例有承接容量。含 20% 安全余量时，正常单实例利用率须
   `≤ 0.8 × (N−1)/N`（N=2 时 ≤40%，N=3 时 ≤53%，N=4 时 ≤60%）。
4. 明确真实客户端 IP 传递方式：L4 源地址保留、受信 PROXY protocol，或受信代理注入的
   `X-Forwarded-For`。无法安全恢复真实 IP 时，网关 per-IP 配额关闭，改由 LB/WAF 执行。
5. 同一 `transport.group` 内存活 gateway 的 `serverId` 唯一；不同 group 允许复用同一 ID，监听与清理必须按 group 隔离。
6. 生产客户端链路必须 WSS；明文 WS 只允许本机/隔离测试环境。凭据租约延长活跃 token 映射窗口，
   不能接受公网明文 token 与控制帧。
7. P2 的多 key Lua 以当前 Redis standalone/Sentinel 拓扑为边界；本文 key 中 `{token}`/
   `{accountId}` 只是占位符，现有实现实际不含 Redis hash tag，`acc:token:*` 与
   `acc:cur:*` 未做同 slot 设计，Redis Cluster 会 `CROSSSLOT`。若目标环境是 Cluster，
   P2 发布门禁必须先完成认证 key 同 slot/分桶迁移方案；禁止退化为多条非原子命令。

本方案不做「账号服下发网关列表」。范围为：客户端重连契约、在线凭据租约、双向节点丢失兜底、
生命周期/readiness、兼容旧客户端的可迁移排水，以及完整演练与容量约束。

---

## 2. 现状全景（权威盘点）

### 2.1 消息路径

**上行（客户端 → game）**：
`GateNetComponent.handleBinaryMessage`（流式多帧解析，`gateway/.../component/GateNetComponent.java:85`）→ 帧边界校验 → 帧入口限流（`checkRateLimit`）→ 防重放校验（`antiReplayCheck`，GCM AAD 覆盖 seq）→ 按 flag 分发：
- `CONFIRM_CMD(1)` → `handleConfirmMessage`：EventLoop 上异步 Redis 校验 token（`getAndShrinkTtl`，TTL 2h → 收缩 300s）→ 通过后投递 `ConfirmTask`（confirm disruptor，纯 CPU）：CAS 防重复确认 → RSA 密钥协商（token 内嵌公钥加密新生成 AES-128 密钥）→ 生成 `ChannelId(UUID, gatewayId)` → 注册 `connectionMap` → 回确认包（密文 secret）。
- `FIRST_GAME_MSG(2)` / `NORMAL_MSG(0)` → `dispatchToGameServer`：AES-GCM 解密（AAD=seq）→ 构建 `RpcRequest`（roleId/accountId/fromServerId/channelId/cmdId/routeMeta=direct(GAME, gameServerId)）→ `gameService.cast`。
- `HEART_BEAT(3)` → 直接回时间戳心跳包（不过 game）。

**下行（game → 客户端）**：
`GatewayMessageSinkImpl`（gRPC Provider Sink，`gateway/.../component/GatewayMessageSinkImpl.java`）→ `asyncMessage`（单条）/ `batchAsyncMessage`（批量，chat 扇出主路径）→ `forwardMsg2Player`：`connectionMap.get(ChannelId)` 查连接 → `writeMsg`：writeQueueFull 背压保护（持续 3s 踢慢客户端）→ `TransportBody.of` 提取 body → AES 加密 → `OutboundCoalescer`（2ms 窗口合帧，beginGameRs 关键回包直写）→ WS 写出。

**控制面**：
- 断连控制：`handleGatewayDisconnect`（`GateNetComponent.java:519`）——精确 ChannelId + roleId 校验 + `removeConnection` 原子认领关闭权 + 异步 ACK（SUCCESS/STALE/NOT_FOUND/CLOSE_FAILED）。调用方：`PlayerActor.kickPreviousChannel`（顶号，`game/.../PlayerActor.java:592`）、W2 慢玩家物理断连。
- 服务下线：game 优雅停机 → `notifyServerOffline`（ALL 广播）→ gateway `disConnectServer(gameServerId)` 刷连接。
- 网关下线：gateway 优雅停机 → `GatewayShutdownNotifier.notifyGatewayOffline`（`Cast + closeStatus=GATEWAY_SERVER_CLOSING`，ALL 广播）→ game `GatewayOfflineHandler`（30s dedup）→ `ChatFanoutIndex.removeGatewayAndCollect`（清索引）→ `GatewayOfflineNotifier` 分片通知玩家下线。
- 崩溃兜底（gateway → game 方向）：已有 `GameNodeWatchComponent` 实现，但
  `gateway/src/main/resources/components.conf` 中仍被注释，**当前实际未启动**；反向
  `game watch gateway` 也不存在。这两侧都必须显式登记到 `components.conf`。

### 2.2 状态清单（每项：位置 / 性质 / 丢失影响 / 处置）

| # | 状态 | 位置 | 性质 | 实例崩溃后 | 处置 |
|---|---|---|---|---|---|
| S1 | `connectionMap: ChannelId → ConnectionContext` | `VertxWebSocketServerComponent.java:63` 进程内存 | 路由表 | 连接全断，重连即重建 | **保持本地**（下行路由查表是每消息热路径，外置=每消息 Redis IO，不可接受） |
| S2 | `aesKey`（AES-128 会话密钥） | `ConnectionContext.java:75` 仅进程内存 | 连接密码学状态 | 丢失后重新 CONFIRM | **必须保持本地；每次连接生成新 key，禁止外置/复用** |
| S3 | `lastRecvSeq`（防重放序号） | `ConnectionContext.java:132` | 连接防重放状态 | 随连接结束 | **必须保持本地；新 key 下 seq 从 1 重启，旧密文不可重放** |
| S4 | `roleId / accountId / gameServerId / channelId` | `ConnectionContext` + **Redis `SessionRegistry` 已外置**（`api/.../session/SessionRegistry.java`，TTL 24h，bind/unbind 已挂 beginGameRs/断连路径） | 会话标识 | Redis 有兜底；重连 CONFIRM→beginGame 重建 | **已外置，维持** |
| S5 | token → accountId 映射 | Redis `acc:token:{token}`；首次 CONFIRM 后 TTL 收缩至 300s | 认证凭据 | 长连接超过 300s 后无法恢复 | **P2：仅在当前 token 仍有效时滑动续租；绝不复活已吊销 token** |
| S6 | 限流状态（`SlidingWindowCounter` + `rateLimitViolationCount`） | `ConnectionContext.java:158` | 连接本地，**必须本地**（依赖同连接消息同 EventLoop 串行，无锁前提） | 随连接死 | **保持本地** |
| S7 | 背压状态（`writeQueueFullSinceMs`/`droppedMsgCount`） | `ConnectionContext.java:170` | 绑定本进程 socket 缓冲，**必须本地** | 随连接死 | **保持本地** |
| S8 | 空闲/确认定时器 ID、`OutboundCoalescer` | `ConnectionContext` + 每连接实例 | 连接本地 | 随连接死 | **保持本地** |
| S9 | `IpQuotaGuard`（每 IP 握手速率 + 存活连接数） | gateway 进程内存；当前取 `remoteAddress()` | 单实例保险丝 | L7 LB 下可能把 LB 当客户端 | **先解决可信客户端 IP；集群精确配额放 LB/WAF，网关不按 N 动态折算** |
| S10 | `GameNodeWatchComponent.missingCounts` | gateway 进程内存；当前组件未启用且监听未按 group 收口 | 可重算 | watch 重启重算 | **显式启用，并改为 group + 进程代际语义** |
| S11 | `maxConnect / maxMessage` 计数 | `VertxWebSocketServerComponent` | 观测 + 容量上限（每实例 10000） | — | 改为配置并按 N−1 规划（G10/P1.3） |
| S12 | 聊天订阅（ck → 连接） | **game 侧 `ChatFanoutIndex`**（doc/44、46 裁决收敛于 game） | 业务状态 | 不在网关 | **已收敛，维持** |

### 2.3 已具备的无状态基础（现状即「完成了大半」的证据）

1. **CONFIRM 天然无状态**：token 在 Redis 白名单，任意网关实例独立校验；RSA 公钥内嵌 token（`TokenPoolComponent` 预生成池，account 侧免现场 keygen），privateKey 只在客户端——网关实例间零共享密钥状态。
2. **下行路由天然多网关**：`ChannelId(channelId, gatewayServerId)`，game 侧 `RpcRoutes.direct(ServerType.GATEWAY, gatewayServerId)` 按实例精确路由；chat 扇出按 `gatewayServerId` 分组（`ChatFanoutIndex.fanoutToGateways`）。**多网关并存已是设计内行为，不是本方案新增能力。**
3. **会话注册表已外置**：`SessionRegistry`（Redis，roleId → 序列化 ChannelId，TTL 24h，Lua compare-and-del 防顶号竞态）。
4. **服务发现 + 健康检查已有**：etcd lease-ttl 10s + gRPC 层 health-check（failure-threshold 3 × 10s 摘除节点）。
5. **崩溃自愈代码已有模板，但未生效**：`GameNodeWatchComponent` 有实现和单测，组件清单仍注释；
   可复用算法，不可宣称已在当前部署生效。
6. **优雅停机链路已有**：`GatewayShutdownNotifier` → game `GatewayOfflineHandler`（30s dedup）→ 索引清理 + 分片下线玩家。
7. **重握手成本极低**：CONFIRM = 1 次 Redis GET（收缩 TTL 合并同一次往返）+ 1 次 RSA-OAEP 解密 + 1 次 AES keygen；3000 CCU 断线重连风暴下这是可承受的（有 per-IP 握手配额与 confirm disruptor 队列上限保护）。

### 2.4 缺口清单（本方案要解决的全部问题）

| # | 缺口 | 影响 | 阶段 |
|---|---|---|---|
| **G1** | 客户端断线重连无明确的快速失败、连接超时、jitter 和 DNS/LB 语义 | 无法证明 5s SLA，故障时易形成同步风暴 | **P1.1** |
| **G2** | `GameNodeWatchComponent` 未启用；game 侧无反向 watch | 两个方向的 kill -9 均有孤儿状态 | **P1.2** |
| **G3** | 节点监听跨 group 折叠为 serverId，且没有进程 `instanceId` | gray/default 同 ID 会漏判；快速同 ID 重启可能误清新连接 | **P1.2** |
| **G4** | token 在首次 CONFIRM 后只剩 300s，在线期间不续租；BeginGame 又二次校验同一 token | 绝大多数长会话迁移会退化为完整账号登录并形成登录风暴 | **P2** |
| **G5** | 只有 NORMAL/DRAINING 二值设想，没有 STARTING/READY；WS 组件早于 gRPC transport 启动 | LB 可能把流量打到半就绪进程 | **P3.1** |
| **G6** | 排水先让客户端关旧连接，再通知 game 整实例下线 | 新 rolelogin 前会触发 `CLIENT_CLOSING`/`dealAfterLogOut`，不是真正无感 | **P3.2** |
| **G7** | REDIRECT 未做能力协商；CONFIRM 失败 body 加原因码会被旧客户端当 RSA 密文 | 旧客户端兼容性不可证明 | **P3.3** |
| **G8** | `shutdownTimeoutSeconds` 只约束最终 `Vertx.close()`，不是全局停机 deadline | `beforeStopCallback`/组件 stop 可无限阻塞 | **P3.4** |
| **G9** | 方案曾先发 REDIRECT、最后 flush，且写 Future 未等待 | 业务帧可能越过控制帧或在 close 前未真正写出 | **P3.3** |
| **G10** | LB 后真实 IP、N−1 容量和 DNS 模式未定义 | per-IP 配额可能误杀；剩余节点无容量时迁移必失败 | **P0/P1.3** |
| **G11** | account 现状以 GET/DEL/SETEX 多命令轮换 token | 并发登录可让非当前 token 残留有效，续租方案无法单独修复代际竞态 | **P2.2** |

### 2.5 关键现状时序（改造基线）

**首次登录**：
```
client                LB            gateway#k                         account        game
  │──HTTP 登录──────────────────────────────────────▶│
  │◀───── accountId + token(内嵌RSA公钥) + privateKey ─│ (Redis: acc:token:{token}=accountId, TTL 2h)
  │
  │──WS connect──▶LB──▶gateway#k
  │──CONFIRM(1){serverId, token}──────────▶│
  │                          │──Redis GET acc:token (TTL→300s)──▶│
  │                          │──ConfirmTask: RSA(AES key)→secret, ChannelId(UUID,gwId)
  │◀──CONFIRM(1){secret(RSA加密的AES密钥)}───│
  │  (RSA私钥解出AES key，会话密钥建立)
  │──FIRST_GAME_MSG(2) begingame──────────▶│──Cast(RpcRequest)──────────────────▶│ PlayerActor 部署
  │──NORMAL(0) rolelogin──────────────────▶│───────────────────────────────────▶│ 重绑channelId+顶号踢
  │◀──beginGameRs / roleLoginRs───────────────────────│◀────asyncMessage(direct gw#k)│
```

**断线重连（token 300s 窗口内，现状已支持）**：
```
client                                 gateway#m (任意实例)
  │──WS connect──▶LB──▶│
  │──CONFIRM(1){同token}──▶│──Redis GET acc:token──▶ 仍存在(300s内) → 校验通过
  │◀──CONFIRM secret──────│  新 ChannelId(UUID2,gw#m), 新 AES key
  │──FIRST_GAME_MSG(2) begingame──────────────▶│──Cast──▶ game: 返回角色
  │──NORMAL(0) rolelogin(reconnect=true)───────▶│         重绑新 ChannelId，kickPreviousChannel(旧)
```
**关键结论**：现状只在 token 首次消费后的 300s 内支持任意实例恢复；超过 300s 会在
CONFIRM 前失败，且 `BeginGameHandler` 还会二次读取同一 token。故 P2 凭据租约是 Tier 1
达标的必做项，不是体验优化。

**网关 kill -9（现状）**：
```
gateway#k 进程死亡
  ├─ client: WS 断开 → (客户端行为未契约化, G1)
  ├─ LB: TCP/健康探测失败 → 摘除 (周期取决于 LB, G4 无主动端点)
  ├─ game: etcd lease(10s) 过期 → 节点剔除; gRPC health-check 3×10s 兜底
  │        ChatFanoutIndex 残留 roleId→ChannelId(...,gw#k) → 扇出 RPC 失败 (无清理钩子, G2)
  │        GatewayOfflineHandler 不触发 (无人广播)
  └─ Redis: SessionRegistry 残留至 TTL 24h / 玩家重连 bind 覆盖
```

**网关优雅停机（现状）**：
```
SIGTERM → ServerBootstrap(beforeStopCallback=notifyGatewayOffline, shutdownTimeout=15s)
  ├─ GATEWAY_SERVER_CLOSING 广播 → game GatewayOfflineHandler(30s dedup) → 索引清理+分片下线
  ├─ client: 无感 (G3) —— 等 httpServer.close() 被动断开
  └─ GateNetComponent.stop(): ipQuotaGuard.stop → pingSweeper cancel → httpServer.close().join()
```

---

## 3. 目标与硬约束

### 3.1 北极星目标

> 在满足 §1 LB 与容量前提时，任一网关 `kill -9` 后，客户端应用会话恢复 P99 ≤5s；
> 优雅排水采用 make-before-break，已升级客户端迁移期间不触发 PlayerActor 登出；
> 全程零跨会话错投、零旧密文重放接受。断线瞬间在途消息采用「允许丢失 + 重连全量重同步/
> Chat Hint 补偿」语义，不宣称物理链路 exactly-once。

SLO 合格样本定义：故障前已完成 RoleLogin、客户端进程与网络持续存活、账号未被吊销、LB 与
剩余容量满足 §1。客户端进程退出、用户主动切网/离线、账号策略拒绝不计入基础设施恢复分母，
但必须单独按原因计数，禁止直接丢样本。

### 3.2 硬约束（设计红线，实施与评审逐条对照）

| # | 约束 | 理由 |
|---|---|---|
| **C1** | 每消息热路径零新增网络 IO；凭据续租是每连接每 60s 左右一次的控制面 IO，并必须均匀摊平 | 保住网关吞吐与尾延迟 |
| **C2** | `aesKey`、随机 GCM nonce、`lastRecvSeq` 永远只属于单连接；重连必须新 key，禁止 Redis 保存 AES/seq | 消灭旧密文重放窗口与共享 KEK 攻击面 |
| **C3** | 新控制帧必须 capability-gated；无能力声明的旧客户端绝不收到 REDIRECT；CONFIRM 失败仍保持空 body | 旧客户端行为不可被文档“追认” |
| **C4** | token 续租只允许对「tokenKey 存在且 accountId 匹配、acc:cur 仍等于该 token」执行 `EXPIRE`；禁止 `SET`、禁止复活缺失/吊销 key | 保持单设备吊销边界 |
| **C5** | game 侧离线清理使用完整 ChannelId；节点探测按 namespace + group + serverId + instanceId 判定 | 防跨组与快速重启误清 |
| **C6** | 排水必须 readiness 先翻红并等待 LB 传播；支持客户端必须 make-before-break；迁移连接的旧断开通知被抑制到最终兜底 | 避免迁移变成登出/登录 |
| **C7** | 所有等待使用同一绝对 deadline；不得把 `ServerBootstrap.shutdownTimeoutSeconds` 当全局强停器；外部 supervisor 是最终 SIGKILL 边界 | 停机时间可证明 |
| **C8** | 遵守 `AGENTS.md`：新指标全部使用 `GatewayMetric`/`ChatMetric` 枚举；零 EventBus 新地址、零 `playmore.rpc` DSL 改动 | 保持项目约束 |
| **C9** | 功能开关支持灰度；服务端先发布、客户端后发布、最后开启迁移；任何阶段均可回退到“健康摘除 + 标准 WS close” | 发布安全 |
| **C10** | 不新增第三方依赖：UUID/CIDR/时间轮均使用 JDK + 现有 Vert.x/Redis 能力，并配边界测试 | 避免为低频控制面扩大依赖面 |
| **C11** | 单设备模式下 token 签发轮换与在线续租都必须是 Redis 原子操作；不支持原子多 key 的拓扑直接阻止 P2 启动/发布 | 并发登录后只能有一个当前凭据代际，不能用最终一致性承担认证正确性 |

实施依赖顺序是 **P0 → P1 → P2（§6）→ P3（§5）→ P4**。§5 先描述用户可见的排水目标，
§6 再展开其认证连续性前提；实际开发与发布必须按 §9，而不是按章节出现顺序。

---

## 4. P1 · 故障重连、实例代际与双向崩溃自愈【必做】

> 本阶段不下发网关列表。客户端只连接配置的 LB；DNS 模式按 §1 降级为 best-effort。
> P1 负责故障重连状态机、节点实例代际、双向 watch 和真实客户端 IP/容量语义。

### 4.1 P1.1 客户端重连契约（接口契约文档 + 联调；客户端实现在 h5-client 仓库）

#### 4.1.1 契约正文（发布给客户端仓库的规范）

**触发条件**：WS 连接断开（close 帧、异常、底层 TCP 断）且客户端处于「已登录会话」（至少完成过一次 beginGame）。

**故障重连状态机**：

```
WS 断开
  │
  ▼
┌─ 快速恢复窗（从断开起绝对 deadline=5s）────────────────────────┐
│ attempt 0 立即开始；后续 delay 使用 full-jitter，且不超过剩余时间 │
│ 单次 WebSocket connect timeout ≤1000ms；每次都连接 LB 地址         │
│ 禁止缓存/直连上次 gateway 后端地址                                 │
└──────────────────────────────┬────────────────────────────────┘
                               ▼
                 WS 连接成功？
        否 ──在 5s 窗内继续──┘  └── 是
                                      ▼
                     内存中 token + privateKey 存活？
                         │是                    │否
                         ▼                      ▼
              CONFIRM(1){serverId, token}   完整账号登录一次
                         │                      │
              secret 非空且 RSA 解密成功？       │
                   │是          │否              │
                   ▼            └───────完整账号登录一次
       新 AES key；发送 beginGame，再发送 rolelogin(reconnect=true)
                   ▼
       beginGameRs → rolelogin → 收到 RoleLoginRs 才算恢复成功
                   ▼
                attempt 清零

快速恢复窗耗尽 → 慢速退避：
delay = min(1s × 2^attempt, 10s) × full-jitter(0~1)，持续连接 LB；
网络恢复后重新进入正常 CONFIRM/完整登录判定。
```

**要点**：
1. **永远连 LB，不缓存网关实例地址**——LB 存在的意义；直连网关地址会绕过健康摘除，把实例故障变成客户端故障。
2. **connect timeout 与 jitter 都是契约**：只写指数退避但不限制浏览器/SDK 建连超时，无法证明 5s SLA。
3. **完整账号登录每轮最多触发一次**：CONFIRM 空 secret 表示 token 无效/过期，立即切完整登录；
   同一旧 token 不得无限重试，避免账号服与 Redis 双重风暴。
4. **恢复完成点是 `RoleLoginRs`**，不是 TCP connect、CONFIRM 或 BeginGameRs；指标和测试统一采用这一边界。
5. **token 获取时间不再用于 280s 客户端硬判断**：P2 在线凭据租约会让 token 生命周期与活跃会话绑定，
   客户端只按服务端 CONFIRM 结果降级。
6. **心跳维持现状**：应用层心跳（flag=3）+ 自动应答 WS PING。
7. 客户端记录但不上报 token/privateKey：`disconnectAt`、`roleLoginReadyAt`、attempts、恢复路径
   （confirm/full-login）、断开原因和客户端版本；服务端无法在跨实例场景自行配对这两个时间点。

#### 4.1.2 服务端侧改动

服务端必须保持现有 CONFIRM 失败线格式：**body 为空**，随后以 WS close code 区分大类：
- `1008`：token/认证策略拒绝；
- `1012`：服务重启/排水；
- `1013`：过载，请稍后重试。

禁止向空 CONFIRM body 填 1 字节原因码：旧客户端会把任意非空 body 当作 RSA 密文。
跨实例恢复耗时由客户端低基数指标上报；token、token hash 前缀、channel UUID 均不得作为指标 tag。

### 4.2 P1.2 game 侧 GatewayNodeWatch（反向 watch，崩溃自愈补齐）

#### 4.2.1 问题精确化

gateway 优雅停机有广播（`GatewayShutdownNotifier`），**kill -9 / OOM / 断电没有**。game 侧后果：
- `ChatFanoutIndex.roleId → ChannelId(...,gw#k)` 残留：`fanoutToGateways` 对该分组发的 `batchAsyncMessage` 因 etcd 节点剔除而失败——不丢消息（玩家本来就不在线），但**广播对死节点持续空转、指标噪音、日志噪音**；未重连玩家的索引条目**永久悬挂**（索引无 TTL，直到进程重启）。
- game 侧其他 `ChannelId` 持有方（`Account.channelId`）同样残留——但它们在玩家下次重连时被 `RoleLoginHandler` 重绑覆盖，语义安全；真正的「孤儿清理」需求只在**进程级索引**（ChatFanoutIndex）。

#### 4.2.2 实例代际（incarnation）先行

只用 `gatewayServerId` 无法区分「旧进程已死」与「同 ID 新进程已上线」。本阶段引入进程代际：

1. 在 transport 新增进程级 `ProcessInstanceIdentity`：JVM 启动生成 UUID，仅活到本进程结束；
   `GrpcTransportLauncher` 对所有 `ServiceInstance.metadata` 自动写 `INSTANCE_ID=id`，
   key 由 `ServiceMetadataKeys.INSTANCE_ID` 统一定义且标记为保留键，配置预填该键直接 fail-fast。
   该 UUID 在 etcd watch 重连/lease 重注册时
   必须保持不变，只有 JVM 重启才变化；写 metadata 前先复制为可变 Map。gateway/game 因而使用同一套代际语义。
2. transport 新增值对象 `NodeIncarnation(NodeKey nodeKey, String instanceId)` 及严格
   `from(ServiceInstance)`；watcher 不自行拼 key。
3. 新增 core 工具 `GatewayChannelIdCodec`，集中编码/解析
   `v2:<instanceId>:<connectionUuid>`，限制总长≤80字节并对两个 UUID 做严格校验；legacy UUID 返回
   `Optional.empty()`，禁止 gateway/game 各写一套 split 逻辑。
4. gateway 新 channelId 字符串使用上述 v2 格式；`ChannelId` record 和 protobuf 不变，
   客户端不解析该值，现有精确路由/比较语义不变。
5. `GatewayShutdownNotifier` 在现有 `RpcRequest.body` 写入 instanceId；无 body 视为 legacy。
6. `ChatFanoutIndex` 新增
   `removeGatewayInstanceAndCollect(int gatewayId, String instanceId)`：只匹配该代际；对
   `channelByRole` 必须用 `remove(roleId, capturedChannelId)` 条件删除，成功后才加入 victims，
   禁止 iterator.remove 在并发 rolelogin 时删掉刚覆盖的 B。`byRoom/byConn` 同样只删完整旧 ChannelId。
7. gateway 在 CONFIRM 选定 game 节点时，把本地 registry 快照中的 `gameInstanceId` 写入
   `ConnectionContext`；game 节点代际丢失时只关闭仍绑定该代际的连接。
8. 指标禁止把 UUID instanceId 作为 tag；日志只记前 8 位，指标仍用低基数
   `gateway_id/source/result`。

**兼容迁移**：
- 新代码必须同时识别 legacy UUID 与 `v2:` 格式。
- legacy 离线事件仅在注册表确认该 group 下对应 gatewayId 当前完全不存在时，才允许按 gatewayId 全清。
- legacy 全清也必须改用 captured ChannelId 的 compare-remove，不能保留现有 iterator.remove 竞态。
- 先部署识别端（game），再部署生成端（gateway）；完成一轮全量滚动后才能启用「按 instanceId 精确清理」强校验。

#### 4.2.3 `GatewayNodeWatchComponent` 设计

**新文件**：`game/src/main/java/org/playmore/game/component/GatewayNodeWatchComponent.java`

- 实现 `ComponentLifecycle`；`@AutoBind` 只负责 Guice 绑定，**必须**在
  `game/src/main/resources/components.conf` 显式登记，并放在 `GrpcTransportComponent` 之后，
  保证启动时 registry 已就绪、停机时 watcher 先停。
- 读取当前 `transport.group`，调用
  `registry.watch("gateway", configuredGroup, listener)`；禁止监听全部 group 后按 serverId 折叠。
- `knownInstanceIds` 以 `NodeKey(group,serverId)` 保存当前代际；missing key 使用
  `NodeIncarnation(group,serverId,instanceId)`，不能只用 NodeKey。
- `onNodeAdded(B)` 若同一 NodeKey 已记录 A 且 `A != B`，按原子
  `removed(A) + added(B)` 处理并立即提交 A 的精确清理（仍走 ops domain 与执行前复查）；
  etcd 同 key 覆盖可能没有独立 DELETE 事件，不能漏掉 A，也无需再等 3 轮确认。
- `onNodeRemoved` 保存被移除代际、首次缺失时间与 generation token；**同一 instanceId 恢复**
  才取消。不同的新代际上线不取消旧代际清理，因为 v2 ChannelId 可以精确区分两者。
- `onReconcileCompleted` 连续缺失达到阈值后，只提交轻量任务；真正 O(N) 索引扫描不得运行在
  etcd event-loop/对账回调线程。
- watcher 首次启动/重连时可能没有见过旧 A 的 add/remove 事件；因此在 ops domain 做一次
  派生状态审计：从 `ChatFanoutIndex` 快照已有 v2 gateway incarnations，与当前 group 的 etcd
  alive incarnations 做差并播种 pending。后续正常增量不每轮 O(N) 扫描。
- 提交到现有 `GameRpcVirtualExecutionComponent.opsDomain().submit(...)`；执行前再次检查：
  generation token 仍匹配、同 group 下旧 instanceId 未恢复；即使新 instanceId 已上线也只清旧代际。
- ops domain 拒绝或 Processor 抛错时保留 pending，并在下一轮对账指数退避重试；只有处理成功
  或确认同一旧代际恢复后才删除状态，禁止“提交即视为完成”。
- watcher `stop()` 设置 stopped 标记并清状态；registry 尚未关闭期间晚到回调必须直接返回。

同时修正并启用 gateway 侧 `GameNodeWatchComponent`：
- 取消 `gateway/components.conf` 中的注释，位置保持在 `GrpcTransportComponent` 之后；
- 使用 `watch("game", configuredGroup, listener)`；
- CONFIRM 根据 `gameServerId + group` 从本地 registry 缓存解析当前 game instanceId；节点不存在时
  以 1013 拒绝，存在则写入 ConnectionContext（legacy metadata 暂记 null）；
- 同样按 `NodeIncarnation` 计数；动作改为
  `disConnectServer(gameServerId, removedGameInstanceId)`，只关闭 `ConnectionContext.gameInstanceId`
  匹配旧代际的连接；
- watcher 首次启动/重连时在非 EventLoop 上扫描一次 `connectionMap` 的 game incarnations，
  补出停机期间漏掉的旧代际；
- 执行动作前复查当前 group 的旧代际是否恢复；
- 不复制「任一 group 同 serverId 恢复即清零」的旧语义。

#### 4.2.4 离线清理执行器

新增 `GatewayOfflineProcessor.apply(gatewayId, instanceId, source)`，由主动广播与 watch 共用：
1. body 最大 36 字节并按 UUID 严格解析；非法 instanceId 记录安全告警并拒绝代际清理，
   不得因解析失败降级为危险的 gatewayId 全清；
2. 以 `group + gatewayId + instanceId` 做 `inFlight` CAS，只合并**同一代际同时在途**的重复任务；
3. instanceId 存在时精确清理该代际；legacy 仅在节点完全不存在时按 gatewayId 清理；
4. `GatewayOfflineNotifier` 继续发送带完整 ChannelId 的 `CLIENT_DISCONNECT`；
5. finally 清 `inFlight`。

现有 `GatewayOfflineDedup` 的「gatewayId + 30s 时间窗」不得继续作为正确性闸门：
同 ID 新实例在 30s 内再次失败是合法第二次故障，时间窗会错误吞掉。索引条件删除、完整
ChannelId 比对和仅合并 in-flight 已足够保证幂等。

**时序（kill -9 场景改造后）**：
```
gateway#k(instance=A) 死亡
  ├─ t+0s       客户端：快速恢复窗 → gw#m → fresh CONFIRM/AES → RoleLoginRs
  ├─ t+~10s     etcd lease 过期，NodeIncarnation(NodeKey(group,k),A) 被判定缺失
  ├─ 后续 3 轮   GatewayNodeWatch 确认持续缺失
  ├─ ops domain GatewayOfflineProcessor.apply(k,A,"watch")
  │             → 仅清 v2:A:* 连接 → 完整 ChannelId 通知未重连玩家
  └─ ≤40s       game 索引无 instance=A 孤儿；instance=B 的新连接不受影响
```

#### 4.2.5 配置与指标

```hocon
transport {
  etcd {
    gateway-offline-kick {
      enabled = true
      miss-threshold = 3
      # group 固定读取 transport.group，不允许另配造成漂移
    }
    game-offline-kick {
      enabled = true
      miss-threshold = 3
      # gateway 侧既有配置；本方案让组件清单真正启用并按代际处理
    }
  }
}
```

默认故障清理预算约为 `leaseTtl(10s) + 3 × reconcile(约5s) + ops排队/通知余量`，
验收上限取 40s；它是 game 索引清理 SLO，不是客户端 5s 恢复 SLO。

`GatewayMetric`：
- 复用 `ETCD_GAME_NODE_MISSING`（gateway→game）；新增
  `ETCD_GATEWAY_NODE_MISSING`（game→gateway），二者均只有 `server_id` tag；
- `OFFLINE_EVENT`：counter，所有调用统一 tags=`source,result`，
  source=`watch/broadcast`、result=`applied/coalesced/stale/invalid/error`，
  避免同名 meter tag key 不一致；
- `OFFLINE_CLEANED`：counter，tags=`source`，amount=清理条目数；
- `OFFLINE_STALE_ABORTED`：counter，tags=`reason`（recovered/new_incarnation/stopped）。

#### 4.2.6 测试

- 同 group 节点恢复清零；不同 group 同 serverId 不得互相清零。
- instance=A 删除、instance=B 快速上线时，A 的排队任务不得删除 B 的连接。
- game instance=A 重启为 B 时，只断开仍绑定 A 的 ConnectionContext，新 CONFIRM 绑定 B 不受影响。
- 阈值前不执行、阈值后只提交一次；停止后晚到回调无动作。
- 广播/watch 并发只产生一次有效清理；第二次真实故障不受旧 30s 窗口抑制。
- legacy channel/event 在无新节点时可清理；有同 ID 新节点时 fail-safe 不全清。
- `PlayerActor.handleClientDisconnect` 继续用完整 ChannelId 拦截晚到通知。

### 4.3 P1.3 真实客户端 IP、配额与容量

**结论**：不做 Redis 全局配额，也不把本地阈值除以 gateway 数量。精确集群配额属于
LB/WAF；网关配额是单实例最后一道保险丝。

**改动**：
1. 新增 `ClientIpResolver`：默认只信任 `remoteAddress()`；只有远端地址命中
   `gateway.client-ip.trusted-proxies` CIDR 时才解析 PROXY/XFF，取最右侧第一个非受信代理地址。
   禁止无条件信任客户端自带 `X-Forwarded-For`。
2. 三种 mode 互斥：`remote`（L4 源地址保留）、`proxy-protocol`（Vert.x listener 显式开启，
   且网络 ACL 只允许 LB）、`xff`（TLS 在受信 L7 LB 终止）。解析只在 WS 建连时做一次，
   规范化 IPv4/IPv6 后存入 `ConnectionContext`，连接释放时复用同一值，不进入消息热路径。
3. 启动时若配置为 L7 模式但 trusted proxies 为空，fail-fast 或显式
   `gateway.ip-quota.enabled=false`，禁止把所有玩家当成 LB IP 后上线。
4. `IpQuotaGuard` 文档明确单实例语义；删除/不实现
   `gateway.ip-quota.cluster-normalize` 动态折算。扩缩容不应让合法 NAT 用户的限额突然跳变。
5. 把硬编码 `MAX_CONNECT=10000` 改为启动期不可变配置 `gateway.max-connections`；
   达上限拒绝新 WS，但不通过 readiness 自动摘除所有高负载实例，避免集群同时翻红。
6. 部署前按 §1 的 N−1 公式验算容量，并在 LB/WAF 配置集群级 IP 连接/握手速率限制。

---

## 5. P3 · 优雅排水【必做】

> P3 依赖 P1 的实例代际和 P2 的在线凭据租约。核心不是“尽快断开”，而是先让 LB 停止选中
> 本实例，再让支持能力协商的客户端 make-before-break；未升级客户端走标准 close 降级路径。

### 5.1 目标停机时序（目标态全图）

```
SIGTERM（未来管理命令必须复用同一入口）
  │
  ▼
┌──────────────────────────────────────────────────────────────────┐
│ 1. READY → DRAINING（CAS，只允许一次）                            │
│    /readyz 立即 503；/livez 仍 200；拒绝新 WS/CONFIRM              │
├──────────────────────────────────────────────────────────────────┤
│ 2. 等待 LB 摘除传播（默认 5s，可配，受全局绝对 deadline 约束）       │
│    现有连接继续收发；防止 REDIRECT 后又被 LB 分回本实例              │
├──────────────────────────────────────────────────────────────────┤
│ 3. 对声明 REDIRECT_V1 能力的连接分波迁移                           │
│    pending 业务帧 + REDIRECT 以同一次有序写发出                     │
│    客户端保持旧连接，随机抖动后建立新连接并完成 RoleLoginRs          │
│    新 rolelogin 精确顶掉旧 ChannelId；旧 close 通知因 stale 被忽略   │
├──────────────────────────────────────────────────────────────────┤
│ 4. 等待 migration-grace 或旧 instance 连接清零                     │
│    不支持能力的旧客户端留在原连接，直到最终标准 close               │
├──────────────────────────────────────────────────────────────────┤
│ 5. 携带 instanceId 通知 game，只清仍绑定旧代际的残留玩家            │
│    对残留连接 flushAsync → await → close(1012)；全部等待有上限       │
├──────────────────────────────────────────────────────────────────┤
│ 6. 组件逆序 stop；HTTP close 使用独立有界超时                       │
│    外部 supervisor 在 total-timeout + safety-margin 后 SIGKILL      │
└──────────────────────────────────────────────────────────────────┘
```

### 5.2 组件与文件设计

#### 5.2.1 `GatewayLifecycleState`

`gateway/src/main/java/org/playmore/gateway/component/GatewayLifecycleState.java`：
```java
@Singleton
public final class GatewayLifecycleState {
    public enum Phase { STARTING, READY, DRAINING, STOPPED }
    private final AtomicReference<Phase> phase =
            new AtomicReference<>(Phase.STARTING);
    private final AtomicLong drainStartedNanos = new AtomicLong();

    public Phase phase() { return phase.get(); }
    public boolean accepting() { return phase.get() == Phase.READY; }
    public void markReady() {
        if (!phase.compareAndSet(Phase.STARTING, Phase.READY)) {
            throw new IllegalStateException("illegal gateway phase: " + phase.get());
        }
    }
    public boolean beginDrain() {
        long now = System.nanoTime();
        boolean changed = phase.compareAndSet(Phase.READY, Phase.DRAINING);
        if (changed) drainStartedNanos.compareAndSet(0, now);
        return changed;
    }
    public long drainStartedNanos() { return drainStartedNanos.get(); }
    public void markStopped() { phase.set(STOPPED); }
}
```

装配规则：
- 初始 `STARTING`；
- `GatewayBootstrap.postStartHook` 在所有组件 `start/afterStart` 完成后调用 `markReady()`；
- `preShutdownHook` 先记录 monotonic 起点并翻转 DRAINING，`beforeStopCallback` 复用该起点计算总 deadline；
- WebSocket 组件 stop 的 finally 调用 `markStopped()`；
- drain CAS 成功后不可回 READY，进程重启才复位；
- 单测使用实例对象，不使用无法复位的 static boolean。

当前 `GateServerComponent.startNetServer()` 直接 `new GateNetComponent(port)`，因此新增依赖不会自动
注入。实施时给 `GateServerComponent` 增加 `@Inject` 构造参数
`GatewayLifecycleState/CredentialLeaseComponent/ClientIpResolver`，并显式传给
`GateNetComponent` 构造器；禁止在网络热路径反复 `AppContext.getBean`。既有
`gameService/executor` 延迟初始化可暂保留，后续再单独收口，不扩大本方案范围。

#### 5.2.2 `/livez` 与 `/readyz`

`VertxWebSocketServerComponent.start()`（`gateway/.../VertxWebSocketServerComponent.java:106-156`）改造——Vert.x `HttpServer` 支持同端口同时挂 `requestHandler` 与 `webSocketHandler`（HTTP/1.1 升级请求走 WS handler，普通请求走 request handler）：

```java
httpServer = vertx.createHttpServer(options);
httpServer.requestHandler(req -> {
    if ("/livez".equals(req.path())) {
        req.response().setStatusCode(200).end("ok");
    } else if ("/readyz".equals(req.path())) {
        boolean ready = lifecycle.phase() == GatewayLifecycleState.Phase.READY;
        req.response().setStatusCode(ready ? 200 : 503)
                .end(ready ? "ready" : lifecycle.phase().name().toLowerCase());
    } else {
        req.response().setStatusCode(404).end();
    }
});
httpServer.webSocketHandler(this::handleWebSocket);
```

约束：
- LB 只使用 `/readyz`；进程管理器可使用 `/livez`。
- release/SLA profile 下 `endpoints-enabled=false` 必须 fail-fast；该开关只供本地单机测试。
- 响应不暴露 gatewayId、连接数等信息；详细数据走 metrics。
- 健康路径所在端口若公网可达，仍需 LB ACL/安全组限制；SSL 开启时检查协议必须匹配。
- WebSocket upgrade 在非 READY 状态优先通过握手 handler 返回 HTTP 503；若当前 Vert.x API
  只能在升级后拿到 `ServerWebSocket`，立即 `close(1013, "not ready")` 作为兼容实现。

`docs/MIDDLEWARE_SETUP.md` 必须写明 `/readyz` 间隔≤2s、失败阈值2、恢复阈值2，以及
`gateway.drain.lb-propagation-ms` 至少覆盖 `interval × failureThreshold + 1s`。

#### 5.2.3 能力协商与 REDIRECT（旧客户端安全）

`CmdFlag` 追加：
```java
byte CLIENT_CAPS_CMD = 4; // C→S，一次性能力声明
byte REDIRECT_CMD    = 5; // S→C，仅发给明确声明 REDIRECT_V1 的连接
```

发布顺序固定为：服务端识别能力帧 → 客户端开始发送能力帧 → 观察覆盖率 → 开启 REDIRECT。
新客户端不得先于支持 `CLIENT_CAPS_CMD` 的服务端发布。

`CLIENT_CAPS_CMD`：
- 仅允许 CONFIRM 成功后、FIRST_GAME_MSG 前发送一次；
- 使用既有帧头且 `cmdId=0`；
- 使用与 FIRST/NORMAL 相同的 `seq + AES-GCM` 外形并纳入 `antiReplayCheck`；新帧 AAD 加强为
  `flag(1B) + cmdId(4B) + seq(8B)`，防跨协议改头；
- 明文为 `version:uint16 + featureBits:uint32`，所有整数使用网络字节序（big-endian）；
  h5-client 不使用超出 JavaScript 安全整数范围的 uint64 bitmask；
- version=1 时 bit0=`REDIRECT_V1`，未知 bit 忽略；未知 version 按 capabilities=0 保持旧行为并计数，
  不关闭连接；重复/解密失败才按协议错误关闭；
- 能力帧会消费一个上行 seq：典型顺序为 CAPS seq=1、FIRST_GAME seq=2；服务端不得在
  FIRST_GAME 前重置 `lastRecvSeq`；
- 未发送能力帧的连接 `featureBits=0`，绝不接收新控制帧。

`REDIRECT_CMD` 使用既有帧头、`cmdId=0`，body 以当前连接 AES-GCM 加密（随机 nonce），
AAD 固定绑定 `flag(1B) + cmdId(4B)`；version 已在密文内受 GCM tag 保护，不放 AAD，
避免接收方尚未解密就需要猜版本：
```
version             uint8   = 1
reason              uint8   = 0(DRAIN)
drain_id            16B     = 当前 ProcessInstanceIdentity 的 UUID 原始字节
retry_min_ms        uint32  = 0
retry_max_ms        uint32  = 1000
grace_remaining_ms  uint32  = 从客户端收到本帧起可保留旧连接的剩余时间
```

UUID 按 `mostSignificantBits`、`leastSignificantBits` 各 8 字节 big-endian 编码。
使用相对剩余时间而非 epoch timestamp，避免客户端/服务器时钟漂移；客户端用 monotonic clock 计时。
同一 `drain_id` 必须幂等：客户端已有迁移任务时只更新更小的剩余时间，不再创建第二条新连接。

本阶段只定义 `DRAIN`，不把顶号踢复用为 REDIRECT；顶号是认证/产品语义，应继续走精确
disconnect + token 吊销，避免把“迁移”和“禁止重连”混入一个控制协议。

REDIRECT 明文固定 30B，GCM body 58B，连同 9B 应用帧头约 67B；10000 连接总控制流量约
0.67MB。发送按 `broadcast-batch` 分波；帧内 retry 区间再做客户端 full-jitter，双层削峰。

#### 5.2.4 停机编排（改造 `GatewayBootstrap`）

现状（`gateway/.../GatewayBootstrap.java:31-36`）：
```java
new ServerBootstrap("GatewayServer", new GatewayModule())
        .beforeStopCallback(GatewayShutdownNotifier::notifyGatewayOffline)
        .shutdownTimeoutSeconds(15)
        .start();
```

改造为 Guice 单例 `GatewayDrainOrchestrator`，启动/停机钩子从 Injector 取同一生命周期对象：
```java
new ServerBootstrap("GatewayServer", new GatewayModule())
        .postStartHook(injector ->
                injector.getInstance(GatewayLifecycleState.class).markReady())
        .preShutdownHook(() ->
                AppContext.getInjector().getInstance(GatewayLifecycleState.class).beginDrain())
        .beforeStopCallback(() ->
                AppContext.getInjector().getInstance(GatewayDrainOrchestrator.class).drain())
        .shutdownTimeoutSeconds(5) // 仅 Vertx.close 阶段；给总停机留出组件 stop 预算
        .start();

@Singleton
public final class GatewayDrainOrchestrator {
    public void drain() {
        // absoluteDeadline = lifecycle.drainStartedNanos + total-timeout
        // preShutdownHook 已尽早 READY -> DRAINING；这里幂等确认后继续
        // bounded wait LB propagation
        // wave-send ordered REDIRECT to capability connections
        // bounded wait migration grace / old instance connections empty
        // notify game with gatewayId + instanceId
        // flush and close remaining sockets within remaining deadline
    }
}
```

事实约束：
- callback 运行在 JVM shutdown-hook 线程，不是 main 线程；阻塞等待可以做，但每次必须传剩余时间。
- 波次与等待用 Vert.x timer + Future 组合，shutdown-hook 只对组合 Future 做一次有界等待；
  不在 EventLoop `Thread.sleep`，也不为每连接创建 timer。
- `GracefulShutdown.shutdownTimeoutSeconds` 当前只用于 Phase 4 `Vertx.close()`，**不是全局预算**。
- 默认总预算 20s：LB 传播 5s、波次发送≤5s（包含在迁移窗内）、迁移宽限 10s、
  notifier 提交≤1s、残留 flush/close≤3s，保留约1s 调度余量；所有阶段共享一个绝对
  deadline，前段超时不得把后段继续顺延。
- `VertxWebSocketServerComponent.stop()` 的 `httpServer.close().join()` 改为有界等待。
- `shutdownTimeoutSeconds` 从 15s 调整为 5s，只约束最后 Vert.x close；外部 35s 预算按
  drain 20s + 组件逆序 stop/Vert.x 10s + 5s safety margin 规划。
- Kubernetes/systemd 等外部 supervisor 配置硬终止时间 ≥35s；它才是卡死时最终强停边界。
- 编排每阶段单独捕获并记录失败，但 final close 放在 finally；前一阶段异常不得跳过 notifier、
  socket close 和 lifecycle STOPPED。最终 `DRAIN_DURATION(result=error)` 保留首个异常摘要。

#### 5.2.5 出站顺序与断连通知抑制

`OutboundCoalescer` 增加两个 API：
- `Future<Void> writeCriticalOrdered(Buffer controlFrame)`：在同一 synchronized 临界区取消 timer，
  把 `pending + controlFrame` 拼成一个 WS binary message 后发出，再清 pending。协议本身支持一个
  WS message 内多应用帧，因此业务帧严格位于 REDIRECT 前。
- `Future<Void> flushAsync()`：捕获 pending、清内存并返回真实 write Future；最终 close 前按剩余
  deadline 等待。不得“调用 write 后立即认为 flush 完成”。
- 最终关闭残留连接前，先用既有 `removeConnection(channelId, ctx)` 原子认领并从
  `connectionMap` 移除，阻止新的 game 下行进入；随后 `flushAsync → await → ws.close(1012)`。
  认领后到重连完成之间的新下行按既有断线语义丢弃并记独立指标
  `DRAIN_FINAL_OUTBOUND_REJECTED`，由全量重同步/Hint 补偿，不宣称 exactly-once。

`ConnectionContext` 增加：
- `clientCapabilities`；
- `drainRedirected`；
- `drainDisconnectSuppressed`。

进入 DRAINING 时对当时所有已确认连接设置 `drainDisconnectSuppressed=true`；其中实际发出
REDIRECT 的连接再标 `drainRedirected=true`。`GateNetComponent.onDisconnect` 仍执行
`SessionRegistry.unbind`（compare-and-del 会保护新绑定），但 drain-suppressed 连接**不立即发送
`CLIENT_CLOSING` 到 game**，避免 capability/legacy 客户端在同一停机窗制造逐连接登出风暴。
迁移宽限结束后，携带 instanceId 的 `GatewayShutdownNotifier` 只通知仍绑定旧代际的残留玩家。
若进程在通知前崩溃，P1 watch 在 ≤40s 内兜底。

为封住 phase 翻转与遍历 connectionMap 的竞态，`onDisconnect` 的判定是
`ctx.drainDisconnectSuppressed || (lifecycle.phase()==DRAINING && ctx.isConfirmed())`；不能只依赖
批量遍历写入标志。

旧 gateway 以「收到 game 对旧 ChannelId 的精确 disconnect ACK 并成功关连接」推断该玩家已在
新连接完成 rolelogin，据此累计 `DRAIN_OLD_CONNECTION_LEFT(cause=precise_disconnect)`。
客户端自行关闭只能记 `cause=client_close`，不能证明已迁移；端到端迁移率以客户端指标为准。

#### 5.2.6 拒新连接

`handleWebSocket`（`VertxWebSocketServerComponent.java:161`）入口追加：
```java
if (!lifecycle.accepting()) {
    ws.close((short) 1013, "gateway not ready");
    return;
}
```
`handleConfirmMessage` 再检查一次 phase，消除「握手建立后才进入 DRAINING」竞态；保持空 CONFIRM
响应并 close 1012/1013，不增加 body 原因码。

### 5.3 P3 客户端配合项（接口契约，客户端仓库实现）

1. 服务端支持后，新客户端在 CONFIRM 成功后先发送一次 `CLIENT_CAPS(REDIRECT_V1)`。
2. 收到 REDIRECT 后**不得先关旧连接**：在 `[retryMin,retryMax]` full-jitter 后并行建立新 WS，
   使用同 token/privateKey 做 fresh CONFIRM/AES，再走 beginGame/rolelogin。
   若 CONFIRM 失败，按 §4.1 在旧连接仍保留期间执行一次完整账号登录，不得直接放弃旧连接。
3. 收到新连接 `RoleLoginRs` 后才关闭旧连接；服务端的 `kickPreviousChannel` 可能先一步关闭旧连接，
   两者均按成功处理。
4. 新连接在 deadline 前失败时，旧连接保持可用并继续重试；旧连接被服务端 1012 关闭后切到
   §4.1 的故障重连状态机。
   若新连接已在建/已发送 rolelogin，旧连接此时关闭不得再启动第二套并行重连循环。
5. 未声明能力的旧客户端不会收到 REDIRECT，只会在最终阶段收到标准 WS close，行为不劣化。
6. 客户端对未知 flag 仍应忽略，作为未来协议总纲；但服务端兼容性不能仅依赖这个约定。
7. 声明 REDIRECT_V1 却收到未知 REDIRECT version 时，保持旧连接并记录协议错误，不主动断开；
   最终由服务端 1012 close 进入故障重连。

### 5.4 P3 配置汇总

```hocon
gateway {
  lifecycle {
    endpoints-enabled = true
    live-path = "/livez"
    ready-path = "/readyz"
  }
  client-capabilities {
    enabled = true
  }
  drain {
    enabled = true
    redirect-enabled = false      # 安全默认；完成版本 F 后按门禁开启
    redirect-percent = 0          # 按 ChannelId 稳定 hash 灰度，0..100
    total-timeout-ms = 20000
    lb-propagation-ms = 5000
    migration-grace-ms = 10000
    broadcast-batch = 200
    broadcast-interval-ms = 100
    retry-min-ms = 0
    retry-max-ms = 1000
    notify-timeout-ms = 1000
    socket-close-timeout-ms = 3000
  }
}
```

启动校验：所有 duration >0；redirectPercent∈[0,100]；
`lbPropagation + migrationGrace + notifyTimeout + socketCloseTimeout ≤ totalTimeout`；
`ceil(maxConnections/batch) × broadcastInterval ≤ migrationGrace/2`；batch ∈[1,1000]；
`retryMax < migrationGrace/2`。非法配置 fail-fast，不静默回退。`migrationGrace` 从 LB 等待结束
时开始；服务端持有同一个 monotonic 绝对 deadline，每个波次按发送时刻计算
`grace_remaining_ms`。

回退语义：`redirect-enabled=false` 时仍 readiness 翻红、等待 LB 传播、通知 game 并以 1012
关闭，只跳过 capability 迁移窗；`drain.enabled=false` 仅供紧急回退，仍必须先翻红 readiness，
然后直接复用现状 notifier + 有界 close，不能绕过生命周期门控。

### 5.5 P3 指标（`GatewayMetric` 枚举新增）

| 枚举 | 类型 | tags | 语义 |
|---|---|---|---|
| `DRAIN_BEGUN` | counter | — | 排水开始 |
| `DRAIN_DURATION` | timer | result=empty/deadline/error | drainBegin → 返回 |
| `DRAIN_CONNECTIONS_REMAINING` | gauge | — | 排水中剩余连接数 |
| `DRAIN_REDIRECT_SENT` | counter | result=sent/write_failed | REDIRECT 发送数 |
| `DRAIN_OLD_CONNECTION_LEFT` | counter | cause=precise_disconnect/client_close/deadline | 旧连接离开证据，不冒充端到端成功率 |
| `DRAIN_LEGACY_CONNECTIONS` | gauge | — | 不支持能力的旧连接数 |
| `CLIENT_CAPABILITY_CONNECTIONS` | gauge | capability=redirect_v1/legacy | 当前能力覆盖 |
| `CLIENT_CAPABILITY_INVALID` | counter | reason=unknown_version/duplicate/decrypt | 能力帧异常 |
| `HEALTH_CHECK_REQUESTS` | counter | endpoint,status | 健康检查请求 |
| `CONFIRM_REJECTED_DRAINING` | counter | — | 排水期拒绝的 CONFIRM |
| `OUTBOUND_ORDERED_CONTROL_ERROR` | counter | — | pending+control 有序写失败 |
| `DRAIN_FINAL_OUTBOUND_REJECTED` | counter | — | 最终 close 已认领后拒绝的新下行 |

---

## 6. P2 · 在线凭据租约（长会话可恢复）【必做】

### 6.1 目标与选择

首次 CONFIRM 将 `acc:token:{token}` TTL 收缩到 300s，且 `BeginGameHandler` 会再次读取同一 key。
因此在线超过 5 分钟后，不论 REDIRECT 还是 kill -9，现状都无法走 CONFIRM 恢复。P2 的目标是：

1. token 只要仍属于当前账号登录代际且连接持续在线，就维持 300s 滑动租约；
2. Redis 健康且续租无积压时，网关失联后保留至少约 230s 的剩余 TTL，覆盖客户端 5s 恢复；
3. 新账号登录/管理员吊销后，旧网关绝不能把旧 token 复活；
4. 每次重连仍执行现有 RSA 握手，生成全新 AES key 与 seq 空间；
5. 不修改客户端线格式，不修改 game 的 BeginGame 二次校验。

选择「续租现有认证映射」而非「外置 AES Session Ticket」：
- 一次续租是低频 Redis 控制面操作，10000 CCU / 60s ≈167 ops/s，可均匀摊平；
- 现有 CONFIRM/BeginGame 无协议改动；
- Redis 不保存会话密钥和 seq，不产生共享 KEK 与旧密文重放窗口。

未选方案：
- 直接把 `consume-ttl` 改成 24h：离线 token 也长期有效，吊销暴露窗过大；
- 新增独立 reconnect token：可以实现，但需同时改 account、客户端协议与吊销索引，而现有 token
  已绑定 RSA 公钥并具备同等 proof-of-possession 基础，首版收益不足以抵消复杂度；
- 恢复旧 AES/seq：见 §6.8，安全边界不可接受。

### 6.2 Redis 原子凭据代际

#### 6.2.1 account 原子签发/轮换

仅把续租做成原子操作还不够。现状 `AccountService.authenticate` 的
`GET acc:cur → DEL old token → SETEX new token → SETEX acc:cur` 是四次独立命令；
两个并发登录可交错为「两个 tokenKey 都存在、只有一个 acc:cur」，使非当前 token 在最长一个
租约期内仍能 CONFIRM。P2 必须先把单设备签发改成一次 `EVAL`：

```lua
-- standalone/Sentinel only，拓扑约束见 §1
-- KEYS[1] = acc:cur:{accountId}
-- KEYS[2] = acc:token:{newToken}
-- ARGV[1] = accountId 字符串
-- ARGV[2] = 完整 newToken
-- ARGV[3] = acc:token: 前缀
-- ARGV[4] = ttl seconds
local previous = redis.call('GET', KEYS[1])
if previous and previous ~= ARGV[2] then
  redis.call('DEL', ARGV[3] .. previous)
end
redis.call('SET', KEYS[2], ARGV[1], 'EX', ARGV[4])
redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[4])
return previous and 1 or 0
```

- 新增 account 侧 `TokenCredentialStore.rotate(...)` 封装脚本；token/privateKey 仍由现有池生成。
- account/gateway 两侧都复用 `api/.../redis/RedisScriptCache`，走 SCRIPT LOAD + EVALSHA，
  NOSCRIPT 时只重载并重试一次；禁止每次续租携带完整 Lua 文本。
- EVAL 失败时本次登录 **fail-closed**，不得返回未完整登记的 token，也不得退回旧多命令路径。
- 脚本串行化同账号并发轮换：后执行者删除前一 tokenKey 并成为唯一 `acc:cur`；“最后完成认证写入者获胜”。
- 管理员吊销同样使用原子脚本删除「当前 acc:cur + 与其匹配的 tokenKey」；与续租任意交错均不能复活 key。
- 多设备模式不在 P2 范围；`single-device-login=false` 时 credential lease 必须保持关闭。

#### 6.2.2 gateway 原子续租

新增 `CredentialLeaseStore.renew(...)`，只执行匹配校验与 `EXPIRE`：

```lua
-- KEYS[1] = acc:token:{token}
-- KEYS[2] = acc:cur:{accountId}
-- ARGV[1] = accountId 字符串
-- ARGV[2] = 完整 token（只作 Redis 值比较，不入日志）
-- ARGV[3] = lease ttl seconds
local owner = redis.call('GET', KEYS[1])
if not owner then
  return 0                 -- token_missing：绝不重建
end
if owner ~= ARGV[1] then
  return -2                -- owner_mismatch：数据异常
end
local current = redis.call('GET', KEYS[2])
if not current then
  return -3                -- current_missing：绝不重建
end
if current ~= ARGV[2] then
  return -1                -- current_replaced：已被新登录替换
end
redis.call('EXPIRE', KEYS[1], ARGV[3])
redis.call('EXPIRE', KEYS[2], ARGV[3])
return 1
```

硬约束：
- 脚本禁止 `SET`/`SETEX`，只续租两个仍存在且互相匹配的 key；
- account 开启 atomic-rotation、gateway 开启 credential-lease 时，各在启动阶段执行一次无写入的双 key Lua probe；返回
  `CROSSSLOT`/脚本能力不可用时 fail-fast，禁止到首个用户请求才暴露拓扑错误；
- `account.token.single-device-login=true` 是启用 P2 的前置条件；gateway 本地配置为 false 时启动失败，
  account 侧一致性由部署配置校验与 D2 验证（进程无法凭本地配置猜测远端实际值）；
- 任一非 1 结果都不得“修复”key；只有 `current_replaced/owner_mismatch` 可按
  `close-on-revoked` 关闭旧连接，missing 只停止续租，不误伤仍存活连接；
- token 和 token 指纹均不得写入普通日志、trace attribute 或指标 tag。

### 6.3 网关连接生命周期挂点

`ConnectionContext` 新增进程内字段：
- `credentialToken`：CONFIRM 已校验的完整 token，仅用于构造 Redis key/续租比较；
- `credentialLeaseActive`；
- `credentialConfirmedAtMs`；
- `nextCredentialRenewAtMs` 与 `credentialLeaseExpiresAtMs`（由最后成功时间 + TTL 推导）。

挂点顺序：
1. `handleConfirmMessage` 校验成功后，把 token 安全写入 `ConnectionContext`；CONFIRM 失败不登记。
2. `ConfirmTask` 仍只负责 fresh AES、gameServerId、channelId，不在此续租，因为 roleId 尚未知。
3. `VertxWebSocketServerComponent.writeMsg` 收到 BeginGameRs 并设置 roleId、完成
   `SessionRegistry.bind` 后，调用 `CredentialLeaseComponent.register(connCtx)`。
4. 连接关闭只标记 closed；调度器下次命中后自然丢弃，不创建每连接 timer。
5. 重连新连接以同 token 再登记；旧连接即使短暂并存，续租同一合法 token 无副作用。
6. 新账号登录改写 `acc:cur` 并删除旧 tokenKey 后，旧连接续租返回 -1/0，永不复活旧凭据。

### 6.4 均匀调度与容量

新增 `gateway/.../component/CredentialLeaseComponent.java`：
- `@AutoBind` 只做 DI；在 gateway `components.conf` 显式放在 Redis 之后、GateServer 之前；
- 使用单个 128 槽时间轮，tick=1s；连接按 channelId hash 加随机抖动放入未来槽；
- `register` 以 `credentialLeaseActive.compareAndSet(false,true)` 防重复；轮中条目携带
  connection lease generation，close/重新绑定递增 generation，使晚到 Future 不能再次入轮；
- 首次登记在 `0..initial-renew-jitter` 内完成一次续租（并受 max-inflight 限制），不能直接等满
  60s；后续才按 60s 周期。调度还要根据 `confirmedAt + ttl` 裁剪，确保延迟 BeginGame 不越过过期点；
- 每次处理一个槽，closed/未绑定 roleId 的连接直接丢弃；
- 异步发 Redis EVAL，成功后按 `renew-interval ± jitter` 重新入轮；
- 设置 `max-inflight`；超过时延后一槽，不在 EventLoop 阻塞，不无界堆 Future；
- stop 后拒绝重新入轮，等待 in-flight 至多 `stop-timeout-ms`。

目标启动片段（其余既有组件保持原相对顺序）：
```text
RedisManagerComponent
ExternalEventComponent
GateExecutorComponent
CredentialLeaseComponent
GateServerComponent
HotfixComponent
GrpcTransportComponent
GameNodeWatchComponent
```
drain callback 运行时以上组件仍全部存活，可先用 gRPC 通知并关闭残留 socket；callback 返回后才按
逆序 stop（watcher → gRPC → … → GateServer → lease），GateServer 的重复 close 必须幂等。

默认 10000 CCU、60s 周期约 167 EVAL/s；即便 30000 CCU 也约 500 EVAL/s。
10000 连接同批首次登记在 10s jitter 下理论上限约 1000/s，再由 `max-inflight` 削峰。
压测记录 Redis P95/P99、gateway EventLoop 延迟和续租积压，禁止把 10000 个请求集中在同一秒。

### 6.5 失败与安全语义

- **Redis 短暂故障**：既有连接继续游戏；续租指数退避但不得超过当前 key 预计剩余 TTL。
- **Redis 故障超过租约**：key 自然过期；当前连接仍不断开，但下次迁移退化为完整账号登录。
- **网关 kill -9**：Redis 健康且无 backlog 时，最后一次成功续租距故障最坏约
  `interval+jitter`，默认剩余 TTL ≥230s；有积压时按实际 `leaseExpiresAtMs` 观测，不虚报保证。
- **账号新登录**：`acc:cur` 指向新 token，旧连接收到 `current_replaced` 并可 close 1008。
- **token key 被删/租约过期**：旧连接停止续租但继续当前游戏；下次迁移走完整登录。若管理员要求
  立即断开，必须同时复用现有精确 GatewayDisconnect，不能仅靠 Redis key 缺失推断。
- **客户端进程重启**：privateKey 丢失，必须完整登录；P2 不试图恢复客户端已丢失的秘密。
- **风险变化**：活跃 token 映射的可用窗口从 300s 延长到「在线期+最多300s」；但 token 不是
  独立 bearer credential，CONFIRM secret 仍只可由客户端 RSA privateKey 解开。生产必须 WSS，
  并将 token+privateKey 联合泄漏纳入安全评审；收益是避免滚动发布触发全账号登录风暴。

### 6.6 配置与指标

```hocon
gateway.credential-lease {
  enabled = false # 安全默认；account 原子 rotation 全量且 D2 通过后灰度开启
  ttl-seconds = ${account.token.consume-ttl-seconds} # 单一来源，当前 300
  initial-renew-jitter-seconds = 10
  renew-interval-seconds = 60
  renew-jitter-seconds = 10
  wheel-slots = 128
  max-inflight = 256
  close-on-revoked = true
  stop-timeout-ms = 2000
}
```

启动校验：
- `ttl >= 3 × (renewInterval + jitter)`；
- `ttl == account.token.consume-ttl-seconds`，禁止首次收缩与后续租约漂移；
- `initialRenewJitter < ttl/2`；
- `wheelSlots > renewInterval + jitter`（若实现 rounds 计数可放宽，但首版不需要）；
- `maxInflight > 0`；
- gateway 的 `account.token.single-device-login` 必须为 true；部署检查同时读取 account 目标环境配置。

`AccountMetric`（新增枚举）：
- `TOKEN_CREDENTIAL_ROTATE`：counter，固定 tags=`result=success/error,previous=present/absent/unknown`；
- `TOKEN_CREDENTIAL_ROTATE_DURATION`：timer，tag=`result`；
- `TOKEN_CREDENTIAL_REVOKE`：counter，tag=`result=success/not_found/error`。

`GatewayMetric`：
- `CREDENTIAL_LEASE_RENEW`：counter，tag=`result=success/token_missing/current_missing/replaced/owner_mismatch/error/deferred`；
- `CREDENTIAL_LEASE_DURATION`：timer，tag=`result`；
- `CREDENTIAL_LEASE_INFLIGHT`、`CREDENTIAL_LEASE_BACKLOG`：gauge；
- `CREDENTIAL_REVOKED_CONNECTION_CLOSED`：counter。

### 6.7 测试

- token 已在线 10min/3h，持续续租后 CONFIRM + BeginGame 在另一网关成功；
- 新登录替换 `acc:cur` 后，旧连接续租返回 replaced，旧 tokenKey 不被重建；
- token/current key 缺失只停止续租，不关闭已建立连接；owner mismatch 触发安全告警；
- tokenKey 已 DEL、脚本执行并发到达时仍不能复活；
- 两个同账号登录并发执行原子 rotate，最终只有 `acc:cur` 指向的 tokenKey 存在；EVAL 失败不返回凭据；
- 原子管理员吊销与 rotate/renew 全排列并发，最终状态满足最后一个已提交操作且不存在孤儿有效 token；
- 10000 模拟连接分布在时间轮，任意 1s 请求数不超过配置预算；
- Redis 断开/恢复、超租约故障、组件 stop 与 in-flight 回调竞态；
- 同 token 两个重连连接短暂并存，续租幂等，SessionRegistry compare-and-del 不误删新绑定。

### 6.8 已否决设计记录：跨实例恢复 AES/seq

> 以下内容仅保留为架构决策审计记录，**不是实施说明，任何“推荐”字样均已失效**。
> Session Ticket 方案因 roleId 签发时机错误、BeginGame 仍校验过期 token、oldChannelId 无持钥证明、
> 单设备吊销无法联动，以及持久化 seq 落后导致旧密文可重放而否决。不得创建
> `gw:ticket:*`、共享 KEK、`RESUME_CMD` 或 seq 周期回写。

---

## 7. P4 · 观测、演练与验收（横切，随各阶段交付）

### 7.1 既有可复用观测

- `gateway.connection.close`（tag initiator=server/client）、`gateway.slow_client.kicked`、`gateway.outbound.dropped`、`gateway.disconnect.request/result`（W2 断连控制四态）——验收时直接引用，不重复建设。
- 新增指标名全部先进入 `GatewayMetric`/`ChatMetric`；同一 metric 的 tag key 集必须完全一致。
- 禁止 token、channel UUID、instance UUID、roleId、accountId 进入 metric tag；这些只允许经脱敏日志按需排障。
- 跨实例恢复 P99 以客户端 `WS断开 → RoleLoginRs` 为权威区间；服务端 CONFIRM 指标只能拆阶段，
  不能伪装成端到端恢复耗时。

### 7.2 演练矩阵（每阶段验收 = 对应行全绿）

| 演练 | 步骤 | 通过标准 | 阶段 |
|---|---|---|---|
| **D0 启动门控** | 人为延迟 gRPC/Redis 组件启动 | STARTING 时 `/readyz=503` 且 WS 不接入；全部 `afterStart` 完成后才 200 | P3 |
| **D1 kill -9 长会话** | ≥1000 连接在线 3h 后 kill 一个 gateway | 合格客户端恢复成功率≥99.9%，P99≤5s；无需账号全登录；旧 instance 索引≤40s 清零 | P1+P2 |
| **D2 凭据代际竞态** | 两次账号登录、旧连接续租与管理员吊销受控交错 | 只有最终 current token 可 CONFIRM；旧脚本返回 missing/replaced；旧 token 永不被重建 | P2 |
| **D3 优雅 make-before-break** | 有流量时 SIGTERM 一个 gateway | `/readyz` 先翻红；支持客户端迁移率≥99%；迁移成功玩家不执行 `dealAfterLogOut`；总排水≤20s | P3 |
| **D4 旧客户端降级** | 不发送 CLIENT_CAPS 的客户端混跑 | 不收到 REDIRECT；最终收到标准 1012 close；线格式无回归，按原断线重连路径恢复 | P3 |
| **D5 快速同 ID 重启** | instance=A kill 后立即以同 gatewayId 启动 B | A 清理不删除 B 的 ChannelId/ChatFanoutIndex/SessionRegistry；无错踢 | P1 |
| **D6 group 隔离** | default/gray 各启动同 serverId | 任一 group 节点上下线不改变另一 group 的 missing count 或索引 | P1 |
| **D7 出站有序性** | coalescer 有 pending 时触发 REDIRECT | 抓包确认所有 pending 业务帧位于 REDIRECT 前；write Future 完成后才进入 close | P3 |
| **D8 L7 客户端 IP** | 受信代理、伪造 XFF、无 trusted proxy 三组 | 只采信受信链；伪造头无效；错误部署 fail-fast，不出现全员共享 LB IP 配额 | P1 |
| **D9 N−1 容量** | 按容量上限稳定施压后排水/kill 单实例 | 剩余节点无 MAX_CONNECT 拒绝尖峰，EventLoop/Redis/confirm 队列均在预算内 | P0/P4 |
| **D10 Redis 故障** | 断 Redis 30s、超过300s、恢复 | 短故障在线业务无影响；长故障不复活过期 key，迁移按契约降级完整登录 | P2 |
| **D11 全量滚动** | 依次排水重启全部 N 个网关 | 无同步登录风暴；端到端恢复、登出次数、错投和热路径回归全部达标 | P1~P4 |
| **D12 主机黑洞** | 丢弃 backend 双向包而非退出进程 | 记录 LB 是否主动终止前端 WS；不终止时按客户端 heartbeat watchdog 单列恢复 SLO，不混入 D1 | P0/P4 |
| **D13 顶号/重连竞态** | 双端并发登录与跨网关重连交错 | 旧连接物理关闭至多一次；旧 close/unbind/offline 通知不误伤新 ChannelId；最终只有新连接可发业务 | P1~P3 |

### 7.3 验收硬指标汇总

| 指标 | 目标 | 度量点 |
|---|---|---|
| 故障恢复 | WS断开 → RoleLoginRs，符合测试资格的客户端 | 成功率≥99.9%，P99≤5s |
| 排水迁移 | capability 客户端 make-before-break 成功率 | ≥99%，且成功样本 PlayerActor 登出数=0 |
| 排水总时长 | READY→DRAINING 到 callback 返回 | ≤20s；外部进程终止≤35s |
| 孤儿清理 | kill 后旧 instance 索引 | ≤40s 清零，新 instance 条目零误删 |
| 凭据租约 | Redis EVAL 速率/延迟 | 平滑分布；P99≤20ms；无单秒全量突刺 |
| 安全正确性 | 跨会话错投、旧密文重放接受、吊销 token 复活 | 0 |
| 热路径回归 | WS↔game 转发延迟相对同机同流量基线 | P95 增幅≤2%，P99增幅≤5% |
| 兼容性 | 无 CLIENT_CAPS 的旧客户端 | 不接收新帧，断线行为无回归 |

### 7.4 测试落点

- account：`TokenCredentialStoreTest`（真实 Redis profile，覆盖并发 rotate/revoke 与 fail-closed）；
- transport：`ProcessInstanceIdentityTest`、`NodeIncarnationTest`、etcd watch 同 ID 新代际测试；
- common：`GatewayChannelIdCodecTest`（legacy/v2/超长/非法 UUID/fuzz 输入）；
- game：`GatewayNodeWatchComponentTest`、`GatewayOfflineProcessorTest`，扩展
  `ChatFanoutLifecycleTest` 覆盖 A/B 代际与完整 ChannelId；
- gateway：`CredentialLeaseStoreTest`（真实 Redis 集成 profile）、`CredentialLeaseComponentTest`
  （fake clock + fake store）、`GatewayLifecycleStateTest`、`GatewayDrainOrchestratorTest`、
  `ClientIpResolverTest`、`OutboundCoalescerTest`；
- 端到端：独立压测客户端必须能混合 legacy/capability 两类连接，记录客户端 monotonic
  `disconnect→RoleLoginRs`，并执行 D0~D13。不得用 sleep-only 单测替代 fake clock/可控 Future。

---

## 8. 风险与缓解

| # | 风险 | 概率/影响 | 缓解 |
|---|---|---|---|
| R1 | 客户端未实现 connect timeout/full-jitter 或绕过 LB | 中 / 高 | 契约测试 + 版本门禁；服务端队列/配额兜底；端到端恢复指标按 clientVersion 分组 |
| R2 | 生产实际使用 DNS 多记录或仅 TCP 探活，却仍宣称 5s SLA | 中 / 高 | 部署验收明确 SLA 模式；DNS 模式标记 best-effort，不共享同一 SLO 看板 |
| R3 | LB 传播慢，REDIRECT 后新连接仍回到排水实例 | 中 / 中 | `/readyz` 先翻红；`lb-propagation-ms` 覆盖最坏摘除时间；排水实例双检并拒绝新 WS/CONFIRM |
| R4 | 同 gatewayId 快速重启或跨 group 同 ID 导致误清 | 低 / 高 | group-scoped watch + instanceId channel 前缀 + 执行前代际复查 + D5/D6 强制演练 |
| R5 | 续租脚本把已吊销 token 复活 | 低 / 高 | Lua 只允许匹配后 EXPIRE、禁止 SET；并发吊销单测与 Redis 集成测试 |
| R6 | Redis 续租形成周期尖峰 | 中 / 中 | 单时间轮均匀调度、jitter、max-inflight、backlog gauge；按 3万 CCU 压测 |
| R7 | 排水断开先于新 RoleLogin，触发玩家登出 | 中 / 高 | make-before-break；drainDisconnectSuppressed 抑制旧 CLIENT_CLOSING；instance 级最终清理 |
| R8 | 控制帧越过 coalescer pending 或 write 尚未完成就 close | 低 / 高 | `writeCriticalOrdered` 合并有序写；最终 `flushAsync` 等真实 Future；D7 抓包 |
| R9 | shutdown hook/组件 stop 卡住 | 低 / 高 | 单一绝对 deadline + 每步 bounded wait + http close 超时 + supervisor 35s SIGKILL |
| R10 | L7 LB 后 remoteAddress 是代理 IP，per-IP 配额误杀全部玩家 | 中 / 高 | 可信代理链解析；配置不完整 fail-fast；无法恢复真实 IP 时把配额前移 LB/WAF |
| R11 | N−1 容量不足造成迁移雪崩 | 中 / 高 | §1 容量公式、滚动前容量门禁、LB/WAF 限速、D9；不允许在满载集群强制排水 |
| R12 | `/livez`/`/readyz` 公网暴露 | 低 / 中 | 最小响应、网络 ACL、安全组；详细状态仅 metrics；WSS/HTTPS 配置一致 |
| R13 | Redis Cluster 对凭据脚本报 CROSSSLOT，实施者改回多命令“临时兼容” | 中 / 高 | P0 拓扑盘点；standalone/Sentinel 明确验收；Cluster 先做同 slot/分桶 ADR，启动探针失败即关闭 P2 |
| R14 | 并发账号签发留下两个可用 token | 中 / 高 | account 原子 rotate、失败不签发、真实 Redis 并发测试与 D2；禁止保留旧 best-effort revoke 路径 |

---

## 9. 实施顺序与工作量

> 顺序由兼容性依赖决定，禁止并行乱序上线：先让 game 识别新代际，再让 gateway 生成；
> 先让 gateway 识别 CLIENT_CAPS，再让客户端发送；最后才开启 REDIRECT。

| 序 | 项 | 仓库/模块 | 工作量 | 依赖 |
|---|---|---|---|---|
| 1 | P0：LB `/readyz`、真实 IP、N−1 容量与 supervisor 契约 | 部署文档/环境 | 1 人日 | 无 |
| 2 | game 先识别 v2 channelId/instanceId；GatewayOfflineProcessor 改为代际精确清理 | game | 2 人日 | 无 |
| 3 | transport 注入通用 process instanceId；gateway 生成 v2 channelId，主动通知携带 instanceId | transport+gateway | 2.5 人日 | 2 已上线 |
| 4 | 双向 watcher：按 group/instance、显式 components 登记、ops domain offload、执行前复查 | game+gateway | 2 人日 | 2、3 且相关节点完成一轮滚动 |
| 5 | P2 account 原子 token rotate/revoke + gateway CredentialLeaseStore/时间轮 + 竞态/容量测试 | account+gateway | 3.5 人日 | Redis standalone/Sentinel、单设备索引 |
| 6 | P3 生命周期状态机、`/livez`/`/readyz`、拒新连接、有界 stop | gateway | 1.5 人日 | 1 |
| 7 | gateway 识别 CLIENT_CAPS、ordered REDIRECT、drain orchestrator、断连通知抑制 | gateway | 3 人日 | 3、5、6 |
| 8 | 客户端快速重连、CLIENT_CAPS、make-before-break、客户端恢复指标 | h5-client（外） | 2~3 人日 | 7 服务端先上线 |
| 9 | D0~D13 集成/混沌/压测与滚动发布演练 | 全局 | 3 人日 | 1~8 |
| 10 | 灰度开启 REDIRECT、扩大流量、回填实测容量与 SLO | 运维+全局 | 1 人日 | 9 |

服务端预计 **14.5 人日**，客户端 **2~3 人日**，部署与验收约 **5 人日**；未计环境排队和
跨团队联调等待。旧版 7.5 人日低估了凭据连续性、代际安全和真实排水语义。

### 9.1 发布门禁

1. **版本 A（consumer compatibility）**：game 接受 legacy/v2 channel、解析可选 instanceId；gateway
   watcher 能识别 legacy/instance metadata，但功能仍关闭。
2. **版本 B（transport identity）**：gateway/game 全量发布 process instanceId metadata；完成一轮滚动，
   确认 etcd 所有目标节点均带合法 UUID。
3. **版本 C（v2 channel + watch）**：gateway 开始生成 v2 channel，随后开启双向 watcher；REDIRECT 仍关闭。
4. **版本 D（credential lease）**：先全量发布 account 原子 rotate/revoke 并通过 D2，再在
   standalone/Sentinel 拓扑的 5% gateway 开启 lease，观察 Redis QPS/backlog/吊销结果后全量。
5. **版本 E（server capability）**：服务端识别 CLIENT_CAPS，但不主动 REDIRECT。
6. **客户端版本 F**：开始发送 CLIENT_CAPS 并支持 make-before-break。
7. **版本 G（drain gray）**：只对声明能力的 5% 连接发 REDIRECT；通过 D3/D4/D7 后逐级扩大。
8. 任一阶段回退时，不删除 Redis 数据、不改旧协议：关闭 lease/redirect，恢复 readiness 摘除 +
   最终 1012 close；版本 D 回退必须先关闭全部 gateway lease，再回滚 account atomic rotation，
   禁止反向顺序；v2 channel 解析保持向后兼容，不回滚格式。

---

## 10. 附录

### 附录 A · 状态-处置总表（速查）

```
必须本地（物理绑定，外置无意义）: connectionMap, 限流计数, 背压状态, 定时器, OutboundCoalescer
必须本地（密码学边界）:             aesKey, GCM nonce, lastRecvSeq；每次连接重新生成
必须本地（性能红线 C1）:            下行路由查表、消息限流、写队列状态
已外置:                             token/current-token(Redis), SessionRegistry(Redis), 聊天订阅(game)
低频控制面:                         token EXPIRE 租约（约每连接/60s），节点 watch，排水信号
可重算:                             missingCounts、生命周期指标、客户端能力覆盖率
近似保险丝:                         IpQuotaGuard、单实例 max-connections
明确禁止:                           Redis connectionMap、AES Session Ticket、seq 回写、共享 KEK
```

### 附录 B · 相关文件索引（本方案涉及）

| 文件 | 角色 |
|---|---|
| `gateway/.../component/GatewayLifecycleState.java`（新） | STARTING/READY/DRAINING/STOPPED |
| `transport/.../discovery/ProcessInstanceIdentity.java`（新） | JVM 进程 instanceId，所有服务统一复用 |
| `transport/.../discovery/NodeIncarnation.java`（新） | `NodeKey + instanceId` 值对象与严格解析 |
| `transport/.../discovery/ServiceMetadataKeys.java` | 新增低层常量 `INSTANCE_ID` |
| `transport/.../grpc/GrpcTransportLauncher.java` | 注册前自动写 instance-id metadata，并提供本实例只读访问 |
| `common/.../msg/GatewayChannelIdCodec.java`（新） | v2 channelId 集中编码/严格解析，兼容 legacy |
| `account/.../service/TokenCredentialStore.java`（新） | 单设备 token 原子 rotate/revoke 与 Redis 拓扑 probe |
| `account/.../service/AccountService.java` | 原四命令轮换改为调用 TokenCredentialStore，失败不签发 |
| `account/src/main/resources/application.conf` | atomic-rotation 安全开关；先全量 account 后开启 lease |
| `api/.../redis/RedisScriptCache.java` | 复用现有 SCRIPT LOAD/EVALSHA/NOSCRIPT 回退，不新增脚本执行器 |
| `gateway/.../component/CredentialLeaseComponent.java`（新） | 128 槽时间轮、续租准入与生命周期 |
| `gateway/.../session/CredentialLeaseStore.java`（新） | Redis 只校验并 EXPIRE 的 Lua |
| `gateway/.../component/GateServerComponent.java` | 构造注入 lifecycle/lease/IP resolver，并传给手工创建的 GateNet |
| `gateway/.../component/GateNetComponent.java` | 保存已验证 token、CLIENT_CAPS、排水期拒绝、迁移断连通知抑制 |
| `gateway/.../net/VertxWebSocketServerComponent.java` | lifecycle endpoint、可信客户端 IP、可配置容量、有界 close、租约登记 |
| `gateway/.../net/ConnectionContext.java` | token 租约元数据、能力 bit、drain 标记；AES/seq 仍纯本地 |
| `gateway/.../net/CmdFlag.java` | 新增 CLIENT_CAPS=4、REDIRECT=5 |
| `gateway/.../net/OutboundCoalescer.java` | `writeCriticalOrdered`、`flushAsync` 返回真实 Future |
| `gateway/.../net/limiter/ClientIpResolver.java`（新） | 受信代理链解析；每连接只解析一次 |
| `gateway/.../bootstrap/GatewayDrainOrchestrator.java`（新） | 单绝对 deadline 的排水编排 |
| `gateway/.../bootstrap/GatewayShutdownNotifier.java` | 延迟到迁移窗末，body 携带 instanceId |
| `gateway/.../GatewayBootstrap.java` | postStart/preShutdown/beforeStop 三个生命周期挂点 |
| `gateway/src/main/resources/components.conf` | 显式登记租约组件；启用并正确排序 GameNodeWatch |
| `gateway/src/main/resources/application.conf` | lifecycle/drain/lease/client-ip/max-connections 配置 |
| `game/.../component/GatewayNodeWatchComponent.java`（新） | group + instance 反向 watch，ops domain offload |
| `game/.../rpc/handler/transport/GatewayOfflineProcessor.java`（新） | 主动/watch 共用的实例级条件清理 |
| `game/.../rpc/handler/transport/GatewayOfflineHandler.java` | 解析可选 instanceId 并委托 Processor |
| `game/.../playerservice/chat/ChatFanoutIndex.java` | 新增按 gateway instance 精确清理 |
| `game/.../playerservice/chat/GatewayOfflineDedup.java` | 删除；仅合并 in-flight 的逻辑收口到 Processor |
| `game/.../playerservice/PlayerActor.java` | 保持完整 ChannelId stale 检查，不改业务登出语义 |
| `game/src/main/resources/components.conf` | 在 GrpcTransport 后显式登记 GatewayNodeWatch |
| `game/src/main/resources/application.conf` | 删除 30s gateway-offline dedup 配置 |
| `api/.../session/SessionRegistry.java` | 复用 compare-and-del，不改数据格式 |
| `common/.../login/AccountCacheKeys.java` | 复用 token/current-token key |
| `common/.../metrics/impl/GatewayMetric.java` | 收口全部新增指标 |
| `common/.../metrics/impl/AccountMetric.java`（新） | 收口 token 原子轮换/吊销指标 |
| `docs/MIDDLEWARE_SETUP.md` | LB、可信代理、健康检查、N−1 容量与 supervisor 配置 |

### 附录 C · CmdFlag 分配表（含本方案新增）

| flag | 值 | 方向 | 状态 |
|---|---|---|---|
| `NORMAL_MSG` | 0 | 双向 | 既有 |
| `CONFIRM_CMD` | 1 | 双向 | 既有 |
| `FIRST_GAME_MSG` | 2 | C→S | 既有 |
| `HEART_BEAT` | 3 | 双向 | 既有 |
| `CLIENT_CAPS_CMD` | 4 | C→S | P3 新增；CONFIRM 后一次，AES+seq 保护 |
| `REDIRECT_CMD` | 5 | S→C | P3 新增；只发给声明 REDIRECT_V1 的连接 |

`RESUME_CMD` 明确不分配；值 5 已用于 REDIRECT。未来新增 flag 必须先做能力协商和兼容矩阵。

### 附录 D · 配置项汇总（全部新增项，均含默认值）

```
gateway.lifecycle.{endpoints-enabled=true, live-path="/livez", ready-path="/readyz"}
gateway.client-capabilities.enabled=true
gateway.max-connections=10000
account.token.atomic-rotation-enabled=false # 安全默认；版本 D 先在 account 全量开启
gateway.drain.{enabled=true, total-timeout-ms=20000, lb-propagation-ms=5000,
               migration-grace-ms=10000, broadcast-batch=200,
               broadcast-interval-ms=100, retry-min-ms=0, retry-max-ms=1000,
               notify-timeout-ms=1000, socket-close-timeout-ms=3000,
               redirect-enabled=false, redirect-percent=0}
gateway.credential-lease.{enabled=false, ttl-seconds=${account.token.consume-ttl-seconds},
                          initial-renew-jitter-seconds=10, renew-interval-seconds=60,
                          renew-jitter-seconds=10, wheel-slots=128, max-inflight=256,
                          close-on-revoked=true, stop-timeout-ms=2000}
gateway.client-ip.{mode="remote", trusted-proxies=[]}  # 可选 mode: remote/proxy-protocol/xff
transport.etcd.gateway-offline-kick.{enabled=true, miss-threshold=3}
transport.etcd.game-offline-kick.{enabled=true, miss-threshold=3}
```

Java builder 设置 `ServerBootstrap.shutdownTimeoutSeconds(5)`；部署 supervisor hard-stop ≥35s。

明确删除/禁止：`gateway.session-ticket.*`、`gateway.ip-quota.cluster-normalize.*`、
`gateway.confirm.reason-code.*`、`chat.gateway-offline.dedup-window-ms`、共享
`GATEWAY_SESSION_KEK`。

### 附录 E · FAQ

**Q1：为什么不把 `connectionMap` 外置到 Redis，做成「真正无状态」？**
下行转发是每消息热路径：`forwardMsg2Player` 查表 → 写 socket。外置 = 每条下行消息一次 Redis RTT（~0.5ms），3000 CCU × 每秒数条下行 = 数万 QPS 纯路由开销，且 WS 连接对象（socket 缓冲、写队列）物理上只能在拥有连接的进程内——路由表外置毫无意义。「拥有连接」本身就是网关的职责，Tier 3 不可达是所有网关（Envoy/Nginx/云 LB）的共识。

**Q2：为什么不恢复旧 AES key 来省一次 RSA？**
RSA 解密 + AES keygen 不是重连瓶颈；外置 AES 会引入共享 KEK、吊销联动和 seq 回退重放问题。
在线凭据租约只保证认证材料仍可用，重连重新协商 AES，把每次连接变成独立密码学会话。

**Q3：客户端重连连到「同一个正在排水的实例」怎么办（LB 摘除未生效窗口内）？**
服务端先将 `/readyz` 置 503，并等待完整 LB 传播时间后才发 REDIRECT；残余竞态仍由
WS/CONFIRM 双重 lifecycle 检查拒绝，客户端保持旧连接并重试，不会先自断。

**Q4：kill -9 时客户端正在游戏内（非重连路径），中间的消息会丢吗？**
会，且这是正确语义：WS 断开瞬间的在途下行消息无法投递（对端连接不存在）。恢复由游戏层补偿机制负责：重连后 `beginGame` + `rolelogin(reconnect=true)` 触发重连逻辑；聊天缺口由 Hint 拉模式补齐（doc/49 D1/B4）。网关不承诺断线期间的消息缓存——那会引入跨实例消息存储与排序问题，代价远超收益。

**Q5：多网关下同一个玩家会不会同时挂在两个网关（双活连接）？**
会短暂存在（重连时序窗口），由三层既有机制收敛：① `RoleLoginHandler` 检测 channelId 更替 → `kickPreviousChannel` 物理关闭旧连接（跨网关精确断连，`disconnect` 协议带 ACK）；② 旧连接晚到的断开回调经 `SessionRegistry.unbind` 的 Lua compare-and-del 防误删新绑定；③ `ChatFanoutIndex.removeChannelIfCurrent` 条件清理防误删。本方案不改这些机制，D13 演练验证其跨网关正确性。

**Q6：凭据续租是不是把 5 分钟 token 变成永久 token？**
不是。只有内部网关在 tokenKey 与 `acc:cur` 同时存在且完全匹配时才能执行 EXPIRE；连接停止后
最多 300s 自然过期，新登录/吊销会删除或替换 key，旧网关无权 SET 恢复。

**Q7：为什么 DNS 多记录不能共享 5s SLA？**
DNS 缓存、地址选择和坏地址淘汰由客户端/系统解析器决定，服务端 `/readyz` 无法从 DNS 主动摘除
单个地址。除非客户端实现逐地址轮换和 1s 连接超时并独立验收，否则只能标记 best-effort。

**Q8：为什么 gateway offline 通知放到迁移宽限期末？**
若 REDIRECT 后立即通知 game，`GatewayOfflineHandler` 会在新 RoleLogin 前把玩家按旧连接登出。
延后后，成功迁移的玩家已由新 ChannelId 覆盖，实例级清理只命中未迁移残留，实现真正
make-before-break。

---

*文档结束。执行本文档任一阶段前，先重读 §3.2 硬约束与对应阶段验收标准（§7.2）。*
