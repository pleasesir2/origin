# 需求文档：任意服务直推客户端 —— 共享 Session 注册表

> 状态：📋 需求已定稿，待实施
> 定位：需求/设计文档（非改造日志），实施完成后按 `docs/refactor/` 惯例另写改造记录

---

## 1. 背景与需求

目标：**任意服务（game / chat / 后续服务）的任意 actor，只凭 `roleId` 即可推送消息到客户端**。

现状痛点：

- 只有 game 模块具备推送能力（`NetComponent`），chat 等其他服务**没有任何推送通道**
  （chat 唯一的 `channelId` 痕迹是一个无关的 DB 字段）。
- "session" 不是一等公民：网关侧是 `ConnectionContext`，game 侧只是
  `game/.../playerservice/role/Account.java` 里的一个 `channelId` 字段。
- 没有 roleId → (gatewayId, channelId) 的查询入口，跨服务推送无从谈起。

需求定位：当前**暂无 game 之外的真实推送方**，本需求的目的是**先建好能力底座**——
后续 chat 私聊、系统通知、运营后台等推送方接入时零架构改动。

明确排除：room/频道扇出模型（不做）。

## 2. 现状分析（关键事实）

- 推送链路已跨节点可用：`PlayerActor → NetComponent.publish → gRPC direct 路由(gatewayId) →
  网关 forwardMsg2Player → WebSocket`。前提是调用方持有完整 `ChannelId`。
- `ChannelId`（`common/src/main/java/org/playmore/common/msg/ChannelId.java:12`）是
  `record ChannelId(String channelId, int gatewayServerId)`——**gatewayId 内嵌在连接标识里**，
  路由信息天然自包含。
- 传输层基础设施齐全：etcd 服务发现、`RpcRoutes.direct/any/all`、`GatewayTransportService`
  （asyncMessage / batchAsyncMessage / disconnect）、Redis 公共缓存
  （`common/redis/RedisManagerComponent.java`，当前仅用于登录 token）。
- game 推自己的玩家走 `PlayerActor` 持有的 channelId，再 `NetComponent.publish → Gateway`。
  慢玩家背压（缓存队列、过载踢下线）挂在玩家侧。
- **NetComponent 无 Disruptor**：game 的 `NetComponent.publish` 直接调 gRPC 异步桩；
  网关 `GateExecutorComponent.java:15-18` 注释明确"普通消息转发已改为直接通过 EventBus 发送，
  不再经过 Disruptor 中转"，仅保留 `noOrderDisruptor` 给 `ConfirmTask` 做 RSA 加解密
  （CPU 密集型卸载才是 Disruptor 的正确用途；纯异步 IO 前垫 Disruptor 只增线程切换与排队延迟）。
  `README.md:85` / `README_zh.md:85` 的 "NetComponent(Disruptor)" 描述已过时，实施时顺手修正。

## 3. 方案对比与选型记录

| 方案 | 结论 | 理由 |
|---|---|---|
| 无状态广播式（pub/sub 全网关扇出） | ❌ 否决 | 每条推送扇出到所有网关节点；要避免扇出就需按 gatewayId 分 topic，等于退化回注册表方案；且逆现有 direct 路由架构 |
| 完整版：注册表 + L1 本地缓存 + pub/sub 失效事件 | ⏸ 暂缓 | 跨服推送是低频路径，缓存+事件的复杂度（订阅连接、事件丢失窗口、多套一致性语义）大于收益；留作将来扩展 |
| game 收口中转（chat→game→网关） | ❌ 否决 | 等于没改；多 game 节点下 roleId→game 节点路由问题并未消失；推送多一跳 |
| **精简注册表版：Redis 注册表 + 每次直查** | ✅ **选定** | 顺着现有架构（ChannelId 内嵌 gatewayId + direct 路由现成）；无本地缓存 → 无缓存一致性问题；改动面小 |

收益论证（评审沉淀）：高频推送 = game 推当前玩家，走 actor 内存 channelId，**现状已覆盖，
新机制只服务跨服务推送**（频率低 1~2 个数量级）。跨服推送每次直查 Redis（~100µs/次，
单实例 10w+ QPS）绰绰有余。本需求的收益是架构性的（统一推送出口、session 一等公民），
不是性能性的。

## 4. 最终设计

### 4.1 分层查找模型

- **L0 = actor 内存**：game 推送给自己的玩家，用 `PlayerActor` 持有的 `channelId`
  （`PlayerActor.java:980` → `NetComponent.publish`）。**现状零改动，绝大多数推送走这里。**
- **L2 = Redis 注册表**：只有"手里没有 channelId 的推送方"（chat 等其他服务、game 跨节点
  推别人的玩家）才查。每次直查，低频路径无需 L1 本地缓存。
- 将来跨服推送真到高 QPS，再在 `SessionPushComponent` 内部加 L1 缓存 + 失效事件，
  对外接口不变——按需升级，不提前付复杂度。

### 4.2 数据流

```
绑定：beginGame 回包透传 → 网关 writeMsg 绑定 roleId 处 → 写 Redis（TTL 24h）
推送：任意 actor → SessionPushComponent.push(roleId, cmdId, payload)
        → 直查 Redis → 构建 GatewayMessage → gRPC direct(gatewayId) → 网关 → 客户端
解绑：连接断开 / game 下线刷连接 → 网关 Lua compare-and-del（带 channelId 比对）
```

### 4.3 Redis 数据由谁维护：网关单一写者

注册表由**网关节点全权维护**（bind / unbind 只发生在网关）：

- 网关是连接生命周期的唯一权威（`connectionMap` 在它手里；roleId 绑定、客户端断连、
  game 下线刷连接都先发生在网关）。数据源头写数据，不存在多写者冲突。
- game 不碰注册表：game 自推走 L0；登出/踢人最终都汇聚为网关上的连接断开
  （`disconnectChannel` → 网关关连接），由网关统一 unbind，无遗漏路径。

网关写注册表的两个时机（均为现有代码中 roleId 状态变化的确切位置）：

- **bind**：`VertxWebSocketServerComponent.writeMsg`（:388-395）——beginGame 回包透传时
  网关把 roleId 绑到 `ConnectionContext` 的地方。语义自洽："网关一旦知道这条连接属于谁，
  就注册登记"。
- **unbind**：`GateNetComponent.onDisconnect`（:358-383）连接关闭清理路径，以及
  `VertxWebSocketServerComponent.disConnectServer`（:354-365，game 下线批量刷连接）。
  用 Lua compare-and-del（value 中 channelId 匹配才删）**防顶号竞态**：旧连接延迟断开时的
  unbind 不会误删新会话的绑定。

### 4.4 新增 `org.playmore.common.session` 包（common 模块，4 个类）

- **`SessionInfo`** — record：`roleId`(long)、`channelId`(String)、`gatewayServerId`(int)、
  `bindTimeMillis`(long)。Redis value 序列化为 `channelId|gatewayServerId|bindTimeMillis`，
  附 `encode()/parse()`。
- **`SessionCacheKeys`** — 参照 `common/login/AccountCacheKeys.java` 约定：key 前缀
  `session:role:`，TTL 常量 24h（显式解绑为主、TTL 兜底）。
- **`SessionRegistry`** — 基于 `RedisManagerComponent`：
  `bind`（setex）/ `unbind`（`RedisAPI.eval` Lua compare-and-del）/ `get`（get + parse，
  解析失败视为不存在并顺手 del）。全部 best-effort：Redis 未启用/失败时记日志 +
  `MetricsManager` 埋点，不阻断主流程。
- **`SessionPushComponent`** — `ComponentLifecycle`，推送门面：
  - `start()`：`AppContext.getBean(GatewayTransportServiceGrpc.AsyncService.class)`
    （与 game `NetComponent.start()` 同款，bean 由 RpcModule 按 `transport.conf` consumer
    生成；拿不到则降级为只查不发并告警）。
  - `Future<Boolean> push(long roleId, int cmdId, MessageLite payload)`：
    `SessionRegistry.get(roleId)` → 命中则构建 `GatewayMessage`（参照
    `PlayerActor.java:589-603` + `NetComponent.publish`），
    `RouteMeta = RpcRoutes.direct(ServerType.GATEWAY, gatewayServerId)` 发送，返回 true；
    未命中返回 false。

### 4.5 chat 接入点

- `chat/src/main/resources/transport.conf:48-51`：启用已注释的
  `GatewayTransportServiceGrpc` consumer。
- `SessionPushComponent` 在 chat 侧完成装配（参照 chat 现有组件生命周期 / `ChatModule`
  的 RpcModule 装配方式），留最小调用示例验证"chat 凭 roleId 推送"链路。

## 5. 一致性语义（无本地缓存，语义简单）

| 场景 | 行为 |
|---|---|
| 顶号/重连 | 新 bind 覆盖旧 key；旧连接 unbind 因 channelId 不匹配不删新绑定 |
| 错投 | **不可能**：channelId 连接级唯一，旧 channelId 在网关 `connectionMap` miss 即丢弃 |
| 玩家下线 | 网关 unbind 即时删除；之后推送查不到即丢弃 |
| 网关宕机 | 注册项残留至 24h TTL；期间推送被对端丢弃（少收，不错投） |
| Redis 不可用 | 降级日志+指标；登录与 game 自推（L0）不受影响；跨服推送查不到即丢弃 |

## 6. 评审 FAQ（问答沉淀）

**Q：gamesvr 的主动推送也走 L1/L2 缓存吗？**
A：不走。game 推自己的玩家走 L0（actor 内存 channelId），一次查找都没有。L2（Redis）只服务
"手里没有 channelId 的推送方"。

**Q：map/world actor 的消息仍经 PlayerActor 转发到网关吗？**
A：是，保持不变。world actor 直查注册表推送 = 每帧每人一次 Redis 查询 + 绕开慢玩家背压，
严格更差（见 §2）。

**Q：NetComponent 内部的 Disruptor 暂存转发需要吗？gRPC 调用不就异步了吗？**
A：判断正确，且代码现状已如此——NetComponent 无 Disruptor（见 §2 澄清），仅文档描述过时。

**Q：各服务本地缓存与 Redis 的一致性怎么保证？（完整版的问题，精简版不适用）**
A：精简版没有本地缓存，无此问题。将来加 L1 时的答案：不追求强一致，靠失效事件 + 短 TTL
把窗口压小，安全性由"channelId 连接级唯一"兜底——错投不可能，最坏少收一条 best-effort 推送；
强一致消息走直查接口。

**Q：改动意义大不大？**
A：见 §3 收益论证——收益是架构性的。当前无真实跨服推送方，但底座改动小（约 4 个新类 +
网关 2 处埋点），先建能力、后续推送方零架构成本接入。

## 7. 扩展路径（将来）

跨服推送达到高 QPS 时，在 `SessionPushComponent` 内部按需叠加（对外接口不变）：

1. L1 本地缓存（`ConcurrentHashMap` + 30s TTL 惰性过期，不引新依赖）；
2. 失效事件：网关 bind/unbind 时向 Redis pub/sub 频道 `session:events` 发布 BIND/UNBIND，
   各节点订阅刷新本地缓存（网关仍是唯一发布者，无 proto 变更）；
3. 提供 `pushDirect`（跳过缓存直查）供强一致消息使用。

## 8. 实施改动清单（供后续执行参考）

| 模块 | 文件 | 类型 |
|---|---|---|
| common | `common/session/SessionInfo.java` | 新增 |
| common | `common/session/SessionCacheKeys.java` | 新增 |
| common | `common/session/SessionRegistry.java` | 新增 |
| common | `common/session/SessionPushComponent.java` | 新增 |
| common | `common/session/SessionRegistryTest.java` | 新增测试（encode/parse、compare-and-del 竞态） |
| gateway | `net/VertxWebSocketServerComponent.java` | 改（+bind/unbind，2 处） |
| gateway | `component/GateNetComponent.java` | 改（+unbind） |
| chat | `resources/transport.conf` | 改（启用 consumer） |
| chat | 组件装配 + 最小调用点 | 改/新增 |
| 根目录 | `README.md:85` / `README_zh.md:85` | 改（修正过时的 "NetComponent(Disruptor)" 描述） |

测试要求：集成测试参照 `game/.../integration/PlayerReconnectRaceTest.java` 验证顶号不串号；
回归 `mvn -pl common,gateway,game,chat test`。

## 9. 明确不做

- room/频道扇出模型；
- L1 本地缓存 + pub/sub 失效事件（留作 §7 扩展）；
- proto / 帧协议变更；
- game 模块任何改动（自推 L0、登出/踢人逻辑、world 帧推送链路均维持现状）；
- `NetComponent.publishRpcOnline/Offline` 集群事件（本方案不需要）。
