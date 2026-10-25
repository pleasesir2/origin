# 44 · chat 无状态化：架构与实现方案

> 状态：**决策已定，待实施**（§20 决策清单 10 项全部确认，2026-08-26）
> 范围：`chat/` · `game/` · `gateway/` · `api/` · `common/`（`playmore.rpc` / proto）· `codegen/` · `h5-client/`
> 关联：`docs/refactor/40`（Mongo 持久化）、`docs/refactor/43`（AsyncLoadCache 零阻塞）
> **链路：client → gateway → game(PlayerActor) → chat**；下行 **chat → gateway → client**（不经 game，§7.3）

---

## 0. 结论摘要（TL;DR）

| 项 | 结论 |
|---|---|
| 技术可行性 | ✅ 可行。chat 的 8 处有状态点全部可外置，无一处存在"必须驻留内存的领域模型" |
| 业务可行性 | ✅ **零迁移成本**。chat 现为骨架：`RpcChatService` 无任何 consumer、无 `@CmdHandler`、game 侧零聊天业务 |
| 无状态的一句话本质 | **chat 实例退化为"无记忆的纯执行器"**：身份靠**计算**（不查库）、仲裁交 **Redis**（不本地自增）、连接关系留 **gateway**（不外置也不查询）、玩家上下文由 **game 携带**（不反查） |
| 私聊关键解法 | **确定性会话 key `pm:{min}-{max}`** —— 会话身份是纯计算结果，消灭"并发建房"；未读数从水位重算，消灭"必须原子的计数器"；**对方昵称走会话 meta 快照**（零额外 key/RTT）（§4、§5.6.1） |
| 公共频道关键解法 | **一区一房 `wd:{zoneId}`**；**"谁在房间里"不搬 Redis，留在 gateway** —— chat 既不持有也不查询成员关系，只发广播帧（§5） |
| 接入路径 | **game 转发**。收益远大于代价：删掉整套玩家档案方案、权限校验降为零 IO、联盟频道难题消失、**顺手补掉客户端伪造 zoneId/allianceId 的漏洞**、gateway 上行零改动（§2.6） |
| 对无状态的影响 | **无损，且更纯**。上下文由调用方传入后，chat 从「L1 + 查档案」变成**接近纯函数**（输入 → 定序 → 扩散） |
| **同步风暴** | **5 类风暴逐类防护 + 五级降级预案**；**框架已有 4 处设施可直接兜住 S1/S2/S4/S5 的大头**（`OutboundCoalescer` 出向合帧 / 网关限流三件套 / **`AsyncLoadCache` 在途去重** / Mongo 微批 + 慢玩家断连）；唯一缺口 S3 补洞风暴靠协议 `since_mid` + 客户端纪律（§10.6） |
| 性能 | 端到端 P50 ~1.0~1.5ms（含 game 转发一跳）；单 chat 实例 ≥ 8k msg/s（逐条定序）/ **≥ 30k msg/s（租约批量，本期实现）**；扩散网络放大 O(在线人数) → **O(网关数)** |
| 硬阻塞 | 3 个必须先修：① `serverId=0` 硬编码致多实例 etcd 互相覆盖；② `ChatDataActor` 单实例；③ chat 无入向 consumer（§2.4） |
| 实施范围 | **做到 C1（含私聊）+ C2（联盟/公告）+ C3（租约）+ E2（风暴防护）**；`REGION` 分区频道 / 跨服 / Redis Cluster 留 P6 |
| 工作量 | 服务端 ~10 人日 + h5-client ~4 人日（可并行，proto 先行） |

---

## 1. 「无状态」的判定口径

### 1.1 三个等级

| 等级 | 定义 | 实例增删 | 路由要求 | 单请求外部 IO |
|---|---|---|---|---|
| **L0** 粘性有状态 | 状态在内存，归属由外部路由决定 | 需 rebalance / 租约迁移 | 必须粘性 | 0（批量摊薄） |
| **L1** 状态外置（**本方案**） | 内存只有**可丢弃的只读副本**，权威在 Redis/Mongo | 随时增删，无迁移 | 任意（round_robin） | 1 次 Redis |
| **L2** 完全无状态 | 进程内零缓存，每请求全查库 | 随时增删 | 任意 | N 次 |

L2 读放大不可取；L0 运维复杂度最高且与弹性伸缩相悖。**本方案取 L1 为地基**，把 L0 的性能优势以「可选房间租约批量定序」形式吸收（§9.1），租约丢失自动退化为 L1，正确性由 epoch fencing 保证。

> game 转发把「玩家上下文」这一份读 IO 也消灭了（§2.6-收益 1），因此本方案的实际形态是 **L1 中最靠近 L2 的那一档**：单请求只剩 1 次 Redis（定序），其余全是入参。

### 1.2 判定 Checklist（10 条，§17.1 逐条验收）

| # | 判定项 | 要求 |
|---|---|---|
| C1 | 任一请求可由任一实例处理 | 无"只有某实例能处理"的请求 |
| C2 | 实例可随时 kill -9 | 不丢已 ACK 的写；未 ACK 允许失败重试 |
| C3 | 实例可随时新增 | 零预热、零数据搬迁即可承接流量 |
| C4 | 无实例间状态同步 | 实例之间零耦合（除归档消费者组由 Redis 仲裁） |
| C5 | 无本地权威可写状态 | 本地缓存必须可随时丢弃且有失效机制 |
| C6 | 序号/ID 全局唯一 | 跨实例并发分配不重号 |
| C7 | 同房间消息全局有序 | 有唯一定序点 |
| C8 | 写幂等 | 客户端重试/网络重投不产生重复 |
| C9 | 定时任务无单实例假设 | 幂等，或经分布式锁/消费者组 |
| C10 | 配置无实例编号语义耦合 | 除节点 id 与端口外，各实例配置完全一致 |

---

## 2. 现状盘点与接入路径决策

### 2.1 chat 模块资产（全量 7 个 Java 文件）

| 文件 | 职责 | 影响 |
|---|---|---|
| `chat/.../module/ChatModule.java:69-75` | 传输层装配，**`serverId(0)` 硬编码** | ⚠️ 阻塞点 A |
| `chat/.../component/ChatDataComponent.java:35-36` | 部署 `ChatDataActor`，`setInstances(1)` | ⚠️ 阻塞点 B |
| `chat/.../component/ChatMessageSinkImpl.java:29-56` | `RpcChatService` 入口，3 个方法全 `TODO` | 待实现 |
| `chat/.../rpc/ChatRpcDispatcherComponent.java:41-43` | cmd 分发器，`routes()` 空、零 `@CmdHandler` | 保留给 GM/框架直通 |
| `chat/.../verticle/ChatDataActor.java` | **全部内存态 + 持久化链路** | 核心改造对象 |

### 2.2 有状态点清单（8 处）

| # | 有状态点 | 载体 | 位置 | 权威性 | 崩溃后果 |
|---|---|---|---|---|---|
| **S1** | 房间文档缓存 | 进程内 Caffeine | `ChatDataActor` | **进程内权威**（`maxMsgId` 内存自增） | 丢 60s 水位 → **消息号回退/重号** |
| **S2** | 私聊房间缓存 | 同上 | `ChatDataActor` | 进程内权威 | 同上 |
| **S3** | `dirty`/`pendingInsert`/`passivateQueue` | 缓存内部 3 集合 | 进程内 | 纯内存 | 丢未 flush 增量 |
| **S4** | chat_msg 号段 | `SegmentIdAllocator` | `ChatDataActor.java:71,94` | Mongo 预扣段（跨进程安全） | 跳号（可接受） |
| **S5** | chat_room 号段 | 同上（**零调用点**） | `ChatDataActor.java:72,95` | 同上 | 同上 |
| **S6** | 消息环形缓冲 | `Map<"roomId:chlId", Deque>` | `ChatDataActor.java:75,200-207` | **纯内存，无持久化、无冷启动回读** | 最近消息全丢 |
| **S7** | 会话注册表 | Redis `session:role:{roleId}` TTL 24h | `SessionCacheKeys.java:17-20` | **Redis 权威** ✅ | 无 |
| **S8** | 单实例假设 | `setInstances(1)` + `hasUniqueAddress()=false` | `ChatDataComponent.java:36`、`ChatEvent.java:41-42` | — | 多进程部署 S1/S2 互相覆盖 |

**判定**：S1/S2/S6 是进程内权威可写状态（违反 C5），S1/S2 的 `maxMsgId` 自增违反 C6/C7 —— 这三处是实质工作量；S7 已达标。

### 2.3 chat 尚未接入任何流量（最重要的事实）

| 事实 | 证据 |
|---|---|
| 无人能调用 chat | `playmore.rpc` 的 6 个 consumer 中**没有一个** target 是 `RpcChatService`；`RpcChatServiceClient` 全仓仅见于生成物与 `docs/rpc-catalog.md:53` |
| gateway 上行硬编码到 game | `GateNetComponent.java:473` `RpcRoutes.direct(ServerType.GAME, connCtx.getGameServerId())` |
| chat 无业务 handler | `ChatRpcDispatcherComponent.routes()` 为空；`org.playmore.chat` 下零 `@CmdHandler` |
| Sink 是空壳 | `ChatMessageSinkImpl.java:31,37,55` 三处 `// TODO` |
| game 侧零聊天业务 | game 全文搜 `chat` 仅命中 1 个无关文件 |

### 2.4 三个硬阻塞点（P0）

**A · `serverId=0` 硬编码 → 多实例 etcd 注册互相覆盖**
```java
// ChatModule.java:69-75
ServiceInstance.builder().serverId(0)  // ← ⚠️
// ServiceInstance.java:98-101 → etcd key = /playmore/services/chat/default/0
// NodeKey.java:14           → record NodeKey(ServerType, String group, int serverId)
```
第 2 个实例覆盖同一 etcd key、`NodeKey` 冲突 → 服务目录永远只有 1 个 chat 节点。
**修法**：`transport.server-id = ${?CHAT_NODE_ID}`，启动期同 NodeKey 冲突 fail-fast。

**B · `ChatDataActor` 单实例 = 吞吐与状态双瓶颈**
所有请求经 `ChatEvent` 归并地址进入唯一 Actor，且它持有 S1~S6 全部状态。
**修法**：请求处理下沉到**无状态处理器**（gRPC Sink 的虚拟线程上直接跑）；`ChatDataActor` 降级更名 `ChatArchiveActor`（纯归档消费者，移出关键路径）。

**C · chat 无入向 consumer**
`playmore.rpc` 新增 `GameToChat : RpcChatService`（§12.3）。**唯一真相源，禁止手改生成物**（AGENTS.md §4）。

### 2.5 现成可复用的基础设施

| 能力 | 位置 | 价值 |
|---|---|---|
| Redis + `eval`（Lua） | `RedisManagerComponent` | 状态外置载体 + 原子仲裁 |
| 会话注册表 | `SessionRegistry` / `SessionInfo`（`VertxWebSocketServerComponent.java:661` 已接线 bind） | **跨服定位玩家，天生无状态** |
| 跨服推送门面 | `SessionPushComponent.push(roleId, cmdId, Message)` | 私聊单播现成出口 |
| gRPC 广播路由 | `RouteMode.ALL` + `RpcVertxClientProxyFactory.java:250-251` `doBroadcast` | 公共频道扩散现成能力 |
| gRPC 一致性哈希 | `ConsistentHashRouteStrategy`（160 虚拟节点） | 可选 L0 亲和路由，零开发 |
| 网关批量回包 | `RpcGatewayService.BatchAsyncMessage` | 精确扇出现成 API |
| 网关出向合帧 | `gateway/.../net/OutboundCoalescer.java` | 扩散侧天然受益 |
| Mongo 分片有序写 + TTL | `MongoShardRouter` + `chat_msg` TTL 索引 | 归档链路现成 |
| 号段发号 | `SegmentIdAllocator`（Mongo 原子 `$inc`） | 全局唯一 uid（C6） |
| **PlayerActor 虚拟线程** | `DeployVerticleOptions:18` 默认 `VIRTUAL_THREAD` | **game 侧可用 `Future.await` 同步风格等 chat 回包，感知挂起不阻塞载体线程** |
| **同步 handler 范式** | `BaseGatewayHandler.response(Rq)` | game 侧转发 handler 零新范式 |
| 冷态文档 | Mongo | 字段级 `$set` |
| 客户端底座 | `h5-client`（合帧/AES/seq/protobufjs/Pinia） | 聊天 UI 只需增量（§14） |

### 2.6 ★ 接入路径决策：game 转发（已定）

```
已定：client ──▶ gateway ──▶ game（PlayerActor）──▶ chat
                            （现状链路，零改动）    （新增 GameToChat consumer）
下行：chat ──▶ gateway ──▶ client（不经 game：避免二次占用 PlayerActor 时间片且无收益）
```

#### 收益（7 项，其中 3 项是原「gateway 直连」方案的隐藏缺陷）

| # | 收益 | 说明 |
|---|---|---|
| **1** | **整套「玩家档案快照」方案可以删除** | 发送者上下文由 game 在转发时填入。**删掉**：`chat:profile:{roleId}` Redis key、`ChatProfileCache` 类、game 登录写档案的改动、风险「档案过期显示玩家1234」。chat 侧每条消息省 1 次潜在 Redis GET |
| **2** | **权限校验降为零 IO** | 等级门槛 / 禁言 / 日上限 / 发言间隔全部用 PlayerActor 内存判定；Lua 里的 `chat:rate:*` 从"必需"降级为"兜底"（只防非 game 通道），省 1 个 Redis 命令 |
| **3** | **联盟频道的隐藏难题消失** | 原方案 chat 无状态时**不知道玩家属于哪个联盟**（要么反查 game，要么信任客户端上报 allianceId）；game 转发天然携带权威 allianceId |
| **4** | **补掉客户端伪造漏洞**（原方案真实缺陷） | 原方案客户端上报 `zoneId` / `allianceId` → 可伪造去别区发言、伪造进别人联盟频道。game 转发后这两个值由服务端权威填充，客户端字段不再可信也不再被采纳 |
| **5** | **gateway 上行零改动** | 删掉 `GateNetComponent:473` 的 cmd 段分流改动、开关 `gateway.cmd-route.chat.enabled`、以及"改动 game 主链路入口"的回归风险（原 R16） |
| **6** | **业务联动天然可行** | 发言触发任务计数 / 成就 / 活跃度 / 新手引导，全在 PlayerActor 内顺手做；原方案需要 chat 反向通知 game（多一条链路） |
| **7** | **同一玩家发言天然串行** | PlayerActor 是单 Actor → 同玩家的连续发言在内存判定限流可靠（不会出现并发绕过） |

#### 代价（4 项，均可控）

| # | 代价 | 量化与缓解 |
|---|---|---|
| 1 | 多一跳 gRPC | +0.15~0.3ms；端到端 P50 从 ~0.9ms 到 ~1.0~1.5ms。相对聊天感知阈值（100ms 级）可忽略 |
| 2 | 占用 PlayerActor 时间片 | 一次转发 = 组装 proto + `Future.await(chatClient.publish())`。虚拟线程 await **感知挂起、不阻塞载体线程**，但占 1 个 TaskQueue 名额。量化：世界频道限流 10s/条 → 1 万在线 × 0.1 msg/s ≈ 1000 msg/s 分散到上万个 PlayerActor，每次挂起 ~1ms → **可忽略**。**硬约束**：chat consumer `timeout=1000ms` + `cluster=failsafe`，绝不允许长时间挂起玩家 Actor |
| 3 | game 成为聊天必经路径 | game 挂了聊天也挂 —— 但玩家本来也玩不了游戏，**非问题** |
| 4 | GM / 系统公告不经 game | chat 接口必须支持"无 game 上下文"的调用（GM 自带系统昵称）→ 接口设计成**上下文由调用方提供**而非"必须来自 game"（§12.3） |

#### 对无状态的影响：**无损，且更纯**

| 判定项 | game 转发后 |
|---|---|
| C1 任一实例可处理 | ✅ 不变（转发者是谁不影响 chat 侧寻址与定序） |
| C5 无本地权威状态 | ✅ **更好**：连"档案只读缓存"都不需要了 |
| C6/C7 唯一定序 | ✅ 不变（仍是 Redis `HINCRBY`） |
| 单请求外部 IO | ✅ **从 1~2 次降为 1 次**（定序）；其余全是入参 |

> **一句话**：game 转发是把"chat 需要反查的上下文"变成"调用方一并交付的入参"。这让 chat 从 L1 更靠近 L2（纯函数），是**增强**无状态性，而非削弱。

#### 新发现的设计缺口（原方案没覆盖，必须补）

原方案让 gateway 在 `SessionRegistry.bind` 后自己订阅 `wd:{zoneId}`。审视后发现两个问题：
1. **gateway 不一定知道 zoneId** —— `ConnectionContext` 有 `gameServerId`（物理服），而聊天房间用的是 `zoneId`（逻辑区），两者不等价（§15-N4）。
2. **联盟频道 gateway 完全不知道** —— `allianceId` 只有 game 知道，且入盟/退盟要动态改订阅。

**补法**：订阅由 **game 驱动**（与"game 是玩家上下文权威"的整体思路一致）：
```protobuf
// 新增 RpcGatewayService 方法
rpc UpdateRoomSubscription(RoomSubscriptionUpdate) returns (EmptyResponse) { dispatch = "gateway_subscription"; }
message RoomSubscriptionUpdate {
    int64 role_id = 1;  PbChannelId channel_id = 2;
    repeated string subscribe_ck   = 3;   // 追加订阅
    repeated string unsubscribe_ck = 4;   // 取消订阅
    bool  replace_all = 5;                // true = 全量替换（登录时用）
    RpcRouteMeta route_meta = 10;         // DIRECT 到该连接所在 gateway
}
```
调用点（game 侧）：`RoleLogin` 成功（全量下发 `wd:{zoneId}` + `al:{allianceId}` + `sy:{zoneId}`）、入盟/退盟、切区。

---

## 3. ★ 状态去哪儿了：全局迁移总表

无状态化不是"把状态删掉"，而是**把每一份状态搬到正确的归属地**：

| 状态 | 传统实现（有状态） | 本方案的归属 | 为什么放这儿 | chat 实例还剩什么 |
|---|---|---|---|---|
| 会话/房间身份 | 内存 Map + 建房发号 | **纯计算**（`ChannelKey`，§6） | 身份可由参数推导，就不该存 | 一个 record（栈上） |
| 消息序号（定序） | Room 内 `maxMsgId++` | **Redis Hash `HINCRBY`** | 需跨实例唯一仲裁点 | 无 |
| 最近消息 | 内存环形缓冲 | **Redis Stream**（`MAXLEN ~N`） | 需跨实例共享 + 崩溃不丢 | 只读副本（200ms TTL，可丢） |
| 全量历史 | — | **Mongo**（归档 + TTL） | 冷数据、翻页与审计 | 无 |
| **玩家上下文**（昵称/头像/等级/联盟/阵营/区服） | 内存 PlayerProfile | **由 game 转发时携带**（§2.6-收益 1） | game 手上本来就有，且是权威（防伪造） | **无**（入参，用完即弃） |
| 未读数 | 内存计数器 | **从水位重算**（`latest_mid - read_mid`） | 派生值不需要可靠递增 | 无 |
| 已读位点 | 同上 | **Redis Hash `chat:read:{roleId}`** | 玩家维度小数据 | 无 |
| 会话列表 | 内存 List | **Redis ZSET `chat:plist:{roleId}`** | 可从 Stream 重建的派生数据 | 无 |
| **"谁在房间里"** | Room 内 `Set<Connection>` | **gateway 本地订阅表**（★不外置，由 game 驱动更新） | 连接物理上在 gateway，成员是连接的派生物（§5.2） | **不持有、不查询** |
| 玩家连接位置 | Room 内 Connection 引用 | **Redis 会话注册表**（已有 S7） | 跨服定位唯一真相源 | 无 |
| 发言限流 / 日上限 | 内存 Map | **PlayerActor 内存（第一层，零 IO）+ Redis（兜底）** | game 已是玩家权威且天然串行 | 兜底 key（仅非 game 通道触发） |
| 禁言 / 黑名单 | 内存 Map | 禁言 → 玩家存档（game 判定）；黑名单 → **Redis**（接收方侧，chat 判定） | 发送方侧 game 有数据；接收方侧 game 没有 | 黑名单查询 |
| 敏感词库 | 内存 AC 自动机 | **chat 进程内（只读配置）** | 只读配置非业务状态，不违反 C5；收口一处便于热更 | 常驻（所有实例同一份） |
| 待落库脏页 | `dirty`/`pendingInsert` | **消除**（write-through Redis + Stream 归档队列） | 不再有"进程内待写数据" | 无 |
| 房间归属（owner） | 分片 owner + rebalance | **无归属**；可选租约仅作性能优化 | 无归属才能任意增删实例 | 可选租约（丢失即退化） |

**「chat 实例里还剩什么」的答案**：① 栈上的计算结果与入参；② 可随时丢弃的只读消息副本；③ 只读敏感词配置。**没有任何一份数据"只有我知道"** —— 这就是 C5。

---

## 4. ★ 私聊（1v1）怎么做无状态

### 4.1 传统有状态实现里，一个私聊会话在内存里有什么

```java
// ❌ 传统做法（本方案要消灭的东西）
class PrivateRoom {
    long roomId;                       // 建房时发号 → 需要查/写库
    long roleA, roleB;
    String nameA, nameB;               // 昵称缓存
    int maxMsgId;                      // ← 内存自增：多实例必然重号
    Deque<Msg> recent;                 // ← 内存消息：崩溃全丢
    Map<Long, Integer> unread;         // ← 内存计数：崩溃丢未读
    Connection connA, connB;           // ← 连接引用：只有本进程能推
}
Map<Long, PrivateRoom> rooms;          // ← 只有"拥有这个房间的实例"能处理
```
七份状态，每一份都让"只有某个实例能处理这个会话"。逐项消灭：

### 4.2 逐状态点迁移（私聊）

| # | 状态 | 无状态做法 | 权威载体 | 任意实例都能做的理由 | 崩溃后果 |
|---|---|---|---|---|---|
| P1 | 会话身份 | **`ChannelKey.privateChat(a,b)` → `pm:{min}-{max}`**（纯计算） | 无（算出来的） | 双方任意一侧、任意实例算出**同一个 key**，无需查库、无需发号 | 无 |
| P2 | 消息序号 | `HINCRBY chat:ch:{pm:A-B}:m mid 1` | Redis | Redis 单线程串行化 → 并发自动排队，序号连续无重复 | 无 |
| P3 | 最近消息 | `XADD ... MAXLEN ~100` | Redis Stream | 写完才回 ACK；任意实例可 `XREVRANGE` | 无（已 ACK 的在 Stream） |
| P4 | 全量历史 | 归档 Stream → Mongo（30d TTL） | Mongo | 消费者组分工 | pending 被 `XAUTOCLAIM` 接管 |
| P5 | 双方昵称 | **game 转发携带发送方上下文**；接收方昵称由其客户端本地已知 | 入参 | 不需要任何查询 | 无 |
| P6 | 未读数 | **不存计数器，用 `max(0, latest_mid - read_mid)` 重算** | 派生 | 任意实例算出同一结果 | 无（可重算） |
| P7 | 已读位点 | `HSET chat:read:{roleId} <ck> <mid>` | Redis | — | 无 |
| P8 | 会话列表 | `ZADD chat:plist:{roleId} <ts> <peer>` | Redis ZSET | — | 可从 Stream/meta 重建 |
| P9 | 对方连接位置 | `SessionRegistry.get(redis, roleB)` → `(channelId, gatewayServerId)` | Redis（已有 S7） | **任意实例查到的结果相同**，再 DIRECT 路由 | 无 |
| P10 | 会话归属 | **无归属** | — | — | 无 |

### 4.3 五个尖锐追问的正面回答

#### Q1：A 的消息落到 chat 实例 #3，B 的回复落到实例 #7 —— 怎么保证是同一个会话、序号还连续？

```
实例#3 处理 A→B：ChannelKey.privateChat(1001, 2002) = "pm:1001-2002"   ← 纯计算
实例#7 处理 B→A：ChannelKey.privateChat(2002, 1001) = "pm:1001-2002"   ← 同一结果（min/max 归一）

两者打同一个 Redis key：
  #3: HINCRBY chat:ch:{pm:1001-2002}:m mid 1 → 5
  #7: HINCRBY chat:ch:{pm:1001-2002}:m mid 1 → 6     ← Redis 单线程串行化，天然连续
```
**关键认知转换**：会话身份从"**存在某处、需要查出来**"变成"**由参数算出来**"；序号从"**本地变量自增**"变成"**外部仲裁点分配**"。两者都不再需要"记住"任何东西 —— 实例只是无记忆的执行器。

> 这顺手消灭了传统实现最难的并发问题：A、B 同时发第一条消息 → 两实例并发"建房"。本方案**没有"建房"这一步**，并发只是并发 `HINCRBY` 同一 key，Redis 保证一个房间、序号连续。

#### Q2：chat 实例 #3 不知道 B 连在哪台 gateway 上 —— 怎么送到 B？

**不需要知道**，查就行，且任意实例查到的结果都一样：
```java
SessionRegistry.get(redis, roleB)          // → SessionInfo(channelId, gatewayServerId)   1 次 Redis GET
  → GatewayMessage + RpcRoutes.direct(GATEWAY, gatewayServerId)   // DIRECT 到那台 gateway
  → gateway 按 channelId 找到 WebSocket 写回                      // 现成：SessionPushComponent.push()
```
这段逻辑**已存在**（`SessionPushComponent.java:82-122`），gateway 侧 bind 也已接线（`VertxWebSocketServerComponent.java:661`）。私聊在线投递是**开箱可用的无状态能力**。

#### Q3：B 离线，消息谁保管？实例 #3 在推送前挂了，消息丢吗？

```
t0  实例#3 执行 Lua：HINCRBY + XADD(Stream) + XADD(归档)   ← 原子，消息此刻已落 Redis
t1  Lua 返回 mid → game 收到 → 回 ChatSendRs 给 A（A 看到消息发出）
t2  推送 B（B 离线则 push 返回 false，不做任何补偿）
t3  实例#3 崩溃  → 消息在 Stream 里，完好无损

B 上线后：① ChatSessionListRq → 会话列表（未读 = latest_mid - read_mid，水位重算）
         ② 点开会话 ChatHistoryRq(sinceMid=本地最大) → 从 Stream 增量拉取
```
**私聊不需要专门的离线队列 —— Stream 本身就是**。崩在 t0 之前的情况：A 没收到 `ChatSendRs`，客户端用**同一个 `clientMsgId`** 重试，另一实例处理，Lua 幂等分支保证不重复（C8）。

#### Q4：未读数并发递增/丢失怎么办？

**不用递增**。`unread = max(0, meta.mid - read.mid)`：
- `meta.mid` 由 Lua 原子递增（强一致）；`read.mid` 由客户端上报（幂等覆盖写）；
- 旁路的 `HINCRBY chat:unread` 只是**加速缓存**，丢了就丢了，拉会话列表时用上式重算覆盖。

> 把"未读数"从"必须可靠的分布式计数器"（难）降级为"两个值相减"（易），是全案性价比最高的简化。

#### Q5（game 转发后新增）：黑名单/陌生人限制在哪判？A 的 game 服不知道 B 的设置

**按"数据在谁手上"分工**，这是 game 转发方案必须讲清的边界：

| 校验项 | 判定位置 | IO | 理由 |
|---|---|---|---|
| 我是否被禁言 | **game**（PlayerActor 内存/存档） | 0 | 发送方自己的状态 |
| 等级门槛 / VIP | **game** | 0 | 同上 |
| 发言间隔 / 日上限 | **game**（内存 lastChatTime + 日计数） | 0 | 同上，且 PlayerActor 天然串行 |
| 内容长度 / 空白 | **game**（也可 chat 兜底） | 0 | 纯本地 |
| 敏感词 | **chat**（收口一处，热更一处） | 0（进程内 AC） | 避免每个 game 服都装词库 |
| **B 是否拉黑 A** | **chat**（`SISMEMBER chat:block:{B} A`） | 1 次 Redis | **A 的 game 服没有 B 的数据** |
| **B 是否仅接收好友消息** | **chat**（`HGET chat:setting:{B} pmMode`） | 与上一条 pipeline 合并 | 同上 |
| 幂等（重试去重） | **chat**（Lua 内） | 0（并入定序 RTT） | 重试可能落到不同 chat 实例 |

### 4.4 私聊完整时序（标注实例编号）

```
A(客户端)   gateway#1    game(PlayerActor@A)     chat#3(任意实例)    Redis      SessionRegistry  gateway#2   B
   │ 6001      │                │                     │              │             │            │        │
   ├──────────▶├─ direct(GAME) ▶│ ① 内存校验（禁言/等级/间隔/长度）零 IO │             │            │        │
   │           │                │ ② 组装 ChatPublishRq（含权威上下文：  │             │            │        │
   │           │                │    name/portrait/level/allianceId/zoneId）        │            │        │
   │           │                ├─ publish() ────────▶│ ck=pm:A-B（0 IO）│           │            │        │
   │           │                │  (await，虚拟线程   ├─ SISMEMBER block:{B} A ─────▶│（pipeline）│        │
   │           │                │   感知挂起)         ├─ EVALSHA ──────▶│ HINCRBY→mid │            │        │
   │           │                │                     │              │ XADD stream/arch          │        │
   │           │                │◀── ChatPublishRs(mid) ──────────────┤             │            │        │
   │           │◀─ ChatSendRs ──┤ ③ 顺手：任务计数/活跃度（PlayerActor 内）           │            │        │
   │◀─ 乐观落定 ┤                │                     │              │             │            │        │
   │           │                │                     ├─ 旁路: ZADD plist×2 / unread│            │        │
   │           │                │                     ├─ push(B) ────────────────▶ GET session:role:B     │
   │           │                │                     │              │             ├─ DIRECT ──▶├─ 6301 ▶│
（B 离线：push=false，无补偿；B 上线 → 6005 → 6003）
（chat#3 被 kill：已 ACK 消息在 Stream；未 ACK 时 A 用同一 clientMsgId 重试落到 chat#5，幂等）
（game 侧 await 超时 1s + failsafe：chat 不可用时回 SERVICE_UNAVAILABLE，不阻塞玩家 Actor）
```

### 4.5 Checklist 逐条验证（私聊）

| # | 验证 |
|---|---|
| C1 | ✅ 会话身份纯计算、序号靠 Redis、连接位置查 Redis、上下文由入参携带 → 任意实例可处理任意会话 |
| C2 | ✅ 消息在 Lua 内落 Stream 后才回 ACK；未 ACK 由客户端幂等重试 |
| C3 | ✅ 新实例零预热 |
| C4 | ✅ 实例间零通信（归档由消费者组仲裁） |
| C5 | ✅ 本地仅只读敏感词配置（连档案缓存都不需要了） |
| C6 | ✅ 全局 uid 走 Mongo 号段；房间内 mid 走 Redis `HINCRBY` |
| C7 | ✅ 单一定序点 |
| C8 | ✅ `chat:idem:{roleId}:{clientMsgId}` Lua 内幂等 |
| C9 | ✅ 无私聊相关定时任务 |
| C10 | ✅ 各实例配置仅 server-id / port 不同 |

---

## 5. ★ 公共聊天室怎么做无状态

### 5.1 传统有状态实现里的房间对象

```java
// ❌ 传统做法
class PublicRoom {
    long roomId;
    int maxMsgId;                      // ← 内存自增
    Deque<Msg> recent;                 // ← 内存缓冲
    Set<Connection> members;           // ← ★最大的状态：1 万个连接引用
    int onlineCount;
}
```
`Set<Connection> members` 最棘手：它既是业务状态（谁在频道里）又是连接资源（只有持有连接的进程能写）。

### 5.2 ★ 核心判断：「谁在房间里」不搬 Redis，留在 gateway

很多无状态化方案会本能地把成员列表搬进 Redis（`SADD chat:members:{roomId} roleId`）。**本方案明确否决**：

| 把成员列表放 Redis 的代价 | 说明 |
|---|---|
| 写放大 | 每次上线/下线/切频道都写 Redis；万人房上线洪峰 = 1 万次 `SADD` |
| 读放大 | 每条消息读一次万人列表（1 万 × 8B = 80KB × 500 msg/s = 40MB/s 纯浪费） |
| 大 key | 万人 Set 是典型大 key，`SMEMBERS` 阻塞 Redis 单线程 |
| 一致性无解 | 连接异常断开时 Redis 成员残留（靠 TTL/心跳对账永远对不齐） |
| 拿到也没用 | chat 拿到 1 万 roleId 后还要查 1 万次 `SessionRegistry` 才知道往哪推 |

**正确归属**：成员关系是**连接的派生物**，连接物理上在某台 gateway 上 → 成员关系天然属于 gateway 本地。

```
chat（无状态）    ：不持有、不查询、不关心"房间里有谁"。只发一条广播帧。
gateway（连接态） ：本地 RoomSubscriptionTable（ck → Set<ConnectionContext>），随连接生死。
game（上下文权威）：驱动订阅变更（登录全量下发 / 入盟退盟增量），§2.6 补的缺口。
```

**这不是"把状态藏到 gateway"**：
1. gateway 的连接态**无法也不应外置**（TCP 连接不能序列化到 Redis）；无状态化目标是"**业务处理层**无状态"。
2. 订阅表**不需要持久化、不需要迁移、不需要对账**：随连接创建/销毁；gateway 挂了 → 客户端重连到另一台 → game 在 `RoleLogin` 时重新下发订阅，自动重建。
3. 全局视图已由 `SessionRegistry`（Redis）承担。

### 5.3 逐状态点迁移（公共频道）

| # | 状态 | 无状态做法 | 权威载体 | 任意实例都能做的理由 | 崩溃后果 |
|---|---|---|---|---|---|
| W1 | 房间身份 | `ChannelKey.world(zoneId)`（纯计算），**zoneId 由 game 权威提供**（防伪造，§2.6-收益 4） | 无 | 算出同一 key | 无 |
| W2 | 消息序号 | `HINCRBY` | Redis | 同 P2 | 无 |
| W3 | 最近消息 | `XADD ... MAXLEN ~200` | Redis Stream | 同 P3 | 无 |
| W4 | 全量历史 | 归档 → Mongo（7d TTL） | Mongo | 消费者组 | `XAUTOCLAIM` 接管 |
| W5 | **成员关系** | **gateway 本地订阅表**（§5.2），game 驱动更新 | gateway 内存（随连接） | chat 不需要它 —— 只广播 | 客户端重连 + game 重新下发即重建 |
| W6 | 扩散目标 | `RpcRoutes.all(GATEWAY)` → 全部 gateway | etcd（已有） | 任意实例看到同一份 gateway 列表 | 无 |
| W7 | 在线人数 | **不提供精确值**（可选：gateway 低频上报聚合近似值） | — | 精确在线人数需全局强一致，成本不合理 | — |
| W8 | 房间归属 | 无归属 | — | — | 无 |

### 5.4 四个尖锐追问的正面回答

#### Q1：chat 不知道房间里有谁，怎么把消息送到 1 万人？

**两级扇出**：chat 只对"gateway 集合"广播，人的事交给 gateway。
```
chat#3 ── roomBroadcast(ck="wd:1001", cmdId=6301, body) with RouteMode.ALL ──┐
                          （现成：doBroadcast，RpcVertxClientProxyFactory.java:250）
         ┌──────────────┬──────────────┬──────────────┐
         ▼              ▼              ▼              ▼
     gateway#1      gateway#2      gateway#3      gateway#4        （M = 4 次 gRPC）
   subscribers("wd:1001") → 本地遍历写 socket + OutboundCoalescer 合帧
      ×2500          ×2500          ×2500          ×2500            （N = 10000 次本地写）
```
| | 本方案 | 朴素单播（反例） |
|---|---|---|
| chat 侧 Redis 查询 | **0** | 10000 次 |
| gRPC 调用数 | **M=4** | 10000 |
| 网络放大 | O(网关数) | O(在线人数) |

没有该房间订阅者的 gateway，收到帧后成本 = 1 次 map 查找后丢弃。

#### Q2：那 gateway 有订阅表，不是又变成有状态了吗？

是有状态，但**是正确的有状态**：

| | chat 的房间状态（要消灭） | gateway 的订阅表（保留） |
|---|---|---|
| 能否外置 | 能（纯数据） | **不能**（含 TCP 连接引用） |
| 丢失后果 | 消息重号/丢失（**数据错误**） | 客户端重连 + game 重新下发即重建（**无损**） |
| 是否需要迁移 | 扩容要 rebalance | 不需要（连接本来就绑在那台机） |
| 是否阻碍弹性 | 是 | 否（gateway 增删本就靠客户端重连） |

**无状态化的目标从来不是"整个系统零状态"，而是"业务处理层无状态、状态各归其位"**：连接态归 gateway、上下文归 game、热态归 Redis、冷态归 Mongo、计算归 chat。

#### Q3：万人房进频道，1 万个客户端同时拉历史怎么办？

三道闸：① **上线只订阅不拉历史**（玩家点开聊天面板才拉，大部分玩家从不点开）；② 服务端对同 roleId 的历史请求 1s 限流；③ chat 本地只读缓存（`(ck, lastStreamId) → List<Msg>`，TTL 200~500ms，同一批消息被 n 人拉，命中率 60~80%，可随时丢弃不违反 C5）。

#### Q4：500 msg/s 的万人房，客户端会被推爆吗？

三件套（§10.4）：**合并下发**（50ms 窗口聚合为 `BatchChatMsgNtf` → 500 帧/s 降到 20 帧/s）、**降采样**（超阈值按优先级丢弃 + `dropped` 计数提示"消息过快"）、**拉模式兜底**（只推 `ChatHintNtf{ck, latestMid}` ~20B）。

> 世界频道的正确取舍是"**即时性 > 完整性**"：允许丢弃，不允许卡顿。私聊反之（完整性优先，所以有离线补齐）。这是产品语义差异，不是技术妥协。

### 5.5 公共频道完整时序

```
A(客户端)  gateway#1   game(PlayerActor@A)     chat#7(任意实例)   Redis     gateway#1..M   其他客户端
   │ 6001     │              │                      │             │            │            │
   ├─────────▶├─ direct(GAME)▶│ ① 内存校验 + 权威 zoneId 填充        │            │            │
   │          │              ├─ publish(ChatPublishRq) ──────────▶│            │            │
   │          │              │  (await)             ├─ 敏感词(进程内 AC，0 IO)   │            │
   │          │              │                      ├─ EVALSHA ──▶│ HINCRBY→1043            │
   │          │              │                      │             │ XADD stream/arch        │
   │          │              │◀── ChatPublishRs(1043) ────────────┤            │            │
   │          │◀─ ChatSendRs ┤ ② 顺手：发言任务计数                 │            │            │
   │◀─乐观落定 ┤              │                      ├─ roomBroadcast(RouteMode.ALL) ───────▶│
   │          │              │                      │             │  订阅表扇出+合帧 ├─ 6301/6302 ▶│
（chat#7 被 kill：下一条由 chat#2 处理，mid 从 Redis 水位继续，不重号）
```

### 5.6 玩家上下文：由 game 转发携带（原「档案快照」方案已删除）

```protobuf
// ChatPublishRq 内的发送者上下文（game 侧从 PlayerActor 内存直接填充，权威且零 IO）
message ChatSenderContext {
    int64  role_id     = 1;
    string name        = 2;   // 发言当时的昵称快照（也是正确的产品语义：历史消息显示当时的名字）
    string portrait    = 3;
    int32  frame       = 4;
    int32  camp        = 5;
    int32  level        = 6;
    int64  alliance_id = 7;   // 联盟频道寻址依据（权威，客户端无法伪造）
    string alliance_tag= 8;
    int32  zone_id     = 9;   // 世界频道寻址依据（权威）
    bool   gm          = 10;  // GM 标记（系统公告 / 特殊样式）
}
```

| 对比 | 原方案（gateway 直连） | 本方案（game 转发） |
|---|---|---|
| 昵称来源 | `chat:profile:{roleId}` Redis + chat 本地 60s 缓存 | **入参**（PlayerActor 内存） |
| 需要的组件 | `ChatProfileCache` 类 + game 登录时写 Redis | **无** |
| 每条消息 IO | miss 时 1 次 Redis GET | **0** |
| allianceId 来源 | 客户端上报（❌ 可伪造）或反查 game | **入参（权威）** |
| zoneId 来源 | 客户端上报（❌ 可伪造） | **入参（权威）** |
| 风险 | 档案过期 → 显示"玩家1234" | **无** |

> GM / 系统公告 / 跨服等**不经 game** 的调用方，自行填充 `ChatSenderContext`（系统昵称 + `gm=true`）。接口契约是"上下文由调用方提供"，不绑定 game。

#### 5.6.1 遗留缺口：私聊会话列表要显示「对方昵称」（决策 6 的真实落点）

发送方上下文由 game 携带解决了 99% 的场景，但有**一个 game 携带不了**：`ChatSessionListRs` 需要 `peer_name`/`peer_portrait` —— **A 的 game 服不携带 B 的信息，且 B 可能离线**。三种解法：

| 方案 | 做法 | 代价 | 判定 |
|---|---|---|---|
| a · 从最后一条消息取 | 消息里有 `rn`（senderName） | 最后一条是 A 自己发的时就拿不到 B 的昵称 | ❌ 不完备 |
| b · **会话 meta 双方昵称快照** | `chat:ch:{pm:A-B}:m` Hash 增加 `n1/p1/f1`（min 侧）与 `n2/p2/f2`（max 侧），**`HSET` 并入已有的定序 Lua**（发言者在哪侧就更新那侧）；同时存 `lc`（最后一条摘要） | **0**（无额外 key、无额外 RTT） | ⭐ **已定（D20）** |
| c · 独立 `chat:profile:{roleId}` + game 登录时写 | 单独 key + 登录写入 | 多 1 个 key + 1 次登录写 + 过期风险（显示"玩家1234"） | ❌ 不需要 |

**b 的附带收益（比省一个 key 更重要）**：`lc` 摘要 + `n*/p*` 昵称都在 meta 里 →
```
拉会话列表 = ZREVRANGE chat:plist:{roleId} 0 49        （1 次）
           + pipeline HMGET 各会话 meta                （1 次 pipeline）
           + 与 chat:read:{roleId} 相减得未读          （1 次）
→ 完全不碰 Stream。原本需要「N 次 XREVRANGE 取最后一条」，现在降为 3 次往返。
```

**若后续需要"任意玩家昵称"**（如 GM 后台按 roleId 反查、举报取证）：查 Mongo 消息的 `rn` 字段即可，仍不需要 profile key。**当前 22 项功能矩阵（§11.3）无此场景** —— 好友/联盟成员列表由 game 下发时自带昵称。

---

## 6. 统一抽象：`ChannelKey` 寻址模型

### 6.1 模型

```
ChannelKey = (kind: ChannelKind, scopeId: String)

Redis（{} 内为 Cluster hash tag：meta 与 stream 同 slot（Lua 多 key 前提），不同频道分散到不同 slot）：
  meta   : chat:ch:{<kind>:<scopeId>}:m    Hash
           mid（水位）/ lts（最后消息时间）/ cts（创建时间）/ ver
           lease（租约持有者 "nodeId:epoch"，§9.1）/ lc（最后一条摘要，40 字符）
           私聊追加：n1,p1,f1（min 侧昵称/头像/头像框）· n2,p2,f2（max 侧）  ← §5.6.1-b
  stream : chat:ch:{<kind>:<scopeId>}:s    Stream  —— 最近 N 条热态消息

Mongo（冷态，统一集合 chat_msg，ck 字段区分频道）：
  { _id:<全局uid>, ck:"<kind>:<scopeId>", mid:<房间内序号>, r:<senderRoleId>, rn:<senderName>,
    c:<content>, t:<msgType>, ts:<chatTime>, e:{<extra>}, expireAt:<Date> }
```

### 6.2 频道策略表（**新增频道 = 加一行**）

| ChannelKind | code | scopeId | 寻址依据来源 | 扩散 | 热态 | Mongo | 限流 | 订阅 |
|---|---|---|---|---|---|---|---|---|
| `WORLD` | `wd` | `zoneId` | **game 上下文（权威）** | 广播帧 | 200 | 7d | 10s/条 | 登录时 game 下发 |
| `REGION`（预留） | `rg` | `zoneId-regionId` | game（区服） | 广播帧 | 100 | 3d | 5s/条 | 预留，不随位置变化 |
| `ALLIANCE` | `al` | `allianceId` | **game 上下文（权威）** | 广播帧 | 200 | 30d | 3s/条 | 入盟/退盟时 game 下发 |
| `PRIVATE` | `pm` | `min-max` | 客户端传对方 roleId + game 填自己 | 双方单播 | 100 | 30d | 1s/条 | 无 |
| `SYSTEM` | `sy` | `zoneId` | GM / game | 全网关广播（不过滤） | 50 | 不落库 | GM | 强制 |
| `CROSS`（预留） | `cs` | `groupId` | game / 跨服调度 | 跨 group 广播 | 200 | 7d | 10s/条 | 显式 |

```java
// chat/.../channel/ChannelKind.java
public enum ChannelKind {
    WORLD   ("wd", Fanout.BROADCAST,      200,  7L*86400, 10_000L, false),
    REGION  ("rg", Fanout.BROADCAST,      100,  3L*86400,  5_000L, false),
    ALLIANCE("al", Fanout.BROADCAST,      200, 30L*86400,  3_000L, false),
    PRIVATE ("pm", Fanout.UNICAST_PAIR,   100, 30L*86400,  1_000L, true),
    SYSTEM  ("sy", Fanout.BROADCAST_ALL,   50, 0,              0L, false),
    CROSS   ("cs", Fanout.BROADCAST,      200,  7L*86400, 10_000L, false);
    // code / fanout / hotSize / retainSeconds / rateIntervalMs(兜底) / offlineDeliver
    public enum Fanout { BROADCAST, BROADCAST_ALL, UNICAST_PAIR }
}

// chat/.../channel/ChannelKey.java
public record ChannelKey(ChannelKind kind, String scopeId) {
    private String tag()      { return kind.code() + ":" + scopeId; }
    public String metaKey()   { return "chat:ch:{" + tag() + "}:m"; }
    public String streamKey() { return "chat:ch:{" + tag() + "}:s"; }
    public String canonical() { return tag(); }

    public static ChannelKey world(int zoneId) { return new ChannelKey(ChannelKind.WORLD, String.valueOf(zoneId)); }
    public static ChannelKey alliance(long id) { return new ChannelKey(ChannelKind.ALLIANCE, String.valueOf(id)); }
    public static ChannelKey system(int zoneId){ return new ChannelKey(ChannelKind.SYSTEM, String.valueOf(zoneId)); }

    /** 私聊：确定性寻址（小 id 在前），双方任意一侧计算结果相同（§4.3-Q1） */
    public static ChannelKey privateChat(long a, long b) {
        long lo = Math.min(a, b), hi = Math.max(a, b);
        if (lo == hi) throw new IllegalArgumentException("不能与自己私聊: " + a);
        return new ChannelKey(ChannelKind.PRIVATE, lo + "-" + hi);
    }
    /** 私聊：发送者在 min/max 的哪一侧 —— 决定昵称快照写 n1 还是 n2（§5.6.1-b） */
    public int sideOf(long roleId) {
        int dash = scopeId.indexOf('-');
        return scopeId.regionMatches(0, String.valueOf(roleId), 0, dash) ? 1 : 2;
    }
    /** 私聊：取对方 roleId（会话列表 / 单播扩散用） */
    public long peerOf(long roleId) {
        int dash = scopeId.indexOf('-');
        long lo = Long.parseLong(scopeId.substring(0, dash));
        long hi = Long.parseLong(scopeId.substring(dash + 1));
        return roleId == lo ? hi : lo;
    }
    /** 反解（内部/GM）：code 查表 + scopeId 白名单正则 ^[0-9A-Za-z_-]{1,48}$（防 key 注入，§15-N1） */
    public static ChannelKey parse(String canonical) { ... }
}
```

> **为什么 code 用两字母**：key 长度直接吃内存与网络；`wd`/`pm` 比 `WORLD`/`PRIVATE` 省 60% key 字节。**code 一旦上线永不变更**。

### 6.3 私聊会话标识的三种方案（决策依据）

| 方案 | 标识 | 首发 IO | 并发创建风险 | 改动 | 判定 |
|---|---|---|---|---|---|
| **A · 确定性 key** | `pm:{min}-{max}` | **0** | **不存在** | `key=String chatKey` | ⭐ **推荐** |
| B · Redis 索引 + 号段 | `long proomId` | 1~2 次 | 需 `SETNX` 抢占 | 无 DSL 改动 | 备选 |
| C · 64 位哈希 | `hash64(min-max)` | 0 | **碰撞**（10⁹ 会话 ~2.7%） | 无 | ❌ 否决 |

推荐 A：零 IO 定位、天然幂等、协议更干净（客户端永不需要 proomId）、Mongo 字符串 `_id` 与 `MongoShardRouter.shardOf`（`:89` 用 `hashCode()`）完全兼容、跨服私聊零额外设计。

---

## 7. 统一读写路径

### 7.1 写路径：一次 Lua 完成 8 件事（私聊与公共频道共用同一脚本、同一 SHA）

```lua
-- chat/src/main/resources/lua/chat_publish.lua
-- KEYS[1]=<meta> KEYS[2]=<stream> KEYS[3]=chat:rate:{roleId}:{kindCode}（兜底层）
-- KEYS[4]=chat:mute:{roleId}（兜底层） KEYS[5]=chat:idem:{roleId}:{clientMsgId} KEYS[6]=chat:arch
-- ARGV: 1=now 2=rateIntervalMs(0=跳过，game 已校验时传 0) 3=hotSize 4=metaTtlMs
--       5=roleId 6=content 7=msgType 8=extraJson 9=idemTtlMs 10=ck 11=uid
--       12=leaseToken("nodeId:epoch"，空串=无租约) 13=presetMid(租约模式的本地号，0=让 Redis 分配)
--       14=side(私聊 1/2；0=非私聊) 15=senderName 16=portrait 17=frame
local now = tonumber(ARGV[1])

-- ① 幂等（客户端重投；C8）—— 不可省，重试可能落到别的 chat 实例
local dup = redis.call('GET', KEYS[5])
if dup then return {0, tonumber(dup), 'DUP'} end

-- ② 禁言兜底（game 通道已在内存校验过；此处只防非 game 调用方）
local mute = redis.call('GET', KEYS[4])
if mute and tonumber(mute) > now then return {-1, 0, 'MUTED'} end

-- ③ 限流兜底（同上；ARGV[2]=0 时整段跳过 → game 通道省一个命令）
if tonumber(ARGV[2]) > 0 then
  if redis.call('SET', KEYS[3], '1', 'NX', 'PX', ARGV[2]) == false then
    return {-2, 0, 'RATE_LIMITED'}
  end
end

-- ④ 定序：唯一定序点，房间内严格单调（C6/C7）
--    租约模式（决策 8，§9.1）：校验 epoch fencing 后用本地预扣号；旧 owner 一律拒写
local mid
if ARGV[12] ~= '' then
  if redis.call('HGET', KEYS[1], 'lease') ~= ARGV[12] then
    return {-3, 0, 'FENCED'}                       -- 调用方丢弃本地段，退化为逐条模式
  end
  mid = tonumber(ARGV[13])
else
  mid = redis.call('HINCRBY', KEYS[1], 'mid', 1)   -- 逐条定序（默认路径）
end
redis.call('HSET', KEYS[1], 'lts', now, 'lc', string.sub(ARGV[6], 1, 40))   -- lc=会话列表摘要
redis.call('HSETNX', KEYS[1], 'cts', now)

-- ⑤ 私聊：双方昵称快照（§5.6.1-b；零额外 key、零额外 RTT）
if tonumber(ARGV[14]) > 0 then
  local s = ARGV[14]
  redis.call('HSET', KEYS[1], 'n'..s, ARGV[15], 'p'..s, ARGV[16], 'f'..s, ARGV[17])
end
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[4]))

-- ⑥ 入热态 Stream（近似裁剪，O(1)）
redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[3], '*',
        'mid', mid, 'r', ARGV[5], 'rn', ARGV[15], 'c', ARGV[6], 't', ARGV[7],
        'e', ARGV[8], 'ts', ARGV[1], 'u', ARGV[11])
redis.call('PEXPIRE', KEYS[2], tonumber(ARGV[4]))

-- ⑦ 归档投递（至少一次；retainSeconds=0 的频道不传 KEYS[6] 即跳过）
redis.call('XADD', KEYS[6], '*', 'ck', ARGV[10], 'mid', mid, 'u', ARGV[11],
        'r', ARGV[5], 'rn', ARGV[15], 'c', ARGV[6], 't', ARGV[7], 'ts', ARGV[1], 'e', ARGV[8])

-- ⑦ 幂等占位
redis.call('SET', KEYS[5], mid, 'PX', tonumber(ARGV[9]))
return {1, mid, 'OK'}
```

**IO 账（每条消息）**：Redis **1 次 RTT**；Mongo 1/1000 次（uid 号段摊薄）+ 1/200 次（归档微批）；gRPC = 1（game→chat）+ M（chat→gateway）。

> **game 转发带来的简化**：②③ 在 game 通道下退化为"兜底"（`ARGV[2]=0` 时 ③ 整段跳过），发送方侧校验已在 PlayerActor 内存零 IO 完成（§4.3-Q5）。

### 7.2 读路径（拉历史 / 进频道 / 补洞）

```
① chat 本地只读缓存命中（(ck,lastStreamId) 版本一致）→ 0 IO       命中率 60~80%
② AsyncLoadCache 在途去重（同 (ck, 归一化页) 的并发请求合并为 1 次）  ← 防惊群，§10.6.5 复用现成设施
③ XREVRANGE <stream> + - COUNT limit                            → 1 次 RTT
④ 热态最老 mid > sinceMid+1（洞在 Stream 之外）→ 回落 Mongo：
   db.chat_msg.find({ck, mid:{$gt:sinceMid}}).sort({mid:1}).limit(limit)
   索引：{ck:1, mid:1}（§13.5）
⑤ 热态为空但 Mongo 有数据 → SET chat:rebuild:{ck} NX PX 10000 单飞重建 Stream
   抢不到锁的实例直接返回 Mongo 结果（不写 Stream），避免 N 份重复 XADD
```
**游标用房间内序号 `mid`**（连续单调）→ 客户端能**检测缺口**（收到 108 但本地最大 104 → 缺 105~107，**精确补洞而非全量重拉**）。这是"至少一次 + 客户端幂等"模型下客户端能自愈的根本，也是防补洞风暴的基础（§10.6.4）。

**会话列表读路径**（§5.6.1-b 优化后，3 次往返，完全不碰 Stream）：
```
① ZREVRANGE chat:plist:{roleId} 0 49 WITHSCORES      → 最近 50 个会话（按时间倒序）
② pipeline HMGET chat:ch:{pm:...}:m mid lc n1 p1 n2 p2 …（50 个 key 一次 pipeline）
                                                      → 水位 + 摘要 + 对方昵称快照
③ HGETALL chat:read:{roleId}                          → 已读位点
未读 = max(0, mid - readMid)   对方昵称 = 按 sideOf(自己) 取另一侧的 n*/p*
```

> 拉历史/会话列表/已读上报同样经 game 转发（统一入口、统一鉴权），game 侧只做"透传 + roleId 填充"，不做业务判断。

### 7.3 扩散路径（三种 Fanout，全部不经 game）

| Fanout | 用于 | 实现 | 成本 |
|---|---|---|---|
| `BROADCAST` | WORLD / ALLIANCE / REGION | `roomBroadcast` + `RpcRoutes.all(GATEWAY)` → gateway 查订阅表扇出 | chat 侧 0 Redis，gRPC M 次 |
| `BROADCAST_ALL` | SYSTEM | 同上，gateway **不查订阅表**，对全部已登录连接下发 | 同上 |
| `UNICAST_PAIR` | PRIVATE | 接收方：`SessionPushComponent.push(peer, ...)`；发送方：沿 `ChatPublishRs` → game → 客户端回执 | 1 次 Redis GET + 1 次 DIRECT gRPC |

**为什么下行不经 game**：经 game 会二次占用 PlayerActor 时间片（对接收方而言是"被动推送"，无任何业务联动价值），且多一跳延迟。**上行经 game（要上下文与联动）、下行绕 game（纯管道）** 是本方案的刻意不对称。

**回执与推送的关系**：发送方**不等**广播帧回到自己。`ChatSendRs` 直接带 `mid`，客户端**本地乐观插入**；广播帧带 `excludeRole=发送者` 让网关跳过，客户端再按 `(ck, mid)` 去重兜底（双保险）。

### 7.4 归档路径（Redis → Mongo）

- `chat:arch` Stream + 消费者组 `arch-cg`，每个 chat 实例作为一个 consumer（`XREADGROUP` + `XACK`）。
- **唯一允许"实例间协作"的地方**，但由 Redis 消费者组仲裁 —— 无需选主，不破坏 C4；实例增删自动重分配；崩溃 pending 由 `XAUTOCLAIM` 接管。
- Mongo：200 条 / 50ms 微批 `insertMany`；`_id = 全局 uid` → 重复投递靠唯一约束天然幂等。
- 房间元数据：定期把 `meta` 水位写回 Mongo `chat_room`（此时已退出关键路径）。

### 7.5 冷启动与重建（C3）

新实例启动只做三件事：连 Redis、连 Mongo、注册 etcd。**零数据预热**。

| 数据 | 重建来源 | 时机 |
|---|---|---|
| 房间水位 `mid` | Mongo `chat_room.maxMsgId` + **安全跳跃**（+ 归档窗口条数上界） | 首次访问该房间 `HSETNX` 兜底 |
| 热态 Stream | Mongo `chat_msg`（`{ck:1,mid:1}` 取最近 N 条）→ `XADD` 重建 | 首次 `XREVRANGE` 空且 Mongo 有数据 |
| 会话列表 / 未读 | 从 Stream / meta 水位重算（派生） | 拉取时 |
| gateway 订阅表 | **game 在 `RoleLogin` 时全量下发** | 客户端重连 |
| 限流 / 幂等 | 无需重建 | — |

> **重号防护**：水位重建必须**向上跳跃**（`max(mongoWatermark + SAFETY_GAP, 现值)`）。宁可跳号，不可重号。

---

## 8. Redis key 总表 + 容量估算

| Key | 类型 | 内容 | TTL | 用于 |
|---|---|---|---|---|
| `chat:ch:{<kind>:<scope>}:m` | Hash | `mid`/`lts`/`cts`/`ver` | 按 kind | 全部频道（水位=定序点） |
| `chat:ch:{<kind>:<scope>}:s` | Stream | 最近 N 条（`MAXLEN ~`） | 按 kind | 全部频道（热态读） |
| `chat:plist:{roleId}` | ZSET | member=对方 roleId, score=lastMsgTime | 30d | 私聊会话列表（裁剪 100） |
| `chat:read:{roleId}` | Hash | ck → 已读 mid | 30d | 已读位点 |
| `chat:unread:{roleId}` | Hash | ck → 未读数（**加速缓存**，可重算） | 30d | 未读（§4.3-Q4） |
| `chat:blk:{roleId}` | Hash | `v`=版本 / `m:{target}`=成员（版本化 + 墓碑，doc/45） | 30d | 私聊黑名单热态缓存（接收方侧，§4.3-Q5；权威在 Mongo `chat_block` 集合，doc/45 已实施） |
| `chat:setting:{roleId}` | Hash | `pmMode` 等 | 30d | 陌生人限制 |
| `chat:rate:{roleId}:{kindCode}` | String | 最小间隔占位（**兜底层**） | 间隔 | 非 game 通道限流 |
| `chat:mute:{roleId}` | String | 禁言到期（**兜底层**） | 至到期 | 非 game 通道 |
| `chat:idem:{roleId}:{clientMsgId}` | String | → mid | 120s | 幂等 |
| ~~`chat:lease:{ck}`~~ | — | **不用独立 key** —— 租约存 meta 的 `lease` 字段（与水位同 slot，可单次 Lua 原子校验，§9.1） | — | 租约批量定序 |
| `chat:arch` | Stream | 归档队列（消费者组 `arch-cg`） | ACK 裁剪 | 归档 |
| `chat:rebuild:{ck}` | String | Stream 从 Mongo 重建的单飞锁 | 10s | 防冷启动惊群（§10.6.5） |
| `session:role:{roleId}` | String | `channelId\|gatewayServerId\|bindTime` | 24h | **已有**（`SessionCacheKeys`） |
| ~~`chat:profile:{roleId}`~~ | — | **不需要**（发送方上下文由 game 携带；对方昵称走 meta 快照，§5.6.1 / §20.1） | — | — |

**容量估算**（1 万在线、10 个频道、平均 2 msg/s/人）：
- 热态 Stream：10 × 200 × 300B ≈ 600KB
- 私聊房：5 万活跃会话 × (meta 200B + Stream 100×300B) ≈ 1.5GB（**主要占用**，热态调到 50 条可降至 750MB）
- 会话列表/未读/已读/黑名单：1 万 × ~2KB ≈ 20MB
- 幂等/限流：短 TTL 自清，< 1MB
- **总计 ~1.5GB**（4GB 实例充裕；瓶颈是 QPS 而非容量）

---

## 9. 关键设计决策（ADR）

| # | 决策点 | 候选 | 结论 | 理由 |
|---|---|---|---|---|
| D1 | 热态权威放哪 | Redis / Mongo / 粘性内存 | **Redis** | Mongo 单文档 `$inc` 定序 1~3ms 且是写热点；粘性内存违反 C1/C3 |
| D2 | 定序方式 | 逐条 `HINCRBY` / 租约批量 / 雪花 | ✅ **逐条 + 租约批量（本期实现，默认关闭灰度开）** | 雪花无法给"房间内连续序号"（客户端补洞需要）；租约把 Redis QPS 从 O(msg) 降到 O(lease)（§9.1）。决策 8 已定本期做 |
| D3 | 热态结构 | Stream / ZSET / List | **Stream** | 原生 `MAXLEN ~`、原生消费者组（归档复用）、entry-id 可作缓存版本号 |
| D4 | 公共频道扩散 | 逐个单播 / Redis pub-sub / **广播帧 + 网关扇出** | **广播帧** | 单播 O(N) 不可接受；pub-sub 需 gateway 订阅 Redis（新依赖+可靠性弱）；广播帧复用现成能力 |
| D5 | 成员关系放哪 | Redis Set / **gateway 本地** | **gateway 本地** | §5.2 五条代价 |
| D6 | 私聊会话标识 | 确定性 key / 号段 / 哈希 | **确定性 key** | §6.3 |
| D7 | chat 路由策略 | round_robin / consistent_hash / direct | **round_robin 默认；租约开启时 consistent_hash(ck)** | round_robin 是无状态的直接收益；亲和只影响租约命中率（性能），不影响正确性 |
| D8 | 一致性语义 | 恰好一次 / 至少一次+幂等 | **至少一次+幂等** | 写侧 `chat:idem:*`，归档侧 Mongo `_id` 唯一约束 |
| D9 | chat 本地缓存 | 全去掉 / 留只读 | **留只读（仅消息副本）** | 不违反 C5（可随时丢弃）；**硬约束：禁止参与写路径、禁止作为定序依据** |
| **D10** | **接入路径** | gateway 直连 / **game 转发** | ✅ **game 转发（已定）** | **§2.6：7 项收益（含 3 处原方案缺陷修复）vs 4 项可控代价** |
| **D11** | **玩家上下文来源** | Redis 档案快照 / **game 转发携带** | **game 携带** | 零 IO + 权威防伪造 + 删掉一整套组件（§5.6） |
| **D12** | **发言回执方式** | game 立即回（不等 chat）/ **game await chat 结果再回** / chat 经 gateway 直回 | **game await 后回** | 立即回会"先显示后消失"（敏感词拒绝）；chat 直回则 game 无法感知结果（丢失任务联动）。PlayerActor 是虚拟线程，`Future.await` 感知挂起不阻塞载体线程（`DeployVerticleOptions:18`）；配 `timeout=1000ms` + `failsafe` 防长挂 |
| **D13** | **gateway 订阅表由谁驱动** | gateway 自主（bind 后）/ **game 下发** | **game 下发** | gateway 不知道 zoneId（只有 gameServerId）、完全不知道 allianceId；且入盟/退盟必须由 game 驱动（§2.6-设计缺口） |
| D14 | 校验分工 | 全在 chat / **发送方侧 game + 接收方侧 chat** | **分工** | 按"数据在谁手上"划分（§4.3-Q5） |
| D15 | 敏感词放哪 | game 各服 / **chat 收口** | **chat** | 避免每个 game 服装词库；热更一处（Groovy/Hotfix） |
| D16 | 消息 body 编解码 | 解 JSON 再重编 / **透传 bytes** | **透传 bytes** | AGENTS.md §1.3「proto 直传」；gateway 零解码 |
| D17 | `ChatDataActor` 去留 | 删除 / **降级为归档 Actor** | **降级更名 `ChatArchiveActor`** | 保留字段级 `$set` 用于元数据归档，但移出关键路径 |
| D18 | 未读数 | 可靠计数器 / **水位重算** | **水位重算** | §4.3-Q4 |
| D19 | Redis 部署形态 | 单实例 / 主从+哨兵 / Cluster | ✅ **线上主从 + 哨兵；开发环境单实例**（key 已带 hash tag，可平滑升 Cluster） | 容量 ~1.5GB，瓶颈在 QPS。开发环境复用现有 `192.168.0.104:6379`；线上 `redis.sentinel.*` 配置分环境 |
| **D20** | **私聊「对方昵称」来源** | 独立 `chat:profile` key / **会话 meta 双方昵称快照** / 从最后一条消息取 | ✅ **meta 快照（`n1/p1/f1`、`n2/p2/f2`）** | 零额外 key、零额外 RTT（并入定序 Lua）、不会过期错乱；顺带存 `lc` 摘要 → **会话列表只需 ZSET + HMGET，完全不碰 Stream**（§5.6 / §20.1） |
| **D21** | **同步风暴防护** | 事后扩容 / **五级降级预案 + 复用框架现成设施** | ✅ **五级降级**（§10.6.7） | 5 类风暴中 S1/S2/S4/S5 的大头由框架现成设施兜住（`OutboundCoalescer`/限流三件套/`AsyncLoadCache`/微批）；唯一缺口 S3 补洞风暴靠协议 + 客户端纪律（§10.6.4） |

### 9.1 房间租约批量定序（决策 8：**本期实现**，默认 `chat.lease.enabled=false` 灰度开启）

**目标**：把"每条消息 1 次 Redis RTT"降为"每 K 条 1 次"。

**租约存放在 meta 的 `lease` 字段（不用独立 key）** —— 这样租约与水位 `mid` 同 Hash、同 slot，`chat_lease.lua` 与 `chat_publish.lua` 都能在**单次 Lua 内原子校验 + 使用**，不存在"租约与水位分属两个 slot 无法原子判定"的问题。

```
① 实例 X 取租约（chat_lease.lua，1 次 RTT）：
   token = nodeId .. ":" .. epoch                    -- epoch 用 Redis TIME 生成，单调
   HSETNX <meta> lease token                          -- 抢占；已有持有者且未过期则失败
   成功 → segStart = HINCRBY <meta> mid K             -- 原子预扣 K 个号
          HPEXPIRE <meta> 5000 FIELDS 1 lease         -- Redis 7.4+；低版本用 lease_exp 字段 + now 比较
          返回 (token, segStart-K+1, segStart)
   失败 → 返回 nil，调用方走逐条模式（不阻塞用户）
② X 本地维护 (token, nextMid, segEnd)，逐条本地分配 mid（零 IO）
③ 写 Stream 时携带 token（chat_publish.lua ARGV[12]）：
   HGET <meta> lease ≠ token → 返回 FENCED（-3）
   → X 丢弃本地段 + 清理本地租约缓存，退化为逐条 HINCRBY 重试一次（正确性优先）
④ 段用尽或到期前 1.5s 续约（HSET lease 同 token + 续期 + 再预扣 K）
⑤ 优雅停机：HDEL <meta> lease，剩余段作废（跳号，可接受）
```

**正确性**：唯一性由 `HINCRBY` 原子预扣保证（任意两 owner 的段不重叠）；有序性由 epoch fencing 保证（旧 owner 写入被拒）；活性由 5s 租约到期保证。**失败模式是"性能退化"而非"数据错误"** —— 这是它能安全灰度开启的根本原因。

**配套**：开启时把 chat 路由从 `round_robin` 切到 `consistent_hash(ck)`（D7，现成 `ConsistentHashRouteStrategy`）→ 同频道落同实例，租约命中率接近 100%。路由漂移只损失性能（一次租约切换），不损失正确性。

**收益**：K=64 时热房间定序 QPS 降 64 倍（10 个万人房 × 500 msg/s = 5000 → 78）；单实例吞吐 8k → 30k msg/s。

**灰度步骤**：① 灰度环境开启 + 压测场景 1（mid 严格连续）+ 场景 3（kill 实例）；② 观察 `ChatMetric.LEASE_ACQUIRE{result=fenced}` 应接近 0；③ 线上按频道类型逐步开（先 `WORLD`，最后 `PRIVATE`）。

---

## 10. 性能设计与预算

### 10.1 单条消息资源账（含 game 转发一跳）

| 阶段 | 耗时（内网 P50） |
|---|---|
| gateway 上行解析 + 限流 | 5~20μs（现成 `CodecUtil` / `MessageRateLimiter`） |
| gateway → game（gRPC cast） | 0.15~0.3ms |
| **game 侧处理**（内存校验 + 组装上下文） | **10~40μs**（PlayerActor 内存，零 IO） |
| **game → chat（gRPC，await）** | **0.15~0.3ms**（新增的一跳） |
| chat Pipeline（敏感词 AC + 长度，纯本地） | 10~50μs |
| chat 定序（`EVALSHA`） | **0.2~0.4ms**（逐条）/ ≈0 摊薄（租约） |
| chat → gateway（`roomBroadcast` ×M，并行） | 0.15~0.3ms |
| gateway 扇出（本地 map + n 次 write + 合帧） | n × ~2μs |
| **端到端 P50** | **~1.0~1.5ms**（P99 目标 ≤ 30ms） |

### 10.2 吞吐推导

| 模式 | 瓶颈 | 单 chat 实例 | 集群上限 |
|---|---|---|---|
| 逐条定序 | Redis RTT / 单线程 ~10w ops/s | **≥ 8k msg/s** | ~10w msg/s（Redis 定序） |
| 租约（K=64） | 本地 CPU（序列化 + 帧构造） | **≥ 30k msg/s** | ~640w msg/s（理论） |
| gateway 扇出 | socket write + 合帧 | 单 gateway ≥ 5w msg-fanout/s | — |

**game 侧成本核算**（是否会拖累主链路）：
```
1 万在线 × 世界频道 10s/条限流 → 单玩家 0.1 msg/s → 全服 ~1000 msg/s
分散到 1 万个 PlayerActor：每个 Actor 每 10s 处理 1 次转发，单次挂起 ~0.5~1ms
占用比例 ≈ 0.01% 的 Actor 时间片  → 可忽略
```
**硬约束**：chat consumer `timeout=1000ms` + `cluster=failsafe`；超时即回 `SERVICE_UNAVAILABLE`，绝不长时间挂住玩家 Actor。

### 10.3 五个性能手法

1. **Lua 合并往返**：7 个逻辑操作压成 1 次 RTT。禁止"先 GET 判断再 SET"。
2. **上下文入参化**（game 转发）：消灭每条消息的档案查询。
3. **两级扇出**：网络放大 O(N) → O(M)。
4. **proto bytes 透传**：全链路零 JSON 中转。
5. **微批归档**：Mongo 写 O(msg) → O(msg/200)。
（+ 可选第 6 项：租约批量定序，§9.1）

### 10.4 热房间专项

| 问题 | 解法 |
|---|---|
| 单频道定序热点 | 租约批量（§9.1）；按 `scopeId` 拆子频道 |
| 扇出洪泛（1 万人 × 500 msg/s） | ① 合并下发 50ms 窗口（`BatchChatMsgNtf`）；② 降采样 + `dropped` 计数；③ `ChatHintNtf` 拉模式兜底 |
| Stream 内存膨胀 | `MAXLEN ~N` 近似裁剪 + key TTL |
| 大 key | 禁止全量成员 Set（§5.2） |

### 10.5 压测方案（复用现成 `benchmark/`）

1. **定序压测**：N 客户端并发向同一频道发言 → 校验 mid 严格连续无重复。
2. **扩散压测**：1 频道 × 1 万模拟连接 → P99 到达延迟 + gateway CPU。
3. **弹性压测**：压测中途 kill 一个 chat 实例 + 新增一个 → 零错误、零丢失、mid 无重号（C2/C3）。
4. **（新增）game 侧影响压测**：聊天压测同时跑登录与其他 game 主链路 → 校验 game 主链路 P99 无明显劣化（验证 §10.2 的时间片核算）。
5. **（新增）风暴压测**：§10.6 的 5 类风暴逐类构造（详见 §10.6.8）。

---

### 10.6 ★ 同步风暴防护（5 类风暴 + 框架现有兜底）

#### 10.6.0 先说结论：公共频道允许丢，所以风暴好兜

| | 公共/系统频道 | 私聊 |
|---|---|---|
| 完整性要求 | **弱**（丢几条无感） | **强**（mid 缺口可自愈补齐） |
| 可丢弃性 | **可丢、可降采样、可切拉模式** | 不丢，靠 Stream + mid 补洞 |
| 兜底手段 | **丢弃 / 合并 / 降采样 / 拉模式 / 限流** | 精确补洞 |

**所以聊天风暴的解法主线是"用产品语义换系统稳定"**：公共频道即时性 > 完整性，私聊完整性 > 即时性（靠 Stream + mid 补洞而非靠实时推送保证）。这条原则决定了下面每一类风暴的处理方式。

#### 10.6.1 风暴类型总览

| # | 风暴 | 触发场景 | 无防护后果 | 框架现有兜底 | 本方案新增 |
|---|---|---|---|---|---|
| **S1** | **扩散风暴**（下行推送） | 万人房 500 msg/s | 500 万 write/s，gateway CPU 打满、客户端卡死 | ✅ `OutboundCoalescer`（出向合帧）<br>✅ 慢玩家精确断连 | 两级扇出 O(M) + `BatchChatMsgNtf` 窗口聚合 + 降采样 + 拉模式 |
| **S2** | **上行洪峰** | BOSS 出现/GM 公告后集体刷屏 | chat 定序 QPS 打满、Redis 单线程饱和 | ✅ `MessageRateLimiter` + `SlidingWindowCounter` + `IpQuotaGuard` + `RateLimitConfig`（外部化） | game 内存限流（零 IO，天然串行）+ Lua `SET NX PX` 兜底 + 日上限 |
| **S3** | **补洞风暴**（重连惊群） | 网关重启 / 断网恢复 → 上万客户端同时拉历史 | Redis `XREVRANGE` QPS 尖峰、Mongo 被打穿 | ⚠️ 无（客户端行为，框架管不到） | 精确缺口补洞 + 随机抖动 + 指数退避 + 轮数上限 + 服务端同 roleId 1s 限流 |
| **S4** | **冷启动惊群**（缓存击穿） | chat 实例重启 / Redis 热态被裁剪 | 同一频道 N 个并发请求同时打 Mongo 重建 | ✅ **`AsyncLoadCache` 在途去重**（`api/.../cache/AsyncLoadCache.java:81-92`，doc/43） | 复用它 + Stream 重建单飞锁（`SET NX`） |
| **S5** | **归档风暴**（下游堆积） | 突发流量 → Mongo 写不过来 | `chat:arch` Stream 内存膨胀 → Redis OOM | ✅ `MongoShardRouter` 分片 + 微批聚合 | Stream 消费者组 + 积压背压降级 + 告警 |

#### 10.6.2 S1 扩散风暴：四级压制（量化）

万人房 500 msg/s 的帧数账：

| 档位 | 做法 | 帧数/s | 字节/s（每连接） |
|---|---|---|---|
| 无防护 | 每条消息每连接 1 帧 | 10000 × 500 = **500 万** | 500 × 300B = 150KB |
| ① 出向合帧（**现成**） | `OutboundCoalescer` 窗口内多帧拼 1 个 WS 消息 | 10000 × ~50 = 50 万 | 150KB（字节不变） |
| ② + 合并下发（新增） | `BatchChatMsgNtf` 50ms 聚合 25 条/帧 | 10000 × 20 = **20 万** | ~130KB（省协议头） |
| ③ + 降采样（新增） | 超 `chat.world.max-rate=50/s` 按优先级丢 | 10000 × 20 = 20 万 | **~15KB**（字节降 10 倍） |
| ④ + 拉模式（新增） | 只推 `ChatHintNtf{ck, latestMid}` ~20B | 10000 × 1 = **1 万** | **~20B** + 按需拉取 |

**降采样的优先级**（丢弃顺序，从先丢到最后丢）：普通玩家发言 → 表情/图片 → 联盟消息 → 系统公告 → GM 消息。帧内带 `dropped` 计数，客户端显示「消息过快，已省略 N 条」。

**关键点**：②③④ 都发生在 **chat 侧**（进入 gateway 之前就已减量），而不是让 gateway 去扛。gateway 侧只做"订阅表过滤 + 合帧"两件轻活。

#### 10.6.3 S2 上行洪峰：三层闸门

```
第 0 层（现成）gateway：MessageRateLimiter 消息级限流 + IpQuotaGuard 连接级配额
              → 挡住"客户端 bug/外挂无限发包"，参数走 RateLimitConfig 外部化（压测期不改代码）
第 1 层（新增）game：PlayerActor 内存 lastChatTime + 日计数
              → 零 IO；PlayerActor 天然串行 ⇒ 同一玩家不可能并发绕过（§2.6-收益 7）
              → 这一层挡掉 99% 的正常刷屏，且【不产生任何 Redis 流量】
第 2 层（兜底）chat：Lua 内 SET NX PX（仅当 pre_validated=false，即非 game 通道）
              → 防 GM 工具 / 跨服 / 未来新接入方绕过第 1 层
```

**为什么第 1 层最关键**：无状态化后 chat 的瓶颈是 Redis 定序 QPS。**在 game 侧用零 IO 的内存判定拦掉刷屏，等于把风暴挡在 Redis 之外**。如果只有 Lua 层限流，被拒的请求仍然消耗了一次 Redis RTT —— 洪峰时这正是雪崩的起点。

#### 10.6.4 S3 补洞风暴：客户端纪律（最容易被忽略、也最危险）

网关滚动重启时上万客户端同时重连 → 若每个客户端立刻对每个已打开频道发 `ChatHistoryRq`，瞬时 QPS = 在线数 × 频道数。**这是全案最可能被忽略的风暴源**（框架层无兜底，必须靠协议与客户端纪律）。

| 手段 | 做法 | 效果 |
|---|---|---|
| **精确缺口补洞** | 用 `mid` 连续性只拉缺失区间（`since_mid = 本地 maxMid`），**不做全量重拉** | 单次响应体从 50 条降到实际缺口数（通常 0~3 条） |
| **零缺口直接跳过** | 重连后先看 `ChatHintNtf`/`ChatSendRs` 带回的 `latest_mid`，等于本地 `maxMid` 则**一次请求都不发** | 大部分重连（短断线）**零请求** |
| **随机抖动** | 重连补洞前随机延迟 `0~3s`（`Math.random() * 3000`） | 惊群峰值削平到 1/3 以下 |
| **指数退避 + 轮数上限** | 补洞失败退避 1s/2s/4s；单频道单次重连最多 5 轮 | 防死循环打服务端 |
| **只补活跃频道** | 只对当前打开的频道补洞；其他频道等用户切换时再拉 | 请求数从 `频道数` 降到 1 |
| **服务端限流** | 同 roleId 的 `History` 请求 1s 内最多 1 次（Lua 或 game 内存） | 硬上限兜底 |

> **私聊的完整性正是靠这条链路保证的，而不是靠实时推送**：推送丢了没关系（至少一次 + 可能丢），Stream 里有、mid 能发现缺口、补洞能拉回。这就是 §10.6.0 说的"用 Stream + mid 换取推送可丢"。

#### 10.6.5 S4 冷启动惊群：框架已有的现成解

chat 实例重启后本地只读缓存为空，同一频道的 N 个并发历史请求同时 miss。**项目已有 `AsyncLoadCache` 专门解这个问题**（doc/43 §8）：

```java
// api/src/main/java/org/playmore/api/cache/AsyncLoadCache.java:81-92
public Future<L> get(K key) {
    Future<L> prev = inFlight.get(key);
    if (prev != null) return prev;                    // 已有在途，直接复用 ← 惊群消失
    Promise<L> promise = Promise.promise();
    Future<L> placeholder = promise.future();
    prev = inFlight.putIfAbsent(key, placeholder);    // CAS 占位，无 park
    if (prev != null) return prev;
```

**直接复用它**：`ChatChannelStore` 的历史读走 `AsyncLoadCache<CacheKey, List<ChatMsg>, ...>`，key = `(ck, sinceMid 归一化到页)`。1 万人同时进同一频道拉历史 → **实际只发 1 次 Redis 查询**。

额外一层（Stream 从 Mongo 重建时）：多个 chat 实例可能同时发现 Stream 为空并从 Mongo 重建 → 用 `SET chat:rebuild:{ck} 1 NX PX 10000` **单飞锁**，抢不到的实例直接读 Mongo 返回（不写 Stream），避免 N 份重复 `XADD`。

#### 10.6.6 S5 归档风暴：背压降级

```
监控：XLEN chat:arch  → 指标 ChatMetric.ARCHIVE_LAG（告警阈值 10000）

降级梯度（自动，按 lag 触发）：
  lag > 10k  → 批大小 200 → 500（提高吞吐，牺牲延迟）
  lag > 50k  → 丢弃低价值频道归档（SYSTEM 本就不落库；WORLD 可丢，因为 Mongo 只作审计）
               ⚠️ 私聊（PRIVATE）永不丢弃 —— 它是唯一有"完整性"承诺的频道
  lag > 200k → 关闭 chat.archive.enabled（只保热态 Stream），告警人工介入
```

**为什么可以这样丢**：热态 Stream 仍然完好（用户体验不受影响），丢的只是"7 天后才可能被 GM 查询的世界频道审计数据"。**把可丢的和不可丢的分开对待**，是防止下游堆积拖垮上游的关键。

#### 10.6.7 全局降级顺序（风暴时的统一预案）

按顺序逐级触发，每级都是配置开关（可人工强制或按指标自动）：

| 级别 | 动作 | 开关 | 用户感知 |
|---|---|---|---|
| L1 | 合并下发窗口 50ms → 200ms | `chat.batch.window-ms` | 消息略有延迟 |
| L2 | 世界频道降采样 | `chat.world.max-rate` | 「消息过快，已省略 N 条」 |
| L3 | 切拉模式（只推 hint） | `chat.hint-mode.enabled` | 消息延迟 1 个 RTT |
| L4 | 拒绝新发言（保读路径） | `chat.publish.enabled` | 「聊天暂时拥堵」 |
| L5 | 归档降级 / 关闭 | `chat.archive.enabled` | 无感（仅影响审计） |
| L6 | **慢玩家精确断连**（框架现成 W2） | `PlayerActor` KICK 窗口 | 断线重连 |

> L6 是**终局兜底**：客户端消费不过来时，服务端不应无限堆积。项目已有这套机制（`GatewayDisconnectRequest` + `DisconnectReason` + `KICK_SUPPRESS_WINDOW_MS`），聊天场景直接复用，不需要新建。

#### 10.6.8 风暴压测清单（§10.5-场景 5 展开）

| # | 构造 | 通过标准 |
|---|---|---|
| 1 | 1 万连接订阅同一世界频道，注入 500 msg/s | gateway CPU < 70%；客户端帧率不掉；`dropped` 计数生效 |
| 2 | 1000 玩家同时以最快速度发言 | game 内存限流拦截率 > 99%；**Redis 定序 QPS ≈ 通过数**（验证被拒请求零 Redis 流量） |
| 3 | 压测中重启 gateway，1 万客户端重连 | 补洞请求峰值 < 在线数 × 0.3（抖动生效）；无 Mongo 慢查询 |
| 4 | 清空 Redis 热态后 1 万人同时拉历史 | Mongo 实际查询次数 < 10（在途去重 + 单飞锁生效） |
| 5 | 人为拖慢 Mongo（sleep 注入），持续发言 10 分钟 | `chat:arch` 按梯度降级，Redis 内存不超阈值，私聊归档零丢失 |
| 6 | 日志风暴检查（风暴时打开全部 info 日志） | 用 `ThrottledLogger`（`PlayerActor:241` 现成）限频，日志不成为新瓶颈 |

#### 10.6.9 框架现有兜底一览（可直接复用，无需新建）

| 设施 | 位置 | 对哪类风暴 |
|---|---|---|
| `OutboundCoalescer`（出向合帧） | `gateway/.../net/OutboundCoalescer.java` | S1 |
| `PlayerCachedMsgMgr`（多 Ntf 合并成 Batch 的范式） | game 侧 | S1（`BatchChatMsgNtf` 照抄） |
| `MessageRateLimiter` / `SlidingWindowCounter` / `IpQuotaGuard` / `RateLimitConfig` | `gateway/.../net/limiter/` | S2 |
| **`AsyncLoadCache`（在途去重）** | `api/.../cache/AsyncLoadCache.java:81-92` | **S4（直接解决）** |
| `MongoShardRouter` + 微批聚合 | `api/.../verticle/db/` | S5 |
| 慢玩家精确断连 | `PlayerActor` + `GatewayDisconnectRequest` | L6 终局兜底 |
| `ThrottledLogger`（限频日志） | `PlayerActor:241` | 日志风暴 |
| 熔断（`CircuitCmd` + 状态同步） | `common/.../circuit/` | 下游不可用快速失败 |
| OTel 采样 5%（`OTEL_TRACES_SAMPLER_ARG=0.05`） | 启动参数 | 风暴时追踪成本不放大 |
| `TracedTimer`（周期任务统一入口） | `common/.../util/TracedTimer.java` | 定时任务可观测 |

**缺口只有一处**：**S3 补洞风暴框架无兜底**（因为它取决于客户端行为）→ 必须靠 §10.6.4 的协议设计（`since_mid` 精确缺口）+ 客户端纪律（抖动/退避/轮数上限）+ 服务端限流三者配合。**这是本方案在客户端侧唯一的硬性要求**（§15.7 客户端补洞算法已含抖动与退避）。

---

## 11. 扩展性与功能矩阵

### 11.1 扩展点

| 扩展 | 成本 |
|---|---|
| 新增频道类型 | `ChannelKind` 加一行（§6.2）；Lua 与扩散代码不变 |
| 新增消息类型 | game 侧加 `@CmdHandler`；下行 `body` 透传 bytes（gateway 无需认识新类型） |
| 新增 chat 实例 | etcd 注册 → 消费者组自动纳入 → 立即承接。**零预热、零迁移** |
| 移除 chat 实例 | 停接新请求 → 释放租约 → `XACK` 在途 → 注销 etcd |
| Redis 扩容 | key 已带 hash tag → 平滑升 Cluster |
| Mongo 扩容 | 现成 `MongoShardRouter`（`mongodb.shardCount`） |
| 跨服/合服聊天 | roleId 全局唯一 → `privateChat` 零改动；`SessionRegistry` 全局 → 跨 zone 直投天然可用 |

### 11.2 与项目规范的对齐（硬约束）

| AGENTS.md | 落法 |
|---|---|
| §1.1 消费地址必须经枚举 | 新增事件进 `ChatEvent`；禁裸字符串地址 |
| §1.2 `BaseVerticle` 子类 `Actor` 后缀 | 新增 `ChatArchiveActor`；无状态 handler 不继承 `BaseVerticle`，不受约束 |
| §1.3 载荷白名单 | 事件参数只用 proto / `String` / `JsonObject` / 基础类型；**禁 record/POJO/集合** |
| §2 Metrics 必须经枚举 | 新建 `api/.../metrics/impl/ChatMetric.java` |
| §3 模块依赖单向 | Redis 能力扩展放 `api/.../redis/`（`playmore-core` 禁 `io.vertx.redis.*`） |
| §4 `playmore.rpc` 唯一真相源 | 新增 rpc/consumer 只改 DSL + 跑 `generate.bat`；生成物禁手改 |
| §5 方案先行 | 本文档即方案 |

### 11.3 功能矩阵

| # | 功能 | 存储 | 无状态要点 | 阶段 |
|---|---|---|---|---|
| F1 | 世界频道发言 | Stream + Mongo | §7.1 + `BROADCAST`；zoneId 由 game 权威提供 | P2 |
| F2 | 联盟频道 | 同上（`al:`） | **allianceId 由 game 携带**（原方案难题消失）；入盟/退盟 game 下发订阅 | P3 |
| F3 | 私聊 | `pm:` + Stream | §4 | P3 |
| F4 | 系统公告 / 跑马灯 | 短 Stream，不落库 | `BROADCAST_ALL` 无订阅过滤 | P3 |
| F5 | GM 广播 | 同 F4 | gm-admin → `RpcChatService.Publish`（自带系统上下文，不经 game） | P4 |
| F6 | 历史 / 翻页 | Stream → Mongo | §7.2，游标 = mid | P2 |
| F7 | 未读 / 红点 | 水位 - 已读位点 | §4.3-Q4 | P4 |
| F8 | 禁言 | 玩家存档（game）+ Redis 兜底 | game 内存判定零 IO | P2 |
| F9 | 发言限流 | PlayerActor 内存 + Redis 兜底 | 同上，且天然串行 | P2 |
| F10 | 敏感词 | chat 进程内 AC | 只读配置；热更走 Hotfix | P2 |
| F11 | 长度/刷屏 | game 内存 | 零 IO | P2 |
| F12 | 幂等 | `chat:idem:*` | Lua 内 | P2 |
| F13 | 黑名单 | `chat:blk:*`（Hash 版本化缓存）+ Mongo `chat_block` 权威 | 接收方侧 chat 判定（§4.3-Q5）；**已由 doc/45 全栈实施** | P4 |
| F14 | @提及 | 消息 extra + 单播提醒 | `UNICAST_PAIR` | P4 |
| F15 | 撤回 / GM 删除 | `XDEL` + Mongo 标记 | 广播撤回帧 | P5 |
| F16 | 表情/图片/语音 | body 透传 + 对象存储 URL | chat 不解码内容 | P5 |
| F17 | 离线消息 | Stream + 未读位点 | 无需专门离线队列 | P4 |
| F18 | 多语言 / 模板 | `templateId` + `msgParam` | 客户端渲染 | P3 |
| F19 | 跨服 / 合服 | group + 跨服 ck | §11.1 | P6 |
| F20 | 在线人数 | 不提供精确值 | §5.3-W7（明确放弃） | P6 |
| F21 | 审计 / 举报取证 | Mongo（举报延长 `expireAt` 到 180d） | 归档链路覆盖 | P5 |
| F22 | GM 后台查记录 | Mongo 直查（gm-admin） | 无状态 | P5 |
| **F23** | **发言业务联动**（任务/成就/活跃度） | 玩家存档 | **game 转发后天然可行**（PlayerActor 内顺手做） | P4 |

---

## 12. 协议设计

### 12.1 客户端 cmdId 段（走 codegen，禁止手写常量）

```yaml
# codegen/protocol-segments.yml —— 新增（放在 world 段之后、groovy 段之前）
  chat:
    cmdClass: org.playmore.common.chat.ChatCmd
    audience: client
    doc: |
      聊天命令 ID 常量（cmdId）。Rq/Rs 段 6001~6300；推送段 6301~6400。
      Handler 注册在 game 模块（route="player"），game 内部转发到 chat 服（docs/refactor/44 §2.6）。
    rqRange: [6001]
    skipRanges: [[6301, 6400]]
    protoFiles:
      - path: common/src/main/proto/chat_client.proto

  chat_ntf:
    cmdClass: org.playmore.common.chat.ChatNtfCmd
    audience: client
    doc: 聊天 → 客户端推送命令 ID 常量（cmdId）。
    ntfRange: [6301, 6400]
    protoFiles:
      - path: common/src/main/proto/chat_client.proto
        include: [ChatMsgNtf, BatchChatMsgNtf, ChatHintNtf, ChatMuteNtf]
```

| cmdId | 消息 | Handler 所在模块 |
|---|---|---|
| 6001 / 6002 | `ChatSendRq` / `ChatSendRs` | **game**（转发） |
| 6003 / 6004 | `ChatHistoryRq` / `ChatHistoryRs` | **game**（透传） |
| 6005 / 6006 | `ChatSessionListRq` / `ChatSessionListRs` | **game**（透传） |
| 6007 / 6008 | `ChatReadRq` / `ChatReadRs` | **game**（透传） |
| 6009 / 6010 | `ChatSubscribeRq` / `ChatSubscribeRs`（预留） | **game**（改订阅走 §2.6 的 `UpdateRoomSubscription`） |
| 6301~6304 | `ChatMsgNtf` / `BatchChatMsgNtf` / `ChatHintNtf` / `ChatMuteNtf` | 推送（chat → gateway → client） |

### 12.2 `common/src/main/proto/chat_client.proto`（客户端协议，新增）

```protobuf
syntax = "proto3";
package playmore.chat.client;
option java_package = "org.playmore.common.chat.client.proto";
option java_multiple_files = true;

enum ChatChannelKind {
  CHANNEL_UNSPECIFIED = 0;
  CHANNEL_WORLD = 1; CHANNEL_REGION = 2; CHANNEL_ALLIANCE = 3;
  CHANNEL_PRIVATE = 4; CHANNEL_SYSTEM = 5; CHANNEL_CROSS = 6;
}

// 频道寻址：客户端只提供语义参数，永不构造 Redis key（§15-N1）
// ⚠️ WORLD 的 zoneId、ALLIANCE 的 allianceId 一律由 game 侧权威填充，
//    客户端即使传了也被忽略（§2.6-收益 4 防伪造）
message ChatChannelRef {
  ChatChannelKind kind      = 1;
  int64           target_id = 2;  // 仅 PRIVATE 有效（对方 roleId）；REGION 为 regionId
}

message ChatMsg {
  string ck = 1; int64 mid = 2;
  int64  sender_role_id = 3; string sender_name = 4; string sender_portrait = 5;
  int32  sender_frame = 6; int32 sender_camp = 7; string sender_alliance_tag = 8;
  string content = 9; int32 msg_type = 10;   // 1文本 2表情 3图片 4语音 5模板 6系统
  int64  chat_time = 11; int32 template_id = 12; string extra = 13; int64 uid = 14;
}

message ChatSendRq {
  ChatChannelRef channel = 1;
  string content = 2; int32 msg_type = 3; string extra = 4;
  string client_msg_id = 5;   // 客户端幂等 id，重试必须复用（§14.8）
}
message ChatSendRs { int32 code = 1; int64 mid = 2; string ck = 3; int64 uid = 4; int64 cd_ms = 5; }

message ChatHistoryRq { ChatChannelRef channel = 1; int64 since_mid = 2; int32 limit = 3; }
message ChatHistoryRs {
  int32 code = 1; string ck = 2; repeated ChatMsg msgs = 3;   // 按 mid 升序
  bool has_more = 4; int64 oldest_mid = 5; int64 latest_mid = 6;
}

message ChatSession {
  string ck = 1; int64 peer_role_id = 2; string peer_name = 3; string peer_portrait = 4;
  string last_content = 5; int64 last_msg_time = 6;
  int64 latest_mid = 7; int64 read_mid = 8; int32 unread = 9;
}
message ChatSessionListRq { int32 limit = 1; }
message ChatSessionListRs { int32 code = 1; repeated ChatSession sessions = 2; }

message ChatReadRq { ChatChannelRef channel = 1; int64 read_mid = 2; }
message ChatReadRs { int32 code = 1; string ck = 2; int32 unread = 3; }

message ChatSubscribeRq { repeated ChatChannelRef channels = 1; bool unsubscribe = 2; }
message ChatSubscribeRs { int32 code = 1; repeated string ck_list = 2; }

message ChatMsgNtf      { ChatMsg msg = 1; }
message BatchChatMsgNtf { repeated ChatMsg msgs = 1; int32 dropped = 2; }
message ChatHintNtf     { string ck = 1; int64 latest_mid = 2; }
message ChatMuteNtf     { int64 until_time = 1; string reason = 2; }
```

### 12.3 内部服务契约（`playmore.rpc`，唯一真相源）

```protobuf
// ===== 发送者上下文（由调用方权威填充：game 从 PlayerActor 内存；GM 自带系统身份）=====
message ChatSenderContext {
    int64  role_id = 1;  string name = 2;  string portrait = 3;  int32 frame = 4;
    int32  camp = 5;     int32 level = 6;  int64 alliance_id = 7; string alliance_tag = 8;
    int32  zone_id = 9;  bool gm = 10;
}

// ===== chat 服务的强类型入口（取代"客户端 cmdId 直送 chat"）=====
message ChatPublishRq {
    ChatSenderContext sender  = 1;
    int32  kind          = 2;   // ChannelKind（服务端枚举序号）
    int64  target_id     = 3;   // PRIVATE=对方 roleId；REGION=regionId
    string content       = 4;
    int32  msg_type      = 5;
    string extra         = 6;
    string client_msg_id = 7;   // 幂等
    bool   pre_validated = 8;   // true = 调用方已做禁言/限流校验 → Lua 跳过兜底层（§7.1）
    RpcRouteMeta route_meta = 10;
}
message ChatPublishRs { int32 code = 1; int64 mid = 2; string ck = 3; int64 uid = 4; int64 cd_ms = 5; }

message ChatHistoryReq { int64 role_id = 1; int32 kind = 2; int64 target_id = 3;
                         int64 since_mid = 4; int32 limit = 5; RpcRouteMeta route_meta = 10; }
message ChatSessionsReq{ int64 role_id = 1; int32 limit = 2; RpcRouteMeta route_meta = 10; }
message ChatReadReq    { int64 role_id = 1; int32 kind = 2; int64 target_id = 3;
                         int64 read_mid = 4; RpcRouteMeta route_meta = 10; }

service RpcChatService {                       // 在现有 service 内新增 4 个方法
    rpc Publish(ChatPublishRq)      returns (ChatPublishRs)     { dispatch = "chat_message"; reply = true; }
    rpc History(ChatHistoryReq)     returns (ChatHistoryRs)     { dispatch = "chat_message"; reply = true; }
    rpc Sessions(ChatSessionsReq)   returns (ChatSessionListRs)  { dispatch = "chat_message"; reply = true; }
    rpc MarkRead(ChatReadReq)       returns (ChatReadRs)         { dispatch = "chat_message"; reply = true; }
    // 既有 SendMessage / Broadcast / Cast / Call 保留给 GM / 框架直通
}

// ===== chat → gateway：房间广播 =====
message RoomBroadcastMessage {
    string ck = 1; int32 cmd_id = 2; bytes body = 3;    // 已序列化下行体，gateway 零解码
    int64  msg_id = 4; int64 exclude_role = 5;
    bool   ignore_subscription = 6;                     // true = BROADCAST_ALL（系统公告）
    RpcRouteMeta route_meta = 10;
}

// ===== game → gateway：订阅表更新（§2.6 设计缺口）=====
message RoomSubscriptionUpdate {
    int64 role_id = 1; PbChannelId channel_id = 2;
    repeated string subscribe_ck = 3; repeated string unsubscribe_ck = 4;
    bool  replace_all = 5;                              // 登录时全量替换
    RpcRouteMeta route_meta = 10;                       // DIRECT 到该连接所在 gateway
}

service RpcGatewayService {                    // 在现有 service 内新增 2 个方法
    rpc RoomBroadcast(RoomBroadcastMessage)          returns (EmptyResponse) { dispatch = "gateway_room_broadcast"; }
    rpc UpdateRoomSubscription(RoomSubscriptionUpdate) returns (EmptyResponse) { dispatch = "gateway_subscription"; }
}

// ===== 新增 consumer =====
consumer GameToChat : RpcChatService {
    module = "game"; providers = "chat"; group = "default";
    load-balance = "round_robin"; cluster = "failsafe";
    timeout = 1000;      // ⚠️ 硬约束：绝不长时间挂住 PlayerActor（§10.2）
    retries = 1;
}
```

### 12.4 错误码表（`ChatCode` ↔ 客户端提示）

| code | 常量 | 客户端提示 | 判定位置 |
|---|---|---|---|
| 0 | `OK` | — | — |
| 1 | `DUPLICATE` | —（幂等命中，按成功处理） | chat |
| -1 | `MUTED` | 「你已被禁言，剩余 xx」 | **game**（内存） |
| -2 | `RATE_LIMITED` | 「发言太快，请等待 x 秒」（用 `cd_ms`） | **game**（内存） |
| -3 | `CONTENT_EMPTY` | 「不能发送空消息」 | game |
| -4 | `CONTENT_TOO_LONG` | 「超出字数限制」 | game |
| -5 | `SENSITIVE_WORD` | 「内容包含违规词汇」（不告知命中词） | **chat** |
| -6 | `BAD_CHANNEL` | 「频道不存在」 | game / chat |
| -7 | `NO_PERMISSION` | 「等级不足 / 未加入联盟」 | **game**（内存） |
| -8 | `TARGET_NOT_FOUND` | 「对方不存在」 | chat |
| -9 | `STRANGER_BLOCKED` | 「对方仅接收好友消息」 | **chat**（接收方侧） |
| -10 | `DAILY_LIMIT` | 「今日发言次数已用完」 | **game**（内存） |
| -99 | `SERVICE_UNAVAILABLE` | 「聊天服务暂不可用」 | game（chat 超时/failsafe，§15-R1） |

---

## 13. 服务端实现清单

### 13.1 game 模块（新增，薄转发层）

```
game/src/main/java/org/playmore/game/rpc/handler/chat/
├── ChatSendHandler.java          # @CmdHandler(6001/6002, route="player")
├── ChatHistoryHandler.java       # @CmdHandler(6003/6004)
├── ChatSessionListHandler.java   # @CmdHandler(6005/6006)
└── ChatReadHandler.java          # @CmdHandler(6007/6008)
game/src/main/java/org/playmore/game/domain/logic/playerservice/chat/
├── ChatClient.java               # PlayerActor → chat 的唯一出口
├── ChatGuard.java                # 内存校验：禁言/等级/间隔/日上限/长度（零 IO）
└── ChatSubscriptionClient.java   # game → gateway 订阅下发（登录/入盟/退盟）
```

```java
// game/.../rpc/handler/chat/ChatSendHandler.java
@CmdHandler(rqCmd = ChatCmd.CHAT_SEND_RQ, rsCmd = ChatCmd.CHAT_SEND_RS)
public class ChatSendHandler extends BaseGatewayHandler<ChatSendRq, ChatSendRs> {

    @Override
    public ChatSendRs response(ChatSendRq rq) throws Exception {
        PlayerActor actor = (PlayerActor) VertxUtil.actor();

        // ① 内存校验（禁言 / 等级 / 发言间隔 / 日上限 / 长度）—— 零 IO，PlayerActor 天然串行
        ChatCode reject = ChatGuard.check(actor, rq);
        if (reject != ChatCode.OK) {
            return ChatSendRs.newBuilder().setCode(reject.code()).setCdMs(ChatGuard.cooldownMs(actor, rq)).build();
        }

        // ② 组装权威上下文（客户端传的 zoneId / allianceId 一律忽略）
        // ③ 转发并等结果：虚拟线程 Future.await 感知挂起，不阻塞载体线程；timeout=1000ms + failsafe
        ChatPublishRs rs = ChatClient.publish(actor, rq);

        // ④ 顺手做业务联动（任务计数 / 活跃度 / 成就）—— game 转发独有收益（F23）
        if (rs.getCode() == 0) {
            actor.onChatSent(rq.getChannel().getKind());
        }
        return ChatSendRs.newBuilder().setCode(rs.getCode()).setMid(rs.getMid())
                .setCk(rs.getCk()).setUid(rs.getUid()).setCdMs(rs.getCdMs()).build();
    }
}
```

发送者上下文在 `ChatSendHandler` 里组装后交给 `ChatClient.send`。客户端传入的 `zoneId` / `allianceId` 不采用，区服与联盟 id 由 game 填入。

### 13.2 chat 模块（新增）

```
chat/src/main/java/org/playmore/chat/
├── channel/{ChannelKind, ChannelKey}.java            # §6
├── store/
│   ├── ChatChannelStore.java     # Redis 热态唯一写入口（publish / history / meta）
│   └── ChatSessionStore.java     # 会话列表 / 未读 / 已读位点（私聊）
├── pipeline/{ChatPipeline, ContentGuard, SensitiveWordGuard,
│             BlockGuard, StrangerGuard}.java          # 只剩接收方侧 + 内容校验
├── service/ChatPublishService.java                    # RpcChatService.Publish 的实现主体
├── fanout/ChatFanout.java                             # 三种 Fanout 统一出口
└── verticle/ChatArchiveActor.java                     # Stream 消费者组 → Mongo insertMany
```
> 相比原方案：**删除** `ChatProfileCache`（档案缓存）、`LevelGuard`/`DailyQuotaGuard`（已前移 game）；`@CmdHandler` 移到 game，chat 侧改为强类型 RPC 方法实现。

```java
// chat/.../service/ChatPublishService.java（无状态：不持有跨请求可变字段）
public class ChatPublishService {
    public Future<ChatPublishRs> publish(ChatPublishRq rq) {
        long t0 = System.nanoTime();
        ChannelKey ck;
        try { ck = resolve(rq); }                       // 纯计算：world(sender.zoneId) / privateChat / alliance
        catch (IllegalArgumentException e) { return Future.succeededFuture(fail(ChatCode.BAD_CHANNEL)); }

        ChatReject reject = pipeline.check(rq, ck);      // 敏感词(进程内 AC) + 长度；私聊追加黑名单/陌生人（Redis）
        if (reject != null) {
            MetricsManager.increment(ChatMetric.PUBLISH_REJECTED, "reason", reject.code().name());
            return Future.succeededFuture(fail(reject.code()));
        }
        return uidAllocator.nextAsync().compose(uid ->
            channelStore.publish(ck, rq, uid)            // ← 唯一一次 Redis RTT（Lua）
                .compose(r -> {
                    if (!r.ok()) return Future.succeededFuture(fail(r.code()));
                    ChatMsgNtf ntf = buildNtf(ck, r.mid(), rq, uid);
                    if (ck.kind().offlineDeliver()) sessionStore.onNewMessage(ck, rq, r.ts());
                    fanout.dispatch(ck, ntf, rq.getSender().getRoleId());
                    MetricsManager.record(ChatMetric.PUBLISH_DURATION,
                            Duration.ofNanos(System.nanoTime() - t0), "kind", ck.kind().name());
                    return Future.succeededFuture(ok(ck, r.mid(), uid));
                }));
    }
}
```

### 13.3 gateway 模块（只做下行，上行零改动）

| 文件 | 改动 |
|---|---|
| `net/RoomSubscriptionTable.java` | **新增**：`ck → Set<ConnectionContext>`；`subscribe`/`unsubscribe`/`replaceAll`/`unsubscribeAll`/`subscribers` |
| `component/GatewayMessageSinkImpl.java` | **新增两个实现**：`roomBroadcast`（查订阅表遍历写 socket；`ignore_subscription=true` 时遍历全部已登录连接；扇出时检查 `ctx.isOpen()`，false 顺手移除）、`updateRoomSubscription`（按 channelId 定位连接后增删订阅） |
| `net/ConnectionContext.java` | 连接关闭钩子调 `unsubscribeAll(this)` |
| ~~`component/GateNetComponent.java:466-476`~~ | ❌ **不改**（上行保持 `direct(GAME, gameServerId)`，删除原方案的 cmd 段分流与开关） |

### 13.4 game 侧订阅下发（§2.6 设计缺口的落地）

| 时机 | 动作 |
|---|---|
| `RoleLoginHandler` 成功后 | `UpdateRoomSubscription(replace_all=true, subscribe_ck=["wd:{zoneId}", "sy:{zoneId}", "al:{allianceId}"])` |
| 入盟 / 退盟 | `subscribe_ck=["al:{newId}"]` / `unsubscribe_ck=["al:{oldId}"]` |
| 切区 / 转服 | `replace_all=true` 重新下发 |
| 连接断开 | gateway 本地自动清理（无需 game 参与） |

### 13.5 Mongo 索引（`chat/src/main/resources/application.conf`）

```hocon
{ collection = "chat_msg", name = "idx_chat_msg_ck_mid", keys = { ck = 1, mid = 1 } }   # §7.2 历史回落
{ collection = "chat_msg", name = "idx_chat_msg_expireAt", keys = { expireAt = 1 }, expire-after-seconds = 0 }  # 已有
```
> 原 `idx_chat_msg_room_id`（`{roomId:1,_id:-1}`）被取代，`roomId` 字段退役。

### 13.6 退役对象

| 对象 | 原因 |
|---|---|
| `ChatDataActor.msgRingBuffer`（:75,200-207） | 被 Redis Stream 取代 |
| `ChatDataActor.handleMsgAppend` 内存自增水位（:128-131） | 被 Lua 原子定序取代 |
| `ChatEvent.TEST` | 自检改为健康检查端点 |
| `roomIdAllocator`（S5，零调用） | `ChannelKey` 纯计算，不需要发号 |
| ~~`ChatProfileCache` / `chat:profile:*`~~ | **game 转发携带上下文后不再需要**（§5.6） |

---

## 14. h5-client 实现方案

> **客户端完全感知不到"game 转发"** —— 协议、cmdId、时序一模一样（只是服务端内部多一跳）。这也是 game 转发方案的一个附带优点：**客户端方案零变更**。

### 14.1 现成可复用（不需重写）

| 能力 | 位置 | 复用方式 |
|---|---|---|
| 二进制帧编解码（**含合帧**） | `src/net/packet.ts:63-80` `decodePackets` | 合并下发的多条聊天天然被逐帧解出 |
| AES-GCM + seq 防重放 | `src/net/crypto.ts`、`packet.ts:34-50` | 聊天走 `send()` 自动加密，零改动 |
| protobufjs 静态查表 | `src/net/proto.ts:25-46` `lookup(cmdId)` | 只需在 `CMD_MESSAGE` 加映射 |
| cmdId 分发 | `src/net/session.ts:191-295` `switch` | 加 6 个 case |
| RTT 统计 | `session.ts:345-354` | 加 `RQ_TO_RS` 映射即自动生效 |
| 事件桥（带缓存回放） | `src/game/worldBus.ts` | 照抄成 `chatBus.ts` |
| Pinia + HUD 面板 | `src/stores/game.ts`、`GameView.vue:69-80` | 聊天面板与右下日志面板对称（左下） |
| proto 打包 | `scripts/gen-proto.mjs:15` `FILES` | 加 `chat_client.proto` |

### 14.2 改动清单

| 文件 | 类型 |
|---|---|
| `scripts/gen-proto.mjs` | 修改：`FILES` 加 `'chat_client.proto'` |
| `src/net/cmd.ts` | 修改：`Cmd` +14 常量、`CMD_MESSAGE` +12 映射、`RQ_TO_RS` +4、新增 `ChannelKind` |
| `src/net/session.ts` | 修改：`SessionHooks` +5 回调、`switch` +6 case、+4 发送方法 |
| `src/game/chatBus.ts` | **新增** |
| `src/stores/chat.ts` | **新增**（核心逻辑） |
| `src/views/components/ChatPanel.vue` | **新增** |
| `src/views/GameView.vue` | 修改：挂载 `<ChatPanel />`、消息点头像 → 发起私聊 |

### 14.3 `src/net/cmd.ts` 增量

```ts
export const Cmd = {
  // ...（现有 login / world 段不变）
  CHAT_SEND_RQ: 6001,         CHAT_SEND_RS: 6002,
  CHAT_HISTORY_RQ: 6003,      CHAT_HISTORY_RS: 6004,
  CHAT_SESSION_LIST_RQ: 6005, CHAT_SESSION_LIST_RS: 6006,
  CHAT_READ_RQ: 6007,         CHAT_READ_RS: 6008,
  CHAT_SUBSCRIBE_RQ: 6009,    CHAT_SUBSCRIBE_RS: 6010,
  CHAT_MSG_NTF: 6301,         CHAT_MSG_BATCH_NTF: 6302,
  CHAT_HINT_NTF: 6303,        CHAT_MUTE_NTF: 6304
} as const

export const CMD_MESSAGE: Record<number, string> = {
  // ...
  [Cmd.CHAT_SEND_RQ]: 'playmore.chat.client.ChatSendRq',
  [Cmd.CHAT_SEND_RS]: 'playmore.chat.client.ChatSendRs',
  [Cmd.CHAT_HISTORY_RQ]: 'playmore.chat.client.ChatHistoryRq',
  [Cmd.CHAT_HISTORY_RS]: 'playmore.chat.client.ChatHistoryRs',
  [Cmd.CHAT_SESSION_LIST_RQ]: 'playmore.chat.client.ChatSessionListRq',
  [Cmd.CHAT_SESSION_LIST_RS]: 'playmore.chat.client.ChatSessionListRs',
  [Cmd.CHAT_READ_RQ]: 'playmore.chat.client.ChatReadRq',
  [Cmd.CHAT_READ_RS]: 'playmore.chat.client.ChatReadRs',
  [Cmd.CHAT_MSG_NTF]: 'playmore.chat.client.ChatMsgNtf',
  [Cmd.CHAT_MSG_BATCH_NTF]: 'playmore.chat.client.BatchChatMsgNtf',
  [Cmd.CHAT_HINT_NTF]: 'playmore.chat.client.ChatHintNtf',
  [Cmd.CHAT_MUTE_NTF]: 'playmore.chat.client.ChatMuteNtf'
}

export const RQ_TO_RS: Record<number, number> = {
  // ...
  [Cmd.CHAT_SEND_RQ]: Cmd.CHAT_SEND_RS,
  [Cmd.CHAT_HISTORY_RQ]: Cmd.CHAT_HISTORY_RS,
  [Cmd.CHAT_SESSION_LIST_RQ]: Cmd.CHAT_SESSION_LIST_RS,
  [Cmd.CHAT_READ_RQ]: Cmd.CHAT_READ_RS
}

export const ChannelKind = { WORLD: 1, REGION: 2, ALLIANCE: 3, PRIVATE: 4, SYSTEM: 5, CROSS: 6 } as const
```
> ⚠️ cmdId 真相源在服务端 codegen（`cmd.ts:3` 已注明），当前手工抄号。**建议（0.5 人日）**：给 `ProtocolIdCodeGenerator` 加 TS 输出，生成 `h5-client/src/net/cmd.generated.ts`（§20-5）。
> 注：客户端**不必**填 `WORLD` 的 zoneId / `ALLIANCE` 的 allianceId（服务端权威填充，§12.2 注释）。

### 14.4 `src/net/session.ts` 增量

```ts
export interface SessionHooks {
  // ...（现有）
  onChatMsg?: (msgs: ChatMsgView[], dropped: number) => void
  onChatHistory?: (rs: { ck: string; msgs: ChatMsgView[]; hasMore: boolean; oldestMid: number; latestMid: number }) => void
  onChatSessions?: (sessions: ChatSessionView[]) => void
  onChatSendAck?: (ack: { code: number; ck: string; mid: number; cdMs: number }) => void
  onChatMuted?: (untilTime: number, reason: string) => void
}
```
```ts
// handlePacket 的 switch 增加（其余同构）
case Cmd.CHAT_MSG_NTF: {
  const ntf = decodeMessage(packet.cmdId, body)
  this.hooks.onChatMsg?.([toChatView(ntf.msg as Record<string, unknown>)], 0)
  return
}
case Cmd.CHAT_MSG_BATCH_NTF: {
  const ntf = decodeMessage(packet.cmdId, body)
  this.hooks.onChatMsg?.(((ntf.msgs as Record<string, unknown>[]) ?? []).map(toChatView),
                         Number(ntf.dropped ?? 0))
  return
}
case Cmd.CHAT_SEND_RS: { /* → onChatSendAck */ return }
case Cmd.CHAT_HISTORY_RS: { /* → onChatHistory */ return }
case Cmd.CHAT_SESSION_LIST_RS: { /* → onChatSessions */ return }
case Cmd.CHAT_MUTE_NTF: { /* → onChatMuted */ return }
```
```ts
sendChat(kind: number, targetId: number | string, content: string,
         clientMsgId: string, msgType = 1, extra = ''): void {
  this.send(Cmd.CHAT_SEND_RQ, {
    channel: { kind, targetId: String(targetId ?? 0) }, content, msgType, extra, clientMsgId })
}
pullChatHistory(kind: number, targetId: number | string, sinceMid = 0, limit = 50): void {
  this.send(Cmd.CHAT_HISTORY_RQ, {
    channel: { kind, targetId: String(targetId ?? 0) }, sinceMid: String(sinceMid), limit })
}
pullChatSessions(limit = 50): void { this.send(Cmd.CHAT_SESSION_LIST_RQ, { limit }) }
markChatRead(kind: number, targetId: number | string, readMid: number): void {
  this.send(Cmd.CHAT_READ_RQ, {
    channel: { kind, targetId: String(targetId ?? 0) }, readMid: String(readMid) })
}
```

**int64 约定（踩坑点）**：`decodeMessage` 用 `longs: String`（`proto.ts:61`）。
- `roleId` / `uid`：**保持字符串**（可能超 2^53，只做展示与相等比较）；
- `mid` / `chatTime`：**转 `Number`**（mid 是**房间内**序号：10 msg/s × 10 年 ≈ 3×10⁹ ≪ 2^53，安全）；
- 上行 `fromObject` 接受字符串形式 int64（`session.ts:202` 已有先例）→ `targetId`/`sinceMid` 一律 `String(...)`。

### 14.5 `src/game/chatBus.ts`（新增，对称 `worldBus`）

```ts
export interface ChatMsgView {
  ck: string; mid: number; senderRoleId: string; senderName: string
  senderPortrait: string; senderCamp: number; senderAllianceTag: string
  content: string; msgType: number; chatTime: number
  templateId: number; extra: string; uid: string
}
export interface ChatSessionView {
  ck: string; peerRoleId: string; peerName: string; peerPortrait: string
  lastContent: string; lastMsgTime: number; latestMid: number; readMid: number; unread: number
}

let msgCb: ((m: ChatMsgView[], dropped: number) => void) | null = null
let pending: ChatMsgView[] = []

export const chatBus = {
  emitMsg(msgs: ChatMsgView[], dropped = 0): void {
    if (msgCb) { msgCb(msgs, dropped); return }
    pending.push(...msgs)                                  // 面板未挂载：缓冲
    if (pending.length > 500) pending.splice(0, pending.length - 500)
  },
  onMsg(cb: (m: ChatMsgView[], dropped: number) => void): () => void {
    msgCb = cb
    if (pending.length) { const b = pending; pending = []; cb(b, 0) }   // 回放
    return () => { if (msgCb === cb) msgCb = null }
  },
  // emitHistory/onHistory · emitSessions/onSessions · emitAck/onAck · emitMute/onMute 同构
  reset(): void { msgCb = null; pending = [] }
}
```

### 14.6 `src/stores/chat.ts`（客户端核心逻辑）

```ts
interface ChannelView {
  ck: string; kind: number; targetId: string; title: string
  msgs: ChatMsgView[]        // 按 mid 升序
  midSet: Set<number>        // 去重（服务端至少一次 → 客户端必须幂等）
  maxMid: number; readMid: number; unread: number
  hasMore: boolean; loading: boolean; cooldownUntil: number
}
const MAX_MSGS_PER_CHANNEL = 300

export const useChatStore = defineStore('chat', {
  state: () => ({
    channels: {} as Record<string, ChannelView>,
    sessions: [] as ChatSessionView[],
    activeCk: '', muteUntil: 0,
    optimistic: new Map<string, number>()   // clientMsgId → 占位 mid（负数）
  }),
  getters: { totalUnread: (s) => Object.values(s.channels).reduce((n, c) => n + c.unread, 0) },
  actions: {
    /** 统一入口：推送 / 历史 / 乐观落定都走这里 */
    ingest(msgs: ChatMsgView[]): void {
      for (const m of msgs) {
        const ch = this.channels[m.ck]
        if (!ch) continue                        // 未打开的频道只累未读，不存消息体（省内存）
        if (ch.midSet.has(m.mid)) continue       // ① 去重
        ch.midSet.add(m.mid)
        insertSorted(ch.msgs, m)                 // ② 按 mid 有序插入（合并下发/补洞会乱序到达）
        if (ch.msgs.length > MAX_MSGS_PER_CHANNEL) {
          for (const d of ch.msgs.splice(0, ch.msgs.length - MAX_MSGS_PER_CHANNEL)) ch.midSet.delete(d.mid)
          ch.hasMore = true                      // 本地丢弃 → 允许向上翻页重拉
        }
        if (m.mid > ch.maxMid + 1 && ch.maxMid > 0) this.requestGapFill(ch, ch.maxMid)  // ③ 缺口检测
        ch.maxMid = Math.max(ch.maxMid, m.mid)
        if (this.activeCk !== ch.ck && m.senderRoleId !== myRoleId()) ch.unread++        // ④ 未读
      }
    },
    send(ck: string, content: string): { ok: boolean; reason?: string } { /* 冷却 + clientMsgId + 乐观插入 */ },
    onSendAck(ack: { code: number; ck: string; mid: number; cdMs: number }): void { /* 落定 或 回滚+toast */ },
    open(ck: string): void { /* 首次拉历史 + 上报已读 + 清未读 */ },
    resyncAll(): void { /* 重连后增量补齐（§14.7） */ }
  }
})
```
**四个必须做对的点**：① 去重（`midSet`）；② **有序插入**（不是 `push`）；③ 未读只在非活跃频道累加、以服务端 `ChatSessionListRs.unread` 为权威；④ 乐观消息（负数占位 mid → 收 `Rs` 替换真实 mid，失败移除 + toast）。

### 14.7 断线重连补洞算法

```
触发：① sessionState 变为 'in-game'（重连）② ingest 检测到 mid 缺口 ③ 收到 ChatHintNtf 且 latestMid > 本地

每个已打开频道：
  pullChatHistory(kind, targetId, sinceMid = ch.maxMid, 50)
  收 ChatHistoryRs：
    ingest(msgs)
    if (rs.latestMid > ch.maxMid) 继续拉（最多 5 轮，防打服务端）
    if (msgs 空 且 rs.latestMid > ch.maxMid) → 热态已裁剪且 Mongo 也无 → 标 hasMore，用户手动翻页
私聊额外：重连后先 pullChatSessions()（拿权威未读）再补齐当前打开的会话
```

### 14.8 幂等与重试（客户端侧）

```
· clientMsgId = crypto.randomUUID()，存 store.optimistic
· 网络失败 / 3s 无 Rs → 用【同一个 clientMsgId】重发，最多 2 次
· 服务端幂等命中（§7.1 Lua ①）→ 返回同一 mid，客户端替换占位，不产生重复
· 3 次仍失败 → 消息标红 + "重发"按钮（仍复用同一 clientMsgId）
```

### 14.9 `ChatPanel.vue`（UI 结构与性能）

```
┌─ 左下 HUD（复用现有 glass-panel，与右下"消息"日志面板对称）───────────┐
│ [世界] [联盟] [私聊 •3] [系统]        ← tab，红点 = 未读              │
├──────────────────┬────────────────────────────────────────────────┤
│ 会话侧栏(私聊时)  │ 消息列表（上限 300）                             │
│ │ 张三    •2 │   │ [头像] 李四: 大家好          12:03:11            │
│ │ 李四       │   │ [头像] 我: 你好              12:03:15  ✓        │
├──────────────────┴────────────────────────────────────────────────┤
│ [输入框 (剩余 xx 字)]  [表情]  [发送 (冷却 3s)]                      │
└───────────────────────────────────────────────────────────────────┘
```

| 要点 | 做法 |
|---|---|
| 挂载/卸载 | `onMounted` 注册 `chatBus.onXxx`，`onBeforeUnmount` 全部反注册（照抄 `GameView.vue:117-120` 的 `offXxx` 模式） |
| 渲染批量 | 回调只 `ingest` 到 store，渲染由 Vue 合批；高频时 `requestAnimationFrame` 节流滚动 |
| 自动滚动 | 仅当用户已在底部时自动滚，否则显示"N 条新消息"按钮 |
| 虚拟滚动 | 300 条上限下原生渲染够用；放宽上限再引入虚拟列表 |
| 输入限流 | 本地 `cooldownUntil` 倒计时禁用发送（服务端 `cd_ms` 校正）→ 避免无效请求 |
| 长度限制 | `maxlength`（世界 100 / 私聊 200）+ 实时剩余字数 |
| 私聊入口 | 世界消息点头像 → 用 `kind=PRIVATE, targetId=对方roleId` 发 `ChatHistoryRq`，**按回包的 `ck` 建频道**（客户端不算 key） |
| 已读上报 | 打开会话 + 滚动到底时发 `ChatReadRq`（节流 1s） |
| 折叠 | 与日志面板同构；折叠时只显示未读红点 |
| 断线 | `sessionState !== 'in-game'` 时禁用输入 + 提示；恢复后 `resyncAll()` |

---

## 15. 风险与缓解

| # | 风险 | 缓解 |
|---|---|---|
| R1 | **Redis 成为新单点** | 主从+哨兵；降级：Redis 不可用时发言快速失败（`SERVICE_UNAVAILABLE`），系统公告走直推旁路，**游戏主流程不受影响** |
| R2 | Redis 数据丢失（未持久化重启） | §7.5 水位重建**向上跳跃**；开 AOF everysec |
| R3 | 热 key（万人房定序） | 租约批量定序（§9.1）；按 `scopeId` 拆子频道 |
| R4 | 大 key | 禁止全量成员 Set（§5.2） |
| R5 | Lua 阻塞 Redis 单线程 | 脚本严格 O(1)；单脚本 ≤ 10 命令；用 `EVALSHA` |
| R6 | 消息乱序（客户端视角） | 服务端 mid 单调 + 客户端按 mid 排序/去重/补洞 |
| R7 | 消息重复（至少一次） | 客户端按 mid 去重；归档侧 Mongo `_id` 唯一约束 |
| R8 | 归档积压（Mongo 慢） | `chat:arch` 长度告警 + 三级背压降级（§10.6.6）；**私聊归档永不丢弃** |
| R9 | **同步风暴（5 类）** | **见 §10.6 专章**：S1 扩散 / S2 上行洪峰 / S3 补洞惊群 / S4 冷启动击穿 / S5 归档堆积；五级降级预案（§10.6.7）+ 六场景压测（§10.6.8）。框架已有 4 处设施兜底，唯一缺口 S3 靠客户端纪律 |
| R10 | 租约脑裂双写 | Lua 内 epoch fencing，旧 owner 写入被拒 |
| R11 | 时钟漂移 | 时间判定用 **Redis 服务端时间**（脚本内 `redis.call('TIME')`） |
| R12 | 多实例重复执行定时任务 | 归档走消费者组；其他周期任务 `SETNX` 锁或幂等（C9） |
| R13 | `serverId` 冲突（阻塞点 A） | P0 修复 + 启动期同 NodeKey 冲突 **fail-fast** |
| R14 | gateway 订阅表漏移除 | 扇出时检查 `ctx.isOpen()` 顺手移除；每 5min 全表对账 |
| R15 | 敏感词库不一致（滚动发布期） | 词库版本号上报 + 监控；短暂不一致可接受 |
| **R16** | **（game 转发新增）chat 慢/挂 → 挂住 PlayerActor** | consumer `timeout=1000ms` + `cluster=failsafe` + `retries=1`；超时立即回 `SERVICE_UNAVAILABLE`。**必须在压测场景 4 中验证 game 主链路 P99 不劣化** |
| **R17** | **（game 转发新增）聊天流量放大 game 服 CPU/GC** | 转发路径零解码（proto 直传）+ 上下文复用 PlayerActor 内存对象；发言频率受 game 侧内存限流硬约束 |
| **R18** | **（game 转发新增）订阅下发丢失 → 玩家收不到世界消息** | `RoleLogin` 下发失败重试 1 次；客户端可用 `ChatSubscribeRq`（6009）主动补订阅作兜底；打开聊天面板时若 30s 无任何消息且 `latest_mid` 有增长 → 自动补订阅 |
| N1 | `ChannelKey.parse` 拼 Redis key → **key 注入** | 客户端**永不传 key**；`parse` 仅内部/GM，`scopeId` 强制正则 `^[0-9A-Za-z_-]{1,48}$` |
| N2 | 私聊 key `min-max`：合服/roleId 位数变化导致历史 key 断裂 | key 已写入 Mongo `_id`，合服需一次性映射迁移；**合服方案必须提前规划**（预留 `cs:`） |
| N3 | 会话列表/未读旁路写失败（§4.2 非原子） | 未读从水位重算；会话列表可从 Stream/meta 重建 —— 均为**派生数据** |
| N4 | zoneId 与 gameServerId 混用 | 明确：`zoneId` = 逻辑区（**由 game 权威填充**，聊天房间用它）；`gameServerId` = 物理服（仅上行路由）。**这也是 D13 让 game 下发订阅的原因** |
| N5 | h5-client 手抄 cmdId 漂移 | 建议 codegen 加 TS 输出（§20-5） |
| N6 | 万人房进频道 1 万次拉历史 | 上线只订阅不拉；打开面板才拉；同 roleId 历史请求 1s 限流 |
| N7 | 私聊对方离线时每次都查 Redis | 可接受（1 次 GET）；成热点则加 negative cache（离线 30s 内不重复查） |
| ~~原 R16~~ | ~~改 `GateNetComponent` 分流引入回归~~ | ✅ **已消除**（game 转发后 gateway 上行零改动） |
| ~~原 N5~~ | ~~档案快照过期显示"玩家1234"~~ | ✅ **已消除**（上下文由 game 携带） |

---

## 16. 实施路线（每阶段独立可验证 + 可回退）

| 阶段 | 内容 | 依赖 | 人日 |
|---|---|---|---|
| **P0** 多实例地基 | chat `serverId` 配置化 + 同 NodeKey 冲突 fail-fast；多实例端口/配置约定 | — | 1 |
| **P1** 能力扩展 + 无状态骨架 | `RedisManagerComponent` 补 Hash/Stream/`EVALSHA`（`NOSCRIPT` 回退）/batch；新建 `ChatMetric`；`ChatDataActor` 降级更名 `ChatArchiveActor` | P0 | 2 |
| **A1** 客户端协议 | `codegen` 加 chat/chat_ntf 段 + `chat_client.proto` → `generate.bat` | — | 0.5 |
| **A2** 内部契约 | `playmore.rpc`：`GameToChat` consumer + `RpcChatService.{Publish,History,Sessions,MarkRead}` + `RpcGatewayService.{RoomBroadcast,UpdateRoomSubscription}` → `generate.bat` | A1 | 0.5 |
| **A3** 私聊 key | 确定性 `String chatKey` | — | 0.2 |
| **A4** codegen TS 输出（决策 5） | `ProtocolIdCodeGenerator` 新增 TS 目标 → 生成 `h5-client/src/net/cmd.generated.ts`（cmdId + `CMD_MESSAGE` 映射），消灭手抄漂移 | A1 | 0.5 |
| **B1** chat 核心（世界频道） | `ChannelKind`/`ChannelKey`/`ChatChannelStore` + `chat_publish.lua` + `ChatPublishService` | P1,A2 | 1.5 |
| **B2** game 转发层 | `ChatSendHandler` + `ChatClient` + `ChatGuard`（内存校验，含 §10.6.3 第 1 层限流）+ `ChatSubscriptionClient` | A2,B1 | 1.5 |
| **B3** gateway 下行层 | `RoomSubscriptionTable` + `roomBroadcast` + `updateRoomSubscription` Sink | A2,B2 | 1 |
| **B4** 历史 + 归档 | `History` 实现（Stream + Mongo 回落 + **`AsyncLoadCache` 在途去重** + 重建单飞锁）+ `ChatArchiveActor` 消费者组 | B1 | 1.2 |
| **C1** 私聊全链路 | `ChatSessionStore`（会话列表/未读/已读 + **meta 昵称快照 `n*/p*/lc`**）+ 黑名单/陌生人（接收方侧）+ `UNICAST_PAIR` | B1~B4 | 2 |
| **C2** 联盟 + 系统公告 | `al:` 频道（game 携带 allianceId + 入盟退盟订阅下发）+ `SYSTEM` + GM 入口 | B3 | 1 |
| **C3** 租约批量定序（决策 8） | `chat_lease.lua` + `chat_publish.lua` fencing 分支 + 本地租约缓存 + 续约/停机释放 + `consistent_hash(ck)` 路由切换 + 灰度开关 | B1,E1 | 1.5 |
| **D1** 客户端网络层 | `gen-proto` + `cmd.generated.ts` 接入 + `session.ts` + `chatBus.ts` | A1,A4 | 1 |
| **D2** 客户端 store | `stores/chat.ts`（含 §10.6.4 补洞纪律：抖动 / 退避 / 轮数上限 / 零缺口跳过） | D1 | 1.5 |
| **D3** 客户端 UI | `ChatPanel.vue`（左下独立面板）+ `GameView` 挂载 | D2 | 1.5 |
| **E1** 联调验收 | §17 验收 + 压测场景 1/3/**4（game 主链路不劣化）** | 全部 | 1 |
| **E2** 万人房专项 + 风暴防护 | `BatchChatMsgNtf` 合并下发 + 降采样 + 拉模式兜底 + **五级降级开关（§10.6.7）** + 风暴压测（§10.6.8 六场景） | E1 | 1.5 |
| **P6** 后续（按需） | Redis Cluster 迁移 + `REGION` 分区频道 + 跨服聊天 | E2 | — |

**关键路径**：P0 → P1 → A1/A2 → B1 → B2 → B3 → E1（世界频道可用）；私聊在 C1；租约在 C3（依赖 E1 的压测基线）。客户端 D1~D3 与服务端并行（proto 先行）。
**服务端合计 ~10 人日 + 客户端 ~4 人日**。相对 gateway 直连基线（~7 人日）的增量：省掉 gateway 上行分流 −0.5、省掉档案方案 −0.5、新增 game 转发层 +1.5、新增订阅下发 +0.5、**新增 codegen TS 输出 +0.5（决策 5）**、**新增租约 +1.5（决策 8）**、**风暴防护与在途去重 +0.7（决策 10）**。

### 回退开关

| 开关 | 默认 | 作用 |
|---|---|---|
| `game.chat.enabled` | B2 期间 false | game 侧转发总开关，一键关闭聊天（游戏其他功能不受影响） |
| `game.chat.await-result` | true | false → fire-and-forget 不等 chat 回包（极端保护 PlayerActor，代价是回执不准） |
| `chat.lease.enabled` | false | 租约批量定序（C3 实现，灰度按频道类型逐步开，§9.1） |
| `chat.lease.segment-size` | 64 | 租约预扣号段大小 K |
| `chat.local-cache.enabled` | true | chat 本地只读缓存（排障时可关，验证一致性问题是否来自缓存） |
| `chat.archive.enabled` | true | 归档链路（Mongo 故障时可临时关，只保热态） |
| **风暴降级五档（§10.6.7）** | | |
| `chat.batch.window-ms` | 50 | L1：合并下发窗口（风暴时调到 200） |
| `chat.world.max-rate` | 50/s | L2：世界频道降采样阈值 |
| `chat.hint-mode.enabled` | false | L3：切拉模式（只推 `ChatHintNtf`） |
| `chat.publish.enabled` | true | L4：拒绝新发言（保读路径） |
| `chat.archive.lag-degrade` | true | L5：归档积压自动降级（私聊永不丢弃） |
| `chat.history.rate-ms` | 1000 | S3：同 roleId 历史请求最小间隔（防补洞风暴） |

---

## 17. 验收标准与观测

### 17.1 无状态验收（对应 §1.2）

| # | 验收动作 | 通过标准 |
|---|---|---|
| C1 | 同频道连续 100 条发言经 round_robin 落到不同 chat 实例 | 全部成功，mid 严格连续无重复 |
| C2 | 压测中 `kill -9` 一个 chat 实例 | 已 ACK 消息零丢失；未 ACK 请求客户端重试成功且不重复 |
| C3 | 压测中新增一个 chat 实例 | 30s 内承接流量，无预热、无错误 |
| C4 | 关闭 chat 实例间任何直连 | 功能不受影响 |
| C5 | 关闭 `chat.local-cache.enabled` | 功能与结果完全一致（仅延迟上升） |
| C6 | 3 实例并发发言 10 万条 | mid 无重号；Mongo 无 duplicate key |
| C7 | 客户端收到的 mid 序列 | 单调递增、可检测缺口并补齐 |
| C8 | 同一 `clientMsgId` 重投 10 次 | 只产生 1 条消息，10 次返回同一 mid |
| C9 | 3 实例运行 1 小时 | 归档条数 = 发言条数 |
| C10 | diff 三个 chat 实例配置 | 仅 `server-id` 与 `grpc.port` 不同 |

### 17.2 端到端功能验收

| # | 场景 | 通过标准 |
|---|---|---|
| 1 | 单浏览器发世界消息 | 输入即显示（乐观），`ChatSendRs` 后 mid 落定，无重复 |
| 2 | 两浏览器（两账号）同区 | A 发世界消息，B 在 200ms 内收到 |
| 3 | 两浏览器互发私聊 | 双方消息按 mid 有序，未读红点正确，打开会话清零 |
| 4 | B 关页面后 A 发私聊，B 重开 | B 会话列表显示未读，打开后消息完整 |
| 5 | 断网 5s 再恢复 | 自动补齐缺口，无重复、无缺失 |
| 6 | 快速连发 10 条 | 第 2 条起被 **game 内存限流**拒绝并显示倒计时，被拒的不入列表 |
| 7 | kill 一个 chat 实例 | 客户端无感，mid 不重号 |
| 8 | **停掉全部 chat 实例** | 发言回 `SERVICE_UNAVAILABLE`，**登录等 game 功能完全正常**（隔离性） |
| 9 | 发 500 条压测 | 面板不卡（合并下发 + 300 条上限），内存稳定 |
| 10 | **伪造 zoneId / allianceId 发言** | 服务端忽略客户端字段，消息落到玩家真实所属频道（防伪造验收） |
| 11 | **入盟后立即发联盟消息** | 订阅下发生效，同盟成员收到 |

### 17.3 指标清单（`ChatMetric implements MetricName`，禁裸字符串）

| 枚举 | 指标名 | 类型 | 标签 | 告警 |
|---|---|---|---|---|
| `PUBLISH_DURATION` | `chat.publish.duration` | Timer | `kind`,`result` | P99 > 30ms |
| `PUBLISH_COUNT` | `chat.publish.count` | Counter | `kind`,`result` | — |
| `PUBLISH_REJECTED` | `chat.publish.rejected` | Counter | `reason`,`side`(game/chat) | 拒绝率 > 5% |
| `SEQUENCE_DURATION` | `chat.sequence.duration` | Timer | `mode`(lua/lease) | P99 > 3ms |
| `LEASE_ACQUIRE` | `chat.lease.acquire` | Counter | `result` | fenced 突增 |
| `FANOUT_DURATION` | `chat.fanout.duration` | Timer | `mode` | P99 > 10ms |
| `FANOUT_TARGETS` | `chat.fanout.targets` | Summary | `mode` | — |
| `HISTORY_DURATION` | `chat.history.duration` | Timer | `source`(local/stream/mongo) | mongo 占比 > 10% |
| `CACHE_HIT` | `chat.cache.hit` | Counter | `layer` | 命中率 < 50% |
| `ARCHIVE_LAG` | `chat.archive.lag` | Gauge | — | > 10000 条 |
| **`FORWARD_DURATION`** | `chat.game.forward.duration` | Timer | `kind`,`result` | **P99 > 50ms（保护 PlayerActor）** |
| **`FORWARD_TIMEOUT`** | `chat.game.forward.timeout` | Counter | — | **任何非零即告警** |
| `SUBSCRIPTION_SIZE` | `chat.gateway.subscription.size` | Gauge | `ck`（高基数需采样） | — |
| `REDIS_ERROR` | `chat.redis.error` | Counter | `op` | 任何非零 |

### 17.4 观测面板
1. 黄金四指标：发言 QPS / P99 延迟 / 错误率 / 饱和度（归档 lag + Redis QPS）。
2. 无状态健康度：各 chat 实例流量均衡度（最大/最小 < 1.5）、实例数、租约 fenced 率。
3. **game 侧影响**：`chat.game.forward.duration` P99、`forward.timeout` 计数、game 主链路 P99 对比基线。
4. 扩散效率：`fanout.targets` 分布、每消息 gRPC 调用数（应 ≈ 网关数）。
5. 存储：Redis 内存/QPS/慢日志、Stream 长度、Mongo 归档批大小与延迟。

---

## 18. 改动文件总清单

### 新增
```
【协议】common/src/main/proto/chat_client.proto                 ← 手写
【chat】chat/.../channel/{ChannelKind,ChannelKey}.java
        chat/.../store/{ChatChannelStore,ChatSessionStore}.java
        chat/.../pipeline/{ChatPipeline,ContentGuard,SensitiveWordGuard,BlockGuard,StrangerGuard}.java
        chat/.../service/ChatPublishService.java
        chat/.../fanout/ChatFanout.java
        chat/.../verticle/ChatArchiveActor.java                 ← ChatDataActor 降级更名
        chat/src/main/resources/lua/{chat_publish.lua,chat_lease.lua}
【game】game/.../rpc/handler/chat/{ChatSendHandler,ChatHistoryHandler,
                                  ChatSessionListHandler,ChatReadHandler}.java
        game/.../playerservice/chat/{ChatClient,ChatGuard,ChatSubscriptionClient}.java
【gateway】gateway/.../net/RoomSubscriptionTable.java
【api】 api/.../metrics/impl/ChatMetric.java
        api/.../redis/{RedisStreamOps,RedisScriptCache}.java
【压测】benchmark/.../ChatStatelessBenchmark.java
```

### 修改
```
codegen/protocol-segments.yml            ← chat / chat_ntf 段（§12.1）
common/src/main/resources/playmore.rpc   ← GameToChat consumer + 6 个 rpc 方法（§12.3）
api/.../redis/RedisManagerComponent.java ← Hash/Stream/EVALSHA/batch
api/.../verticle/eventbus/event/impl/ChatEvent.java  ← 归档/租约事件（守 §1.3 白名单）
chat/.../module/ChatModule.java:69-75    ← serverId 配置化（阻塞点 A）
chat/.../component/ChatDataComponent.java ← 部署归档 Actor
chat/.../component/ChatMessageSinkImpl.java ← 实现 Publish/History/Sessions/MarkRead
chat/src/main/resources/application.conf ← chat.* 配置 + Mongo 索引（§13.5）
game/.../rpc/handler/login/RoleLoginHandler.java ← 登录后下发订阅（§13.4）
game/.../module/GameModule.java（或 transport.conf） ← GameToChat consumer 注入
game/src/main/resources/transport.conf   ← chat consumer 方法级治理（timeout=1000）
gateway/.../component/GatewayMessageSinkImpl.java ← roomBroadcast + updateRoomSubscription
gateway/.../net/ConnectionContext.java   ← 关闭时 unsubscribeAll
❌ gateway/.../component/GateNetComponent.java —— 不改（上行零改动）
```

### 自动生成（禁手改，跑 `generate.bat`）
```
codegen/protocol-id-registry.yml
common/.../chat/{ChatCmd,ChatNtfCmd}.java
common/.../chat/client/proto/*.java
transport/.../protocol/ProtocolMessages.java
transport/src/main/proto/transport.proto + Rpc*Service*
{chat,game,gateway}/src/main/resources/transport-generated.conf
docs/rpc-catalog.md
```

### h5-client
```
新增：src/game/chatBus.ts · src/stores/chat.ts · src/views/components/ChatPanel.vue
修改：scripts/gen-proto.mjs · src/net/cmd.ts · src/net/session.ts · src/views/GameView.vue
生成：src/net/proto/bundle.js / bundle.d.ts（npm run gen:proto）
```

---

## 19. 常见质疑（Q&A）

**Q1：聊天不重要，值得这么设计吗？**
正因为不重要，才**不该成为单点、也不该在故障时牵连主链路**。收益是"chat 可以随便挂、随便重启、随便扩容"，而增量成本主要落在"趁骨架期改骨架"。

**Q2：game 转发不是把聊天塞进主链路了吗？和"不牵连主链路"矛盾吗？**
不矛盾。牵连的边界由三道闸控制：① `timeout=1000ms` + `failsafe` + `retries=1`；② `game.chat.enabled` 一键关闭；③ `game.chat.await-result=false` 降级为 fire-and-forget。**chat 全挂时 game 只是每条发言多等最多 1s 然后回错误码**，登录完全不受影响（§17.2-场景 8 专门验收这一点）。

**Q3：每条消息多一次 Redis RTT + 多一跳 gRPC，不心疼？**
端到端 P50 ~1.0~1.5ms，相对聊天感知阈值（100ms 级）可忽略。而这一跳换来的是：删掉整套档案组件、权限校验零 IO、联盟频道难题消失、伪造漏洞补掉（§2.6）。**净收益为正**。

**Q4：为什么不学 game 做房间分片 Actor（有状态 + 定期存档）？**
那是 L0：性能上限最高但运维复杂度也最高（rebalance、迁移窗口、双写风险）。本方案用"L1 地基 + 可选租约"拿到 L0 的 ~90% 性能，同时保留任意增删实例的运维属性。**失败模式是退化而非出错**。

**Q5：Redis 挂了怎么办？**
R1 的降级：发言快速失败（明确错误码），系统公告走直推旁路，**游戏主流程完全不受影响**。

**Q6：本地缓存不是又变有状态了？**
C5 判定的是"是否持有**权威可写**状态"。只读副本 + 可随时丢弃 + 有失效机制 = 纯性能优化。硬约束：**禁止参与写路径、禁止作为定序依据**（D9）。而 game 转发后，连"档案只读缓存"都不需要了。

**Q7：gateway 的订阅表和连接态不也是有状态？**
是，但那是**连接的自然归属**（TCP 连接无法序列化外置），且丢失后果是"客户端重连 + game 重新下发即重建"而非数据错误（§5.4-Q2 四点对比）。

---

## 20. 决策清单（全部已定，2026-08-26）

| # | 决策 | 结论 | 落地位置 |
|---|---|---|---|
| 1 | 私聊会话标识 | ✅ **确定性 key `pm:{min}-{max}`** | §6.3；`key=String chatKey` |
| 2 | 世界频道粒度 | ✅ **一区一房 `wd:{zoneId}`**（`REGION` 仅预留不实现） | §6.2 |
| 3 | 接入路径 | ✅ **game 转发**（client → gateway → game → chat；下行不经 game） | §2.6 |
| 4 | 实施范围 | ✅ **做到 C1（含私聊）** + 新增 **C3（租约批量定序）** | §16 |
| 5 | codegen 加 TS 输出（消灭 h5-client 手抄 cmdId） | ✅ **做**（新增 A4 阶段，0.5 人日） | §16-A4；产物 `h5-client/src/net/cmd.generated.ts` |
| 6 | 玩家档案写入方 | ⚠️ **已被 game 转发消解** —— 不再需要 `chat:profile:{roleId}`。<br>但由此暴露的「**私聊会话列表要显示对方昵称**」缺口，改用 **会话 meta 双方昵称快照**（零额外 key、零额外 RTT） | §5.6（含三方案对比与选型理由） |
| 7 | Redis 部署形态 | ✅ **线上主从 + 哨兵；开发环境单实例**（key 已带 hash tag，可平滑升 Cluster） | §9-D19；配置分环境 |
| 8 | 租约批量定序 | ✅ **本期实现**（默认 `chat.lease.enabled=false`，灰度开启） | §9.1 + §7.1 Lua fencing 分支 + §16-C3 |
| 9 | h5-client 聊天面板位置 | ✅ **左下独立面板**（日志是调试、聊天是业务） | §15.9 |
| **10** | **（新增问题）新消息同步风暴** | ✅ 5 类风暴逐类防护；**框架已有 3 处设施可直接兜住 S1/S2/S4/S5 的大头**，唯一缺口是 S3 补洞风暴（需客户端纪律） | **§10.6** |

### 20.1 决策 6 的说明（为什么"game 登录时写档案"不需要做了）

你选的是「game 登录时写 `chat:profile`」，方向正确 —— 但在 **game 转发**确定之后，这一项的**主要用途已经消失**：

| 用途 | 原方案（gateway 直连） | 现在（game 转发） |
|---|---|---|
| 发言时取自己的昵称/头像/等级 | 查 `chat:profile` | ✅ **game 转发直接携带**（零 IO、权威防伪造） |
| 联盟频道取 allianceId | 查 `chat:profile` 或信任客户端 | ✅ **game 转发携带** |
| **私聊会话列表取对方昵称** | 查 `chat:profile` | ⚠️ **仍然缺** —— A 的 game 服不携带 B 的信息，且 B 可能离线 |

即：只剩「对方昵称」一个用途。为它单独维护一套 `chat:profile` key + 登录写入 + 过期风险，不如**把双方昵称快照直接存进会话 meta**（`n1/p1/f1`、`n2/p2/f2`）：

- **零额外 key**：复用已存在的 `chat:ch:{pm:A-B}:m` Hash；
- **零额外 RTT**：`HSET` 并入已有的定序 Lua（发言者是 min 侧就写 `n1`，max 侧就写 `n2`）；
- **顺带解决摘要**：`lc` 字段存最后一条消息摘要 → **拉会话列表只需 `ZREVRANGE` + 批量 `HMGET`，完全不碰 Stream**（从 N 次 Stream 查询降为 1 次 pipeline）；
- **不会过期错乱**：昵称快照随每次发言更新，且 TTL 与会话同生命周期。

若后续出现「chat 侧需要任意玩家昵称」的新场景（如 GM 后台按 roleId 反查），直接查 Mongo 消息的 `rn` 字段即可，仍不需要 profile key。

> **如果你仍希望保留 `chat:profile`**（例如未来做"最近联系人推荐"需要未聊过的玩家昵称），告诉我即可加回，成本是 1 个 key + game 登录 1 次 `SET`。但当前 22 项功能矩阵（§11.3）里没有这样的场景 —— 好友/联盟成员列表由 game 下发时自带昵称。
</content>
<parameter name="explanation">按已定的「game 转发」接入路径重写方案文档，贯彻其对档案、校验分工、订阅驱动、协议契约、风险与实施路线的全部连带影响