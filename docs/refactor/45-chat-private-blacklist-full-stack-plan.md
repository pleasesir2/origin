# 45 · 私聊黑名单（拉黑）全栈方案 —— 从 H5 界面到 Mongo 落地

> 状态：**已实施**（P0~P5 全部落地，编译/构建通过，2026-08-27；联调验收 A1~A14 待执行）
> 关联：`docs/refactor/44-chat-stateless-architecture-and-implementation.md`（chat 无状态架构，下称 **doc/44**）、
> `docs/refactor/43-async-load-cache-zero-block-plan.md`（AsyncLoadCache）、`AGENTS.md`（项目强制规范）
> 作者：playmore · 日期：2026-08-27

---

## 0. 一页速览（TL;DR）

| 项 | 结论 |
|---|---|
| **需求** | 玩家在世界聊天大厅点击某个玩家 → 拉黑；此后**被拉黑者无法把私聊消息发给我** |
| **生效范围** | **仅私聊**（`CHANNEL_PRIVATE`）。世界/联盟/区域/系统频道**不做任何过滤**（世界大厅只是拉黑入口） |
| **拦截点** | chat 服发言管线 `BlockGuard`（已存在，本期修正其正确性并接上数据源） |
| **方向语义** | 单向：`A 拉黑 B` ⇒ `B → A` 私聊被拒；`A → B` 不受影响（A 仍可主动私聊 B） |
| **权威落地** | MongoDB 集合 `chat_block`，`_id = blocker roleId`，单文档存全部黑名单 |
| **热态** | Redis Hash `chat:blk:{roleId}`（版本化缓存 + 墓碑，单 RTT 判定，cache-aside） |
| **写入路径** | H5 → gateway（纯转发）→ game `ChatBlockHandler`（PlayerActor 串行校验）→ chat `RpcChatService.Block` → Mongo → Redis |
| **新增协议** | 客户端 4 条（`ChatBlockRq/Rs`、`ChatBlockListRq/Rs`，cmdId 由生成器自动分配 6011~6014）；内部 RPC 2 个方法 |
| **前端** | 新增 `PlayerActionMenu.vue`（昵称点击菜单：私聊 / 拉黑 / 解除）+ `BlockListPanel.vue`（黑名单管理）+ store/session 扩展 |
| **GM** | gm-admin 新页面 → account `/chat-block/*`（HMAC+CIDR）→ 新 consumer `AccountToChat` → chat |
| **性能** | 私聊拦截 **1 次 Redis EVAL**（与改造前 1 次 SISMEMBER 同等 RTT，正确性从"冷 miss 漏放"提升为强一致）；拉黑写入 2 次 Mongo + 1 次 Redis（极低频） |
| **不做（明确边界）** | 不过滤世界频道消息、不过滤历史消息、不清理已有私聊会话、不做双向屏蔽、不做好友系统、game 侧**不缓存**黑名单 |

**一句话架构**：黑名单是 **chat 域自治数据**（Mongo 权威 + Redis 热态），game 只做「权威身份 + 参数校验 + 转发」，前端只做「入口 UI + 列表展示」，**没有第二个地方持有这份状态**。

---

## 1. 需求与验收标准

### 1.1 用户故事

1. 作为玩家，我在世界聊天大厅看到某人刷屏骚扰，**点击他的昵称** → 弹出操作菜单 → 点击「拉黑」→ 二次确认 → 提示「已拉黑 XXX，对方无法再私聊你」。
2. 此后该玩家**给我发私聊会失败**（他侧收到「对方拒绝接收你的消息」），我不会收到任何私聊推送、不会产生未读红点。
3. 我仍然能在世界大厅**看到他的世界发言**（本期不屏蔽公共频道），也仍然可以主动私聊他。
4. 我可以打开「黑名单」面板查看已拉黑的人（昵称 + 拉黑时间），点击「解除」立即恢复。
5. 我换设备/重新登录后，黑名单状态一致（服务端权威，登录后拉取）。
6. 作为 GM，我可以在后台按 roleId 查询某玩家的黑名单，并强制解除/清空（处理申诉），改动**即时生效**。

### 1.2 验收标准（可执行）

| # | 场景 | 期望 |
|---|---|---|
| A1 | A 拉黑 B，B 私聊 A | B 收到 `ChatSendRs.code = 6`，A 无推送、无未读、Redis Stream 无该消息 |
| A2 | A 拉黑 B，A 私聊 B | 正常送达（单向语义） |
| A3 | A 重复拉黑 B（连点/重试） | 幂等：仍返回成功，`total` 不变，Mongo `ids` 无重复项 |
| A4 | A 拉黑自己 | `code = 2`（非法目标），无任何写入 |
| A5 | A 拉黑到达上限（默认 100） | `code = 3`，前端提示「黑名单已满，请先解除部分」 |
| A6 | A 解除拉黑 B，B 立即私聊 A | 送达（Redis 增量维护或墓碑失效均需在 1 次操作内生效） |
| A7 | 手动 `DEL chat:blk:{A}` 后 B 私聊 A | 仍被拦截（回源 Mongo 重建缓存），`chat.block.cache.miss` +1 |
| A8 | Mongo 宕机 + Redis 无缓存，B 私聊 A | 按 `chat.block.fail-open`（默认 true）放行，`chat.mongo.error` +1 触发告警 |
| A9 | 多 chat 实例：实例1 写入，实例2 判定 | 立即生效（chat 无进程内正缓存） |
| A10 | GM 强制解除 | 玩家侧下次私聊立即放行；玩家客户端重新拉列表后 UI 同步 |
| A11 | 客户端上报超长/含控制字符的 `target_name` | 服务端截断 24 字符 + 剔除控制字符后存储，不影响任何判定 |
| A12 | 拉黑操作刷接口（1 秒 50 次） | game 侧内存限流拦截，`code = 6`（操作过快），Mongo 无压力 |
| A13 | 离线玩家被拉黑 / 拉黑离线玩家 | 均成功（黑名单与在线状态无关） |
| A14 | 协议号 | `generate.bat` 后 `ChatCmd`/`cmd.generated.ts` 同时出现 6011~6014，无人肉挑号 |

---

## 2. 现状盘点（改造前的事实）

| 位置 | 现状 | 结论 |
|---|---|---|
| `chat/.../pipeline/BlockGuard.java` | 已存在。私聊时 `SISMEMBER chat:blk:{peerOf(sender)} sender` → 命中则 `Verdict.reject("BLOCKED")` | 拦截骨架**已就位**，本期只换数据源 |
| `chat/.../service/ChatPublishService.java:173` | `case "BLOCKED" -> 6` | 客户端错误码 **6 = 被对方拉黑**，已是稳定契约 |
| Redis `chat:blk:{roleId}` | **从未被任何代码写入**（全仓检索仅 `BlockGuard` 读） | ⇒ 拉黑功能实际处于「永不命中」状态；**无历史数据，零迁移成本** |
| `doc/44 §8` Redis key 表 | 登记为 `chat:block:{roleId}` Set/30d | 与代码实际前缀（`chat:blk:`）不一致 ⇒ 本期以**代码前缀 `chat:blk:` 为准**，并回写 doc/44 勘误 |
| `game/.../chat/ChatClient.java` | game→chat 转发层，含 `send/history/sessions/markRead`，硬超时 1.2s + 指标 | 新增 `block/blockList` 照抄此范式 |
| `game/.../handler/chat/ChatSendHandler.java` | `@CmdHandler(rqCmd, rsCmd)`，默认 `route="player"`，在 PlayerActor 虚拟线程执行 | 新 handler 照抄 |
| `gateway/.../GateNetComponent.java:438` | 按帧头 cmdId 透传到 game，**无 cmd 白名单** | ⇒ 新协议 **gateway 零改动** |
| `h5-client/.../ChatPanel.vue:61` | 点击昵称 → `store.requestPrivate(...)` 直接进私聊 | 改为弹出操作菜单 |
| `h5-client/src/stores/chat.ts` | 无黑名单状态 | 新增 `blockedIds` / `blockLimit` |
| `common/src/main/resources/playmore.rpc` | `RpcChatService` 有 4 个强类型方法；account 无 chat consumer | 新增 2 方法 + 1 consumer |
| `gm-admin` | `GmGroovyController` / `GmHotfixController` 已是「HMAC 转发 account」范式 | GM 页面照抄 |

> **重要结论**：本期不是"从零造功能"，而是「**把已存在的拦截点接上一条真实的数据链路**」。改动面因此可以做到很小且不动热路径。

---

## 3. 设计决策（ADR）

### D1 · 生效范围只做私聊 —— 为什么这是对的

需求原文是「被拉黑玩家无法将消息**发给**当前玩家」。世界频道是**广播语义**（消息发给频道，不是发给某人），"发给我"在世界频道不成立；真正的「点对点投递」只有私聊。

因此：
- 拦截放在**发送侧**（chat 发言管线），被拉黑者的消息**根本不入库、不扇出**（不是"发了但我看不到"）——链路更短、更省资源、语义更硬。
- 世界频道**零改动**：`ChatFanoutIndex.doFanout` 的热路径（万人房逐连接构造 protobuf）**一行都不碰**，无任何性能风险。

> 若将来要"世界大厅也屏蔽его发言"，本方案已在 §11.2 预留了扩展点（`scope` 位掩码 + game 侧反向索引），届时改动局限在扇出层，**协议不变**。

### D2 · 权威落 Mongo `chat_block`，一玩家一文档

| 候选 | 取舍 | 结论 |
|---|---|---|
| **chat 侧 Mongo 集合 `chat_block`** | 与 `chat_msg` 同域同库；判定方（chat）直接拥有数据，零跨服跳数；单文档原子；GM 查询简单 | ✅ **采用** |
| 玩家存档 | 随存档落库，但 chat 判定需反向拉取（跨 game / 玩家离线时拿不到）；私聊双方可能在不同 game | ❌ |
| 只放 Redis | Redis 清库/驱逐即丢玩家数据，客服申诉无据 | ❌ |

**一玩家一文档**的理由：黑名单是「玩家私有的小集合」（上限 100），单文档 ≈ 4KB（远低于 16MB 上限），读写各 1 次 IO 且天然原子，**不需要事务**。

### D3 · Redis 只做缓存，chat 进程内**不做正缓存**

doc/44 的 C5 铁律：「chat 实例里没有任何一份数据只有我知道」。

- 若在 chat 进程内缓存黑名单 ⇒ 多实例失效问题（GM 在实例 A 改，实例 B 还拦着）⇒ 需要 Pub/Sub 广播失效 ⇒ 复杂度爆炸。
- 本方案：**Redis 是唯一热态真相源**，进程内只用 `AsyncLoadCache`（doc/43）做**回源在途去重**（同一 roleId 的并发 Mongo miss 只打一次库），加载完立刻写 Redis 并让本地条目短 TTL（1s）自然消失。
- 结果：**任意 chat 实例、任意时刻的判定结果一致**，无跨实例失效通道。

### D4 · 缓存一致性：版本化 Hash + 墓碑（默认模式）

朴素 cache-aside（写后 DEL、读后 SET）在「fill 与写交错」时会留下**脏缓存长达 TTL**。黑名单是"安全语义"数据，脏缓存意味着「解除了还拦着」或「拉黑了不生效」，必须解决。

**方案**：Redis 侧用 **Hash** 同时存版本与成员，两段 Lua 保证原子：

```
key   = chat:blk:{roleId}          (Hash)
field v            = Mongo 文档版本号（每次变更 $inc 1）
field p            = "1" 表示 partial（墓碑：内容不可信，读必回源）
field m:{targetId} = "1"           （被拉黑者成员位）
TTL   = chat.block.cache-ttl-days（默认 30d），每次读命中续期
```

状态机（完整覆盖，实现者照表写 Lua 即可）：

| 事件 | key 不存在 | key 存在且 `v == newVer-1` 且非 partial | 其它（版本跳变 / partial） |
|---|---|---|---|
| **写**（Mongo 已成功，得到 newVer） | 写墓碑：`HSET v=newVer, p=1` + PEXPIRE（**不写成员**） | 增量维护：`HSET m:x=1` 或 `HDEL m:x`，`HSET v=newVer`，PEXPIRE | 写墓碑：`HSET v=newVer, p=1` |
| **读**（判定） | 返回 `-1` ⇒ 回源 | PEXPIRE + `HEXISTS m:cand` ⇒ 0/1 | partial ⇒ 返回 `-1` ⇒ 回源 |
| **回源 fill**（Mongo 快照版本 snapVer） | 重建：`DEL` + `HSET v=snapVer` + 全部成员 + PEXPIRE | `v > snapVer` ⇒ 只续期（快照过旧，丢弃）；`v == snapVer` 且 partial ⇒ 重建；`v < snapVer` ⇒ 重建 | 同左 |

**为什么严密**：任何"版本不连续"的写都退化成墓碑；墓碑让读必回源；回源只在「快照版本 ≥ 缓存版本」时才敢重建。**不存在**"用旧快照覆盖新写入"的窗口。

**可切换的简化模式**（配置 `chat.block.cache-mode`）：

| 模式 | 行为 | RTT | 一致性 | 适用 |
|---|---|---|---|---|
| `version`（默认） | 上表状态机 | 读 1 次 EVAL | 强（无脏窗口） | 生产 |
| `simple` | 写后 DEL；fill 无版本；TTL 压到 5min | 读 1 次 EVAL | 极小概率脏 ≤ 5min | 排障/降复杂度 |
| `none` | 不用 Redis，每次私聊直读 Mongo（投影 `{ids:1}`） | 读 1 次 Mongo 点查（~1ms） | 强 | 私聊 QPS 很低 / Redis 故障演练 |

### D5 · 上限校验用「读-判-写」，不上 CAS

- 同一玩家的拉黑请求在其 **PlayerActor 上天然串行**（game 侧），并发只可能来自「玩家 + GM 同时操作」这一极端场景，最坏结果是黑名单**多 1 项**（无害，且 GM 侧本就能再删）。
- 因此：`findOne`（判上限/判重）→ `updateCollectionWithOptions`（`$addToSet` + `$inc v`）两次往返，**无 CAS、无补偿路径**。拉黑是人均个位数的操作，2 次往返毫无压力。
- ⚠️ 反面教材（禁止采用）：`upsert` + query 带版本号做 CAS ⇒ 版本不匹配时 upsert 会撞 `_id` 唯一键抛 `E11000`，需要额外识别与重试，复杂度换来的收益为零。
- 附录 A 给出「Mongo 4.2+ 聚合管道 update 单往返原子上限」作为**可选**优化（含 Vert.x API 限制说明）。

### D6 · game 侧不缓存、不落库黑名单

game 只负责：① 身份权威（roleId 来自 PlayerActor，客户端伪造不了）；② 参数校验（自我拉黑、op 合法性）；③ 操作限流（内存，零 IO）；④ 转发 + 超时保护。

**理由**：本期拦截只发生在 chat；game 若缓存一份就必须处理失效（GM 改动、跨服、多 game），是纯负债。

### D7 · 客户端传来的 `target_name` 只作展示，永不参与判定

黑名单列表要显示"我拉黑了谁"的昵称，但 chat 服**不持有** `roleId → 昵称` 映射（doc/44 §5.6：昵称是发言时的快照）。

方案：客户端从被点击的那条消息里取 `senderName` 一起上报 → 服务端**消毒**（截断 24 字符、剔除 `\p{Cntrl}`、trim）后作为快照存 Mongo `nm.{id}.n`，仅用于列表展示。判定只用 `roleId`。

---

## 4. 端到端架构与时序

### 4.1 组件关系（本期新增标 ★）

```
┌───────────────────────── H5 Client (h5-client) ─────────────────────────┐
│ ChatPanel.vue ──点击昵称──▶ ★PlayerActionMenu.vue ──▶ 私聊 / 拉黑 / 解除 │
│      ▲                              │                                   │
│      │                              ▼                                   │
│ ★BlockListPanel.vue ◀── stores/chat.ts（★blockedIds / blockLimit）      │
│                                     │                                   │
│                         net/session.ts（★blockPlayer / fetchBlockList）  │
└──────────────────────────────────┬──────────────────────────────────────┘
                                   │ WebSocket（AES + seq，cmdId 6011/6013）
┌──────────────────────────────────▼──────────────────────────────────────┐
│ gateway ── 纯转发（零改动）：cmdId 透传 RpcRequest ──▶ game              │
└──────────────────────────────────┬──────────────────────────────────────┘
                                   │ gRPC RpcGameService.Cast/Call
┌──────────────────────────────────▼──────────────────────────────────────┐
│ game（PlayerActor 虚拟线程，串行）                                        │
│   ★ChatBlockHandler(6011/6012) ─┐                                       │
│   ★ChatBlockListHandler(6013/6014)─┤                                     │
│                                  ▼                                       │
│   ChatClient（★block / ★blockList，硬超时 1.2s + 指标）                  │
│   ★ChatBlockRateLimiter（内存限流，零 IO）                               │
└──────────────────────────────────┬──────────────────────────────────────┘
                                   │ gRPC ★RpcChatService.Block / BlockList
┌──────────────────────────────────▼──────────────────────────────────────┐
│ chat（EventLoop + Future 链，无本地状态）                                 │
│   ChatMessageSinkImpl（★block / ★blockList）                            │
│        ▼                                                                 │
│   ★ChatBlockService（校验 / 消毒 / 审计 / 指标）                         │
│        ▼                                                                 │
│   ★ChatBlockStore ──── Mongo chat_block（权威）                          │
│        │           └── Redis chat:blk:{id}（Hash 热态，★2 段 Lua）        │
│        │           └── AsyncLoadCache（回源在途去重）                     │
│        ▼                                                                 │
│   BlockGuard（★改造：sIsMember → blockStore.isBlocked）                  │
│        ▲                                                                 │
│   ChatPipeline ◀── ChatPublishService.publish（私聊路径）                 │
└──────────────────────────────────────────────────────────────────────────┘
                                   ▲
        ┌──────────────────────────┴───────────────────────────┐
        │ account ★ChatBlockRoutes(/chat-block/*) + ★consumer  │
        │        ▲ HMAC-SHA256 + CIDR + 开关                    │
        │ gm-admin ★GmChatBlockController + ★chatblock/index.vue│
        └───────────────────────────────────────────────────────┘
```

### 4.2 时序 1 · 拉黑（成功路径）

```
Client            gateway     game(PlayerActor)          chat                 Mongo        Redis
  │ ChatBlockRq(6011)  │             │                     │                    │            │
  │ target=B,op=1,name │             │                     │                    │            │
  ├───────────────────▶├────────────▶│                     │                    │            │
  │                    │  ① 校验 target>0 && target!=self  │                    │            │
  │                    │  ② 内存限流（500ms / 20次每分钟） │                    │            │
  │                    │             │ Block(owner=A,B,1)  │                    │            │
  │                    │             ├────────────────────▶│                    │            │
  │                    │             │                     │ ③ 消毒 name        │            │
  │                    │             │                     │ findOne({_id:A},{ids:1,nm:1})   │
  │                    │             │                     ├───────────────────▶│            │
  │                    │             │                     │◀── {ids:[...],v:6}─┤            │
  │                    │             │                     │ ④ 判重/判上限      │            │
  │                    │             │                     │ update $addToSet+$inc v ⇒ v=7   │
  │                    │             │                     ├───────────────────▶│            │
  │                    │             │                     │ ⑤ EVAL block_write.lua(v=7)     │
  │                    │             │                     ├────────────────────────────────▶│
  │                    │             │◀ ChatBlockRs(0,total=3) ─────────────────┤            │
  │◀ ChatBlockRs(6012) ┤◀────────────┤                     │                    │            │
  │ ⑥ store.blockedIds += B；toast「已拉黑」                │                    │            │
```

### 4.3 时序 2 · 被拉黑者发私聊（拦截；含冷 miss 分支）

```
B(Client)   game(B)      chat                         Redis                Mongo
  │ ChatSendRq │           │                            │                    │
  │ kind=PRIVATE,target=A  │                            │                    │
  ├───────────▶│  ChatGuard（禁言/限流，内存）           │                    │
  │            │  Publish(sender=B,target=A)            │                    │
  │            ├──────────▶│ resolve ⇒ ck=pm:{min}-{max}│                    │
  │            │           │ pipeline: content → sensitive → ★block          │
  │            │           │ blocker = ck.peerOf(B) = A │                    │
  │            │           │ EVAL block_check.lua       │                    │
  │            │           ├───────────────────────────▶│                    │
  │            │           │        ┌── 命中(1) ────────┤ 拦截               │
  │            │           │        ├── 未命中(0) ──────┤ 放行               │
  │            │           │        └── -1(无缓存/墓碑) ┤                    │
  │            │           │ 回源：AsyncLoadCache.get(A) → findOne({_id:A})   │
  │            │           ├────────────────────────────────────────────────▶│
  │            │           │◀── {ids:[B,...], v:7} ──────────────────────────┤
  │            │           │ EVAL block_fill.lua(snapVer=7, members)         │
  │            │           ├───────────────────────────▶│                    │
  │            │           │ 本地判定 ids.contains(B) ⇒ 拦截                 │
  │            │◀ ChatPublishRs(code=6) ─────────────────┤                    │
  │◀ ChatSendRs(code=6)    │                            │                    │
  │ 前端提示「对方拒绝接收你的消息」（无重试按钮）        │                    │
```

> 关键点：**拦截发生在写入之前**——不占 `mid` 水位、不进 Stream、不进归档、不扇出、A 侧零感知。

### 4.4 时序 3 · 登录拉取黑名单（UI 状态）

```
Client ── RoleLoginRs(1104) ──▶ 进入游戏
Client ── ChatBlockListRq(6013, limit=100) ──▶ game ── BlockList(A) ──▶ chat
                                                       findOne({_id:A}) ⇒ ids + nm
Client ◀ ChatBlockListRs(6014, entries[{roleId,name,blockTime}], limit=100) ◀──┘
store.blockedIds = entries.map(roleId)   // 仅用于 UI（菜单显示"解除拉黑"、黑名单面板）
```

> 注意：**列表读 Mongo，不读 Redis**。Redis 只有 id 没有昵称快照，且列表是低频操作，直读权威最简单。

### 4.5 时序 4 · GM 强制解除

```
gm-admin 页面 ──POST /gm/chat-block/remove──▶ GmChatBlockController
   └─ HMAC-SHA256(secret, POST, /chat-block/remove, ts, body, nonce)
      ──▶ account ChatBlockRoutes（开关 → CIDR → 验签 → NonceReplayGuard）
          ──▶ RpcChatServiceClient.block(owner, target, op=2, byGm=true)
              ──▶ chat：跳过上限校验 + 审计日志(by=gm) → Mongo → Redis
   ◀── {code:0,total:2} ◀── 页面刷新列表
效果：被解除者下次私聊立即放行（Redis 增量维护或墓碑，1 次操作内生效）
```

---

## 5. 数据落地设计

### 5.1 MongoDB 集合 `chat_block`

- **库**：chat 服默认库（`MongoManagerComponent.getDefaultClient()`，与 `chat_msg` 同库）
- **集合名常量**：`ChatBlockStore.COLLECTION = "chat_block"`

文档结构：

```json
{
  "_id": 100001,                                  // long：拉黑发起人 roleId（blocker），唯一主键
  "ids": [200002, 300003],                        // long[]：被拉黑 roleId（$addToSet 幂等；上限 chat.block.max-size）
  "nm": {                                         // 展示快照：被拉黑者 id（字符串 key）→ 元信息
    "200002": { "n": "刷屏怪", "t": 1756272000000, "s": 1 },
    "300003": { "n": "小号广告",  "t": 1756275600000, "s": 1 }
  },
  "v": 7,                                         // long：版本号，每次变更 $inc 1（Redis 缓存一致性依据）
  "u": 1756275600000,                             // long：最后更新时间（ms）
  "gm": 1                                         // int（可选）：被 GM 操作过的次数（审计辅助）
}
```

字段说明与约束：

| 字段 | 类型 | 说明 |
|---|---|---|
| `_id` | long | blocker roleId。**不使用自增 id / ObjectId**——业务主键天然唯一，点查零索引成本 |
| `ids` | array\<long\> | 判定用的唯一真相；`$addToSet` 保证幂等无重复 |
| `nm.{id}.n` | string | 昵称快照（≤24 字符，已消毒）。仅展示 |
| `nm.{id}.t` | long | 拉黑时间戳（ms），列表按此倒序 |
| `nm.{id}.s` | int | **scope 位掩码**，`bit0=私聊`。本期恒为 `1`；为 §11.2 的"扩范围"预留，读侧本期忽略 |
| `v` | long | 版本号。**只增不减**，缓存状态机依赖它 |
| `u` | long | 最后更新时间，运维排查用 |

**索引策略**：**只有默认 `_id` 索引**。
- 判定与列表都是 `_id` 点查 ⇒ 无需二级索引。
- ⚠️ **明确不建** `ids` 多键索引：唯一用途是"谁拉黑了我"的反向查询，而本期私聊拦截查的是**接收方的正向集合**，反向查询无业务需求；多键索引会带来写放大与索引膨胀。（§11.2 若开世界过滤，反向能力由 game 内存索引提供，仍不需要该索引。）

**容量估算**：10 万活跃玩家 × 平均 2 项 × ~80B ≈ **16MB**；极端 100 项文档 ≈ 4KB。可忽略。

**冷启动**：集合与文档均**惰性创建**（首次 `upsert` 自动建），无需 DDL、无需迁移脚本。

### 5.2 Redis 热态

| key | 类型 | field / member | TTL | 用途 |
|---|---|---|---|---|
| `chat:blk:{roleId}` | **Hash** | `v`=版本、`p`=partial 墓碑、`m:{targetId}`=1 | `chat.block.cache-ttl-days`（默认 30d，读命中续期） | 私聊判定（单 RTT） |
| `chat:blk:op:{roleId}` | String | 计数 | 60s | （可选）拉黑操作跨实例兜底限流，主限流在 game 内存 |

> ⚠️ **类型变更提示**：doc/44 与旧 `BlockGuard` 把 `chat:blk:{id}` 当 **Set**。因该 key **从未被写入过**（全仓仅读），本期直接改为 Hash，**无数据迁移**。
> **上线前置步骤（必须执行）**：清理开发/测试环境可能手工造过的旧 Set 残留，避免 `WRONGTYPE`：
> ```bash
> redis-cli --scan --pattern 'chat:blk:*' | xargs -r -n 100 redis-cli DEL
> ```
> 生产环境无需执行（从无写入），但发布检查单里保留该项。

### 5.3 Lua 脚本（放 `chat/src/main/resources/lua/`）

#### 5.3.1 `chat_block_check.lua` —— 判定（读路径，1 RTT）

```lua
-- 私聊黑名单判定（doc/refactor/45 §5.3.1）
-- KEYS[1] = chat:blk:{blockerRoleId}
-- ARGV[1] = 候选（发送者 roleId）
-- ARGV[2] = TTL 毫秒（0 = 不续期）
-- 返回： 1 = 已拉黑（拦截） / 0 = 未拉黑（放行） / -1 = 缓存不可用（调用方回源 Mongo）
local key = KEYS[1]
local ver = redis.call('HGET', key, 'v')
if not ver then
    return -1                          -- 未加载
end
if redis.call('HGET', key, 'p') == '1' then
    return -1                          -- 墓碑：内容不可信
end
if ARGV[2] ~= '0' then
    redis.call('PEXPIRE', key, ARGV[2])
end
if redis.call('HEXISTS', key, 'm:' .. ARGV[1]) == 1 then
    return 1
end
return 0
```

#### 5.3.2 `chat_block_write.lua` —— 写后维护（增量或墓碑）

```lua
-- 黑名单写后缓存维护（doc/refactor/45 §5.3.2）
-- KEYS[1] = chat:blk:{ownerRoleId}
-- ARGV[1] = 新版本号 newVer（Mongo $inc 之后的值）
-- ARGV[2] = 目标 roleId（clear 操作传空串）
-- ARGV[3] = 操作：'add' | 'remove' | 'clear'
-- ARGV[4] = TTL 毫秒
-- 返回：'incr'（增量维护成功） / 'tomb'（打墓碑，下次读回源）
local key, newVer, target, op, ttl = KEYS[1], tonumber(ARGV[1]), ARGV[2], ARGV[3], ARGV[4]

if op == 'clear' then
    -- 清空：直接重建为「空且完整」的缓存（版本对齐，成员为空）
    redis.call('DEL', key)
    redis.call('HSET', key, 'v', newVer)
    redis.call('PEXPIRE', key, ttl)
    return 'incr'
end

local cur = redis.call('HGET', key, 'v')
local partial = redis.call('HGET', key, 'p')
if cur and partial ~= '1' and tonumber(cur) == newVer - 1 then
    if op == 'add' then
        redis.call('HSET', key, 'm:' .. target, '1')
    else
        redis.call('HDEL', key, 'm:' .. target)
    end
    redis.call('HSET', key, 'v', newVer)
    redis.call('PEXPIRE', key, ttl)
    return 'incr'
end

-- 版本不连续 / 未加载 / 已是墓碑 ⇒ 打墓碑（读侧必回源）
redis.call('HSET', key, 'v', newVer)
redis.call('HSET', key, 'p', '1')
redis.call('PEXPIRE', key, ttl)
return 'tomb'
```

#### 5.3.3 `chat_block_fill.lua` —— 回源后重建（防旧快照覆盖新写入）

```lua
-- 黑名单缓存回填（doc/refactor/45 §5.3.3）
-- KEYS[1] = chat:blk:{ownerRoleId}
-- ARGV[1] = 快照版本 snapVer（来自 Mongo 文档 v；文档不存在传 0）
-- ARGV[2] = TTL 毫秒
-- ARGV[3..] = 成员 roleId 列表（可为空）
-- 返回：1 = 已重建 / 0 = 放弃（缓存版本更新，仅续期）
local key, snapVer, ttl = KEYS[1], tonumber(ARGV[1]), ARGV[2]
local cur = redis.call('HGET', key, 'v')
local partial = redis.call('HGET', key, 'p')

if cur then
    local curVer = tonumber(cur)
    -- 缓存版本更高 ⇒ 快照过旧，绝不覆盖
    if curVer > snapVer then
        redis.call('PEXPIRE', key, ttl)
        return 0
    end
    -- 版本相同且非墓碑 ⇒ 已是完整缓存，无需重建
    if curVer == snapVer and partial ~= '1' then
        redis.call('PEXPIRE', key, ttl)
        return 0
    end
end

redis.call('DEL', key)
redis.call('HSET', key, 'v', snapVer)
for i = 3, #ARGV do
    redis.call('HSET', key, 'm:' .. ARGV[i], '1')
end
redis.call('PEXPIRE', key, ttl)
return 1
```

> 三段脚本均经 `RedisScriptCache.eval(script, keys, args)`（自带 `EVALSHA` + `NOSCRIPT` 回退），与 `chat_publish.lua` 同款加载方式（`ChatChannelStore.loadLua` 可复用其模式）。

---

## 6. 协议设计

### 6.1 客户端协议（`common/src/main/proto/chat_client.proto` 追加）

在文件末尾 `ChatMuteNtf` 之后追加：

```proto
// ===== 私聊黑名单（docs/refactor/45）=====
// 生效范围：仅私聊。语义单向 —— A 拉黑 B ⇒ B 无法私聊 A，A 仍可私聊 B。

// 拉黑操作
message ChatBlockRq {
  int64  target_role_id = 1;      // 目标玩家（op=3 清空时忽略）
  int32  op             = 2;      // 1=拉黑 2=解除 3=清空全部
  string target_name    = 3;      // 昵称快照（展示用；服务端消毒后存储，永不参与判定）
}
message ChatBlockRs {
  int32 code           = 1;       // 0成功 1内部错误 2非法目标 3已达上限 4未拉黑 5功能关闭 6操作过快
  int64 target_role_id = 2;       // 回显（与请求配对）
  int32 op             = 3;       // 回显
  int32 total          = 4;       // 变更后黑名单数量
  int32 limit          = 5;       // 上限（客户端提示用）
}

// 黑名单条目
message ChatBlockEntry {
  int64  role_id    = 1;
  string name       = 2;          // 昵称快照（可能过期，仅展示）
  int64  block_time = 3;          // 拉黑时间（ms）
}
message ChatBlockListRq {
  int32 limit = 1;                // 期望条数（服务端 clamp 到 [1, max-size]）
}
message ChatBlockListRs {
  int32 code = 1;                 // 0成功 1内部错误
  repeated ChatBlockEntry entries = 2;   // 按 block_time 倒序
  int32 limit = 3;                // 服务端上限（客户端展示 "3/100"）
}

// 预留（本期不实现，§11.2）：黑名单变更推送（多端同步 / GM 强解即时通知）
// message ChatBlockChangedNtf { int64 target_role_id = 1; int32 op = 2; int32 total = 3; }
```

**错误码表（客户端必须逐条实现文案）**：

| code | 含义 | 前端文案建议 |
|---|---|---|
| 0 | 成功 | op=1「已拉黑 {name}，对方无法再私聊你」/ op=2「已解除对 {name} 的拉黑」 |
| 1 | 内部错误 | 「操作失败，请稍后重试」 |
| 2 | 非法目标（≤0 / 自己 / op 非法） | 「无法拉黑该对象」 |
| 3 | 已达上限 | 「黑名单已满（{limit}），请先解除部分」 |
| 4 | 未拉黑（解除时不存在） | 「对方不在你的黑名单中」（前端顺带纠正本地状态） |
| 5 | 功能关闭 | 「该功能暂未开放」 |
| 6 | 操作过快 | 「操作过于频繁，请稍后再试」 |

### 6.2 协议号分配（`codegen/protocol-segments.yml`）

`chat` 段的 `protoFiles.include` 是**白名单**——不加进去就不分配 cmdId（且不会报错，只会在运行期 `CMD_MESSAGE` 缺失）。必须改成：

```yaml
  chat:
    cmdClass: org.playmore.common.chat.ChatCmd
    audience: client
    rqRange: [6001]
    skipRanges:
      - [6301, 6400]
    protoFiles:
      - path: common/src/main/proto/chat_client.proto
        include: [ChatSendRq, ChatSendRs, ChatHistoryRq, ChatHistoryRs,
                  ChatSessionListRq, ChatSessionListRs, ChatReadRq, ChatReadRs,
                  ChatBlockRq, ChatBlockRs, ChatBlockListRq, ChatBlockListRs]   # ← 新增 4 个
```

跑 `generate.bat` 后预期（**以生成结果为准，禁止手写号**）：

| message | cmdId |
|---|---|
| `ChatBlockRq` / `ChatBlockRs` | 6011 / 6012 |
| `ChatBlockListRq` / `ChatBlockListRs` | 6013 / 6014 |

自动产出：`ChatCmd.CHAT_BLOCK_RQ/RS`、`CHAT_BLOCK_LIST_RQ/RS`、`codegen/protocol-id-registry.yml` 账本条目、`ProtocolMessages` 解析表、`h5-client/src/net/cmd.generated.ts`（`Cmd` + `CMD_MESSAGE` + `RQ_TO_RS`）、`docs/protocol-catalog.json`。

### 6.3 内部 RPC（`common/src/main/resources/playmore.rpc`）

> §4 铁律：**`playmore.rpc` 是唯一真相源**，只改这里 + Sink 实现，其余全部由 `generate.bat` 生成，禁止手改。

**（1）在「聊天」消息区追加**：

```proto
// 私聊黑名单操作（game 转发 / GM 直调，docs/refactor/45）
message ChatBlockReq {
    int64  role_id        = 1;            // 黑名单归属者（blocker）—— 权威值，由 game/account 填充
    int64  target_role_id = 2;            // 被拉黑者（op=3 时忽略）
    int32  op             = 3;            // 1=add 2=remove 3=clear
    string target_name    = 4;            // 昵称快照（展示用，服务端消毒）
    bool   by_gm          = 5;            // true = GM 通道（跳过上限校验 + 审计标记）
    string operator       = 6;            // 审计：GM 账号名 / "player"
    RpcRouteMeta route_meta = 10;
}
message ChatBlockRs2 {                    // 注：避免与客户端 proto 的 ChatBlockRs 同名混淆
    int32 code           = 1;             // 与客户端 code 语义一致（§6.1）
    int64 target_role_id = 2;
    int32 op             = 3;
    int32 total          = 4;
    int32 limit          = 5;
}

message ChatBlockListReq {
    int64 role_id = 1;
    int32 limit   = 2;
    RpcRouteMeta route_meta = 10;
}
message ChatBlockEntryView {
    int64  role_id    = 1;
    string name       = 2;
    int64  block_time = 3;
}
message ChatBlockListRs2 {
    int32 code = 1;
    repeated ChatBlockEntryView entries = 2;
    int32 limit = 3;
}
```

> 命名说明：transport 与 client 是两套独立 proto 包（`playmore.transport` vs `playmore.chat.client`），同名不冲突；但为避免 Java 侧 import 混淆（`ChatMsg` 已有先例，需要写全限定名），本期内部消息统一带 `2` 后缀，**降低误用风险**。

**（2）`service RpcChatService` 追加两个方法**：

```proto
    // 私聊黑名单变更（docs/refactor/45；幂等）
    rpc Block(ChatBlockReq) returns (ChatBlockRs2) {
        dispatch = "chat_message";
        reply = true;
    }
    // 私聊黑名单查询（Mongo 权威读，含昵称快照）
    rpc BlockList(ChatBlockListReq) returns (ChatBlockListRs2) {
        dispatch = "chat_message";
        reply = true;
    }
```

**（3）新增 consumer（account → chat，GM 通道）**：

```proto
// Account → Chat：GM 黑名单管理（docs/refactor/45 §9）
consumer AccountToChat : RpcChatService {
    module       = "account";
    providers    = "chat";
    group        = "default";
    load-balance = "round_robin";
    cluster      = "failfast";
    timeout      = 3000;
    retries      = 0;
}
```

**生成后必须存在的产物（验证点）**：
- `transport/src/main/proto/transport.proto` 出现 4 个新 message + 2 个 rpc
- `RpcChatService` / `RpcChatServiceClient` / `RpcChatServiceGrpcService` / `...GrpcClient` 新增方法与 `ServiceMethod` 常量
- `RpcChatServiceSink` 新增 2 个抽象方法 ⇒ **`ChatMessageSinkImpl` 不实现就编译失败**（这是我们要的强制力）
- `account/src/main/resources/transport-generated.conf` 出现 `consumers.RpcChatService`
- `docs/rpc-catalog.md` 更新

---

## 7. 服务端实现 —— chat 模块

### 7.1 新增文件清单

| 文件 | 职责 |
|---|---|
| `chat/src/main/java/org/playmore/chat/store/ChatBlockStore.java` | Mongo 权威 + Redis 热态 + Lua + 回源去重 |
| `chat/src/main/java/org/playmore/chat/service/ChatBlockService.java` | 参数校验 / 消毒 / 上限 / 审计 / 指标 / proto 组装 |
| `chat/src/main/resources/lua/chat_block_check.lua` | §5.3.1 |
| `chat/src/main/resources/lua/chat_block_write.lua` | §5.3.2 |
| `chat/src/main/resources/lua/chat_block_fill.lua` | §5.3.3 |

修改文件：
| 文件 | 修改点 |
|---|---|
| `chat/.../pipeline/BlockGuard.java` | 数据源换成 `ChatBlockStore.isBlocked`；fail-open 可配 + 指标 |
| `chat/.../component/ChatMessageSinkImpl.java` | 实现 `block` / `blockList`（Sink 新方法） |
| `chat/src/main/resources/application.conf` | 新增 `chat.block.*` 配置块 |
| `common/.../metrics/impl/ChatMetric.java` | 新增 4 个指标枚举（§10.1） |

### 7.2 `ChatBlockStore`（核心，完整骨架）

```java
package org.playmore.chat.store;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.ext.mongo.UpdateOptions;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.cache.AsyncLoadCache;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.api.redis.RedisScriptCache;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * 私聊黑名单存储（docs/refactor/45 §5 / §7.2）。
 * <p>
 * <b>分层</b>：Mongo {@code chat_block} 是权威（一玩家一文档，_id = blocker roleId）；
 * Redis Hash {@code chat:blk:{roleId}} 是热态缓存（版本化 + 墓碑，判定 1 次 RTT）。
 * <p>
 * <b>无进程内正缓存</b>（doc/44 C5）：{@link AsyncLoadCache} 仅用于「Mongo 回源在途去重」，
 * 条目 1s 即失效，任意 chat 实例的判定结果始终一致，无跨实例失效通道。
 * <p>
 * <b>写序</b>：先 Mongo（权威）后 Redis（缓存）；Redis 失败只影响缓存（下次读回源），
 * 绝不产生"持久化的错误判定"。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatBlockStore {

    /** Mongo 集合名（惰性创建，无需 DDL） */
    public static final String COLLECTION = "chat_block";

    private static final String KEY_PREFIX = "chat:blk:";

    private final RedisManagerComponent redis;
    private final RedisScriptCache scripts;
    private final MongoManagerComponent mongo;

    /** 回源在途去重：key = ownerRoleId，value = Mongo 快照 */
    private final AsyncLoadCache<Long, Snapshot, Snapshot> loader;

    private volatile String checkLua;
    private volatile String writeLua;
    private volatile String fillLua;

    @Inject
    public ChatBlockStore(RedisManagerComponent redis, RedisScriptCache scripts,
                          MongoManagerComponent mongo) {
        this.redis = redis;
        this.scripts = scripts;
        this.mongo = mongo;
        this.loader = AsyncLoadCache.<Long, Snapshot, Snapshot>builder()
                .name("chat-block")
                // 极短 TTL：只为吸收「同一 owner 的并发 miss」，不做长期缓存（C5）
                .cache(Caffeine.newBuilder()
                        .expireAfterWrite(Duration.ofMillis(
                                AppConfig.getLong("chat.block.inflight-cache-ms", 1000L)))
                        .maximumSize(AppConfig.getInt("chat.block.inflight-cache-size", 10_000))
                        .build())
                .loader(this::loadFromMongoAndFill)
                .sifter(s -> s)
                .reviver(s -> s)
                .loadTimeout(Duration.ofMillis(AppConfig.getLong("chat.block.mongo-timeout-ms", 800L)))
                .build();
    }

    /** Mongo 快照（判定 + 回填共用；list 走单独读取以拿昵称） */
    public record Snapshot(long version, List<Long> ids) {
        static final Snapshot EMPTY = new Snapshot(0L, List.of());
    }

    /** 黑名单条目（含昵称快照，列表展示用） */
    public record BlockEntry(long roleId, String name, long blockTime) {
    }

    /** 变更结果 */
    public record MutateResult(boolean ok, String reason, int total) {
        static MutateResult ok(int total) {
            return new MutateResult(true, null, total);
        }

        static MutateResult fail(String reason, int total) {
            return new MutateResult(false, reason, total);
        }
    }

    // ======================== 判定（热路径，1 RTT） ========================

    /**
     * {@code owner} 是否已拉黑 {@code candidate}（私聊拦截唯一入口）。
     *
     * @param owner     黑名单归属者（= 接收方）
     * @param candidate 候选（= 发送者）
     * @return true = 已拉黑（拦截）
     */
    public Future<Boolean> isBlocked(long owner, long candidate) {
        long start = System.nanoTime();
        String mode = AppConfig.getString("chat.block.cache-mode", "version");
        if ("none".equals(mode)) {
            return loadSnapshot(owner)
                    .map(s -> s.ids().contains(candidate))
                    .onSuccess(v -> recordCheck(start, "mongo"));
        }
        return scripts.eval(checkLua(), List.of(key(owner)),
                        List.of(String.valueOf(candidate), String.valueOf(ttlMillis())))
                .compose(resp -> {
                    long r = resp == null ? -1L : resp.toLong();
                    if (r >= 0) {
                        recordCheck(start, "redis");
                        return Future.succeededFuture(r == 1L);
                    }
                    // -1：未加载 / 墓碑 ⇒ 回源（在途去重）
                    MetricsManager.increment(ChatMetric.BLOCK_CACHE_MISS, "owner_bucket", bucket(owner));
                    return loader.get(owner)
                            .map(s -> s.ids().contains(candidate))
                            .onSuccess(v -> recordCheck(start, "mongo"));
                });
    }

    // ======================== 变更（低频） ========================

    /**
     * 拉黑（幂等）。
     *
     * @param owner  归属者
     * @param target 目标
     * @param name   昵称快照（已消毒）
     * @param byGm   GM 通道（跳过上限）
     */
    public Future<MutateResult> add(long owner, long target, String name, boolean byGm) {
        int limit = maxSize();
        return readDoc(owner, new JsonObject().put("ids", 1).put("v", 1))
                .compose(doc -> {
                    List<Long> ids = idsOf(doc);
                    if (ids.contains(target)) {
                        return Future.succeededFuture(MutateResult.ok(ids.size()));   // 幂等
                    }
                    if (!byGm && ids.size() >= limit) {
                        return Future.succeededFuture(MutateResult.fail("LIMIT", ids.size()));
                    }
                    long now = System.currentTimeMillis();
                    JsonObject update = new JsonObject()
                            .put("$addToSet", new JsonObject().put("ids", target))
                            .put("$set", new JsonObject()
                                    .put("nm." + target, new JsonObject()
                                            .put("n", name == null ? "" : name)
                                            .put("t", now)
                                            .put("s", 1))            // scope 位掩码：bit0=私聊
                                    .put("u", now))
                            .put("$inc", new JsonObject().put("v", 1L));
                    if (byGm) {
                        update.getJsonObject("$inc").put("gm", 1);
                    }
                    return applyMongo(owner, update)
                            .compose(newVer -> syncCache(owner, newVer, target, "add")
                                    .map(v -> MutateResult.ok(ids.size() + 1)));
                })
                .onFailure(t -> {
                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "block_add");
                    log.error("[block-add] 失败 owner={} target={}", owner, target, t);
                });
    }

    /** 解除拉黑（幂等：不存在返回 NOT_FOUND，不写库） */
    public Future<MutateResult> remove(long owner, long target, boolean byGm) {
        return readDoc(owner, new JsonObject().put("ids", 1).put("v", 1))
                .compose(doc -> {
                    List<Long> ids = idsOf(doc);
                    if (!ids.contains(target)) {
                        return Future.succeededFuture(MutateResult.fail("NOT_FOUND", ids.size()));
                    }
                    long now = System.currentTimeMillis();
                    JsonObject update = new JsonObject()
                            .put("$pull", new JsonObject().put("ids", target))
                            .put("$unset", new JsonObject().put("nm." + target, ""))
                            .put("$set", new JsonObject().put("u", now))
                            .put("$inc", new JsonObject().put("v", 1L));
                    if (byGm) {
                        update.getJsonObject("$inc").put("gm", 1);
                    }
                    return applyMongo(owner, update)
                            .compose(newVer -> syncCache(owner, newVer, target, "remove")
                                    .map(v -> MutateResult.ok(ids.size() - 1)));
                })
                .onFailure(t -> {
                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "block_remove");
                    log.error("[block-remove] 失败 owner={} target={}", owner, target, t);
                });
    }

    /** 清空（玩家一键清空 / GM 处置） */
    public Future<MutateResult> clear(long owner, boolean byGm) {
        long now = System.currentTimeMillis();
        JsonObject update = new JsonObject()
                .put("$set", new JsonObject()
                        .put("ids", new io.vertx.core.json.JsonArray())
                        .put("nm", new JsonObject())
                        .put("u", now))
                .put("$inc", new JsonObject().put("v", 1L));
        if (byGm) {
            update.getJsonObject("$inc").put("gm", 1);
        }
        return applyMongo(owner, update)
                .compose(newVer -> syncCache(owner, newVer, 0L, "clear")
                        .map(v -> MutateResult.ok(0)))
                .onFailure(t -> {
                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "block_clear");
                    log.error("[block-clear] 失败 owner={}", owner, t);
                });
    }

    // ======================== 列表（Mongo 权威读，含昵称） ========================

    /** 黑名单列表（按拉黑时间倒序，最多 limit 条） */
    public Future<List<BlockEntry>> list(long owner, int limit) {
        return readDoc(owner, new JsonObject().put("ids", 1).put("nm", 1))
                .map(doc -> {
                    if (doc == null) {
                        return List.<BlockEntry>of();
                    }
                    JsonObject nm = doc.getJsonObject("nm", new JsonObject());
                    List<BlockEntry> out = new ArrayList<>();
                    for (Long id : idsOf(doc)) {
                        JsonObject meta = nm.getJsonObject(String.valueOf(id), new JsonObject());
                        out.add(new BlockEntry(id, meta.getString("n", ""), meta.getLong("t", 0L)));
                    }
                    out.sort(Comparator.comparingLong(BlockEntry::blockTime).reversed());
                    return out.size() > limit ? List.copyOf(out.subList(0, limit)) : List.copyOf(out);
                })
                .otherwise(t -> {
                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "block_list");
                    log.error("[block-list] 失败 owner={}", owner, t);
                    return List.of();
                });
    }

    // ======================== 内部：Mongo ========================

    private Future<JsonObject> readDoc(long owner, JsonObject fields) {
        return mongoClient().findOne(COLLECTION, new JsonObject().put("_id", owner), fields);
    }

    /** 应用更新并返回新版本号（upsert；返回 -1 表示版本未知 ⇒ 缓存必然打墓碑） */
    private Future<Long> applyMongo(long owner, JsonObject update) {
        return mongoClient().updateCollectionWithOptions(COLLECTION,
                        new JsonObject().put("_id", owner), update,
                        new UpdateOptions().setUpsert(true))
                // 更新后重读版本（1 次点查，投影仅 v；低频操作可接受，换来的是缓存增量维护）
                .compose(r -> readDoc(owner, new JsonObject().put("v", 1))
                        .map(doc -> doc == null ? -1L : doc.getLong("v", -1L)));
    }

    private Future<Snapshot> loadSnapshot(long owner) {
        return readDoc(owner, new JsonObject().put("ids", 1).put("v", 1))
                .map(doc -> doc == null
                        ? Snapshot.EMPTY
                        : new Snapshot(doc.getLong("v", 0L), idsOf(doc)));
    }

    /** AsyncLoadCache loader：读 Mongo + 回填 Redis */
    private Future<Snapshot> loadFromMongoAndFill(long owner) {
        return loadSnapshot(owner).compose(snap -> {
            if ("none".equals(AppConfig.getString("chat.block.cache-mode", "version"))) {
                return Future.succeededFuture(snap);
            }
            List<String> argv = new ArrayList<>(2 + snap.ids().size());
            argv.add(String.valueOf(snap.version()));
            argv.add(String.valueOf(ttlMillis()));
            snap.ids().forEach(id -> argv.add(String.valueOf(id)));
            return scripts.eval(fillLua(), List.of(key(owner)), argv)
                    .map(r -> snap)
                    .otherwise(t -> {
                        MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "block_fill");
                        return snap;      // 回填失败不影响本次判定（用快照判）
                    });
        });
    }

    // ======================== 内部：Redis ========================

    /** 写后缓存维护（增量或墓碑）；失败即删 key（收敛到回源），绝不留脏 */
    private Future<Void> syncCache(long owner, long newVer, long target, String op) {
        if ("none".equals(AppConfig.getString("chat.block.cache-mode", "version"))) {
            return Future.succeededFuture();
        }
        if (newVer <= 0) {
            // 版本未知：直接删缓存，下次读回源
            return redis.del(key(owner)).mapEmpty();
        }
        return scripts.eval(writeLua(), List.of(key(owner)),
                        List.of(String.valueOf(newVer), String.valueOf(target), op,
                                String.valueOf(ttlMillis())))
                .<Void>mapEmpty()
                .recover(t -> {
                    MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "block_write");
                    log.warn("[block-cache] 维护失败，删除缓存 owner={} op={}", owner, op, t);
                    return redis.del(key(owner)).mapEmpty();
                });
    }

    // ======================== 内部：工具 ========================

    private MongoClient mongoClient() {
        return mongo.getDefaultClient();
    }

    private static List<Long> idsOf(JsonObject doc) {
        if (doc == null) {
            return List.of();
        }
        io.vertx.core.json.JsonArray arr = doc.getJsonArray("ids");
        if (arr == null || arr.isEmpty()) {
            return List.of();
        }
        List<Long> out = new ArrayList<>(arr.size());
        for (int i = 0; i < arr.size(); i++) {
            out.add(((Number) arr.getValue(i)).longValue());
        }
        return out;
    }

    private static String key(long owner) {
        return KEY_PREFIX + owner;
    }

    public static int maxSize() {
        return AppConfig.getInt("chat.block.max-size", 100);
    }

    private static long ttlMillis() {
        return AppConfig.getLong("chat.block.cache-ttl-days", 30L) * 86_400_000L;
    }

    /** 指标 tag 降基数：owner 分桶（防高基数标签） */
    private static String bucket(long owner) {
        return String.valueOf(owner % 16);
    }

    private void recordCheck(long startNanos, String source) {
        MetricsManager.record(ChatMetric.BLOCK_CHECK_DURATION,
                Duration.ofNanos(System.nanoTime() - startNanos), "source", source);
    }

    private String checkLua() {
        String s = checkLua;
        if (s == null) {
            synchronized (this) {
                if (checkLua == null) {
                    checkLua = loadLua("chat_block_check.lua");
                }
                s = checkLua;
            }
        }
        return s;
    }

    // writeLua() / fillLua() 同款双检锁（略，实现时照抄 checkLua）

    private static String loadLua(String name) {
        try (InputStream in = ChatBlockStore.class.getClassLoader().getResourceAsStream("lua/" + name)) {
            if (in == null) {
                throw new IllegalStateException("Lua 脚本不存在: lua/" + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Lua 脚本加载失败: " + name, e);
        }
    }
}
```

> **实现注意**
> 1. `applyMongo` 里"更新后重读 v"是为了拿到精确新版本以支持缓存**增量维护**。若嫌多一次点查，可改为「更新前 v + 1」（`readDoc` 已取过 v）——但 GM 与玩家并发时会算错版本，届时 `write.lua` 会打墓碑（自愈，仅多一次回源）。两种都正确，默认用重读（更稳）。
> 2. `redis.del(key)` 用的是 `RedisManagerComponent#del`（已存在）。其余 Redis 操作**全部走 Lua**——黑名单读写都是"多命令原子组合"，为它们新增单命令封装没有意义（因此 **api 模块零改动**）。

### 7.3 `ChatBlockService`（校验 / 消毒 / 审计）

```java
package org.playmore.chat.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import lombok.extern.log4j.Log4j2;
import org.playmore.chat.store.ChatBlockStore;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.proto.ChatBlockEntryView;
import org.playmore.common.transport.proto.ChatBlockListReq;
import org.playmore.common.transport.proto.ChatBlockListRs2;
import org.playmore.common.transport.proto.ChatBlockReq;
import org.playmore.common.transport.proto.ChatBlockRs2;

/**
 * 私聊黑名单服务（docs/refactor/45 §7.3）。
 * <p>
 * 职责：功能开关 → 参数校验 → 昵称消毒 → 委托 {@link ChatBlockStore} → 审计日志 + 指标 → proto 组装。
 * <b>无本地状态</b>（任意 chat 实例可服务任意请求）。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatBlockService {

    /** op 常量（与客户端协议一致） */
    public static final int OP_ADD = 1;
    public static final int OP_REMOVE = 2;
    public static final int OP_CLEAR = 3;

    private final ChatBlockStore store;

    @Inject
    public ChatBlockService(ChatBlockStore store) {
        this.store = store;
    }

    public Future<ChatBlockRs2> block(ChatBlockReq rq) {
        int limit = ChatBlockStore.maxSize();
        if (!AppConfig.getBoolean("chat.block.enabled", true)) {
            return Future.succeededFuture(rs(5, rq, 0, limit));
        }
        long owner = rq.getRoleId();
        long target = rq.getTargetRoleId();
        int op = rq.getOp();
        if (owner <= 0 || op < OP_ADD || op > OP_CLEAR
                || (op != OP_CLEAR && (target <= 0 || target == owner))) {
            MetricsManager.increment(ChatMetric.BLOCK_OP, "op", String.valueOf(op),
                    "result", "bad_param", "side", rq.getByGm() ? "gm" : "player");
            return Future.succeededFuture(rs(2, rq, 0, limit));
        }
        String name = sanitizeName(rq.getTargetName());
        Future<ChatBlockStore.MutateResult> action = switch (op) {
            case OP_ADD -> store.add(owner, target, name, rq.getByGm());
            case OP_REMOVE -> store.remove(owner, target, rq.getByGm());
            default -> store.clear(owner, rq.getByGm());
        };
        return action.map(r -> {
            String result = r.ok() ? "ok" : r.reason().toLowerCase();
            MetricsManager.increment(ChatMetric.BLOCK_OP, "op", String.valueOf(op),
                    "result", result, "side", rq.getByGm() ? "gm" : "player");
            // 审计（结构化；GM 操作必留痕）
            log.info("[block] op={} owner={} target={} byGm={} operator={} result={} total={}",
                    op, owner, target, rq.getByGm(),
                    rq.getOperator().isEmpty() ? "player" : rq.getOperator(), result, r.total());
            if (r.ok()) {
                return rs(0, rq, r.total(), limit);
            }
            int code = switch (r.reason()) {
                case "LIMIT" -> 3;
                case "NOT_FOUND" -> 4;
                default -> 1;
            };
            return rs(code, rq, r.total(), limit);
        }).otherwise(t -> {
            log.error("[block] 异常 owner={} target={} op={}", owner, target, op, t);
            return rs(1, rq, 0, limit);
        });
    }

    public Future<ChatBlockListRs2> blockList(ChatBlockListReq rq) {
        int limit = Math.min(Math.max(rq.getLimit() <= 0 ? ChatBlockStore.maxSize() : rq.getLimit(), 1),
                ChatBlockStore.maxSize());
        return store.list(rq.getRoleId(), limit)
                .map(entries -> {
                    ChatBlockListRs2.Builder b = ChatBlockListRs2.newBuilder()
                            .setCode(0)
                            .setLimit(ChatBlockStore.maxSize());
                    for (ChatBlockStore.BlockEntry e : entries) {
                        b.addEntries(ChatBlockEntryView.newBuilder()
                                .setRoleId(e.roleId())
                                .setName(e.name())
                                .setBlockTime(e.blockTime())
                                .build());
                    }
                    return b.build();
                })
                .otherwise(t -> ChatBlockListRs2.newBuilder().setCode(1)
                        .setLimit(ChatBlockStore.maxSize()).build());
    }

    /**
     * 昵称消毒（D7）：剔除控制字符 → trim → 截断。
     * <b>只用于展示</b>，任何判定都不看它。
     */
    private static String sanitizeName(String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        String s = raw.replaceAll("\\p{Cntrl}", "").trim();
        int max = AppConfig.getInt("chat.block.name-max-len", 24);
        return s.length() > max ? s.substring(0, max) : s;
    }

    private static ChatBlockRs2 rs(int code, ChatBlockReq rq, int total, int limit) {
        return ChatBlockRs2.newBuilder()
                .setCode(code)
                .setTargetRoleId(rq.getTargetRoleId())
                .setOp(rq.getOp())
                .setTotal(total)
                .setLimit(limit)
                .build();
    }
}
```

### 7.4 `BlockGuard` 改造（唯一拦截点）

```java
// chat/src/main/java/org/playmore/chat/pipeline/BlockGuard.java
@Singleton
public class BlockGuard implements PublishGuard {

    private final ChatBlockStore blockStore;

    @Inject
    public BlockGuard(ChatBlockStore blockStore) {
        this.blockStore = blockStore;
    }

    @Override
    public String name() {
        return "block";
    }

    @Override
    public Future<Verdict> check(ChannelKey ck, ChatSenderContext sender, String content, int msgType) {
        // 仅私聊有拉黑语义（世界/联盟/系统频道不过滤，docs/refactor/45 §D1）
        if (ck.kind() != ChannelKind.PRIVATE) {
            return Future.succeededFuture(Verdict.ALLOW);
        }
        if (!AppConfig.getBoolean("chat.block.enabled", true)) {
            return Future.succeededFuture(Verdict.ALLOW);
        }
        // 方向语义（单向）：blocker = 接收方 = peerOf(发送者)；查"接收方是否拉黑了发送者"
        long blocker = ck.peerOf(sender.getRoleId());
        return blockStore.isBlocked(blocker, sender.getRoleId())
                .map(blocked -> {
                    if (blocked) {
                        MetricsManager.increment(ChatMetric.PUBLISH_REJECTED,
                                "reason", "BLOCKED", "side", "chat");
                        return Verdict.reject("BLOCKED");   // → 客户端 code 6（模糊化，防试探）
                    }
                    return Verdict.ALLOW;
                })
                .recover(t -> {
                    // 存储层全部异常已在 Store 内计指标；此处只决定放行/拦截策略
                    boolean failOpen = AppConfig.getBoolean("chat.block.fail-open", true);
                    MetricsManager.increment(ChatMetric.BLOCK_OP, "op", "check",
                            "result", failOpen ? "fail_open" : "fail_closed", "side", "chat");
                    return Future.succeededFuture(failOpen ? Verdict.ALLOW : Verdict.reject("BLOCKED"));
                });
    }
}
```

**改造带来的正确性提升**（务必写进 PR 描述）：改造前 `SISMEMBER` 在「Redis key 不存在」时返回 false 即放行 —— 也就是 Redis 冷启动/驱逐/过期后**拉黑静默失效**。改造后冷 miss 会回源 Mongo，只有"Mongo 也不可用"才按 `fail-open` 策略放行，且必有指标告警。

### 7.5 `ChatMessageSinkImpl` 新增两个方法

```java
    @Override
    public Future<ChatBlockRs2> block(ChatBlockReq request) {
        return blockService.block(request);
    }

    @Override
    public Future<ChatBlockListRs2> blockList(ChatBlockListReq request) {
        return blockService.blockList(request);
    }
```
（构造器注入 `ChatBlockService blockService`；`ChatModule` 无需改动——Guice `@Singleton` + `@Inject` 自动装配，`TransportSinkModule` 由生成器维护。）

### 7.6 配置（`chat/src/main/resources/application.conf`）

```hocon
chat {
  # ... 已有配置 ...

  # 私聊黑名单（docs/refactor/45）
  block {
    enabled            = true      # 总开关（false = Block RPC 返回 code=5 且 BlockGuard 直接放行）
    max-size           = 100       # 每人黑名单上限
    cache-mode         = "version" # version（默认，强一致）| simple | none
    cache-ttl-days     = 30        # Redis 缓存 TTL（读命中续期）
    fail-open          = true      # 存储不可用时放行（可用性优先；false = 一律拦截）
    name-max-len       = 24        # 昵称快照最大长度
    mongo-timeout-ms   = 800       # 回源硬超时
    inflight-cache-ms  = 1000      # 回源在途去重窗口（非业务缓存）
    inflight-cache-size = 10000
  }
}
```

`chat/src/main/resources/application-dev.conf` 可覆盖 `cache-ttl-days = 1`（本地调试更快收敛）。

---

## 8. 服务端实现 —— game 模块

### 8.1 新增/修改文件

| 文件 | 说明 |
|---|---|
| ★ `game/.../rpc/handler/chat/ChatBlockHandler.java` | cmd 6011/6012 |
| ★ `game/.../rpc/handler/chat/ChatBlockListHandler.java` | cmd 6013/6014 |
| ★ `game/.../logic/playerservice/chat/ChatBlockRateLimiter.java` | 内存限流（零 IO） |
| ✎ `game/.../logic/playerservice/chat/ChatClient.java` | 新增 `block` / `blockList` |

### 8.2 `ChatBlockHandler`

```java
package org.playmore.game.rpc.handler.chat;

import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.util.VertxUtil;
import org.playmore.common.chat.ChatCmd;
import org.playmore.common.chat.client.proto.ChatBlockRq;
import org.playmore.common.chat.client.proto.ChatBlockRs;
import org.playmore.game.domain.logic.playerservice.PlayerActor;
import org.playmore.game.domain.logic.playerservice.chat.ChatBlockRateLimiter;
import org.playmore.game.domain.logic.playerservice.chat.ChatClient;
import org.playmore.game.rpc.handler.BaseGatewayHandler;

/**
 * 私聊拉黑 / 解除（docs/refactor/45 §8.2）——在 PlayerActor 虚拟线程执行，天然串行。
 * <p>
 * 职责边界：① roleId 取自 Actor（客户端伪造不了）；② 自我拉黑与 op 合法性校验；
 * ③ 内存限流（防刷 Mongo）；④ 转发 chat（硬超时）。<b>game 不缓存黑名单</b>（§D6）。
 *
 * @author playmore
 */
@CmdHandler(rqCmd = ChatCmd.CHAT_BLOCK_RQ, rsCmd = ChatCmd.CHAT_BLOCK_RS)
public class ChatBlockHandler extends BaseGatewayHandler<ChatBlockRq, ChatBlockRs> {

    private static final int OP_CLEAR = 3;

    @Override
    public ChatBlockRs response(ChatBlockRq rq) throws Exception {
        PlayerActor actor = (PlayerActor) VertxUtil.actor();
        long roleId = actor.getRoleId();
        long target = rq.getTargetRoleId();
        int op = rq.getOp();

        // 1. 参数校验（早于任何 IO）
        if (op < 1 || op > OP_CLEAR || (op != OP_CLEAR && (target <= 0 || target == roleId))) {
            return ChatBlockRs.newBuilder().setCode(2).setOp(op).setTargetRoleId(target).build();
        }
        // 2. 内存限流（零 IO，防刷）
        if (!AppContext.getBean(ChatBlockRateLimiter.class).tryAcquire(roleId)) {
            return ChatBlockRs.newBuilder().setCode(6).setOp(op).setTargetRoleId(target).build();
        }
        // 3. 转发 chat
        return AppContext.getBean(ChatClient.class)
                .block(roleId, target, op, rq.getTargetName());
    }
}
```

`ChatBlockListHandler` 同款（无参数校验，`limit` 交服务端 clamp）：

```java
@CmdHandler(rqCmd = ChatCmd.CHAT_BLOCK_LIST_RQ, rsCmd = ChatCmd.CHAT_BLOCK_LIST_RS)
public class ChatBlockListHandler extends BaseGatewayHandler<ChatBlockListRq, ChatBlockListRs> {
    @Override
    public ChatBlockListRs response(ChatBlockListRq rq) throws Exception {
        PlayerActor actor = (PlayerActor) VertxUtil.actor();
        return AppContext.getBean(ChatClient.class).blockList(actor.getRoleId(), rq.getLimit());
    }
}
```

### 8.3 `ChatBlockRateLimiter`（内存限流）

```java
package org.playmore.game.domain.logic.playerservice.chat;

import com.google.inject.Singleton;
import org.playmore.common.config.AppConfig;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 拉黑操作限流（docs/refactor/45 §8.3）——纯内存、零 IO。
 * <p>
 * 双闸门：最小间隔（默认 500ms）+ 滚动分钟上限（默认 20 次）。
 * 正常路径由 PlayerActor 串行保证线程安全，ConcurrentHashMap 兜底跨 Actor 场景
 * （与 {@code ChatGuard#lastSendTs} 同款风格）。
 *
 * @author playmore
 */
@Singleton
public class ChatBlockRateLimiter {

    private record Window(long lastTs, long minuteStart, int count) {
    }

    private final Map<Long, Window> windows = new ConcurrentHashMap<>();

    public boolean tryAcquire(long roleId) {
        long minInterval = AppConfig.getLong("chat.block.min-interval-ms", 500L);
        int perMinute = AppConfig.getInt("chat.block.max-per-minute", 20);
        long now = System.currentTimeMillis();
        Window w = windows.get(roleId);
        if (w == null) {
            windows.put(roleId, new Window(now, now, 1));
            return true;
        }
        if (now - w.lastTs() < minInterval) {
            return false;
        }
        if (now - w.minuteStart() >= 60_000L) {
            windows.put(roleId, new Window(now, now, 1));
            return true;
        }
        if (w.count() >= perMinute) {
            return false;
        }
        windows.put(roleId, new Window(now, w.minuteStart(), w.count() + 1));
        return true;
    }
}
```

> 内存泄漏防护：`windows` 的 key 只在玩家操作拉黑时创建，条目 ~40B。若担心长尾，可在 `PlayerActor` 登出钩子里 `windows.remove(roleId)`（可选，P5）。

### 8.4 `ChatClient` 扩展（照抄现有 `send` 范式）

```java
    /** 拉黑 / 解除 / 清空（转发 chat；硬超时 1.2s，R16） */
    public ChatBlockRs block(long roleId, long target, int op, String targetName) {
        long start = System.currentTimeMillis();
        ChatBlockReq req = ChatBlockReq.newBuilder()
                .setRoleId(roleId)                       // 权威 roleId（客户端不参与）
                .setTargetRoleId(target)
                .setOp(op)
                .setTargetName(targetName == null ? "" : targetName)
                .setByGm(false)
                .setOperator("player")
                .build();
        try {
            ChatBlockRs2 rs = Future.await(service().block(req).timeout(HARD_TIMEOUT_MS, MS));
            MetricsManager.record(ChatMetric.FORWARD_DURATION,
                    java.time.Duration.ofMillis(System.currentTimeMillis() - start),
                    "kind", "block", "result", rs.getCode() == 0 ? "ok" : "rejected");
            return ChatBlockRs.newBuilder()
                    .setCode(rs.getCode())
                    .setTargetRoleId(rs.getTargetRoleId())
                    .setOp(rs.getOp())
                    .setTotal(rs.getTotal())
                    .setLimit(rs.getLimit())
                    .build();
        } catch (Throwable t) {
            MetricsManager.increment(ChatMetric.FORWARD_TIMEOUT, "kind", "block");
            return ChatBlockRs.newBuilder().setCode(1).setOp(op).setTargetRoleId(target).build();
        }
    }

    /** 黑名单列表 */
    public ChatBlockListRs blockList(long roleId, int limit) {
        try {
            ChatBlockListRs2 rs = Future.await(service()
                    .blockList(ChatBlockListReq.newBuilder().setRoleId(roleId).setLimit(limit).build())
                    .timeout(HARD_TIMEOUT_MS, MS));
            ChatBlockListRs.Builder b = ChatBlockListRs.newBuilder()
                    .setCode(rs.getCode()).setLimit(rs.getLimit());
            for (ChatBlockEntryView e : rs.getEntriesList()) {
                b.addEntries(ChatBlockEntry.newBuilder()
                        .setRoleId(e.getRoleId())
                        .setName(e.getName())
                        .setBlockTime(e.getBlockTime())
                        .build());
            }
            return b.build();
        } catch (Throwable t) {
            MetricsManager.increment(ChatMetric.FORWARD_TIMEOUT, "kind", "block_list");
            return ChatBlockListRs.newBuilder().setCode(1).build();
        }
    }
```

> ⚠️ 两套 proto 同名类需全限定名或 import 别名（本文件已有 `org.playmore.common.transport.proto.ChatHistoryRs` 全限定写法的先例，照办）。

---

## 9. GM 后台

### 9.1 account 模块

| 文件 | 说明 |
|---|---|
| ★ `account/.../verticle/http/handler/ChatBlockRoutes.java` | 挂载 `/chat-block/*`，中间件 = 配置自洽 → 开关 → CIDR → HMAC → NonceReplayGuard（**照抄 `HotfixRoutes`**） |
| ★ `account/.../service/ChatBlockAdminService.java` | 调 `RpcChatServiceClient.block/blockList`（`by_gm=true`，operator=GM 账号） |
| ✎ `account/src/main/resources/application.conf` | 新增 `chat.gm { enabled, secret, allowed-cidrs }`（**独立 secret**，不与 groovy/hotfix 共用） |
| ✎ `account/.../module/AccountModule.java` | 若路由注册是显式列表则追加（按现有 `RouteRegistrar` 装配方式） |

接口契约：

| 方法 | 路径 | 请求体 | 响应 |
|---|---|---|---|
| POST | `/chat-block/list` | `{"roleId":100001,"limit":100}` | `{"code":0,"limit":100,"entries":[{"roleId":200002,"name":"x","blockTime":1756...}]}` |
| POST | `/chat-block/remove` | `{"roleId":100001,"targetRoleId":200002,"operator":"admin"}` | `{"code":0,"total":1}` |
| POST | `/chat-block/add` | `{"roleId":100001,"targetRoleId":200002,"targetName":"x","operator":"admin"}` | `{"code":0,"total":2}` |
| POST | `/chat-block/clear` | `{"roleId":100001,"operator":"admin"}` | `{"code":0,"total":0}` |

签名规则（与 groovy/hotfix 完全一致）：`HmacAuth.sign(secret, "POST", path, timestamp, bodyBytes, nonce)`，请求头 `X-ChatBlock-Signature` / `X-ChatBlock-Timestamp` / `X-Auth-Nonce`，时间窗 ±5min，nonce 一次性消费。

### 9.2 gm-admin

| 文件 | 说明 |
|---|---|
| ★ `gm-admin/backend/ruoyi-admin/.../controller/gm/GmChatBlockController.java` | `@PreAuthorize("@ss.hasPermi('gm:chatblock:query'/'gm:chatblock:edit')")` + `@Log(title="聊天黑名单")`；HMAC 转发 account（**照抄 `GmGroovyController`**） |
| ★ `gm-admin/frontend/src/api/gm/chatblock.js` | `listBlock/removeBlock/addBlock/clearBlock` |
| ★ `gm-admin/frontend/src/views/gm/chatblock/index.vue` | 输入 roleId → 查询 → el-table（roleId / 昵称 / 拉黑时间 / 操作）→ 解除 / 清空（二次确认） |
| ✎ `gm-admin/backend/sql/`（新增 `gm_chatblock_menu.sql`） | ruoyi 菜单 + 权限点 `gm:chatblock:query` / `gm:chatblock:edit` |
| ✎ `gm-admin/backend/ruoyi-admin/src/main/resources/application.yml` | `gm.chatblock-secret`（与 account 的 `chat.gm.secret` 一致） |

审计：ruoyi `@Log` 记录操作人/IP/参数；chat 侧 `log.info("[block] ... byGm=true operator=admin ...")` 双向留痕（`side=gm` 指标可单独告警）。

---

## 10. 观测

### 10.1 指标（`common/.../metrics/impl/ChatMetric.java` 追加）

> **强制**：指标名必须来自枚举（AGENTS.md §2.1），禁止裸字符串。

```java
    /** 黑名单操作（tag: op=1/2/3/check, result=ok/limit/not_found/bad_param/error/fail_open, side=player/gm/chat） */
    BLOCK_OP("chat.block.op"),

    /** 黑名单判定耗时（tag: source=redis/mongo）—— P99 > 5ms 告警 */
    BLOCK_CHECK_DURATION("chat.block.check.duration"),

    /** 黑名单缓存未命中（tag: owner_bucket）—— 稳态命中率应 > 99%，突增说明 Redis 被驱逐 */
    BLOCK_CACHE_MISS("chat.block.cache.miss"),

    /** Mongo 操作异常（tag: op）—— 任何非零告警 */
    MONGO_ERROR("chat.mongo.error"),
```

### 10.2 告警规则

| 指标 | 阈值 | 含义 |
|---|---|---|
| `chat.block.check.duration` P99 | > 5ms | Redis 抖动或回源过多 |
| `chat.block.cache.miss` rate | > 1% of 私聊 QPS | Redis 内存不足/驱逐，或墓碑异常频繁 |
| `chat.mongo.error` | > 0 | 权威存储异常 ⇒ 已进入 fail-open 风险窗口 |
| `chat.block.op{result="fail_open"}` | > 0 | **拉黑正在静默失效**（最高优先级） |
| `chat.block.op{result="error"}` | > 0 | 写入失败，玩家操作未生效 |
| `chat.block.op{side="gm"}` | 日环比突增 | GM 权限滥用审计 |
| `chat.publish.rejected{reason="BLOCKED"}` | 观测项 | 拦截生效证据（联调时必须看到它涨） |

### 10.3 日志

- chat：`[block] op= owner= target= byGm= operator= result= total=`（INFO，含 traceId 由框架注入）
- chat：`[block-cache] 维护失败...`（WARN）、`[block-add/remove/clear] 失败...`（ERROR）
- game：无需额外日志（转发失败已计 `FORWARD_TIMEOUT`）

---

## 11. 前端实现（h5-client）

### 11.1 文件清单

| 文件 | 变更 |
|---|---|
| ✎ `src/net/session.ts` | hooks 新增 `onChatBlockRs` / `onChatBlockList`；新增方法 `blockPlayer` / `fetchBlockList`；`handlePacket` 新增 2 个 case |
| ✎ `src/stores/chat.ts` | state 新增 `blockedIds` / `blockLimit`；actions 新增 `setBlockList` / `applyBlockRs` / getter `isBlocked` |
| ★ `src/views/components/PlayerActionMenu.vue` | 昵称点击后的操作菜单（私聊 / 拉黑 / 解除拉黑 / 复制ID） |
| ★ `src/views/components/BlockListPanel.vue` | 黑名单管理覆盖层（列表 + 解除 + 空态 + 计数 `3/100`） |
| ✎ `src/views/components/ChatPanel.vue` | 昵称点击改为开菜单；头部加「🚫」入口；挂载两个新组件 |
| ✎ `src/views/GameView.vue`（或 hooks 装配处） | 接线 `onChatBlockRs` / `onChatBlockList`；进入 in-game 后 `fetchBlockList()` |
| ✎ `src/net/cmd.generated.ts` | **自动生成**（`generate.bat`），勿手改 |
| — `src/net/proto/bundle.js` | 由 `npm run gen:proto` 重新生成（新 message 必须在 bundle 里） |

### 11.2 `session.ts` 变更（精确代码）

```ts
// 1) SessionHooks 追加
  /** 拉黑操作回执（docs/refactor/45） */
  onChatBlockRs?: (rs: {
    code: number
    targetRoleId: string
    op: number
    total: number
    limit: number
  }) => void
  /** 黑名单列表 */
  onChatBlockList?: (rs: {
    code: number
    limit: number
    entries: { roleId: string; name: string; blockTime: string }[]
  }) => void

// 2) handlePacket 追加两个 case（放在 CHAT_MUTE_NTF 之后）
      case Cmd.CHAT_BLOCK_RS: {
        const rs = decodeMessage(packet.cmdId, body)
        const code = Number(rs.code ?? 1)
        this.hooks.onChatBlockRs?.({
          code,
          targetRoleId: String(rs.targetRoleId ?? '0'),
          op: Number(rs.op ?? 0),
          total: Number(rs.total ?? 0),
          limit: Number(rs.limit ?? 0)
        })
        if (code !== 0) {
          this.log(`黑名单操作失败: ${BLOCK_ERR[code] ?? `code=${code}`}`, 'err')
        }
        return
      }
      case Cmd.CHAT_BLOCK_LIST_RS: {
        const rs = decodeMessage(packet.cmdId, body)
        this.hooks.onChatBlockList?.({
          code: Number(rs.code ?? 1),
          limit: Number(rs.limit ?? 0),
          entries: ((rs.entries as Record<string, unknown>[]) ?? []).map((e) => ({
            roleId: String(e.roleId ?? '0'),
            name: String(e.name ?? ''),
            blockTime: String(e.blockTime ?? '0')
          }))
        })
        return
      }

// 3) 发送方法（放在 markChatRead 之后）
  /**
   * 拉黑 / 解除 / 清空（op: 1=拉黑 2=解除 3=清空）。
   * targetName 仅作服务端展示快照，服务端会消毒。
   */
  blockPlayer(targetRoleId: string | number, op: 1 | 2 | 3, targetName = ''): void {
    this.send(Cmd.CHAT_BLOCK_RQ, {
      targetRoleId: String(targetRoleId ?? 0),
      op,
      targetName
    })
  }

  /** 拉取黑名单列表（登录后 + 打开管理面板时） */
  fetchBlockList(limit = 100): void {
    this.send(Cmd.CHAT_BLOCK_LIST_RQ, { limit })
  }

// 4) 文件底部错误码文案表
/** 黑名单操作错误码 → 文案（docs/refactor/45 §6.1） */
const BLOCK_ERR: Record<number, string> = {
  1: '操作失败，请稍后重试',
  2: '无法拉黑该对象',
  3: '黑名单已满，请先解除部分',
  4: '对方不在你的黑名单中',
  5: '该功能暂未开放',
  6: '操作过于频繁，请稍后再试'
}
export { BLOCK_ERR }
```

另外，**私聊被拦截的文案**（`ChatSendRs.code = 6`）现在只有一行 `发言失败: code=6`，需要语义化。在 `CHAT_SEND_RS` 分支里替换：

```ts
        if (Number(rs.code) !== 0 && Number(rs.code) !== 3) {
          this.log(`发言失败: ${SEND_ERR[Number(rs.code)] ?? `code=${rs.code}`}`, 'err')
        }
// 文件底部
const SEND_ERR: Record<number, string> = {
  1: '服务器繁忙，请稍后重试',
  2: '你已被禁言',
  4: '内容不合法',
  5: '内容包含违规词',
  6: '对方拒绝接收你的消息',   // ← 被拉黑（模糊化，不告知"被谁拉黑"）
  7: '陌生人私聊次数已达上限',
  8: '无发言权限',
  9: '网络抖动，请重试'
}
```

### 11.3 `stores/chat.ts` 变更

```ts
// state 追加
    /** 我拉黑的玩家 roleId 列表（服务端权威；仅用于 UI 状态，不做消息过滤） */
    blockedIds: [] as string[],
    /** 黑名单上限（服务端下发） */
    blockLimit: 100,
    /** 黑名单条目（管理面板展示，含昵称与时间） */
    blockEntries: [] as { roleId: string; name: string; blockTime: string }[],

// getters 追加
    blockedCount(state): number {
      return state.blockedIds.length
    },

// actions 追加
    /** 我是否已拉黑该玩家（菜单显示"拉黑"还是"解除拉黑"） */
    isBlocked(roleId: string): boolean {
      return this.blockedIds.includes(String(roleId))
    },

    /** 服务端黑名单列表（权威覆盖） */
    setBlockList(rs: {
      code: number
      limit: number
      entries: { roleId: string; name: string; blockTime: string }[]
    }) {
      if (rs.code !== 0) {
        return
      }
      this.blockLimit = rs.limit || this.blockLimit
      this.blockEntries = rs.entries.slice()
      this.blockedIds = rs.entries.map((e) => e.roleId)
    },

    /**
     * 拉黑回执 → 本地状态（乐观更新一律以回执为准，服务器权威）。
     * code=4（未拉黑）也要纠正本地状态，避免 UI 与服务端漂移。
     */
    applyBlockRs(
      rs: { code: number; targetRoleId: string; op: number; total: number; limit: number },
      name = ''
    ) {
      if (rs.limit) {
        this.blockLimit = rs.limit
      }
      const id = rs.targetRoleId
      if (rs.code === 0 && rs.op === 1) {
        if (!this.blockedIds.includes(id)) {
          this.blockedIds.push(id)
          this.blockEntries.unshift({ roleId: id, name, blockTime: String(Date.now()) })
        }
      } else if ((rs.code === 0 || rs.code === 4) && rs.op === 2) {
        this.blockedIds = this.blockedIds.filter((x) => x !== id)
        this.blockEntries = this.blockEntries.filter((x) => x.roleId !== id)
      } else if (rs.code === 0 && rs.op === 3) {
        this.blockedIds = []
        this.blockEntries = []
      }
    },

// reset() 追加
      this.blockedIds = []
      this.blockEntries = []
```

> **明确不做**：`activeMessages` **不**按 `blockedIds` 过滤——本期不屏蔽世界频道消息（§D1）。若未来要做，只需在该 getter 上加一层 `filter`，改动 1 处。

### 11.4 `PlayerActionMenu.vue`（新增）

```vue
<template>
  <!-- 遮罩：点击任意处关闭（capture 阶段，避免与菜单按钮冲突） -->
  <div v-if="visible" class="menu-mask" @click="close" @contextmenu.prevent>
    <div class="action-menu" :style="posStyle" @click.stop>
      <div class="menu-title">{{ target.name || `玩家${target.roleId.slice(-4)}` }}</div>
      <button class="menu-item" @click="onPrivate">私聊</button>
      <button v-if="!blocked" class="menu-item danger" @click="onBlock">拉黑</button>
      <button v-else class="menu-item" @click="onUnblock">解除拉黑</button>
      <button class="menu-item" @click="onCopy">复制 ID</button>
    </div>

    <!-- 二次确认 -->
    <div v-if="confirming" class="confirm-box" @click.stop>
      <p class="confirm-text">
        拉黑「{{ target.name }}」后，<b>对方将无法向你发送私聊消息</b>。<br />
        你仍可在世界频道看到他的发言，也可以主动私聊他。
      </p>
      <div class="confirm-actions">
        <button class="btn-cancel" @click="confirming = false">取消</button>
        <button class="btn-danger" @click="doBlock">确认拉黑</button>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
/**
 * 玩家操作菜单（docs/refactor/45 §11.4）。
 * 由 ChatPanel 在点击消息昵称时唤起；位置跟随点击点（不越出面板）。
 */
import { computed, ref, watch } from 'vue'
import { useChatStore } from '../../stores/chat'
import { getSession } from '../../net/sessionHolder'

const props = defineProps<{
  visible: boolean
  target: { roleId: string; name: string }
  anchor: { x: number; y: number }
}>()
const emit = defineEmits<{ (e: 'close'): void }>()

const store = useChatStore()
const confirming = ref(false)

const blocked = computed(() => store.isBlocked(props.target.roleId))

/** 菜单定位：以点击点为基准，向上弹出，并做视口夹取 */
const posStyle = computed(() => {
  const menuW = 132
  const menuH = 150
  const x = Math.min(Math.max(props.anchor.x, 8), window.innerWidth - menuW - 8)
  const y = Math.min(Math.max(props.anchor.y - menuH, 8), window.innerHeight - menuH - 8)
  return { left: `${x}px`, top: `${y}px` }
})

watch(
  () => props.visible,
  (v) => {
    if (!v) confirming.value = false
  }
)

function close() {
  emit('close')
}

function onPrivate() {
  store.requestPrivate(props.target.roleId)
  close()
}

function onBlock() {
  confirming.value = true
}

function doBlock() {
  getSession()?.blockPlayer(props.target.roleId, 1, props.target.name)
  confirming.value = false
  close()
}

function onUnblock() {
  getSession()?.blockPlayer(props.target.roleId, 2)
  close()
}

async function onCopy() {
  try {
    await navigator.clipboard.writeText(props.target.roleId)
  } catch {
    // 忽略（非 HTTPS 环境无剪贴板权限）
  }
  close()
}
</script>

<style scoped>
.menu-mask {
  position: fixed;
  inset: 0;
  z-index: 60;
}
.action-menu {
  position: fixed;
  width: 132px;
  padding: 6px;
  border-radius: 10px;
  background: rgba(8, 20, 36, 0.95);
  border: 1px solid rgba(150, 212, 255, 0.25);
  box-shadow: 0 6px 24px rgba(0, 0, 0, 0.45);
}
.menu-title {
  font-size: 11px;
  color: var(--text-dim);
  padding: 4px 8px 6px;
  border-bottom: 1px solid rgba(150, 212, 255, 0.15);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}
.menu-item {
  display: block;
  width: 100%;
  padding: 7px 8px;
  border: none;
  background: transparent;
  color: var(--text);
  font-size: 12px;
  text-align: left;
  cursor: pointer;
  border-radius: 7px;
}
.menu-item:hover {
  background: rgba(111, 200, 248, 0.14);
}
.menu-item.danger {
  color: #ff8f8f;
}
.confirm-box {
  position: fixed;
  left: 50%;
  top: 42%;
  transform: translate(-50%, -50%);
  width: 300px;
  padding: 16px;
  border-radius: 12px;
  background: rgba(8, 20, 36, 0.97);
  border: 1px solid rgba(150, 212, 255, 0.3);
}
.confirm-text {
  font-size: 12px;
  line-height: 1.7;
  margin: 0 0 14px;
}
.confirm-actions {
  display: flex;
  gap: 8px;
  justify-content: flex-end;
}
.btn-cancel,
.btn-danger {
  padding: 6px 14px;
  border: none;
  border-radius: 8px;
  font-size: 12px;
  cursor: pointer;
}
.btn-cancel {
  background: rgba(255, 255, 255, 0.12);
  color: var(--text);
}
.btn-danger {
  background: linear-gradient(160deg, #d9534f, #b23b38);
  color: #fff;
}
</style>
```

### 11.5 `BlockListPanel.vue`（新增，黑名单管理）

结构要点（实现者可自由调整样式，但功能点必须齐）：

```vue
<template>
  <div v-if="visible" class="block-mask" @click.self="$emit('close')">
    <div class="block-panel glass-panel">
      <div class="bp-header">
        <span>黑名单（{{ store.blockedCount }}/{{ store.blockLimit }}）</span>
        <div>
          <button v-if="store.blockedCount" class="bp-clear" @click="onClear">清空</button>
          <button class="bp-close" @click="$emit('close')">×</button>
        </div>
      </div>
      <div class="bp-tip">被拉黑的玩家无法向你发送私聊消息；你仍能看到他们的世界频道发言。</div>
      <div class="bp-list">
        <div v-for="e in store.blockEntries" :key="e.roleId" class="bp-item">
          <div class="bp-avatar">{{ (e.name || e.roleId).slice(0, 1) }}</div>
          <div class="bp-meta">
            <div class="bp-name">{{ e.name || `玩家 ${e.roleId.slice(-4)}` }}</div>
            <div class="bp-time">{{ fmt(e.blockTime) }}</div>
          </div>
          <button class="bp-unblock" @click="onUnblock(e.roleId)">解除</button>
        </div>
        <div v-if="!store.blockEntries.length" class="bp-empty">
          还没有拉黑任何人<br /><span>在世界频道点击玩家昵称即可拉黑</span>
        </div>
      </div>
    </div>
  </div>
</template>
```

行为：
- `onMounted` / `visible` 变 true 时调用 `getSession()?.fetchBlockList(100)`（每次打开都拉最新，覆盖 GM 侧改动）。
- `onUnblock(id)` → `blockPlayer(id, 2)`；`onClear()` → 二次确认 → `blockPlayer(0, 3)`。
- `fmt(ms)` → `new Date(Number(ms)).toLocaleString()`；`blockTime === '0'` 显示 `—`。

### 11.6 `ChatPanel.vue` 改造点（精确 diff 描述）

1. **昵称点击改为开菜单**（第 57~66 行区域）：
```vue
            <span
              class="msg-sender"
              :class="{ clickable: canAct(m), blocked: store.isBlocked(m.senderRoleId) }"
              :title="canAct(m) ? '点击查看操作' : undefined"
              @click.stop="openMenu(m, $event)"
            >
              {{ m.senderName || `玩家${m.senderRoleId.slice(-4)}` }}
              <span v-if="store.isBlocked(m.senderRoleId)" class="blocked-tag">已拉黑</span>
            </span>
```
2. **头部增加黑名单入口**（`chat-toggle` 之前）：
```vue
        <button class="chat-block-entry" title="黑名单" @click.stop="blockPanel = true">🚫</button>
```
3. **script 追加**：
```ts
import PlayerActionMenu from './PlayerActionMenu.vue'
import BlockListPanel from './BlockListPanel.vue'

const blockPanel = ref(false)
const menu = ref({ visible: false, target: { roleId: '', name: '' }, anchor: { x: 0, y: 0 } })

/** 可对该发送者操作（他人、非系统号） */
function canAct(m: ChatMessage): boolean {
  return m.senderRoleId !== '0' && m.senderRoleId !== store.roleIdSafe
}

function openMenu(m: ChatMessage, ev: MouseEvent) {
  if (!canAct(m)) return
  menu.value = {
    visible: true,
    target: { roleId: m.senderRoleId, name: m.senderName || '' },
    anchor: { x: ev.clientX, y: ev.clientY }
  }
}
```
4. **template 末尾挂载**：
```vue
    <PlayerActionMenu
      :visible="menu.visible"
      :target="menu.target"
      :anchor="menu.anchor"
      @close="menu.visible = false"
    />
    <BlockListPanel :visible="blockPanel" @close="blockPanel = false" />
```
5. **保留旧交互的兼容**：`store.requestPrivate` 的 watch 逻辑不变（外部传入对方角色 ID 发起私聊仍走原路）。

### 11.7 hooks 接线（`GameView.vue` 或创建 session 的位置）

```ts
  onChatBlockRs: (rs) => {
    // pendingBlockName：发起拉黑时记录的昵称（用于本地条目展示）
    chatStore.applyBlockRs(rs, pendingBlockName.value)
    if (rs.code === 0) {
      toast(rs.op === 1 ? '已拉黑，对方无法再私聊你' : rs.op === 2 ? '已解除拉黑' : '已清空黑名单')
    } else {
      toast(BLOCK_ERR[rs.code] ?? '操作失败')
    }
  },
  onChatBlockList: (rs) => chatStore.setBlockList(rs),
```
并在会话状态变为 `in-game` 后调用一次 `session.fetchBlockList(100)`。

### 11.8 前端构建步骤（必须执行，否则新协议解码失败）

```bash
cd h5-client
npm run gen:proto      # 重新生成 src/net/proto/bundle.js（含 ChatBlockRq/Rs 等新 message）
npm run build          # 或 npm run dev
```
`src/net/cmd.generated.ts` 由服务端 `generate.bat` 产出，**不要手改**。

---

## 12. 实施步骤（按顺序，可勾选）

### P0 · 协议与代码生成（0.5d）
- [ ] `common/src/main/proto/chat_client.proto` 追加 §6.1 的 6 个 message
- [ ] `codegen/protocol-segments.yml` 的 `chat.protoFiles[0].include` 追加 4 个 message 名
- [ ] `common/src/main/resources/playmore.rpc`：追加 §6.3 的 4 个 message、2 个 rpc、1 个 consumer
- [ ] 运行 `generate.bat`
- [ ] 校验产物：`ChatCmd` 出现 6011~6014；`cmd.generated.ts` 同步；`RpcChatServiceSink` 出现 2 个新方法；`account/transport-generated.conf` 出现 `consumers.RpcChatService`；`docs/rpc-catalog.md` 已更新
- [ ] `cd h5-client && npm run gen:proto`

### P1 · chat 侧存储与判定（1.5d）
- [ ] 新增 3 个 Lua 脚本（§5.3，逐字照抄）
- [ ] 新增 `ChatBlockStore`（§7.2）
- [ ] 新增 `ChatBlockService`（§7.3）
- [ ] 改造 `BlockGuard`（§7.4）
- [ ] `ChatMessageSinkImpl` 实现 `block` / `blockList`（§7.5）
- [ ] `ChatMetric` 追加 4 个枚举（§10.1）
- [ ] `application.conf` 追加 `chat.block.*`（§7.6）
- [ ] 自测：手工 `HGETALL chat:blk:{id}` 观察版本/成员/墓碑流转

### P2 · game 转发层（0.5d）
- [ ] 新增 `ChatBlockHandler` / `ChatBlockListHandler`（§8.2）
- [ ] 新增 `ChatBlockRateLimiter`（§8.3）
- [ ] `ChatClient` 追加 `block` / `blockList`（§8.4）
- [ ] 启动 game，确认分发表冻结无报错（cmdId ↔ 泛型一致性校验通过）

### P3 · 前端（1.5d）
- [ ] `session.ts`（§11.2，含 `SEND_ERR` 文案）
- [ ] `stores/chat.ts`（§11.3）
- [ ] `PlayerActionMenu.vue`（§11.4）
- [ ] `BlockListPanel.vue`（§11.5）
- [ ] `ChatPanel.vue` 改造（§11.6）
- [ ] hooks 接线 + 登录后拉列表（§11.7）
- [ ] 三端自测：拉黑 / 解除 / 上限 / 刷新后状态保持

### P4 · GM（1d）
- [ ] account `ChatBlockRoutes` + `ChatBlockAdminService` + 配置（§9.1）
- [ ] gm-admin `GmChatBlockController` + api js + 页面 + 菜单 SQL（§9.2）
- [ ] 端到端：GM 强解 → 玩家侧私聊立即放行

### P5 · 观测与收尾（0.5d）
- [ ] Grafana 面板 + §10.2 告警规则
- [ ] 跑 §1.2 的 A1~A14 验收
- [ ] 压测（§13）
- [ ] 回写 doc/44：§8 key 表的 `chat:block:` 勘误为 `chat:blk:`（Hash），并标注"详见 doc/45"
- [ ] `REFACTOR_LOG.md` 追加一条实施记录

**总计 ≈ 5.5 人日**（不含压测环境准备）。

---

## 13. 测试计划

### 13.1 单元测试

| 用例 | 断言 |
|---|---|
| `ChatBlockServiceTest.sanitizeName` | 控制字符剔除、超长截断、null → `""` |
| `ChatBlockServiceTest.badParam` | owner≤0 / target≤0 / target==owner / op∉[1,3] ⇒ code 2，且 Store 零调用（Mockito verify） |
| `ChatBlockServiceTest.disabled` | `chat.block.enabled=false` ⇒ code 5 |
| `ChatBlockStoreTest.addIdempotent` | 连续 add 同一 target ⇒ `ids` 长度不变、`v` 只 +1（第二次走幂等短路不写库） |
| `ChatBlockStoreTest.limit` | 达到 max-size ⇒ `MutateResult.fail("LIMIT")`，Mongo 无写入 |
| `ChatBlockStoreTest.removeNotFound` | 不存在 ⇒ `fail("NOT_FOUND")`，无写入 |
| `BlockGuardTest.nonPrivateSkip` | WORLD/ALLIANCE/SYSTEM ⇒ ALLOW 且 Store 零调用 |
| `BlockGuardTest.failOpen` | Store 抛异常 + `fail-open=true` ⇒ ALLOW；`false` ⇒ reject |

### 13.2 Lua 状态机测试（关键，建议用嵌入式 Redis 或本地实例）

| 序列 | 期望 |
|---|---|
| check（key 不存在） | `-1` |
| fill(v=3, [B]) → check(B) | `1`；check(C) ⇒ `0` |
| fill(v=3) → write(add C, newVer=4) → check(C) | `1`（增量维护，`p` 不存在） |
| fill(v=3) → write(add C, newVer=9)（版本跳变） | `write` 返回 `tomb`；check ⇒ `-1` |
| write(add, newVer=5)（key 不存在） | 返回 `tomb`；check ⇒ `-1` |
| 墓碑(v=5,p=1) → fill(snapVer=5) | 返回 `1`（重建，`p` 清除）；check 正常 |
| 墓碑(v=7,p=1) → fill(snapVer=5)（旧快照） | 返回 `0`（**不覆盖**）；check 仍 `-1` |
| write(clear, newVer=6) | 成员清空、`v=6`、无 `p`；check ⇒ `0` |
| TTL | 每次 check 命中后 `PTTL` 回到满值 |

### 13.3 集成/联调（A1~A14 全量，见 §1.2）

补充两条环境级用例：
- **多实例**：起 2 个 chat 实例，实例1 写、实例2 判（轮询 LB 天然覆盖）⇒ 结果一致。
- **Redis 重启**：`FLUSHALL` 后首条私聊 ⇒ 回源生效 + `cache.miss` +1；第二条走缓存。

### 13.4 压测

| 场景 | 方法 | 通过线 |
|---|---|---|
| 私聊拦截路径不劣化 | 私聊 2000 QPS，10% 命中黑名单 | `chat.publish.duration` P99 与基线（改造前）差值 < 1ms；`block.check.duration` P99 < 5ms |
| 缓存全 miss 极端 | 预先 `FLUSHALL`，2000 私聊 QPS | Mongo QPS ≤ 在线玩家数（回源去重生效），无雪崩 |
| 拉黑写入 | 200 QPS 持续 1min | 无错误码 1；Mongo P99 < 20ms |
| 世界频道零影响 | 世界 5000 msg/s | `chat.fanout.duration` 与基线一致（本期未碰扇出） |

---

## 14. 风险与对策

| # | 风险 | 影响 | 对策 |
|---|---|---|---|
| R1 | `chat:blk:` 从 Set 改 Hash，环境残留旧 Set | `WRONGTYPE` ⇒ 判定异常 ⇒ fail-open 放行 | 发布检查单执行 §5.2 清理命令；`REDIS_ERROR{op=block_*}` 告警必看 |
| R2 | `protocol-segments.yml` 的 include 漏加 | cmdId 未分配，运行期 `CMD_MESSAGE` 缺失、handler 注册不上 | P0 校验步骤强制核对 `ChatCmd` 与 `cmd.generated.ts` |
| R3 | 两套同名 proto（client `ChatBlockRs` vs transport `ChatBlockRs2`） | import 混淆导致编译/转换错乱 | 内部消息统一 `2` 后缀；转换层用全限定名 |
| R4 | `fail-open=true` 下 Mongo 长时间不可用 | 拉黑静默失效 | `chat.block.op{result="fail_open"}` 设为**最高级告警**；可临时切 `fail-open=false`（宁可误拦） |
| R5 | 昵称快照过期（对方改名） | 列表显示旧名 | 接受（列表仅展示）；可选优化：`list` 时对私聊 meta 有快照的条目刷新（§11 未列，属 P6） |
| R6 | 玩家把黑名单当"防骚扰万能药" | 客服工单（"拉黑了还能在世界看到他") | UI 文案已明确说明范围（§11.4 确认框 + §11.5 顶部提示） |
| R7 | 上限 100 的列表回包体积 | 100 × ~48B ≈ 5KB | 可接受（低频）；`limit` 参数支持分页收缩 |
| R8 | GM 与玩家并发操作 | 黑名单多/少 1 项 | 无 CAS 的已知取舍（§D5）；GM 可再操作一次纠正；`v` 版本使缓存自愈 |
| R9 | 内存限流 map 长尾 | 微量内存 | 条目 ~40B；可选登出清理（P5） |

---

## 15. 明确禁止事项（防实现走偏）

1. ❌ **禁止**手改任何生成物：`transport.proto`、`Rpc*Service*`、`*Provider`、`*Sink`、`transport-generated.conf`、`TransportSinkModule`、`ChatCmd`、`cmd.generated.ts`、`protocol-id-registry.yml`。改需求 ⇒ 改 `playmore.rpc` / `chat_client.proto` / `protocol-segments.yml` 后跑 `generate.bat`。
2. ❌ **禁止**在 chat 进程内长期缓存黑名单（破坏 doc/44 C5 与多实例一致性）。`AsyncLoadCache` 的 1s 窗口是"在途去重"，不得调大到分钟级。
3. ❌ **禁止**在 game 侧缓存/落库黑名单（§D6）。
4. ❌ **禁止**用裸字符串指标名（必须走 `ChatMetric` 枚举，AGENTS.md §2.1）。
5. ❌ **禁止**在 chat 的 EventLoop 上 `Future.await`（chat 全 Future 链；只有 game 的 PlayerActor 虚拟线程可以 await）。
6. ❌ **禁止**信任客户端的 `target_name` / `role_id`：owner 一律取 `PlayerActor.getRoleId()`（GM 通道取 account 传入的审计参数）。
7. ❌ **禁止**做成双向屏蔽（"A 拉黑 B 后 A 也不能私聊 B"）——语义单向，`BlockGuard` 查的永远是**接收方**的名单。
8. ❌ **禁止**在 `BlockGuard` 里对非 `PRIVATE` 频道做任何查询（世界频道热路径必须零新增 IO）。
9. ❌ **禁止**为"谁拉黑了我"加 Mongo 多键索引（本期无此查询需求，§5.1）。
10. ❌ **禁止**把拦截改到"投递侧"（消息已入库再丢弃）——那会白占 mid 水位与归档资源。

---

## 16. 与既有文档/规范的对齐清单

| 规范 | 本方案的落实 |
|---|---|
| AGENTS.md §1 EventBus 地址枚举 | 本期**不新增** `@Subscribe` 消费点（走 gRPC 强类型 RPC），无需新增 `ChatEvent` 枚举项 |
| AGENTS.md §1.3 载荷白名单 | 未新增 EventBus 方法，白名单无影响 |
| AGENTS.md §2 指标枚举 | `ChatMetric` 追加 4 项，全部经枚举调用（§10.1） |
| AGENTS.md §3 模块依赖 | chat → api（Redis/Mongo/Cache 组件）为既有方向；未新增反向依赖；未引入新三方库 |
| AGENTS.md §4 `playmore.rpc` 唯一真相源 | 仅改 DSL + Sink 实现（§6.3 / §7.5） |
| AGENTS.md §5 方案先行 | 本文档即方案，已与需求方确认范围（仅私聊 / Mongo 落地 / GM 管理） |
| doc/44 §4.3-Q5 分工表 | 「B 是否拉黑 A ⇒ chat 判定」与本方案完全一致；本方案补上了数据写入侧与权威落地 |
| doc/44 §8 key 表 | 需勘误：`chat:block:{roleId}` Set ⇒ `chat:blk:{roleId}` Hash（P5 收尾项） |
| doc/43 AsyncLoadCache | 用于回源在途去重（`name="chat-block"`，指标自动接入 `CacheMetric`） |

---

## 附录 A · 可选优化：Mongo 单往返原子上限

`add` 目前是「读 → 判 → 写」两次往返。若未来拉黑 QPS 显著上升（例如做成了批量拉黑），可用 **Mongo 4.2+ 聚合管道 update** 一次往返完成"判上限 + 幂等添加"：

```js
db.chat_block.updateOne(
  { _id: <owner> },
  [
    { $set: {
        ids: { $cond: [
          { $gte: [ { $size: { $ifNull: ["$ids", []] } }, <LIMIT> ] },
          { $ifNull: ["$ids", []] },                                  // 已满：原样
          { $setUnion: [ { $ifNull: ["$ids", []] }, [<target>] ] }    // 未满：幂等并入
        ]},
        v: { $add: [ { $ifNull: ["$v", 0] }, 1 ] },
        u: <now>
    }},
    { $set: { "nm.<target>": { $cond: [
        { $in: [<target>, "$ids"] },
        { n: "<name>", t: <now>, s: 1 },
        "$$REMOVE"
    ]}}}
  ],
  { upsert: true }
)
```

⚠️ **Vert.x 限制**：`MongoClient#updateCollection` 的 update 参数是 `JsonObject`，**无法直接传聚合管道（JsonArray）**。需改走原始命令：

```java
mongoClient().runCommand("update", new JsonObject()
        .put("update", COLLECTION)
        .put("updates", new JsonArray().add(new JsonObject()
                .put("q", new JsonObject().put("_id", owner))
                .put("u", pipelineJsonArray)      // 管道
                .put("upsert", true))));
```

之后仍需 1 次读来判断"是否因满而未添加"（或用 `findAndModify` 命令 + `new: true` 一并取回新文档 ⇒ 真正 1 次往返）。因复杂度显著上升而收益有限（拉黑是极低频操作），**本期不采用**，仅存档备用。

## 附录 B · Redis key 与命令速查（排障用）

```bash
# 查看某玩家黑名单缓存（版本 / 墓碑 / 成员）
HGETALL chat:blk:100001
PTTL    chat:blk:100001

# 手工失效（强制下次回源）
DEL chat:blk:100001

# 权威数据（Mongo）
db.chat_block.findOne({ _id: NumberLong(100001) })

# 是否拉黑（等价于 check.lua 的语义，仅排障用）
HEXISTS chat:blk:100001 m:200002

# 上线前清理旧 Set 残留（§5.2）
redis-cli --scan --pattern 'chat:blk:*' | xargs -r -n 100 redis-cli DEL
```

## 附录 C · 新增/修改文件总表（Review 清单）

**新增（16）**
```
chat/src/main/java/org/playmore/chat/store/ChatBlockStore.java
chat/src/main/java/org/playmore/chat/service/ChatBlockService.java
chat/src/main/resources/lua/chat_block_check.lua
chat/src/main/resources/lua/chat_block_write.lua
chat/src/main/resources/lua/chat_block_fill.lua
game/src/main/java/org/playmore/game/rpc/handler/chat/ChatBlockHandler.java
game/src/main/java/org/playmore/game/rpc/handler/chat/ChatBlockListHandler.java
game/src/main/java/org/playmore/game/domain/logic/playerservice/chat/ChatBlockRateLimiter.java
account/src/main/java/org/playmore/account/verticle/http/handler/ChatBlockRoutes.java
account/src/main/java/org/playmore/account/service/ChatBlockAdminService.java
h5-client/src/views/components/PlayerActionMenu.vue
h5-client/src/views/components/BlockListPanel.vue
gm-admin/backend/ruoyi-admin/src/main/java/com/ruoyi/web/controller/gm/GmChatBlockController.java
gm-admin/frontend/src/api/gm/chatblock.js
gm-admin/frontend/src/views/gm/chatblock/index.vue
gm-admin/backend/sql/gm_chatblock_menu.sql
```

**修改（13）**
```
common/src/main/proto/chat_client.proto                     （+6 message）
common/src/main/resources/playmore.rpc                      （+4 message / +2 rpc / +1 consumer）
codegen/protocol-segments.yml                               （chat 段 include +4）
common/src/main/java/org/playmore/common/metrics/impl/ChatMetric.java  （+4 枚举）
chat/src/main/java/org/playmore/chat/pipeline/BlockGuard.java          （换数据源）
chat/src/main/java/org/playmore/chat/component/ChatMessageSinkImpl.java（+2 方法）
chat/src/main/resources/application.conf                    （+chat.block.*）
game/src/main/java/org/playmore/game/domain/logic/playerservice/chat/ChatClient.java （+2 方法）
account/src/main/resources/application.conf                 （+chat.gm.*）
h5-client/src/net/session.ts                                （hooks/case/方法/文案）
h5-client/src/stores/chat.ts                                （黑名单状态）
h5-client/src/views/components/ChatPanel.vue                （菜单入口）
h5-client/src/views/GameView.vue                            （hooks 接线 + 登录拉列表）
```

**生成物（勿手改，跑脚本产出）**
```
transport/src/main/proto/transport.proto
transport/src/main/java/org/playmore/common/transport/proto/RpcChatService*.java
transport/src/main/java/org/playmore/common/transport/grpc/{provider,sink}/RpcChatService*.java
common/src/main/java/org/playmore/common/chat/ChatCmd.java
codegen/protocol-id-registry.yml
account/src/main/resources/transport-generated.conf
h5-client/src/net/cmd.generated.ts
h5-client/src/net/proto/bundle.js
docs/rpc-catalog.md · docs/protocol-catalog.json
```
