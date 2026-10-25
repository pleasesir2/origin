# 50 · Chat 发布候选阻断项与 Redis 灾后恢复加固方案

> 状态：待实施  
> 日期：2026-09-01  
> 范围：`processor`、`api`、`chat`、`game`、聊天迁移脚本、构建与容量验收  
> 前置文档：`43-async-load-cache-zero-block-plan.md`、`44-chat-stateless-architecture-and-implementation.md`、`49-chat-reliability-hardening-plan.md`  
> 原则：本方案先恢复可重复构建和数据正确性，再处理停机可靠性、观测准确性与灾后性能；不得以提交生成源码、删除校验或放宽一致性约束作为修复手段。

---

## 0. 结论摘要

本轮列出的缺陷均已在当前源码中找到对应证据。唯一需要区分的是 `AsyncLoadCache`：当前实现依靠 Vert.x Future 的单次完成语义，迟到的底层成功不会让 `guarded` Future 二次完成，也不会再次执行当前挂在 `guarded` 上的沉淀逻辑；但测试确实没有锁定该性质，而且超时后允许新一代加载启动时，旧底层加载仍可能物理在途，形成重叠下游请求。因此它是“测试缺口 + 明确的资源语义”，不是已经证实的缓存值回退。

| 编号 | 结论 | 当前证据 | 处置优先级 |
|---|---|---|---|
| P0-A | 确认：选择性 reactor 构建没有把 `playmore_processor` 纳入依赖图，可能使用本机 `.m2` 中的旧处理器 | `mvn -pl chat,game -am ...` 的 Reactor Build Order 不含 `playmore_processor`；各模块只在 `annotationProcessorPaths` 中声明它 | P0，发布阻断 |
| P0-B | 确认：`RpcCmdEnvelope` 源码白名单已经存在，但旧处理器仍可能拒绝；同一载荷规则还在两个处理器中重复维护 | `EventBusPayloadProcessor.ALLOWED_TYPES` 与 `SubscribeCodegenProcessor.PAYLOAD_WHITELIST` 均含该类型 | P0，随构建修复一并收口 |
| P1-A | 确认：已读水位 Mongo 文档采用整文档 replace，异步完成乱序可把 `readMid=120` 回退为 `100` | `ChatChannelStore.persistReadMark()` 调用 `replaceDocumentsWithOptions` | P1，发布阻断 |
| P1-B | 确认：私聊迁移脚本将生产 long `_id` 当成 `ObjectId` 恢复 | 归档写入 `_id=uid(long)`；脚本 `ObjectId(resume_id)` | P1，迁移前阻断 |
| P1-C | 确认：dry-run 每条记录仍创建并保留 `UpdateOne`，只在 `--apply` 时清空 | `ops.append(...)` 无条件执行，flush/clear 有 `args.apply` 条件 | P1，迁移前阻断 |
| P1-D | 确认：`stopLanes()` 没有等待 drain，发现积压即记 timeout 并立刻 interrupt；配置未参与等待 | `ChatFanoutIndex.stopLanes()` 未读取 `cfg.drainTimeoutMs()` | P1，滚动发布阻断 |
| P1-E | 确认：`ChatBlockStore.list()` 不进节点缓存，但 `isBlocked()` 的 Redis miss 回源会把 Mongo `Snapshot` 沉淀到本机 Caffeine 1 秒；跨节点没有失效通知，墓碑/删 key 场景可复用旧快照 | 构造器配置 `sifter(s -> s)` + `reviver(s -> s)`，变更路径只同步共享 Redis，从未调用 `loader.invalidate(owner)` | P1，私聊正确性阻断 |
| P2-A | 确认：多处 Mongo 失败被记到 `ChatMetric.REDIS_ERROR` | history before/gap/fill、read mark persist、session rebuild、archive write | P2，本发布周期修复 |
| P2-B | 确认：缺少“旧加载超时后迟到、新加载并发”的确定性测试；底层请求无法由 `Future.timeout` 保证取消 | `AsyncLoadCacheTest` 只覆盖超时失败与 in-flight 清理 | P2，本发布周期补齐 |
| R1 | 确认：Redis Stream 为空时只回源 Mongo，不会把 Mongo 最近窗口回填到 Stream；同频道会持续打 Mongo | `ChatChannelStore.history()` 的 `hot.isEmpty()` 分支只返回 Mongo 结果 | P1，灾备性能门禁 |
| R2 | 部分确认：旧文档有约 1.5 GB 的假设估算，但没有基于当前 32 cell、真实 payload、归档积压、碎片率与故障窗口的实测容量结论 | doc/44 §8 有静态估算；当前配置 `cell.count=32`、每 cell archive 上限 200000，PRIVATE 归档不丢 | P1，上线容量门禁 |

### 0.1 发布裁决

在以下条件全部满足前，当前版本不得标记为 Release Candidate：

1. JDK 25、空白构建目录下，`mvn -pl chat,game -am clean test` 成功，且日志明确包含 `playmore_processor`；
2. 已读水位通过乱序写测试，Mongo 终值不回退；
3. 私聊迁移 dry-run 常量内存，断点值为 BSON int64 语义，失败时不写完成标记；
4. Fanout 在配置时间内真实排空，只有超时后才中断并计数；
5. Redis 全空演练中，同一频道并发冷读被单飞并最终恢复热窗口，Mongo 请求量不随并发客户端数线性增长；
6. 容量报告给出稳态、峰值、Mongo 故障窗口和 Redis 全空恢复四种场景的实测值与余量。

---

## 1. 目标、非目标与不可破坏约束

### 1.1 目标

- 让选择性 Maven reactor 构建不依赖开发机本地仓库中“恰好安装过”的处理器版本。
- 保证 Redis 和 Mongo 两层已读水位都只进不退。
- 让迁移脚本与生产 BSON int64 主键一致，dry-run 空间复杂度为 `O(1)`，apply 为 `O(batchSize)`。
- 恢复 Fanout 的“停止接收 → 限时排空 → 超时强停”语义。
- 让 Redis/Mongo 错误指标准确指向故障后端，并保持 `op` 标签低基数、稳定。
- 用测试锁定 AsyncLoadCache 的超时、迟到完成和新一代加载之间的代际隔离。
- 在 Redis 全空后按需恢复频道热窗口，避免每次历史读取都回源 Mongo，同时保持 Chat 实例零启动预热、可横向扩展。
- 建立可复算、可实测、带故障窗口的 Redis 容量模型和发布阈值。

### 1.2 非目标

- 不把 Redis Stream 提升为长期权威存储；Mongo 仍是历史消息权威源。
- 不在服务启动时扫描并预热全部私聊频道；这会破坏无状态实例“零预热即可接流量”的目标。
- 不提交 `target/generated-sources` 或手写 `$$Factory` 作为构建绕过方案。
- 不删除或放宽 EventBus 载荷白名单。
- 不把 fire-and-forget 已读持久化改成用户请求同步等待；本次只修复其幂等和单调性。
- 不承诺取消任意第三方 loader Future；Vert.x `Future` 没有通用的强制取消契约。

### 1.3 强制不变量

1. **构建确定性**：源码版本、处理器版本和生成物必须来自同一 Maven reactor。
2. **水位单调**：对同一 `ck|roleId`，Mongo 中 `readMid(t+1) >= readMid(t)`。
3. **迁移可重入**：任意批次重跑结果相同；失败批次不得被进度越过。
4. **停机有界**：正常排空不早于任务完成，异常排空不晚于配置 deadline 加固定清理余量。
5. **后端归因正确**：Mongo 调用失败不得累计到 `chat.redis.error`。
6. **热恢复不乱序**：Mongo 回填不得把旧 mid 追加到已经含新消息的 Stream 尾部。
7. **内存有界**：所有扫描、回填、迁移和排空路径都有批量/容量上限。

---

## 2. 当前实现证据与根因

### 2.1 P0：不是“clean 不够干净”，而是处理器缺少 reactor 依赖边

当前 `api`、`chat`、`gateway`、`game`、`account` 在 `maven-compiler-plugin.annotationProcessorPaths` 中写了：

```xml
<path>
  <groupId>org.playmore</groupId>
  <artifactId>playmore_processor</artifactId>
  <version>1.0-SNAPSHOT</version>
</path>
```

但 `annotationProcessorPaths` 只是编译器插件配置，不是可靠的 Maven project dependency edge。实际执行选择性构建时，Reactor Build Order 为：

```text
playmore -> suspension-* -> playmore-core -> playmore-transport
-> hotswap -> playmore_api -> playmore_chat -> playmore_game
```

其中没有 `playmore_processor`。后果有两种：

- 本地 `.m2` 没有该 artifact：编译器处理器路径解析直接失败；
- 本地 `.m2` 有旧 `1.0-SNAPSHOT`：编译加载旧处理器，产生“源码已放行 `RpcCmdEnvelope`，实际仍拒绝”和“新生成类型不存在”的组合故障。

当前源码里：

- `EventBusPayloadProcessor.ALLOWED_TYPES` 已包含 `org.playmore.api.rpc.RpcCmdEnvelope`；
- `SubscribeCodegenProcessor.PAYLOAD_WHITELIST` 也已包含它；

因此用户观察到的 Game 编译错误高度同源：**选择性 reactor 构建使用了陈旧处理器 artifact**，不是应该手工补生成类。

> 本机验证限制：当前会话运行环境只有 JDK 11，原始命令在父 POM 的 Java 25 Enforcer 处停止，无法在本机走到 javac；但 Maven 输出已直接证明选择性 reactor 列表缺少 processor。最终验收必须在 JDK 25 环境执行。

### 2.2 P1：Mongo 已读水位存在确定的 lost monotonicity

`ChatChannelStore.persistReadMark()` 当前构造完整文档后执行 replace + upsert：

```text
Redis 接收 100 -> 异步 Mongo 写 A
Redis 接收 120 -> 异步 Mongo 写 B
B 先完成：Mongo.readMid = 120
A 后完成：Mongo.readMid = 100
Redis 全丢后从 Mongo 恢复到 100
```

Redis Lua 的单调性无法保护另一个异步存储层。该问题是真实数据正确性缺陷。

### 2.3 P1：迁移脚本主键、内存和完成语义均需修复

生产归档路径 `ChatArchiveActor` 明确写入：

```java
.put("_id", uid) // uid 为 long
```

而 `migrate_chat_msg_pr.py`：

- 文档和参数帮助宣称 ObjectId；
- `--resume-from` 与进度文件值被 `ObjectId(...)` 包装；
- 每条文档无条件 `ops.append(UpdateOne(...))`；
- 仅 `--apply` 时 flush/clear；
- 即使 `failed > 0`，仍写 `chat_migration_meta.version=1` 完成标记；
- bulk 降级重试依赖 PyMongo 私有字段 `_filter/_doc/_upsert`。

前两项对应用户报告；后三项是同一迁移状态机中的相邻风险，应一并修复，否则“可恢复、可验收”仍不成立。

### 2.4 P1：Fanout 当前没有 drain 阶段

`ChatFanoutIndex.stopLanes()` 当前顺序是：

1. `accepting=false`；
2. 若队列或 reorder 非空，立即记录 `FANOUT_DRAIN_TIMEOUT`；
3. 立即 interrupt 所有 lane；
4. 每线程固定 join 200ms。

`cfg.drainTimeoutMs()` 没有被读取。lane 被 interrupt 后，`finalDrain()` 只发送 `LaneState.channels.pending`，不会消费仍在 `ArrayBlockingQueue` 的任务；因此滚动发布时存在可避免的漏推。

### 2.5 P2：Mongo 错误记入 Redis 指标

确认的错误点至少包括：

| 文件/路径 | 当前 op | 实际后端 |
|---|---|---|
| `ChatChannelStore.history()` before | `history_mongo_before` | Mongo |
| `ChatChannelStore.history()` gap | `history_mongo_gap` | Mongo |
| `ChatChannelStore.history()` fill | `history_mongo_fill` | Mongo |
| `ChatChannelStore.persistReadMark()` | `read_mark_persist` | Mongo |
| `ChatSessionStore.rebuildFromMongo()` | `session_rebuild` | Mongo 查询与后续 Redis 写回混合，需拆阶段 |
| `ChatArchiveActor.flushBatch()` | `archive_mongo` | Mongo bulk write |

`ChatMetric.MONGO_ERROR` 已存在，无需新增裸字符串指标名。

### 2.6 P2：AsyncLoadCache 的实际语义

当前 `startLoad()` 把完成回调挂在 `guarded = load.timeout(...)` 上。`guarded` 只能完成一次，所以旧底层 Future 在超时后再成功，不应二次调用该回调，也不应再次执行 `sifter/cache.put`。但是：

- 测试仅断言等待方超时和 `inFlightSize()==0`；
- 超时会移除逻辑 in-flight，新请求会启动第二个 loader；
- 第一个底层 loader 不一定被取消，两个下游请求可能重叠；
- `inFlight.remove(key)` 是无条件删除，没有用占位 Future 做 value fencing，未来一旦实现改为同时监听原 Future，可能出现旧代删除新代的 ABA 回归；
- `ChatBlockStore` loader 自身包含“Mongo 读取 + Redis 回填”，旧底层链即使不进入 AsyncLoadCache 的 `sifter`，仍可能完成自己的回填。当前 `chat_block_fill.lua` 有版本比较，可阻止低版本覆盖高版本，但缺少“超时旧代 + 新代”组合测试。

结论：保留“超时后允许重试”的可用性策略，但必须把代际边界写成测试和条件删除，不宣称底层已取消。

### 2.7 Redis 全空后的热窗口与容量现状

`ChatChannelStore.history()` 在 Stream 为空时会回源 Mongo 并直接返回，不写回 Stream。结果是：

- 同一热门频道的每个请求都可能继续访问 Mongo；
- Redis 全空恢复期间，Mongo QPS 接近客户端历史请求 QPS，而不是活跃频道数；
- doc/44 中声明的 `chat:rebuild:{ck}` 单飞思路当前只在 `ChatMidRepairService` 中用于 mid 基线恢复，没有用于消息热窗口恢复。

容量方面并非完全没有资料：doc/44 §8 曾按“5 万活跃私聊、每房 100 条、每条 300B”估算约 1.5 GB。但它不是发布容量证据，因为没有覆盖：

- 当前 `cell.count=32`；
- 每 cell `archive.max-stream-len=200000`，即公共积压上限理论总计 640 万 entry；
- PRIVATE 归档按现有策略永不因积压丢弃，Mongo 长时间故障时增长无硬上限；
- 实际 Redis Stream/listpack、Hash、ZSET、key、allocator fragmentation 开销；
- 幂等 key（TTL 60s）、会话表、read mark、block、rate/stranger key；
- 主从副本、AOF/RDB fork Copy-on-Write、slot/cell 热点倾斜；
- Redis 全空恢复瞬时写放大与 Mongo 回源峰值。

因此需要补“实测容量与故障预算”，不能继续只引用 1.5 GB 粗估。

---

## 3. 总体实施顺序

```text
阶段 0：固定 JDK 25 + 保存当前失败日志
  -> 阶段 1：修复 processor reactor 依赖边与白名单单一真相源
  -> 阶段 2：完成 clean test，解除 P0
  -> 阶段 3：修复 readMid Mongo 单调写 + Mongo 指标归类
  -> 阶段 4：修复迁移脚本并在数据副本演练
  -> 阶段 5：恢复 Fanout 限时 drain
  -> 阶段 6：补 AsyncLoadCache 代际测试与条件删除
  -> 阶段 7：实现按需热窗口恢复
  -> 阶段 8：执行容量基准、灾难演练与发布评审
```

阶段 1～2 必须单独形成一个可验证提交，避免后续业务改动掩盖处理器问题。阶段 3～5 是发布正确性门禁。阶段 7～8 是宣称“Redis 可丢并可恢复”之前的生产门禁。

---

## 4. P0：让注解处理器成为显式 reactor 依赖

### 4.1 方案选择

| 方案 | 优点 | 缺点 | 结论 |
|---|---|---|---|
| 每次人工先 `mvn -pl processor install` | 改动最小 | 依赖本机状态，CI/新机器仍失败 | 禁止作为正式方案 |
| 把生成的 `$$Factory` 提交进源码 | 暂时可编译 | 双真相源、易漂移，违反 doc/41 | 禁止 |
| 命令固定写成 `-pl processor,chat,game` | 可临时绕过 | 任意其他选择性构建仍可能遗漏 | 仅诊断手段 |
| 给每个使用自定义处理器的模块增加 `provided + optional` 的 processor 依赖，同时保留 `annotationProcessorPaths` | Maven reactor 有显式边；处理器不进入运行包；编译器仍使用隔离 processor path | POM 多一条“仅构建用”依赖 | 推荐 |

### 4.2 POM 改造

涉及当前声明了 `playmore_processor` annotation path 的模块：

- `api/pom.xml`
- `chat/pom.xml`
- `gateway/pom.xml`
- `game/pom.xml`
- `account/pom.xml`

在每个模块增加直接依赖，语义必须写入注释：该依赖用于 Maven reactor 排序和选择性 `-am` 构建，不是运行依赖。

```xml
<dependency>
    <groupId>org.playmore</groupId>
    <artifactId>playmore_processor</artifactId>
    <version>${project.version}</version>
    <scope>provided</scope>
    <optional>true</optional>
</dependency>
```

同时：

1. `annotationProcessorPaths` 继续保留，避免处理器依赖泄漏为普通编译 classpath 的自动发现策略；
2. 所有硬编码 `1.0-SNAPSHOT` 改为同一版本属性，防止 reactor 源码版本和处理器坐标再次分叉；
3. `processor/pom.xml` 不得反向依赖 `api/game`，处理器继续用 FQN 字符串和宿主 compilation environment 解析类型；
4. 用 `mvn dependency:tree` 与 shade 产物确认 processor 没有进入服务运行包。

如果实测 Maven 版本下 `provided` 依赖仍未建立预期 reactor 顺序，则备选是给各模块 `maven-compiler-plugin` 增加显式 plugin dependency；无论采用哪种方式，验收标准都是 reactor 中出现 processor，而不是依赖某种 POM 写法。

### 4.3 载荷校验单一真相源

当前 `EventBusPayloadProcessor` 和 `SubscribeCodegenProcessor` 对同一组注解重复校验，规则已有漂移：前者文档仍允许 enum、未完整描述 JSON/返回值/Future；后者才与 `AGENTS.md §1.3` 一致。

推荐处理：

1. `SubscribeCodegenProcessor` 继续作为 `@Subscribe/@ExternalSubscribe` 生成与签名校验的唯一入口；
2. 退役 `EventBusPayloadProcessor` 的 AutoService 注册，避免同一错误重复报告和白名单双写；
3. 若必须保留类用于兼容测试，则让它调用 processor 内部唯一的 `EventBusPayloadTypePolicy`，并确保只有一个处理器负责输出 Diagnostic；
4. 唯一 record 豁免仍是 FQCN `org.playmore.api.rpc.RpcCmdEnvelope`，不得泛化为“所有 record”；
5. 错误文案必须与实际白名单一致：基础类型/包装类、String、JsonObject/JsonArray、MessageLite、void、合法 Future 外壳和唯一 record 豁免。

### 4.4 处理器测试

新增或扩展 processor 编译测试，至少覆盖：

| 用例 | 预期 |
|---|---|
| `@Subscribe` 参数为 FQCN 正确的 `RpcCmdEnvelope` | 编译成功 |
| 同结构但不同 FQCN 的 record | 编译失败 |
| `Object/List/Map/数组/普通 POJO` | 编译失败 |
| `JsonObject/JsonArray/MessageLite` | 编译成功 |
| 合法/非法返回值与 `Future<T>` | 与 AGENTS 白名单一致 |
| processor clean build 后再编译 game | 不读取旧 `.m2` 处理器即可生成 |

建议新增：

- `processor/src/test/java/org/playmore/processor/SubscribeCodegenProcessorTest.java`

测试中的 `RpcCmdEnvelope` 使用内存源码声明同 FQCN，不让 processor 模块物理依赖 api。

### 4.5 构建验收

在 JDK 25 执行：

```bash
mvn -pl chat,game -am clean test
```

必须同时满足：

- Reactor Build Order 中 `playmore_processor` 位于 `playmore_api/chat/game` 之前；
- `processor` 自身测试执行；
- Game 主源码编译成功；
- Chat 与 Game 的 Surefire 测试报告实际存在且测试数大于 0；
- 在一个空的临时 Maven local repository 中重复命令仍成功，证明没有借用旧 SNAPSHOT：

```bash
mvn -Dmaven.repo.local=target/it-m2 -pl chat,game -am clean test
```

禁止用 `-DskipTests` 作为最终验收。

---

## 5. P1：Mongo 已读水位改为原子单调 upsert

### 5.1 数据模型保持不变

集合仍为 `chat_read_mark`，主键仍为：

```text
_id = "<canonical-ck>|<roleId>"
```

保留字段：`ck`、`roleId`、`readMid`、`expireAt`。可新增 `updatedAt` 作为排障时间，但不参与恢复正确性。

### 5.2 更新语义

将整文档 replace 改为单条 update + upsert。最低正确性要求：

```javascript
query = { _id: id }
update = {
  $max: { readMid: newRead },
  $set: {
    ck: canonicalCk,
    roleId: roleId,
    expireAt: expireAt
  },
  $currentDate: { updatedAt: true }
}
options = { upsert: true }
```

推荐增强：由于旧请求迟到也可能把 `expireAt` 缩短，将 `expireAt` 与 `readMid` 一起放入 `$max`，`$set` 只写稳定元数据：

```javascript
update = {
  $max: {
    readMid: newRead,
    expireAt: expireAt
  },
  $set: {
    ck: canonicalCk,
    roleId: roleId
  },
  $currentDate: { updatedAt: true }
}
```

该增强仍是单次 Mongo RTT、单文档原子操作，不增加热路径等待。`_id` 由 upsert query 带入，不要同时在 update operator 中修改不可变 `_id`。

### 5.3 Java 落点

修改 `ChatChannelStore.persistReadMark()`：

- 使用 `MongoClient.updateCollectionWithOptions(...)`；
- `UpdateOptions.setUpsert(true)`；
- 把 query/update 构造抽成包可见纯函数，便于不启动 Mongo 即验证 update spec；
- 方法可返回 `Future<Void>` 以便测试和统一埋点，调用侧仍明确 fire-and-forget，不加入用户请求延迟；
- 失败指标改为 `ChatMetric.MONGO_ERROR, op=read_mark_persist`；
- 日志保留 `ck/roleId/newRead`，不得打印聊天内容。

### 5.4 并发与恢复测试

新增 L1 update-spec 测试和 L2 Mongo 测试：

1. 空集合写 100：成功 upsert，字段和 TTL 正确；
2. 先应用 120，再应用 100：终值必须为 120；
3. 并发提交 `[100, 120, 110, 130, 90]`，重复 1000 轮：终值必须为 130；
4. 不同 `ck|roleId` 互不影响；
5. 晚到旧请求不得缩短 `expireAt`（采用推荐增强时）；
6. 模拟 Redis 全丢后，`ChatSessionStore.loadReadMarks()` 恢复到 Mongo 最大水位；
7. Mongo 失败只增加 `chat.mongo.error{op="read_mark_persist"}`，不增加对应 Redis error。

### 5.5 数据兼容与上线

该改动不需要数据迁移，现有完整文档可被 operator update 原位更新。上线前抽样确认 `readMid` 均为 BSON 数值类型；发现字符串等历史脏类型时先单独清洗，否则 `$max` 的 BSON 类型排序可能掩盖错误。

---

## 6. P1：私聊 `pr` 迁移脚本重构

### 6.1 主键契约

生产 `chat_msg._id` 是归档消息 `uid`，Java 类型为 `long`，Mongo 类型应为 BSON int64。脚本必须：

- 删除 `ObjectId` import 和所有转换；
- `--resume-from` 解析为十进制 int64；
- 范围校验建议为 `1..Long.MAX_VALUE`；
- 查询条件使用数值 `$gt`；
- 帮助、文件头和运行手册全部改为“long/BSON int64”。

建议显式用 `bson.int64.Int64` 构造边界值，避免小数值被 PyMongo 编码为 int32 时让排障人员误解类型；Mongo 数值比较虽按值处理，但迁移契约应保持一致。

### 6.2 进度文件 v2

把裸字符串进度升级为带 schema 的 JSON，并原子落盘：

```json
{
  "schema": 2,
  "migration": "chat_msg_pr",
  "idType": "int64",
  "lastCommittedId": 731234567890123456,
  "updatedAt": "2026-09-01T08:00:00Z"
}
```

规则：

1. 只记录“整个批次已经成功”的 `lastCommittedId`，不得记录仅扫描但未落库的 id；
2. 先写临时文件并 flush/fsync，再 `os.replace`，避免进程退出留下半个 JSON；
3. 兼容读取旧版纯十进制进度文件；
4. 旧值若是 24 位 ObjectId 十六进制，明确失败并提示人工核对，不得静默转成整数；
5. dry-run 默认不写正式 apply 进度，避免一次只读扫描改变后续 apply 起点；
6. 可另输出只读统计 checkpoint，但文件名必须与 apply progress 分离。

### 6.3 常量内存算法

伪代码：

```python
for doc in cursor:
    scanned += 1
    validate_long_id(doc['_id'])
    pair = parse_pm(doc['ck'])
    if pair is invalid:
        malformed += 1
        log_bad_doc(doc)
        continue

    if not args.apply:
        would_update += 1
        if scanned % batch_size == 0:
            print_progress()
        continue                    # 不创建 UpdateOne

    pending.append(Pending(doc['_id'], UpdateOne(...)))
    if len(pending) == batch_size:
        flush_or_abort(pending)
        save_progress(pending[-1].id)
        pending.clear()
```

空间复杂度：

- dry-run：`O(1)`，只保留计数器和当前文档；
- apply：`O(batchSize)`；
- failed log：流式追加，不保存在内存。

### 6.4 失败与完成标记

- 不再通过 `UpdateOne._filter/_doc/_upsert` 私有属性做降级；`Pending` 同时保存 id、filter、update 和官方 `UpdateOne` 对象；
- bulk 失败后可逐条幂等重试，但只要仍有任意失败，立即停止向后推进，保留上一个成功批次进度并返回非 0；
- `malformed > 0` 默认视为未完成并返回非 0；如业务确认允许跳过，必须显式 `--allow-malformed`，并把数量写入标记；
- 只有“游标耗尽、failed=0、malformed=0（或显式允许）”时才写 `chat_migration_meta`；
- 迁移版本提升为 2，避免把旧脚本生成的 version 1 当作本轮可靠完成证据；
- 完成后删除 apply progress；失败日志保留供审计。

### 6.5 参数与预检

启动时校验：

- `batch > 0`；
- `sleep-ms >= 0`；
- 显式 resume 与进度文件冲突时，以显式参数优先并打印告警；
- 抽样 `_id` 类型必须为整数；发现 ObjectId 或混合类型时中止并输出样本 id；
- Mongo 连接、目标 DB、集合与 migration meta 信息在真正 apply 前打印，要求操作者二次确认可通过显式 `--apply` 表达，不做交互式输入。

### 6.6 测试与演练

新增 Python 单元测试或可注入 fake collection 的测试：

| 场景 | 断言 |
|---|---|
| `--resume-from 731234567890123456` | query 中 `_id.$gt` 为 int64，不是 ObjectId |
| 旧纯十进制 progress | 可兼容恢复 |
| 24 位十六进制 progress | 快速失败，提示类型不匹配 |
| dry-run 扫描 100 万条 | `UpdateOne` 构造次数为 0，内存不随条数增长 |
| apply 扫描 100 万条、batch=500 | pending 峰值不超过 500 |
| 第二批部分失败 | 进度停在第一批，未写 version 2 完成标记 |
| 重跑已成功记录 | 因 `$set pr` 幂等，结果不变 |
| `_id > 2^53` | 不丢精度 |

生产副本演练步骤：

1. `countDocuments({ck:/^pm:/, pr:{$exists:false}})` 记录基线；
2. dry-run，核对 `would_update/malformed/last_id`；
3. 小 batch apply，kill 进程；
4. 从 JSON progress 自动续跑；
5. 再次运行应更新 0 条；
6. 缺失 `pr` 数为 0、version 2 标记存在后，方可把迁移判为完成。

---

## 7. P1：恢复 Fanout 限时优雅排空

### 7.1 生命周期状态机

不要再用一个 `accepting` 布尔值同时表达“未启动、接收中、排空中、强停”。引入显式状态：

```text
STOPPED -> ACCEPTING -> DRAINING -> STOPPED
                         |
                         +-> FORCE_STOP -> STOPPED
```

可用 `volatile enum` 配合现有 synchronized start/stop；Fanout 热路径只做 volatile 读，不加全局锁。

### 7.2 接收边界

为消除“调用方读到 accepting=true，stop 随后切换，调用方最后才 offer”的竞态，引入轻量 `AtomicInteger ingressInFlight`：

```text
fanout(rq):
  if state != ACCEPTING: 记录 stopped reject，直接返回
  ingressInFlight++
  try:
    再次检查 state
    若非 ACCEPTING：reject，不能再向 lane/inbox 写入
    否则 offer queue；成功增加 queueDepth，失败走既有 lane_full Hint
  finally:
    ingressInFlight--
```

stop 先把状态切为 DRAINING，再等待 `ingressInFlight==0`。这样所有在切换点之前被接受的任务都有明确归属，切换后的请求不会向即将退出的 lane 写入。每次消息增加两次原子操作，相比网络扇出成本可忽略，且不引入 monitor/锁竞争。

### 7.3 Lane 退出条件

Lane 主循环在 ACCEPTING 时保持现状；进入 DRAINING 后：

1. 不再长时间等待，poll 上限缩短到 1～10ms；
2. 持续 `poll + drainTo + ingest + emitReady`，直到所属 queue 为空；
3. 强制发送 reorder buffer 中剩余消息，不再等待缺口窗口；
4. drain 并发送已经存在的 Hint inbox/pendingHints；
5. 再次确认 `ingressInFlight==0 && queue.isEmpty()` 后退出；
6. 正常退出前把 queue/reorder/hint 计数归零并保留一致的指标。

正常 DRAINING 不得使用 interrupt 唤醒，因为当前 `InterruptedException` 会直接结束主循环。最长普通 poll 仅 50ms，可自然醒；如要立即唤醒，应改用独立信号/哨兵任务，而不是把“唤醒”与“强停”混为一义。

### 7.4 stopLanes deadline 算法

使用一个全局 deadline，而不是每个线程各等 2 秒：

```text
state = DRAINING
accepting boundary closed
deadline = nanoTime + cfg.drainTimeoutMs

for each lane thread:
  join(min(remainingDeadline, smallSlice))
  必要时循环，所有线程共享同一 deadline

if all lanes exited and counters are zero:
  正常完成，不记 timeout
else:
  记录一次 FANOUT_DRAIN_TIMEOUT
  记录残留 queue/reorder/hint/alive 数
  state = FORCE_STOP
  interrupt surviving threads
  bounded join cleanupGrace（例如 200ms，全局而非每线程叠加）
  丢弃并准确扣减残留计数

state = STOPPED
```

`drain-timeout-ms` 需启动期校验，例如范围 `[100, 30000]`；非法值 fail-fast 或回退并告警，不能成为死参数。

### 7.5 强停边界

- deadline 内目标是“全部已接受任务都发送”；
- deadline 后优先保证服务能退出，不允许无界 `finalDrain()` 再突破 deadline；
- 强停丢弃量必须可观测，建议新增枚举指标 `FANOUT_DRAIN_DROPPED`，记录 queue/reorder/hint 三类数量；
- `FANOUT_DRAIN_TIMEOUT` 每次 stop 最多加 1，不按 lane 重复放大；
- 若 interrupt 后仍有线程存活，保留线程引用并记录 ERROR，禁止在同一对象上静默重启出两组 lane。

### 7.6 启动顺序修正

如果 laneLoop 改为读取生命周期状态，必须先完成数组初始化并把状态设为 ACCEPTING，再启动线程；当前“先 start thread、后 accepting=true”的顺序会让新循环在空队列时立即退出。启动和停止都保持幂等。

### 7.7 测试矩阵

扩展 `ChatFanoutLifecycleTest`，并增加可控 gateway sink：

1. 空队列 stop：快速结束、timeout 不增加、alive=0；
2. 非空队列且可在 deadline 内处理：所有已接受 task 都被发送，timeout=0；
3. reorder 中存在缺口：stop 时立即按 mid 排序发出，不等待 window；
4. Hint inbox 非空：正常 drain 不静默丢 Hint；
5. gateway sink 人工阻塞超过 timeout：stop 在 deadline+cleanupGrace 内返回，timeout 恰好 +1；
6. 并发 fanout 与 stop 交错 10000 轮：每条任务只能处于“已接受并发送”或“明确 rejected”之一；
7. stop 后再 start：只存在一组线程，queueDepth/reorderBuffered 从 0 开始；
8. 配置 `drain-timeout-ms` 改变实际等待时间，证明参数被消费。

---

## 8. P2：Mongo/Redis 指标重新归类

### 8.1 规则

- Redis API/Lua/Stream/ZSET/Hash 失败：`ChatMetric.REDIS_ERROR`；
- Mongo find/aggregate/update/bulkWrite 失败：`ChatMetric.MONGO_ERROR`；
- 一个异常只在最具体的边界计一次，避免同一失败在内外层重复累计；
- `op` 只能取代码中固定枚举式字符串，禁止携带 ck、roleId、异常名等高基数数据。

### 8.2 必改映射

保持现有 op 值，避免告警面板标签突变，只替换 metric：

```text
history_mongo_before : REDIS_ERROR -> MONGO_ERROR
history_mongo_gap    : REDIS_ERROR -> MONGO_ERROR
history_mongo_fill   : REDIS_ERROR -> MONGO_ERROR
read_mark_persist    : REDIS_ERROR -> MONGO_ERROR
archive_mongo        : REDIS_ERROR -> MONGO_ERROR
```

`ChatSessionStore.rebuildFromMongo()` 必须拆开阶段：

- Mongo aggregate 失败：`MONGO_ERROR{op="session_rebuild"}`；
- read mark 查询失败：`MONGO_ERROR{op="read_mark_restore"}`，仍按当前语义降级全部未读；
- Redis ZSET/meta 写回失败：`REDIS_ERROR{op="session_rebuild_writeback"}`；
- 不再用一个末尾 `.otherwise(...)` 把两种后端混成同一个指标。

`ChatArchiveActor.checkpoint()` 已有专用 `ARCHIVE_CHECKPOINT_FAILED`，保留该业务指标；可同时增加 `MONGO_ERROR{op="archive_checkpoint"}`，但必须在告警规则中去重说明，避免值班人员把两个 counter 当作两次失败。

### 8.3 验收

- 注入 Redis 故障只增长 `chat.redis.error`；
- 注入 Mongo 故障只增长 `chat.mongo.error` 和对应专用业务指标；
- before/gap/fill 三种历史路径分别验证 op 标签；
- archive Mongo bulk 失败不 ACK，且指标归 Mongo；
- 面板按 `sum by(op)` 展示，告警说明链接到对应存储后端 runbook。

---

## 9. P2：AsyncLoadCache 超时旧代测试与防御性 fencing

### 9.1 保留的行为决策

本期保留“逻辑超时后清理 in-flight，允许下一次调用重试”的行为。原因：若一直保留一个永不完成的底层 Future，同 key 会永久不可用。

必须明确代价：底层 loader 不可取消时，超时后的新一代加载可能与旧加载物理重叠。AsyncLoadCache 保证的是：

- 等待方按 `loadTimeout` 有界失败；
- 每一代逻辑 Future 只完成一次；
- 旧代不得沉淀到正缓存、不得删除新代占位；
- 同一“当前代”仍保持单飞；
- 不保证任意 loader 的外部副作用被取消，副作用必须由调用方做幂等/版本 fencing。

### 9.2 低成本代码加固

把所有无条件 `inFlight.remove(key)` 改成 compare-and-remove：

```java
inFlight.remove(key, placeholder)
```

并让 `startLoad` 显式拿到本代 placeholder。只有仍拥有该 key 槽位的代次才能清理。缓存沉淀前也应校验本代有效性；超时或被替代的代次不得 `cache.put`。

这不改变成功路径复杂度，也不引入锁，只增加一次 CHM 条件比较。

### 9.3 必补确定性测试

新增 `shouldFenceLateCompletionAfterTimeoutAndDeduplicateNewGeneration`：

1. loader 第一次返回手动 Promise A，第二次返回 Promise B；
2. `get(k)` 触发 A，等待逻辑超时；断言 A 的调用方只收到一次失败、in-flight 清空；
3. 再次 `get(k)` 触发 B；断言 loader 调用数为 2；
4. B 未完成时第三次 `get(k)` 必须复用 B，loader 调用数仍为 2；
5. 此时让 A 迟到成功；断言：
   - A 原调用方完成计数仍为 1；
   - sifter 未处理 A；
   - 正缓存没有 A；
   - B 仍在 in-flight，未被 A 清掉；
6. 完成 B；断言 B 成为缓存值、所有 B 等待方成功、in-flight 为 0；
7. 再让事件循环推进一段时间，断言没有额外回调或第三次 loader。

另加 ChatBlockStore/Lua 组合测试：A 迟到快照版本 10、B 新快照版本 11，B 先回填后 A 再回填，Redis 最终仍为版本 11。该测试锁定“loader 外部副作用由版本 Lua 防回退”的真实边界。

### 9.4 可观测性

建议把 timeout 从普通 `LOAD_FAILURE` 中拆出或额外记录 `CacheMetric.LOAD_TIMEOUT`；如要评估物理重叠，可记录 `late_completion`，但不得为每个 key 打标签。若超时率持续非零，应先修 Mongo/网络超时与连接池，而不是无限缩短 cache timeout。

### 9.5 `ChatBlockStore` 跨节点缓存一致性专项

#### 9.5.1 先澄清 `list()` 与 `isBlocked()` 是两条不同读路径

`ChatBlockStore.list(owner, limit)` 当前直接调用：

```java
readDoc(owner, new JsonObject().put("ids", 1).put("nm", 1))
```

它每次都读取 Mongo 权威文档，只在本次 Future/响应组装期间持有 `List<BlockEntry>`，**不会写入 `loader`、Caffeine 或 Redis**。所以“另一 Chat 节点增加/删除后，本节点的 `list()` 如何感知”这一问题在当前实现中不存在：远端变更的 Mongo 原子写成功后，本节点下一次 `list()` 会重新读取 Mongo。这里不需要跨节点内存失效通道。

真正进入当前 Chat JVM 内存的是私聊发送判定 `isBlocked(owner, candidate)` 的 Redis-miss 分支：

```text
每次判定先执行共享 Redis chat_block_check.lua
  ├─ 返回 0/1：直接以 Redis 结果判定，不访问本地 loader
  └─ 返回 -1（key 不存在或墓碑）：loader.get(owner)
       └─ Mongo Snapshot -> chat_block_fill.lua -> 本次判定
```

当前构造器给 `AsyncLoadCache` 同时配置了：

```java
.sifter(s -> s)
.reviver(s -> s)
```

这意味着成功回源后的 `Snapshot(version, ids)` 确实会沉淀到每个节点自己的 Caffeine，默认保留 1000ms；配置名虽然叫 `inflight-cache-ms`，实际控制的是**加载完成后的值缓存 TTL**，不只是 in-flight 生命周期。当前没有 Redis Pub/Sub、EventBus 广播、CDC 或其他跨节点 invalidation，`add/remove/clear/syncCache` 也没有调用 `loader.invalidate(owner)`。

#### 9.5.2 正常路径为什么通常能及时看到其他节点的变更

所有 Chat 节点共享同一 Redis key `chat:{u:owner}:blk`。任意节点通过正规服务路径修改黑名单时：

1. Mongo `findOneAndUpdate` 原子更新 `ids` 并递增权威版本 `v`；
2. `applyAndSync` 等待 `chat_block_write.lua`；
3. Lua 以 `newVer` 做版本裁决，连续版本增量修改 Redis，跳版本则写墓碑；
4. 变更 RPC 只有在 `syncCache` 完成（或维护失败后成功删除 Redis key）才返回；
5. 其他节点下一次 `isBlocked` 总是先查 Redis；Redis 是完整状态时，本地 Caffeine 快照根本不会被读取。

因此在“Redis 维护成功且 key 完整”的主路径上，不需要通知每个 JVM：共享 Redis 就是跨节点可见点，变更完成后的下一次判定会看到新状态。给每个节点广播完整名单既增加复杂度，也会把无状态 Chat 重新做成有状态集群。

#### 9.5.3 当前仍存在的确定性陈旧窗口

源码注释声称“无进程内正缓存、任意 Chat 实例判定结果始终一致”，但当前实现不完全满足。下面的时序会让一个**在远端变更已经完成后才开始的请求**仍复用旧 JVM 快照：

```text
T1  Node-A：Redis miss，Mongo 读取 owner 的 v=10，loader 将 Snapshot(v10) 沉淀 1s
T2  Node-B：Mongo 完成 add/remove，权威版本变为 v=11
T3  Node-B：Redis 同步因故失败，recover 成功 DEL key；或并发版本跳跃使 Redis 变为 p=1 墓碑
T4  Node-B：变更 RPC 返回成功
T5  Node-A：新 isBlocked 请求先查 Redis，得到 -1
T6  Node-A：loader.get(owner) 被 reviver 从本地 Caffeine 短路，直接返回 v=10，不查 Mongo
```

后果：

- 远端 **add** 后，本节点可能按旧名单错误放行私聊；
- 远端 **remove/clear** 后，本节点可能继续错误拦截；
- 默认窗口上界约为 `chat.block.inflight-cache-ms=1000ms`，但语义上已违反 A9“多实例立即生效”；
- 本节点自身修改后也没有显式 invalidate；只是在 Redis 完整时被 Redis 主路径遮住；
- Redis 全空、人工删除 key、Redis 写维护失败、并发版本跳跃产生墓碑时最容易暴露。

还有一个更窄的在途竞态：Node-A 从 Mongo 读到 v10 后，Node-B 提交 v11 并把 Redis 更新到 v11；Node-A 的 `fillLua(v10)` 会正确拒绝覆盖 Redis，但 `loadFromMongoAndFill()` 无视脚本返回值，仍把 v10 返回给当前调用并沉淀本机。Redis 没有被旧数据污染，但当前请求和后续 Redis-miss 请求仍可能使用旧 Snapshot。

#### 9.5.4 目标语义

修复后必须满足：

1. `list()` 始终 Mongo 权威读，不增加节点内列表缓存；
2. 正常 `isBlocked()` 仍保持 1 次 Redis EVAL，不增加热路径 RTT；
3. Redis miss/tombstone 时，同一节点同一 owner 的**同时在途**请求只发起 1 次 Mongo 查询；
4. Mongo 加载一旦完成，结果不得作为 JVM 正缓存保留；下一波 Redis miss 必须重新验证 Mongo/Redis；
5. 远端变更 RPC 成功返回后发起的新判定，不得复用变更前的本地 Snapshot；
6. 旧版本回填绝不覆盖 Redis 新版本，且旧版本 Snapshot 不直接作为已观察到更新版本后的判定依据；
7. Redis/Mongo 真故障继续由 `BlockGuard` 的 `fail-open/fail-closed` 明确裁决，不静默把陈旧缓存当作权威；
8. 直接手改 Mongo 不属于受支持写路径；玩家/GM/运维变更必须调用 Chat Block 服务，使版本递增和 Redis 同步同时发生。

#### 9.5.5 推荐实现：共享 Redis + 纯 single-flight，不做跨节点失效广播

推荐继续使用共享 Redis 作为节点间可见点，**移除 ChatBlockStore 的已完成 Snapshot 沉淀**，只保留同一时刻的请求合并。无需引入 Redis Pub/Sub/EventBus 广播，原因是：

- Pub/Sub 是 at-most-once，节点断线或重启会漏失效，不能承担正确性；
- 广播会增加每次低频写的集群扇出、订阅生命周期和滚动升级兼容成本；
- 所有判定本来就先访问 Redis，重复建设失效总线没有性能收益；
- 只要 JVM 不保留完成值，Redis miss 会自然回源权威 Mongo。

最小落地方式：利用 `AsyncLoadCache` 已有的默认语义——默认 `sifter` 返回 null、`reviver` 为空，即只保留 `inFlight`：

```java
this.loader = AsyncLoadCache.<Long, Snapshot, ReloadResult>builder()
        .name("chat-block")
        .cache(Caffeine.newBuilder().maximumSize(0).build())
        .loader(this::loadFromMongoAndFill)
        // 不配置 sifter / reviver：完成后不沉淀 Snapshot
        .loadTimeout(...)
        .build();
```

如果不希望保留“零容量 Caffeine”这一实现气味，可在 API 层提供语义清晰的 `AsyncSingleFlight<K,V>`，内部只包含带 timeout 与代际 fencing 的 `ConcurrentHashMap<K, Future<V>>`。选择标准：若除 ChatBlockStore 外还有至少两个“只合并在途、不缓存完成值”的调用者，则抽公共类；否则优先使用 AsyncLoadCache 默认不沉淀能力，控制改动面。

同时：

- 删除 `.sifter(s -> s)` 与 `.reviver(s -> s)`；
- 删除或废弃 `chat.block.inflight-cache-ms/inflight-cache-size`，因为它们当前并不限制 in-flight，命名会继续误导；
- in-flight 总量由 Chat RPC virtual-execution 上限约束；如仍需独立保护，应新增语义真实的 `max-inflight` 信号量/快速拒绝，不得复用 Caffeine `maximumSize` 冒充；
- 本节点 `add/remove/clear` 成功后可调用 `loader.invalidate(owner)` 作为滚动升级期间的防御性清理，但它不是跨节点正确性机制，也不能替代移除沉淀值；
- AsyncLoadCache 的无条件 `inFlight.remove(key)` 仍按 §9.2 改成 `remove(key, placeholder)`，防止旧代清除新代。

#### 9.5.6 回源后必须再次以 Redis 版本状态裁决

仅删除 1 秒沉淀值能消除“请求开始前就已陈旧”的主要问题；为覆盖 Mongo 读取与远端写并发，还应把 Redis-miss 流程改成显式状态机：

```text
checkRedis(owner, candidate)
  HIT_BLOCKED / HIT_ALLOWED -> 返回
  MISS_OR_TOMBSTONE -> singleFlight.ensureLoaded(owner)
      读取 Mongo Snapshot(version, ids)
      用 fillLua 按 version 尝试重建 Redis
      返回 ReloadResult(snapshot, fillStatus)
  -> 再执行一次 checkRedis(owner, candidate)
      HIT -> 以共享 Redis 的最新结果返回
      MISS（期间出现更高版本墓碑）-> 丢弃旧 Snapshot，重新加载一次
      第二次仍不稳定/Redis 错误 -> Future failed，由 BlockGuard fail-open/closed 裁决
```

实现细节：

- `chat_block_fill.lua` 的返回值从模糊的 `1/0` 扩展成稳定状态：`rebuilt/current/newer`，或者 Java 不区分状态、回填后统一 recheck；
- `ReloadResult` 至少带 `Snapshot`、`fillStatus`，但 `Snapshot` 只供“本次刚完成 Mongo 读且未观察到更高版本”时的可用性降级，不得写本地正缓存；
- 重试次数固定为 1（总 Mongo 加载最多 2 次），避免高频写同一 owner 时无限循环；
- 一旦 Redis 已明确显示更高版本或墓碑，禁止退回旧 Snapshot；重试耗尽必须进入可配置 fail policy；
- 如果 fill Redis 命令本身失败且从未观察到更高版本，可选择使用本次刚从 Mongo primary 读取的 Snapshot 完成本请求，以保持现有可用性；该决策必须有 `source=mongo_fill_failed` 指标；
- Mongo 读取必须走 primary/具备 read-your-writes 的配置，否则任何进程内失效设计都不能提供“写成功后立即读到”。

#### 9.5.7 不推荐方案

| 方案 | 问题 | 结论 |
|---|---|---|
| 仅把本地 TTL 从 1s 改成 100ms | 缩短但不消除错误窗口；压力变化后仍不可证明 | 不采用 |
| 只在本节点写成功后 `loader.invalidate(owner)` | 无法触达其他 Chat 节点 | 仅作防御，不作为主方案 |
| Redis Pub/Sub 广播 invalidate | 断线丢消息、需重订阅/版本防重，仍要有权威回源 | 不作为正确性机制 |
| EventBus Broadcast | Vert.x EventBus 默认不跨进程；跨进程桥又引入新基础设施 | 不采用 |
| 每节点长期缓存名单并定时轮询版本 | 增加轮询 QPS与最大陈旧时间，收益小于现有 Redis 单 RTT | 不采用 |
| `list()` 也改读 Redis/本地缓存 | Redis 不含昵称元数据，且会扩大一致性面 | 不采用 |
| 完全删除 Redis、每次查 Mongo | 语义简单但私聊发送热路径成本不可接受 | 不采用 |

#### 9.5.8 测试矩阵

新增 ChatBlockStore L1/L2 测试；当前 `chat/src/test` 没有任何 Block 专项测试，文档中 A9/D13 的断言尚未形成自动门禁。

| 用例 | 操作 | 必须断言 |
|---|---|---|
| list 不缓存 | 连续调用 `list()`，中间由另一节点修改 Mongo | 第二次重新查询 Mongo并返回新列表；loader size 始终 0 |
| Redis 热命中 | Redis 有完整 v10 | 只执行 1 次 check Lua；Mongo/loader 调用 0 次 |
| 本节点冷 miss 单飞 | 100 个并发请求同 owner | Mongo 查询 1 次；所有结果一致；完成后 settled cache size=0 |
| 不同 owner 并发 | 100 个 owner 同时 miss | 无全局锁串行；在途数受执行域/独立上限约束 |
| 跨节点 add | Node-A 先完成一次冷加载；Node-B add 并成功返回；删除/墓碑 Redis 后 Node-A 再查 | Node-A 必须重新查 Mongo并返回 blocked，不得 reviver v10 |
| 跨节点 remove | 同上但 remove | Node-A 返回 allowed，不得继续用旧 true |
| 版本跳跃 | Redis v10 完整，v12 sync 先到形成墓碑，v11 后到 stale | 下一次判定回源 v12 并重建；不使用本地 v10 |
| 回填与远端写竞态 | A 读 Mongo v10，B 完成 v11，A 再 fill v10 | Lua 不覆盖 v11；A recheck 后按 v11 判定 |
| Redis fill 失败 | Mongo 读取成功、fill 注入失败 | 按明确策略返回刚读快照或进入 fail policy；不沉淀到本地 |
| Redis check 失败 | EVAL 直接失败 | 不读本地旧快照；BlockGuard 按 fail-open/closed 执行 |
| 超时旧代迟到 | 复用 §9.3 的 A/B Promise | A 不沉淀、不清掉 B；B 结果生效 |
| 直接 Mongo 非法改写 | 绕过服务改 Mongo、不改 v/Redis | 测试或运维校验明确判为不支持，不宣传会自动感知 |

重点验收时序：远端变更 Future/响应完成之后才启动 Node-A 的新判定；否则并发读写可以合法线性化在写之前，不能把测试写成偶现竞态。

#### 9.5.9 性能与容量影响

- 热路径仍是 1 次 Redis Lua，QPS/延迟基本不变；
- 只有 Redis miss/墓碑才多一次回填后 recheck，属于异常/冷启动路径；
- 本地内存从“最近 1 秒内最多 10000 份完整名单”降为“O(当前 Mongo 在途 owner 数)”；
- 不增加跨节点广播，不随 Chat 实例数放大写流量；
- Redis 全空时，每个节点同 owner 各可能有 1 个 Mongo in-flight。若要求跨节点也单飞，可复用 token 锁，但黑名单最多 100 个 id、Mongo `_id` 点查成本低，优先保持简单；只有灾备压测证明 Mongo 峰值超预算时再增加分布式 single-flight。

建议补充低基数指标：

- `BLOCK_CACHE_RELOAD`：`result=rebuilt/current/newer/retry/failed`；
- `BLOCK_CHECK_DURATION` 继续用 `source=redis/mongo`，可增加 `mongo_fill_failed`；
- `AsyncLoadCache`/SingleFlight 的 `inflight_size`、`joined_total`；
- 禁止 owner/roleId 作为 tag。

#### 9.5.10 完成标准

- [ ] `list()` 的注释和测试明确其为 Mongo 直读、无节点缓存；
- [ ] ChatBlockStore 不再配置 Snapshot 的 sifter/reviver，加载完成后本地 cache size 恒为 0；
- [ ] 远端 add/remove/clear 成功后，新请求即使遇到 Redis miss/墓碑也不复用旧 Snapshot；
- [ ] 回填旧版本被拒后，调用方 recheck/有限重试，而不是直接用旧快照判定；
- [ ] 正常热路径仍为 1 Redis RTT；
- [ ] 没有把 Pub/Sub/EventBus 广播作为唯一正确性保障；
- [ ] A9 多 Chat 实例测试成为 CI 自动化用例；
- [ ] 文档中“无进程内正缓存”和配置注释与实际实现一致。

---

## 10. Redis 全空：按需热窗口恢复，而非全量启动预热

### 10.1 是否需要

需要，但形式应是“请求触发、单飞、有界的热窗口恢复”，不应是 Chat 实例启动时全量扫描 Mongo。

理由：

- 正确性已有 Mongo fallback，因此不是数据丢失修复；
- 没有回填会让 Redis 全空后的每次同频道读取持续命中 Mongo，形成恢复风暴；
- 全量预热私聊会扫描海量冷会话、延迟启动、争抢 Mongo，并破坏无状态实例零预热扩容；
- 最优边界是把 Mongo 请求规模从“并发客户端数”压到“活跃频道数”，并只恢复实际被访问的频道。

### 10.2 新增组件建议

新增专责组件（名称可按现有包规范调整）：

```text
chat/.../store/ChatHotWindowRestorer.java
chat/src/main/resources/lua/chat_hot_window_restore.lua
```

职责单一：

1. 本节点同 ck in-flight 去重；
2. Redis 分布式锁跨实例单飞；
3. 从 Mongo 读取最新 `ChannelKind.hotSize()` 条；
4. 在 Redis 端原子确认 Stream 仍为空后，按 mid 升序写入；
5. 不写 archive Stream、不创建 idem key、不降低 meta.mid；
6. 返回本次最新窗口给 history 复用。

不要直接复用 mid repair 锁；增加 `ChannelKey.hotWindowRebuildKey()`，与 mid baseline lock 使用不同后缀，但保持同一 `{cN}` hash slot。

### 10.3 原子回填协议

Mongo 查询发生在锁外的网络阶段，期间可能有新消息发布。为避免“新消息先进入 Stream，随后旧消息用 `XADD *` 追加到尾部”破坏顺序，Lua 必须在 Redis 单线程内完成条件检查与批量写：

```text
前置：调用者持有 token 对应的 hot-window lock
Lua：
  1. GET lock == token，否则 ABORT_NOT_OWNER
  2. XLEN stream != 0，则 SKIP_NON_EMPTY
  3. 按 mid 升序 XADD 每条历史消息
  4. XTRIM MAXLEN ~ hotSize
  5. PEXPIRE stream metaTtl
  6. 返回 restoredCount
finally：compare-token-and-del 解锁
```

每条回填字段与生产 Stream 完全一致：`mid/u/r/rn/c/t/e/ts/ep`。不能调用 `chat_publish.lua`，否则会重新分配 mid、写 archive、创建幂等 key并触发业务副作用。

为了限制单个 Lua 命令：

- 回填条数上限为 `min(kind.hotSize, configuredMaxEntries)`；
- 增加序列化总字节上限，例如 512 KiB；超过时从最旧端裁减，但至少保留请求所需页；
- `hotSize` 当前最大 200，正常消息大小下应保持单次原子脚本，避免 pipeline 与实时 publish 交错；
- 配置上限必须在启动时校验。

### 10.4 history 接入判定

`beforeMid > 0` 仍直查 Mongo，不做热回填；它是冷分页路径。

`beforeMid == 0` 且 Stream 为空时：

1. 调用 `ChatHotWindowRestorer.restoreLatest(ck)`；
2. `sinceMid == 0`：直接用恢复的最新窗口组装首页；
3. `sinceMid > 0`：
   - 若 `sinceMid >= restoredOldestMid - 1`，直接从恢复窗口过滤；
   - 若游标更老，仍按现有 `mongoAfter` 查询，防止跳过中间消息；恢复窗口留给后续请求使用；
4. 回填 Redis 失败但 Mongo 查询成功时，当前请求仍可返回 Mongo 数据，同时记录 restore failure；
5. Mongo 查询失败继续按现有传播语义处理，不伪装为空成功。

若 owner 锁被其他实例持有：短暂抖动轮询 Stream，最多等待配置的 50～200ms；仍为空则回源 Mongo 保可用。等待必须有上限，不能把分布式锁故障变成请求永久挂起。

### 10.5 空频道负缓存

Mongo 确认没有任何历史时，Stream 无法表达“已检查但为空”。增加 1～5 秒短 TTL 的空标记，或使用有界本地负缓存，避免不存在频道被反复打 Mongo。推荐 Redis 短标记以跨实例共享，key 仍与频道同 slot。新消息 publish 时无需主动删标记，因为 history 先查 Stream；Stream 非空即忽略负标记。

### 10.6 配置

建议新增：

```hocon
chat.history.hot-rebuild {
  enabled = true
  lock-ttl-ms = 5000
  wait-ms = 20
  wait-retries = 5
  max-concurrent = 16
  max-entries = 200
  max-payload-bytes = 524288
  empty-marker-ttl-ms = 2000
}
```

- `max-concurrent` 是每实例 Mongo 热恢复并发闸门；超限时直接走现有 Mongo 查询或快速失败策略必须明确，禁止无界排队；
- 保留 kill switch，灰度期间可关闭“写回”，但 Mongo fallback 始终存在；
- 所有默认值需由容量与压测结果校准，不把示例值当生产结论。

### 10.7 指标

按项目规范在 `ChatMetric` 中新增枚举项，不写裸指标名：

- `HOT_REBUILD_TOTAL`，tag `result=owner_restored/wait_hit/skip_non_empty/empty/failed/rejected`；
- `HOT_REBUILD_DURATION`；
- `HOT_REBUILD_ENTRIES` summary；
- `HOT_REBUILD_INFLIGHT` gauge；
- 历史请求继续记录 source，补充 `mongo_cold_empty`、`redis_restored` 等稳定值。

禁止使用 ck/roleId 作为指标标签。

### 10.8 灾难恢复测试

L2 Redis + Mongo 测试：

1. Mongo 预置 200 条，Redis 全空，首个首页请求返回正确升序数据并回填 Stream；
2. 同 ck 100 并发请求，本节点 Mongo latest-window 查询次数为 1；
3. 两个模拟实例竞争分布式锁，只有一个 owner 执行回填；
4. Mongo 查询期间插入实时新消息，Lua 返回 `SKIP_NON_EMPTY`，Stream 顺序不被旧消息污染；
5. `sinceMid` 早于恢复窗口时，返回连续增量，不跳 mid；
6. Mongo 空频道只产生一次查询，短 TTL 内后续请求命中空标记；
7. owner 崩溃，锁 TTL 后其他实例可接管；
8. 回填脚本所有 key 在同 slot，Redis Cluster 不出现 CROSSSLOT；
9. 1000 个不同频道同时冷读时，每实例实际 Mongo 在途不超过 `max-concurrent`；
10. 关闭开关后恢复为当前纯 Mongo fallback，便于回滚。

---

## 11. Redis 容量数据与发布门禁

### 11.1 现有 1.5 GB 估算为何不够

旧估算可以作为量级参考，不能作为采购/发布依据。尤其是归档积压：当前 32 个 cell，每个公共 archive Stream 配置上限 200000；仅 entry 数上限就是 640 万，且 PRIVATE 为“不丢归档”，Mongo 故障时没有有限上界。容量问题必须先定义“最多承受多久 Mongo 不可用”，否则不存在数学上的有限容量答案。

### 11.2 必须收集的输入

按至少“日常、活动峰值、压测峰值”三档提供：

| 输入 | 维度 |
|---|---|
| 在线人数 | 全局、zone、单 gateway 峰值 |
| 发言 QPS | WORLD/ALLIANCE/PRIVATE/SYSTEM，平均与 P99 峰值 |
| 活跃频道数 | 各 kind，总量与每 cell 分布 |
| 私聊活跃会话数 | 日活、30 日活、每用户会话数分位数 |
| payload 大小 | content/extra/name 的 P50/P95/P99/max |
| hotSize | 各 ChannelKind 当前值 |
| TTL | meta、Stream、plist、read、block、idem、rate key |
| Mongo 故障预算 | 目标可承受 5/15/30/60 分钟中的哪一档 |
| Redis 拓扑 | primary 数、replica 数、每节点物理内存、maxmemory、淘汰策略、AOF/RDB |
| 倾斜 | 最热 cell / 平均 cell 的内存和 QPS 比值 |

### 11.3 实测方法

新增只读优先的容量采样工具，建议放在 `scripts/ops/`；测试数据生成放 `benchmark` 模块。工具要求：

1. 通过生产 Lua 和真实 protobuf/JSON 大小生成代表性测试 key，不能只用字符串长度估算；
2. 对 Stream/Hash/ZSET/String 分别采集 `MEMORY USAGE key SAMPLES 5`；
3. 采集 `XLEN/HLEN/ZCARD/PTTL` 与 `INFO MEMORY` 的 `used_memory`、`used_memory_rss`、`mem_fragmentation_ratio`；
4. 生产采样只使用 `SCAN`，禁止 `KEYS *`；
5. 默认只读，写测试数据必须显式指定隔离 namespace 和 `--apply`；
6. 输出机器可读 JSON/CSV，包含配置快照、Git commit、Redis 版本和采样时间；
7. 对每类 key 至少给出 P50/P95/P99 bytes，不只给平均值。

### 11.4 容量公式

按 primary 节点分别计算，不能只算集群总量：

```text
HotStreamBytes
  = Σ(kindActiveChannels × measuredStreamBytes(kind, hotSize, payloadDistribution))

ArchiveBytes(public)
  = Σ(cell, min(publicQpsPerCell × mongoOutageSeconds, maxStreamLen)
             × measuredArchiveEntryBytes)

ArchiveBytes(private)
  = privateQps × mongoOutageSeconds × measuredArchiveEntryBytes

IdempotencyBytes
  = publishQps × idemTtlSeconds × measuredIdemKeyBytes

AuxiliaryBytes
  = meta + plist + read + block + mute/rate/stranger + session registry + rebuild locks

PeakLogicalBytes
  = HotStreamBytes + ArchiveBytes + IdempotencyBytes + AuxiliaryBytes

RequiredPerPrimary
  = PeakLogicalBytes × cellSkewFactor × fragmentationFactor / targetUtilization
```

硬件总量还需乘 replica 数；若启用 RDB/AOF rewrite，还需预留 fork Copy-on-Write 与操作系统页缓存空间。

### 11.5 建议阈值

最终数值以实测为准，发布前至少满足：

- 稳态 `used_memory / maxmemory <= 60%`；
- 目标 Mongo 故障窗口末端 `<= 80%`；
- 单 cell 峰值纳入至少 P99 倾斜系数，不以平均分摊掩盖热点；
- 主机物理内存保留不低于 20% 给 OS、连接缓冲及 fork/COW；
- `mem_fragmentation_ratio` 异常时按 RSS 而非逻辑 used_memory 评估；
- 到 70% 告警，到 80% 启动降级，到 90% 前必须拒绝新的不可安全持久化写入，不能等 OOM/eviction；
- 对 PRIVATE “不丢”语义，容量不足时应在 ACK 前拒绝新消息，而不是已 ACK 后丢归档。

### 11.6 必须明确的降级策略

容量评审必须在以下两种策略中做书面裁决：

- **推荐**：Redis 高水位或 Mongo 持续故障达到预算后，公共频道可按既有策略降级；私聊停止接受新 publish 并返回可重试错误，保证“不 ACK 即不承诺持久化”；
- 不推荐：PRIVATE archive 无限增长直至 Redis OOM。该策略没有可验证的容量上界，会同时击穿定序、热历史、会话与黑名单。

### 11.7 容量验收报告应包含

- 当前配置快照（32 cells、各 hotSize、TTL、archive limit）；
- 每类 key 实测字节分布；
- 三档业务流量输入；
- 5/15/30/60 分钟 Mongo 故障曲线；
- Redis 全空后 1/5/15 分钟恢复阶段的 Redis 写 QPS、Mongo 读 QPS、P99；
- 节点级最大值与 cell skew；
- 推荐 maxmemory/节点数/replica 数；
- 告警阈值和触发后的操作；
- 最终容量 owner 与业务 owner 签字结论。

---

## 12. 文件级改动清单

| 文件/目录 | 计划改动 | 对应项 |
|---|---|---|
| `pom.xml` | 统一 processor 版本管理；必要时增加构建约束 | P0 |
| `api/pom.xml` | 增加 processor reactor marker dependency | P0 |
| `chat/pom.xml` | 同上 | P0 |
| `gateway/pom.xml` | 同上 | P0 |
| `game/pom.xml` | 同上 | P0 |
| `account/pom.xml` | 同上 | P0 |
| `processor/.../SubscribeCodegenProcessor.java` | 载荷规则唯一入口/抽取共享策略 | P0 |
| `processor/.../EventBusPayloadProcessor.java` | 退役重复注册或改为不重复报错的共享实现 | P0 |
| `processor/.../SubscribeCodegenProcessorTest.java` | 新增白名单正反例编译测试 | P0 |
| `chat/.../store/ChatChannelStore.java` | read mark 原子 `$max` upsert；history 接入热恢复；指标修正 | P1/P2/R1 |
| `chat/.../store/ChatSessionStore.java` | Mongo/Redis 阶段化指标 | P2 |
| `chat/.../verticle/ChatArchiveActor.java` | archive Mongo 错误归类 | P2 |
| `scripts/migrations/migrate_chat_msg_pr.py` | int64 resume、O(1) dry-run、可靠进度/完成状态 | P1 |
| `game/.../ChatFanoutIndex.java` | lifecycle 状态机、限时 drain、强停边界 | P1 |
| `game/.../ChatFanoutLifecycleTest.java` | 排空、超时、竞态、重启测试 | P1 |
| `api/.../cache/AsyncLoadCache.java` | compare-and-remove 代际 fencing、语义注释 | P2 |
| `api/.../cache/AsyncLoadCacheTest.java` | 超时旧代迟到 + 新代并发测试 | P2 |
| `chat/.../store/ChatHotWindowRestorer.java` | 新增按需热窗口恢复服务 | R1 |
| `chat/src/main/resources/lua/chat_hot_window_restore.lua` | 原子空流回填脚本 | R1 |
| `chat/.../channel/ChannelKey.java` | 新增同 slot 的热恢复锁/空标记 key | R1 |
| `chat/src/main/resources/application.conf` | 热恢复开关、并发/字节上限配置和注释 | R1/R2 |
| `common/.../metrics/impl/ChatMetric.java` | 热恢复/排空补充指标枚举 | P1/R1 |
| `chat/src/test/...` | Mongo 水位、指标、热恢复 L1/L2 测试 | P1/P2/R1 |
| `scripts/ops/...`、`benchmark/...` | 容量采样与故障场景压测工具 | R2 |
| doc/44、doc/49、运维 runbook | 实施后更新“已实现”边界、容量实测和恢复 SOP | 全部 |

上述是预期影响面；实施时先按 PR 边界逐项确认，避免混入当前工作区其他未提交改动。

---

## 13. 测试金字塔与验收命令

### 13.1 L0：纯单元/编译测试

- processor 白名单正反例；
- read mark update JSON spec；
- migration int64/progress/dry-run/batch 状态机；
- Fanout 状态机与 deadline；
- AsyncLoadCache 代际迟到测试；
- metric op 到后端枚举映射。

### 13.2 L1：模块测试

```bash
mvn -pl processor -am test
mvn -pl api -am test
mvn -pl chat -am test
mvn -pl game -am test
```

每条命令使用 JDK 25，测试报告必须实际有用例执行。

### 13.3 L2：真实 Redis/Mongo

- readMid 乱序 upsert；
- migration 中断续跑；
- hot window 单飞、原子回填和实时 publish 竞态；
- ChatBlock 旧版本迟到不覆盖新版本；
- Mongo/Redis 故障指标归类。

不可达时可以按项目惯例 skip，但发布流水线必须有一个环境真正执行 L2，不能全部 skip 后判绿。

### 13.4 最终构建门禁

```bash
mvn -Dmaven.repo.local=target/it-m2 -pl chat,game -am clean test
```

验收脚本还需检查：

- reactor 包含 processor；
- 目标生成源码存在；
- Chat/Game Surefire XML 数量和 tests run 均大于 0；
- 没有 `RpcCmdEnvelope 不是线程安全`；
- 工作树没有新增提交版生成源码。

### 13.5 故障注入

| 场景 | 操作 | 通过标准 |
|---|---|---|
| Redis 全空 | 测试环境清空 chat namespace 后并发请求热门频道 | 每 ck 单飞；Stream 恢复；Mongo QPS 有界；无乱序 |
| Mongo 延迟 > cache timeout | A 延迟、B 重试、A 迟到 | B 不被 A 清槽/覆盖；下游重叠次数有指标 |
| Mongo 写乱序 | 120 先完成、100 后完成 | readMid 仍为 120 |
| Fanout 滚动停机 | 队列和 reorder 非空时 SIGTERM | deadline 内排空，timeout=0 |
| Fanout 下游卡住 | 测试 sink 阻塞 | deadline 后强停，timeout=1，进程可退出 |
| 迁移中断 | 第二批写入中 kill | 从上一成功批次恢复，最终无漏项 |
| Mongo 归档故障 | 持续目标故障窗口 | Redis 内存未越容量红线；达到阈值时按裁决拒绝写而非 OOM |

---

## 14. 发布与回滚

### 14.1 推荐 PR 拆分

1. **PR-1 / P0 构建确定性**：POM reactor edge、载荷校验收口、processor 测试；
2. **PR-2 / 数据正确性**：readMid `$max`、Mongo 指标、迁移脚本 v2；
3. **PR-3 / 停机与缓存测试**：Fanout drain、AsyncLoadCache fencing/test；
4. **PR-4 / 灾后恢复与容量**：热窗口 restorer、Lua、配置、L2 与容量报告。

每个 PR 独立绿，不用后一个 PR 修补前一个 PR 的编译问题。

### 14.2 上线顺序

1. 先部署 P0/P1/P2 代码，但热窗口恢复开关可先关闭；
2. 在生产数据副本运行迁移 dry-run；
3. 执行 migration v2 apply，校验完成标记；
4. canary 开启热窗口恢复，观察 Mongo QPS、restore duration、Redis memory；
5. 逐步放量；
6. 做一次 Redis namespace 全空的预发演练；
7. 容量 owner 审批后才标记生产可发布。

### 14.3 回滚

- POM/processor：整 PR 回滚；不得以保留生成源码回滚；
- read mark：operator update 与旧文档兼容，可代码回滚，但不建议回到 replace；
- migration：`pr` 是增量字段，不需要删除；脚本可重复执行；
- Fanout：代码回滚会重新引入漏推，只允许短时应急；
- hot rebuild：配置关 `enabled=false` 即退回 Mongo fallback；Lua/key 可自然 TTL 清理；
- 指标：回滚前同步告警查询，避免面板断层。

---

## 15. 风险与防错清单

| 风险 | 防错措施 |
|---|---|
| marker dependency 被认为“未使用”而删除 | POM 注释 + isolated `.m2` CI 门禁 |
| 两个 EventBus 处理器再次漂移 | 单一校验入口 + 编译测试 |
| `$max` 修了 readMid，但旧写缩短 expireAt | expireAt 同样用 `$max`，updatedAt 用 `$currentDate` |
| migration 进度越过失败记录 | 失败即停；只提交成功批次末 id |
| dry-run 仍间接构造 ops | 测试注入 operation factory，断言调用数为 0 |
| drain 用逐线程完整 timeout，总耗时变成 lanes×timeout | 所有 join 共用一个 nanoTime deadline |
| 正常 drain 通过 interrupt 唤醒而提前退出 | 正常阶段不 interrupt；interrupt 只用于 FORCE_STOP |
| 旧 cache attempt 清掉新 attempt | `remove(key, placeholder)` 条件删除 |
| 热回填与实时 publish 交错导致 mid 顺序错 | Lua 内 `XLEN==0` 后原子整批写；非空立即跳过 |
| 空频道反复查询 Mongo | 短 TTL 空标记 |
| 热恢复本身打爆 Mongo | 本地单飞 + 分布式锁 + max-concurrent + bounded wait |
| 指标标签爆炸 | op/result 固定集合，禁止 ck/uid/errorClass 标签 |
| 容量估算忽略 PRIVATE 无限积压 | 明确 Mongo outage budget 与高水位拒写策略 |

---

## 16. Definition of Done

### P0

- [ ] 所有 processor consumer 都有显式 reactor dependency edge；
- [ ] 载荷白名单只有一个权威实现；
- [ ] `RpcCmdEnvelope` 正例和其他 record 反例均有编译测试；
- [ ] 空 Maven local repo 下原始命令成功且 Chat/Game 测试实际执行。

### P1

- [ ] read mark 使用单文档原子 `$max` upsert；
- [ ] 乱序/并发测试证明 Mongo 水位不回退；
- [ ] migration 使用 int64 resume，dry-run O(1)，apply O(batch)；
- [ ] migration 失败不越过进度、不写 version 2 done；
- [ ] Fanout 真实等待 `drain-timeout-ms`，正常排空不误报 timeout；
- [ ] Redis 全空同频道并发恢复不形成客户端数级 Mongo 风暴；
- [ ] 已有容量报告和故障预算，高水位策略已裁决。

### P2

- [ ] 所有已知 Mongo 失败归入 `MONGO_ERROR` 并保留稳定 op；
- [ ] session rebuild 的 Mongo 查询与 Redis 写回分别归因；
- [ ] AsyncLoadCache 旧代迟到/新代并发测试通过；
- [ ] ChatBlock 版本 Lua 的迟到旧快照测试通过。

### 发布

- [ ] 预发 Redis 全空、Mongo 延迟、Fanout SIGTERM、迁移中断四类演练完成；
- [ ] 无未解释的 `FANOUT_DRAIN_TIMEOUT`、`MONGO_ERROR`、hot rebuild failed；
- [ ] 稳态和故障态 Redis 内存均低于批准阈值；
- [ ] 文档 44/49 与实际实现同步，不再宣称尚未实现的预热或 drain 能力。

---

## 17. 给实施者的执行约束

1. 先完成 PR-1 并用 JDK 25 clean reactor 验证，再改业务逻辑；否则所有后续测试结果都可能来自旧处理器。
2. 不修改或提交任何 `target/generated-sources` 文件。
3. 不使用裸 EventBus 地址或裸 Metrics 名称；新增指标必须进 `ChatMetric` 枚举。
4. Mongo 水位修复禁止 read-before-write；只能使用单条原子 update operator。
5. 迁移 dry-run 禁止创建 `UpdateOne`；任何列表必须有 batch 上限。
6. Fanout 热路径不得引入全局 synchronized/阻塞锁；停止线程可以阻塞 join，但必须受单一 deadline 约束。
7. Redis 热窗口恢复不得在事件循环同步等待，不得调用 publish Lua，不得写 archive 队列。
8. 所有跨实例恢复锁必须 token 校验后释放，禁止无条件 DEL 他人锁。
9. 任何“测试环境不可用所以 skip”的 L2 测试，都必须在发布流水线另有真实环境执行记录。
10. 每完成一个阶段，先更新该阶段测试与指标，再进入下一阶段；禁止最后一次性补测试。
