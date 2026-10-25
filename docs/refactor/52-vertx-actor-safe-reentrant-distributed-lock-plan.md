# 52. Vert.x Actor 友好顺序锁与 Owner-Coordinated 跨进程重入方案

> 状态：v2.1 评审修订版（2026-09-02 依据 CodeGraph 定位并精读源码后修订；同日晚依开发者意见去除 etcd 依赖、scopeId 默认传播），待开发者确认后实施  
> 日期：2026-09-02  
> 适用模块：`common`、`transport`、`api`、`game`，后续可扩展到 `chat`、`gateway`、`account`  
> 关联文档：`docs/concurrency-guidelines.md`、`docs/refactor/47-rpc-virtual-thread-execution-domain-plan.md`、`docs/refactor/48-grpc-provider-common-ingress-and-chat-sink-plan.md`、`docs/refactor/opentelemetry-tracing-unification-plan.md`  
> 正确性目标：关键状态/资产；同一逻辑调用可能发生并行 fan-out  
> 最终决策：**本地使用 Future/Promise 排队，不使用会阻塞 Actor 调度的 JDK 锁；跨进程默认采用“唯一 Owner Actor/进程 + 本地锁状态 + `lockScopeId` + 一次性 permit”协议；锁子系统零 etcd 依赖（Owner 由路由决定：roleId 一致性哈希或静态分片表；etcd 只保留项目已有的服务发现职责，分片自动 failover 目录实现为后置可选）；最终写入通过存储层 fencing、lease/version CAS 与幂等保证。v2 补充：Coordinator 模式把整条命令定点路由到 Owner 分片进程执行，permit 发放永远是 Owner 本地操作。v2.1 补充：处于 scope 内的每次远端调用默认携带未签名的 `scopeId + branchPath` 重入提示，下游与回调据此识别同一流程；只有显式声明写权限的调用才附带签名 permit。**

---

## 0. v2 评审结论与修订摘要（2026-09-02）

> 本节为对 v1 方案的可行性评审结果。所有结论均以 CodeGraph 定位并精读当前源码为依据，
> 涉及的文件与行号见各小节。v1 的总体方向（本地 Future 排队、唯一 Owner、一次性 permit、
> etcd 退出热路径、存储层 fencing）**成立且与现有架构吻合**，可以实施；以下为必须修正的问题
> 与为满足「性能极好 / 扩展性极好 / 功能全面」而做的设计调整。正文中带「v2」标记的段落即修订处。

### 0.1 可行性结论

| 结论 | 依据（当前源码） |
|---|---|
| `BaseVerticle` 子类默认以 `ThreadingModel.VIRTUAL_THREAD` 部署（PlayerActor / MongoDbActor / LoginActor 等），`Future.await()` 是其内唯一合法等待，Promise 链排队的前提成立；若某个 Actor 被显式覆盖为 EVENT_LOOP，只能用 `compose` 形态 | `api/.../verticle/DeployVerticleOptions.java` 第 18/23/28 行；`ShardWriteGate.runExclusive` 第 64～88 行 |
| `LockHandler.lockKey()` 默认为 handler **类名**（进程级跨玩家粗粒度锁），不是 roleId；迁移必须按被保护状态归属分流，而非机械替换 | `game/.../rpc/handler/LockHandler.java` 第 32～34、42～47 行；`LockComponent.java` 第 20～21 行注释 |
| gateway 只消费二进制帧并重建 `RpcRequest`，WS 握手 header 结构上进不了出站 gRPC metadata | `gateway/.../net/VertxWebSocketServerComponent.handleWebSocket` 第 161～253 行 |
| `CoroutineLock` 竞争等待仍是 `ReentrantLock.lock()` park，占住 Context 调度名额，v1 §2.1 审计成立 | `common/.../concurrent/CoroutineLock.java` 第 49、119～122 行 |
| `LockComponent` 用 `expireAfterAccess(1 min) + maximumSize(1w)` 缓存活跃锁，可能为同 key 产生两把锁；strict 仅按 key 后缀判定 | `game/.../component/lock/LockComponent.java` 第 31～39 行 |
| 玩家路径天然 Owner 成立：gRPC EventLoop → `EventBusCmdHandlerTarget.deliver` → `PlayerActor.playerEvent` → `RpcCmdExecutor.execute` | `EventBusCmdHandlerTarget.java` 第 83～124 行；`PlayerActor.java` 第 460～463 行 |
| RPC 客户端已支持请求级定点路由（`route_meta.target_server_id`）与 `retries` 治理，permit 目标绑定无需改选点算法 | `RpcVertxClientProxyFactory.invoke` 第 255～281 行；`ClusterInvoker.allowedRetries` 第 32～34 行 |
| Provider 入口仍是 `ProviderFutureProxyFactory.create` → 生成物 `bind(impl)` → `GrpcProviderCallRuntime`（类型化热路径），permit 校验挂点明确 | `GrpcTransportLauncher.start` 第 187 行；`ProviderFutureProxyFactory.create` 第 150～152 行 |
| 玩家存档 bulk 路径是 `upsert=false / multi=false` 的 `updateOne`，给 filter 追加 epoch 条件不会产生重复文档 | `BulkUpsertAggregator.offerRaw` 第 169～171 行 |
| jetcd Client / Lease / Watch 基础设施已存在（v2.1：锁子系统不使用；仅附录 A 后置的自动 failover 目录可复用） | `EtcdServiceRegistry.java` 第 159～203 行 |

### 0.2 v1 必须修正的问题（已在正文修订）

1. **`TimerDefine` 路径错误**：它在 `transport/.../transport/util/TimerDefine.java`（不是 `common/.../util/`），且只管「入口级」定时任务的 Span 策略。锁的 per-waiter queue-timeout 不是入口级定时器，直接用 `vertx.setTimer`（Vert.x 内部分层时间轮），且无竞争路径零 timer；`TimerDefine` 只需新增 `PermitInbox` 周期清扫一项（`TraceMode.NONE`）。另：`AsyncKeyedLock` 落在 core 模块，core 不能依赖 transport，所以核心锁本身不引用 `TimerDefine`。见 §5.6、§8.4、§19 P1。
2. **Coordinator 模式的「远程申请 permit」与 §18.2「0 次远端锁服务 round trip」自相矛盾**：v1 §11 把 `PREPARE_PERMIT / COMPLETE_PERMIT` 设计为跨进程控制 RPC，每个远端临界段多 2 跳。v2 改为**「命令定点路由到 Owner 分片进程，在 `LockCoordinatorActor` mailbox 内执行整条 workflow」**，permit 发放永远是 Owner 本地操作；跨进程控制 RPC 只剩 Transfer / Query / Drain。见 §4.1-B、§6.2、§11。
3. **Owner Actor 可能在 scope 进行中被 LRU/TTL 淘汰**：`ActorRegistry` 以 Caffeine `maximumSize` + 可选 `expireAfterAccess` 淘汰并 undeploy，`touch()` 只在收到消息时刷新。v1 未处理。v2 增加「非 FREE 状态的 Owner 自我 pin + `stop()` 前 drain」规则。见 §2.5、§7.3。
4. **同一 roleId 可能同时存在两个 `PlayerActor`**：`AbstractActorActivator` 的在途去重是进程内的；客户端选点用 `AffinityKey(roleId)` 一致性哈希兜底，节点变更时 ring 漂移 → 新老节点各持一份 Actor。v1 §10.3 的激活代际方向正确，v2 明确落点：`PlayerActivationService.loadSnapshot` 的 `findOne` 换成 `findOneAndUpdate($inc ownerEpoch, returnNew)`，**不增加往返**。见 §2.5、§10.3。
5. **fenced bulk 写的拒绝是静默的**：`bulkWriteWithRetry` 只看是否抛异常，`matchedCount < ops` 不会被察觉，「epoch mismatch 触发 Actor 自我停止」无从触发；且异常路径会进失败 WAL 回放。v2 要求 fenced 写必须检查 `matchedCount`，fence reject 不得进入失败 WAL。见 §2.6、§10.3、§10.5。
6. **`SuspensionCheckProcessor` 现有 EventBus 黑名单抓不到 `CoroutineLock`**：表 A 按声明类型 `java.util.concurrent.locks.Lock` 匹配，`CoroutineLock` 不是 `Lock`，跨模块无 AST 不可递归；且 `BaseRpcHandler` 子类不是 `@Subscribe` 根，Handler 内的阻塞锁完全不在检查范围。v2 P0 给出具体改法。见 §19 P0。
7. **`transport.conf` 只允许放环境项与方法级治理覆盖**（AGENTS.md §4），v1 §15 的 `transport.lock {}` 违反该约束。v2 改为独立 `lock.conf`。见 §15。
8. **Mongo `$$NOW` 写法**：vertx-mongo 的 `findOneAndUpdate*` 只接受 `JsonObject` update（pipeline update 仅在 `updateCollection*(JsonArray)` 上提供），v1 的 `lockLeaseUntil = $$NOW + ttl` 无法单次原子完成。v2 改为 `$currentDate` 写 `lockLeaseAt` + 查询侧 `$expr` 比较 `$$NOW`，仍是一次往返、服务端时钟。见 §10.4。

### 0.3 为「性能极好」做的调整

- `AsyncKeyedLock` 提供两种实现：**Actor 本地版**（单 Context，纯 `HashMap`，零 CAS，占主流场景）与**并发版**（`ConcurrentHashMap.compute`，供虚拟执行域 / 非 Actor 使用）；共用一个接口，工厂选择。见 §5.1、§5.4。
- 锁核心**非重入、零 branch 记账**；重入语义上提到 Scope 层（已 HELD_LOCAL 的 `localSection` 内联执行）。见 §5.7。
- 无竞争路径：0 timer、一次 `HashMap` 读写、一个 `Promise` 分配（不分配 Waiter、不创建 queue）；有竞争才分配 Waiter 与 arm timer。见 §5.4、§5.6。
- `LockHandler` 迁移按「被保护状态归属」三分（玩家私有 → 删锁；进程共享 → 细粒度 `ConcurrentKeyedLock`；跨进程资产 → scope + fenced write），顺带消除现有 handler 类名级的进程全局串行热点。见 §12.3.1。
- 远端调用**默认不携带写权限**（v2.1：传 trace + 未签名 `scopeId/branchPath` 重入提示），只有显式 `callWithWriteAuthority` 才进入 permit 队列并附签名 permit；正确性由「关键 DAO 强制显式接收 `FencingToken`」在编译期兜底，因此不会因为默认不串行而漏保护。见 §8.5、§12.2。
- `scopeId / permitId` 改为 `(ownerInstanceId, ownerEpoch, seq)` 派生，不再每次 `SecureRandom` 128 bit；不可伪造性由 HMAC 保证而不是随机性。见 §9.2。
- Coordinator 模式「计算搬到 Owner」，热路径与 Natural Actor 完全相同：1 次业务 RPC，0 次控制 RPC。见 §4.1-B。

### 0.4 为「扩展性极好」做的调整

- `LockNamespace` 由「单一枚举」改为**接口 + 各模块枚举实现**（与 `Metric` / `Address` 同一收口风格），并携带 `FencePolicy`（`ACTOR_EPOCH` / `STORE_ANCHORED` / `NONE`）与 `OwnerKind`（`PLAYER_ACTOR` / `COORDINATOR` / `LOCAL_ONLY`），启动期对照 `lock.conf` 的 `namespaces {}` 注册形成 allowlist。见 §5.3、§8.3、§15。
- 签名器 `CapabilitySigner` SPI：`HMAC`（生产默认）/ `NOOP`（仅测试 profile；由现有 `EnvironmentGuard.verifyProdSafety()` 在生产环境 fail-fast）。见 §9.2、§15。
- `LockOwnerDirectory` SPI：P4 只实现 `STATIC`；`ETCD`（分片自动 failover）为后置可选实现（附录 A），同一接口，业务代码不感知；Natural Actor（PlayerActor）不需要目录，路由即 roleId 一致性哈希。见 §6.2～6.4。
- 进程角色 `lock.role`（`DISABLED` / `VERIFY_ONLY` / `FULL`）：gateway 无签发无验签，叶子服务只验签，Owner 进程全功能；同一套代码按配置裁剪能力。见 §15。
- `AsyncLockOptions` 预留 `LockMode.SHARED`（读共享）与 `lane`（优先级车道）扩展位，P1 只实现 `EXCLUSIVE` + 单车道，接口不变。见 §5.2。
- 存储 fence 抽象 `FencedWriteStore` SPI：Mongo 首发，Redis Lua 同接口。见 §10.5。

### 0.5 为「功能全面」补齐的能力

- Owner 自我 pin / stop-drain / 激活代际接管的完整生命周期（§7.3 规则 11～12、§10.3）。
- ORPHANED 的**自动收敛规则**（`ACTOR_EPOCH` / `STORE_ANCHORED` namespace 在 `validUntil + skew` 后自动关闭；`NONE` 进入 `RECONCILE` 子状态并告警），避免 key 被无限占用又不放弃互斥。见 §8.7。
- `tryExecute`（不排队立即失败）、长持有告警 `lock.hold.slow`、`LockDiagnostics` 快照（top-N 长持有 key 的 digest）、`QueryScope` / `ForceClose`（仅 RECONCILE）运维能力。见 §5.2、§5.6、§16.4。
- `BulkUpsertAggregator` fence 拒绝可观察（`matchedCount` 核对 + 逐条复核 + 不进 WAL + `FenceRejectionListener`）。见 §10.5.1。
- 两 Vertx 实例同进程的跨进程协议测试形态（CI 友好）+ 真双 JVM 夜间故障注入用例。见 §20.4。
- `CoroutineLock` 的最终边界（保留给非 Actor 基础设施，Actor 路径双重上锁禁止）。见 §19 P8。

### 0.6 v2.1 修订（2026-09-02 晚，依开发者意见）

开发者提出两点：① 是否一定需要 etcd；② 每个协程任务带唯一 `scopeId` 沿链路传播，锁按它判断重入即可。评审结论与落实：

1. **etcd 退出锁子系统**。v2 里 etcd 已不在任何热路径，v2.1 进一步：
   - 删除 §1.3 的 `ETCD_FALLBACK` 层（per-key etcd mutex）。任何 key 都能 `hash % shardCount` 落到一个 Coordinator 分片，
     「无法确定唯一 Owner」的资源在本模型里不存在，该层是 v1 残留；
   - `LockOwnerDirectory` P4 只实现 `STATIC`（shard → serverId 静态表；扩容 = 改配置 + 滚动重启）；
     `ETCD` 目录实现（分片 Owner 自动 failover）从改动清单移到附录 A，等有真实需求再做，接口已预留；
   - 锁子系统**不新增任何 etcd key / lease / watch**；项目已有的 `EtcdServiceRegistry` 服务发现与本方案无关。
2. **scopeId 沿链路传播判重入：正确，且是本方案核心（§1.2 / §5.7 / §9）**，但它解决的是「重入」（同一流程不自锁），
   不是「互斥」（不同流程排队）。互斥仍需三个不依赖 etcd 的补充：
   - 锁状态要有唯一的「家」——两进程反例：进程 B 本地表没有 K，不是误判重入，而是根本不知道 K 被进程 A 持有。
     靠**路由到唯一 Owner** 解决（§1.2、§6）；
   - 同 scopeId 的并行分支不能互认重入——`CompositeFuture.all(callB(K), callC(K))` 两个请求都带 scope-A，
     若只比 scopeId 就会并发改 K。靠 **branchPath 祖先规则**（v2.1 新增，§5.7）与写权限 permit 序号（§8.5）解决；
   - 失效场景（超时后 scope 关闭、旧分支迟到写）——靠权威存储的 epoch fence（§10）解决。
3. **`scope.call` 默认也传播 `scopeId + branchPath`**（一个未签名 header `x-lock-scope`，无 HMAC），替代 v2 的「只传 trace」。
   直接动机是一个具体自死锁：PlayerActor 持有 K 并 `await` chat 的 RPC，chat 回调 PlayerActor 又要 K ——
   没有提示时回调排在持有者后面，持有者等回调、回调等持有者；有提示时 Owner 识别为同 scope 的后代分支，直接放行。
   签名 permit 仍只在 `callWithWriteAuthority` 才加。见 §4.2、§9.4、§12.2、§18.2。
4. 链路上传的必须是专用 `scopeId`，不能是 traceId（§1.4 不变）：trace 跨重试、跨 fan-out、可能被采样丢弃。
5. 顺带修正 v2 的一处身份错误：`AsyncKeyedLock` 自重入 fail-fast 原以「提交 Context 身份」判定，但 VIRTUAL_THREAD Actor
   的多条消息共享同一 Context 且可在 `await` 期间交错、EVENT_LOOP 的 `compose` 续体同理，会把另一条消息的正常竞争误判为自重入。
   改为「action 同步执行栈内的线程身份」（`Cell.runningActionThreadId`，§5.4 / §5.7），对两种线程模型都精确。
6. Coordinator 的 `ownerEpoch` 改由 Mongo `lockshard` 集合在 Actor 启动时 `$inc` 得到（与 PlayerActor 激活代际同一机制，§6.3），
   静态表配错双活时低 epoch 者首个 fenced 写即被拒，不需要 etcd revision。

---

## 1. 最终结论

### 1.1 本地问题的根因与解法

当前 `CoroutineLock` 底层仍是 `ReentrantLock`。锁竞争时执行 `delegate.lock()`，普通 park 不等价于 Vert.x 感知的 `Future.await()` 挂起，可能占住 ordered Context 的调度位置，使 Actor 后续任务无法继续。

因此不再尝试实现另一个 `java.util.concurrent.locks.Lock`，而是提供结构化异步门闸：

```java
Future<T> execute(LockKey key, Supplier<Future<T>> action);
Future<T> executeSync(LockKey key, Supplier<T> action);
```

特性：

- 等待只登记 Promise，不阻塞线程；
- 同 key FIFO；
- 不同 key 并行；
- action 返回的 Future 真正结束后才交接后继；
- 异常、超时、取消不会毒化队列；
- 虚拟线程 Actor 可以用 `Future.await()` 等待，普通 EventLoop 必须 compose Future。

### 1.2 `lockScopeId + 当前进程锁状态` 可以成立，但当前进程必须是唯一 Owner

只检查任意接收进程的本地 Map 不具备跨进程互斥性：

```text
进程 A：K = HELD(scope-A)
进程 B：本地没有 K，于是错误地允许 scope-B 进入
```

正确模型是：

```text
LockKey K
   └─ 始终路由到唯一 Owner Actor/进程
          └─ Owner 的本地状态是 K 的唯一协调状态
```

所有操作遵循：

1. 首次获得 K 必须由 Owner 决定；
2. 同 scope 的远端继续执行必须持有 Owner 发放的一次性 permit；
3. 非 Owner 进程不得因为“本地无锁”而自行获取 K；
4. Owner 同时只发放一个 active permit；
5. 同 scope fan-out 也必须在 Owner 队列中串行；
6. 进程故障后的接管通过 owner epoch 和存储 fencing 防止旧进程迟到写入。

这不是传统“每个进程都访问共享锁服务”的分布式锁，而是一个由单写者 Actor 协调的分布式临界段协议。

### 1.3 锁子系统零 etcd 依赖（v2.1）

本方案明确取消以下设计：

- 每次 root lock 创建一条 etcd lease；
- 每次跨进程 reentry 获取 etcd mutex；
- 每个 section 创建 etcd key/watch；
- 每个业务锁 release 都访问 etcd；
- （v2.1）per-key etcd mutex 兜底层：任何 key 都能 `hash % shardCount` 落到一个 Coordinator 分片，不存在「无法确定唯一 Owner」的资源。

推荐使用层级：

| 层级 | 场景 | 协调方式 | Owner 如何确定 |
|---|---|---|---|
| `ACTOR_LOCAL` | 玩家、场景等已有唯一 Actor | Actor mailbox / `AsyncKeyedLock` | 现有路由（roleId 一致性哈希 / 场景静态部署） |
| `OWNER_COORDINATED` | 跨进程调用但可确定唯一 Owner | Owner 内存状态 + permit | 同上，或静态分片表 `lock.conf owner-directory.static-shards` |
| `STORE_ANCHORED` | 关键资产且需要故障后强 fencing | Owner 状态 + Mongo/Redis 原子 lease/CAS | 同上；fence 由权威存储承担 |

etcd 只承担项目已有的服务发现职责；锁子系统不新增任何 etcd key / lease / watch。分片 Owner 的**自动** failover
（`EtcdLockOwnerDirectory`）是后置可选实现（附录 A），不在 P0～P7 范围内；在此之前分片迁移是运维动作（改静态表 + 滚动重启，§6.4）。

### 1.4 traceId 不作为锁 Owner

字段职责：

- `traceId`：日志与链路追踪；
- `lockScopeId`：一次根业务临界流程的唯一身份（v2：由 `ownerInstanceId + ownerEpoch + 序号` 派生，见 §9.2）；
- `ownerEpoch`：Owner 代际，防止旧 Owner 恢复后继续写；
- `permitSeq`：同 scope 内单调递增的临界段序号；
- `permitId`：一次性远端执行许可；
- `branchPath`：并行分支在 scope 内的路径（v2.1：根为空，每次 fork 追加一级；后代可重入祖先，兄弟互相排队，§5.7）；
- `capabilitySignature`：防止伪造、篡改和跨服务滥用（仅写权限 permit；重入提示不签名）。

traceId 可能共享给并行 Span、被重试复用、受外部 header 影响，也可能因 Agent/采样策略而缺失，不能承担业务正确性。

### 1.5 强一致成立的边界

Owner 内存状态保证正常运行期间的顺序；进程崩溃、网络分区和长暂停后的正确性必须由权威写入端保证：

1. 新 Owner 的 `ownerEpoch` 必须大于旧 Owner；
2. 每个远端临界段使用单调 `permitSeq`；
3. permit 有明确失效时间；
4. Mongo/Redis 写入原子校验 owner epoch、permit 序号、有效期和业务 version；
5. 外部调用仍提供业务幂等键；
6. 旧 token 的迟到写必须被拒绝；
7. 无法 fencing 或幂等的外部系统不能宣称 exactly-once。

---

## 2. 当前代码审计

### 2.1 `CoroutineLock` 不是 Actor 友好异步锁

文件：`common/src/main/java/org/playmore/common/concurrent/CoroutineLock.java`

- 第 49 行：底层是 `ReentrantLock`；
- 第 119～122 行：先 `delegate.lock()`，成功后才打开 `SuspensionScope`；
- 第 42～43 行：注释明确竞争等待发生在检测作用域之前；
- `SuspensionScope` 只能检测持锁后的挂起，不能让 JDK 锁等待变成 Vert.x 调度可感知的挂起。

保留 `CoroutineLock` 给非 Actor 的极短纯内存临界区；Actor、RPC Handler、`@Subscribe` 方法禁止用它排队。

### 2.2 `LockHandler`/`LockComponent` 不应继续扩展

文件：

- `game/src/main/java/org/playmore/game/rpc/handler/LockHandler.java`
- `game/src/main/java/org/playmore/game/component/lock/LockComponent.java`

问题：

1. `logicInLock()` 直接阻塞获取 `CoroutineLock`；
2. 只持有到同步方法返回，无法表达 Future 生命周期；
3. 默认 key 是 handler 类名，容易把所有玩家串成全局热点；
4. `LockComponent` 使用 Caffeine `expireAfterAccess`，活跃锁被驱逐后可能为同 key 创建第二把锁；
5. 注释说 strict，代码却仅在 key 以 `strict` 结尾时使用 strict；
6. 当前 `BaseLockHandler.java` 已删除，CodeGraph 未发现稳定业务实现面。

决定：不恢复 `BaseLockHandler`；新框架完成迁移后删除 `LockHandler` 和 `LockComponent`。

### 2.3 可复用的现有模式

#### `ShardWriteGate`

`api/src/main/java/org/playmore/api/verticle/db/ShardWriteGate.java` 已证明 Promise 链和 `Future.await()` 能在虚拟线程 Actor 上实现顺序等待，并且前驱失败不影响后继。

不足：仅单 Actor 单链，字段不是并发通用结构，没有 per-key 生命周期、背压、取消与跨进程语义。

#### `ParallelSyncExecutor`

`game/.../world/view/sync/ParallelSyncExecutor.java` 已有：

- `ConcurrentHashMap.compute` 原子更新 per-entity 链；
- Future 完成后按 identity 清理；
- 前驱失败 recover；
- `maxChainDepth` 背压。

新 `AsyncKeyedLock` 应复用这些原则，但抽离业务类型、worker pool 和两阶段回调。

### 2.4 当前项目天然 Owner

当前 RPC 到玩家逻辑的主要路径：

```text
gRPC EventLoop
  → EventBusCmdHandlerTarget
  → VertxUtil.futureRequestEvent(..., roleId)
  → PlayerActor mailbox
  → RpcCmdExecutor
  → Handler
```

对于玩家状态，`PlayerActor` 已是天然 Owner。优先使用已有 Actor，不再叠加通用分布式锁。

`RpcVirtualExecutionDomain` 明确没有 key affinity，因此 Actor 无关的跨节点资产操作必须显式选择 Owner 或使用数据层 CAS，不能依赖虚拟执行域提供顺序。

Provider 入口链（permit 校验挂点，v2 核对）：

```text
GrpcTransportLauncher.start
  → ProviderFutureProxyFactory.create(grpcClass, impl)
      → 生成物静态 bind(impl)（类型化，零反射热路径）
          → GrpcProviderCallRuntime（逐方法 callHandler：trace 提取 → 业务 Future → 回包）
      → 反射回退路径（生成物无 bind(Object) 时才走）
```

因此 permit 校验的主挂点是 `GrpcProviderCallRuntime`，`ProviderFutureProxyFactory.handle` 只作为反射回退路径同步补齐；两条路径共用同一个 `LockContextRuntime.verifyInbound(headers)`。

### 2.5 Actor 生命周期对 Owner 语义的两个威胁（v2 新增）

1. **进程内淘汰**：`ActorRegistry`（`api/.../actor/ActorRegistry.java` 第 98～127 行）用 Caffeine
   `maximumSize` + 可选 `expireAfterAccess` 维护活跃索引，淘汰回调直接 undeploy Actor；
   `touch()` 只在向 Actor 发消息前刷新。一个正在等待远端 permit 回包、但没有新入站消息的 Owner
   Actor 可能被 LRU 淘汰，`stop()` 会执行 `saveNow()` 并卸载，Owner 内存锁状态随之消失。
   → v2 规则：LockStateTable 非 FREE 的 Actor 必须自我 pin（§7.3 规则 11），`stop()` 前必须 drain（规则 12）。
2. **跨进程重复**：`AbstractActorActivator.deployIfAbsent` 的在途去重是**进程内** `ConcurrentHashMap`；
   客户端选点用 `AffinityKey(roleId)`（`RpcVertxClientProxyFactory.invoke` 第 277～279 行）做一致性哈希兜底，
   节点增减时 ring 漂移，或接口路由策略非 consistent_hash 时，同一 roleId 会在两个 game 进程各激活一个 `PlayerActor`。
   代码层面**不存在**集群级单实例保证。
   → v2 规则：`PlayerActor` 的 Owner 身份必须绑定激活代际（§10.3），旧代际的持久化写被权威存储拒绝并触发自我停止。

### 2.6 存档写路径审计（fence 落点，v2 新增）

- 高频脏数据：`PlayerActor.tickFlushDbDirty` → `saveDataIncrementalAsync` → `MongoWriteRouter.sendAsyncUpdate`
  → `DatabaseEvent` → `MongoDbActor` → `BulkUpsertAggregator.offerRaw`：`BulkOperation.createUpdate(query, update)`
  即 `upsert=false / multi=false`（第 169～171 行）。**结论**：给 query 追加 `ownerEpoch` 条件不会触发 upsert 插入重复文档。
- 但 `bulkWriteWithRetry`（第 252～297 行）只处理异常，不检查 `matchedCount`；filter 不匹配时 bulkWrite 正常返回，
  **fence 拒绝会被静默吞掉**；异常路径会追加到失败 WAL（`BulkUpsertFailureStore`）并回放。
- 强一致路径 `saveNow` / 停服 ACK 走单条 request/reply，可拿到结果。
  **结论**：fenced 写必须走「可观察结果」的路径，或在 bulk 侧核对 `matchedCount` 并逐条复核（§10.3、§10.5）。

---

## 3. 目标与硬约束

### 3.1 目标

1. Actor 等锁时仍可处理后续非冲突消息；
2. 同 key 串行，不同 key 并行；
3. 同步临界块与异步 Future 临界块均可正确表达；
4. 支持跨进程继续同一 scope；
5. 同 scope fan-out 默认串行；
6. 正常业务锁路径不访问 etcd；
7. 支持 PlayerActor 自然归属和通用 Coordinator 分片两种 Owner；
8. 支持超时、取消、重试、幂等、停机 drain 和故障接管；
9. 关键资产最终写入可拒绝旧 Owner/旧 permit；
10. 不改变 `playmore.rpc` 是 RPC 契约唯一真相源的规则；
11. 不破坏 `core ← transport ← api` 单向依赖。

### 3.2 非目标

1. 不实现数据库与第三方服务之间的分布式事务；
2. 不承诺 exactly-once；
3. 不允许业务手工拼接 lock header；
4. 不自动给全部 Handler 加锁；
5. 不支持 `cast`/broadcast 承载关键锁 authority；
6. 不允许无界持有、无界排队或无界重试；
7. 不允许任意进程依据自己的空 Map 成为 Owner；
8. 不把 etcd 服务发现状态直接当业务资产锁。

### 3.3 硬约束

- Actor 路径禁止阻塞式锁等待；
- 等待 API 必须返回 Vert.x `Future`；
- 普通 EventLoop 禁止 `Future.await()`；
- action Future 未真正结束前不得交接同 key 后继；
- timeout 不能通过提前释放让旧 action 与新 action 物理重叠；
- 动态 lock key 不得作为 Metrics tag；
- traceId 绝不参与 owner 比较；
- 所有远端 permit 必须由唯一 Owner 发放；
- 关键 DAO 必须显式接收 fencing token；
- 同 scope 并行默认排队，不能直接放行。

---

## 4. 总体架构

```text
                                  ┌──────────────────────────────┐
业务请求 ──按 key 路由───────────→│ 唯一 Owner Actor / Coordinator │
                                  │                              │
                                  │ AsyncKeyedLock               │
                                  │ LockStateTable               │
                                  │ Scope + Permit Sequencer     │
                                  └──────────────┬───────────────┘
                                                 │ 签名一次性 permit
                                                 ▼
                                      下游进程 / Provider
                                      ├─ 校验 target/audience
                                      ├─ PermitInbox 去重
                                      ├─ 执行一个临界段
                                      └─ 返回结果/完成确认
                                                 │
                                                 ▼
                                  Fence-aware Mongo/Redis/业务存储

控制面（v2.1）：
  现有 etcd 服务发现（与锁子系统无关，原样）
  + lock.conf 静态分片表（路由）
  + Mongo lockshard 分片代际（LockCoordinatorActor 启动时 $inc 一次）
  （仅启动、迁移时变化，不按业务请求访问；锁子系统 0 次 etcd 访问）
```

### 4.1 三类 Owner

#### A. Natural Actor Owner

资源天然归属现有 Actor：

```text
roleId  → PlayerActor
```

优先级最高，通常不需要通用 Coordinator，也不需要 etcd 锁。

#### B. Fixed Coordinator Owner（v2：计算搬到 Owner）

不能归属现有 Actor 的资源采用固定分片：

```text
shardId = unsignedHash(namespace + keyDigest) % coordinatorShardCount
```

每个 shard 由一个 `LockCoordinatorActor` 管理，Actor 内按业务 key 保存短生命周期状态。

**执行模型与 Natural Actor 完全一致**：调用方不是「远程向 Owner 申请 permit 再自己执行」，而是把
**整条根命令**按 `LockOwnerDirectory` 解析出的 `ownerServerId` 定点路由（`route_meta.target_server_id`，
现有 RPC 客户端已支持）到 Owner 进程，由 `LockCoordinatorActor` 在自己的 mailbox 内执行 workflow：
本地排队、创建 scope、发放 permit、调用叶子服务、关闭 scope 全部是 Owner 本地操作。

```text
调用方进程                          Owner 进程（shard owner）
  业务 RPC(route_meta=owner) ───→ LockCoordinatorActor mailbox
                                     ├─ AsyncKeyedLock 本地排队
                                     ├─ scope / permit（本地，无 RPC）
                                     ├─ 叶子服务 RPC（写权限调用携 permit）
                                     └─ 回包
```

收益：热路径 = 1 次业务 RPC（本来就要发的那一次），0 次控制 RPC；Owner 状态永远只被一个线程修改；
`PREPARE_PERMIT / COMPLETE_PERMIT` 不再需要跨进程协议。跨进程控制面只剩 Transfer（嵌套，可选）、
QueryScope（运维）、DrainShard（迁移）。

#### C. Store-Anchored Owner

关键资产需要抵抗 Owner 崩溃、重启和分区时，由 Mongo/Redis 中与资产一致的原子 lease/version 记录提供 epoch 和最终写入校验。正常重入仍走 Owner 内存，不每次查询存储。

### 4.2 业务热路径

```text
首次进入（Natural Actor / Coordinator 相同）：
  按 key 定点路由到 Owner 进程 → Owner mailbox 内本地异步排队 → 创建 scope → 执行

跨进程继续（仅显式声明写权限的叶子调用）：
  Owner 本地发 permit → 普通业务 RPC（route 定点、retries=0） → 远端校验并执行 → 回包 → Owner 收回 permit

不写目标资源的叶子调用（默认，v2.1）：
  传 trace + 未签名重入提示 x-lock-scope（scopeId + branchPath，≈30 字节），不取 permit，不排队，无 HMAC
  下游本地锁：以 (scopeId, branchPath) 为持有者身份，同流程后代分支再进来 = 重入
  下游回调 Owner：Owner 识别为持有 scope 的后代分支 = 重入，直接放行（避免「持有者等回调、回调等持有者」自死锁）

同 scope 写权限 fan-out：
  多个 callWithWriteAuthority 请求在 Owner 的 permit 队列串行发出
```

正常热路径没有任何 etcd 访问，也没有任何锁控制面 RPC。

---

## 5. 节点内 `AsyncKeyedLock`

### 5.1 包与类型

新增（v2：落在 core 模块，与 `CoroutineLock` 同一包族，transport / api / 业务模块均可复用；
core 已依赖 vertx-core，见 `org.playmore.common.util.VertxHolder`）：

```text
common/src/main/java/org/playmore/common/concurrent/lock/
  AsyncKeyedLock.java              接口
  AsyncKeyedLocks.java             工厂：actorLocal(context) / concurrent()
  ActorLocalKeyedLock.java         单 Context 实现：HashMap，零 CAS（主流场景）
  ConcurrentKeyedLock.java         多线程实现：ConcurrentHashMap.compute
  AsyncLockKey.java                含 LongKey 专用子类（identity 为 long 时不装箱）
  LockNamespace.java               接口（§5.3）；FencePolicy / OwnerKind 两个小枚举同包
  AsyncLockOptions.java            queueTimeout / actionDeadline / maxPendingPerKey / mode / lane
  AsyncLockMode.java               EXCLUSIVE（P1）/ SHARED（预留）
  AsyncLockCell.java
  AsyncLockWaiter.java
  LockDiagnostics.java             运维快照（只含 digest 与耗时）
  AsyncLockTimeoutException.java
  AsyncLockRejectedException.java
  AsyncLockClosedException.java
  AsyncLockReentryException.java   action 同步栈内对同 key 再次 execute 的 fail-fast（§5.7）
```

指标：

```text
common/src/main/java/org/playmore/common/metrics/impl/LockMetric.java
```

`AsyncKeyedLock` 不实现 JDK `Lock`，不提供裸 `unlock()`，只提供结构化 action API。

两种实现的选择规则（v2）：

| 实现 | 使用场景 | 线程约束 | 元数据区成本 |
|---|---|---|---|
| `ActorLocalKeyedLock` | Actor 内跨 await 保持同 key 顺序（PlayerActor / LockCoordinatorActor） | 只能在创建它的 Vert.x Context 上调用，违例抛 `IllegalStateException`（`Vertx.currentContext() != owner`） | 一次 `HashMap` get/put，无 CAS、无 volatile |
| `ConcurrentKeyedLock` | 虚拟执行域、非 Actor 组件、多个 Context 共享一把锁 | 任意线程 | 一次 `ConcurrentHashMap.compute` |

Actor 本地版正确性依据与 `ShardWriteGate` 相同：VIRTUAL_THREAD Context 上任务串行，
「读链尾 → 入队」之间没有挂起点即原子。

### 5.2 API

```java
public interface AsyncKeyedLock<K> {
    <T> Future<T> execute(
            K key,
            AsyncLockOptions options,
            Supplier<Future<T>> action);

    <T> Future<T> executeSync(
            K key,
            AsyncLockOptions options,
            Supplier<T> action);

    /** 不排队：key 空闲立即执行，否则以 AsyncLockRejectedException(BUSY) 失败（v2 新增） */
    <T> Future<T> tryExecute(
            K key,
            AsyncLockOptions options,
            Supplier<Future<T>> action);

    boolean isHeld(K key);
    int activeKeyCount();
    int pendingCount();
    /** 运维诊断快照：top-N 持有最久 / 排队最深的 key（只含 digest 与耗时，不含原始 key） */
    LockDiagnostics diagnostics(int topN);
    Future<Void> closeAsync();
}
```

`AsyncLockOptions`（不可变，建议每个 namespace 预构造一份常量复用，热路径零分配）：

```text
queueTimeout        未开始执行前的等待上限（默认 2000ms；0 = 不排队，等价 tryExecute）
actionDeadline      业务 action 的 cooperative deadline（默认 0 = 不限制，由 RPC / 业务自带 deadline）
maxPendingPerKey    per-key 排队上限（默认 256）
mode                EXCLUSIVE（P1）/ SHARED（预留：同 key 多个 SHARED 可并行，与 EXCLUSIVE 互斥）
lane                NORMAL / HIGH（预留：HIGH 车道插到 NORMAL 之前，用于 GM / 系统纠错；P1 单车道）
```

语义：

- `executeSync` 在同步 action 返回或抛错后交接；
- `execute` 在 action Future 进入终态后交接；
- action 同步抛错、返回 null、异步失败均无条件放行后继；
- 前驱失败不会传染后继；
- 调用方无法遗忘 release；
- `closeAsync` 拒绝新请求并 drain active action；
- 同一 Context 内对已持有的 key 再次 `execute` 抛 `AsyncLockReentryException`（见 §5.7），不会自死锁。

### 5.3 Key

```text
AsyncLockKey
  namespace：LockNamespace（接口，各模块枚举实现，低基数；携带 FencePolicy / OwnerKind / 默认 AsyncLockOptions）
  identity：roleId/guildId/orderId 等动态资源身份（long 优先，避免 String 装箱与 hash 开销）
```

`LockNamespace` 与 `Metric` / `Address` 同一收口风格（v2）：core 模块（`org.playmore.common.concurrent.lock.LockNamespace`，
与 `AsyncLockKey` 同包，P1 即需要）定义接口，`game` / `chat` 各自用枚举实现并在启动期注册到 `LockNamespaceRegistry`（api）；
`lock.conf` 中未声明的 namespace 注册即 fail-fast（§15）。接口最小面：

```java
public interface LockNamespace {
    String id();                        // 稳定字符串 id（指标 tag / 配置 key / header 编码用），非 ordinal
    int index();                        // 进程内稠密索引（AsyncLockKey.hashCode 用），注册期分配
    FencePolicy fencePolicy();          // ACTOR_EPOCH / STORE_ANCHORED / NONE
    OwnerKind ownerKind();              // PLAYER_ACTOR / COORDINATOR / LOCAL_ONLY
    AsyncLockOptions defaultOptions();  // 预构造常量，热路径零分配
}
```

要求：

- key 对应业务 invariant，不对应 handler 类名；
- `equals/hashCode` 稳定；
- identity 不进入 Metrics tag；
- 日志只输出不可逆短 digest；
- 多租户场景必须包含 tenant/environment 维度。

### 5.4 排队算法

元数据容器按实现分两种（v2）：

```java
// ActorLocalKeyedLock：只在 owner Context 上访问，Context 串行即互斥
HashMap<K, Cell> cells;
// ConcurrentKeyedLock：多线程
ConcurrentHashMap<K, Cell> cells;
```

`Cell`：

```text
queue: ArrayDeque<Waiter>      懒创建：无竞争时保持 null，零分配
active: boolean
pending: int
generation: long
runningActionThreadId: long    v2.1：仅在 action.get() 同步执行栈内非 0（= 当前线程 threadId），返回后立即清零；
                               用于 §5.7 自重入 fail-fast。不用 Context 身份：VIRTUAL_THREAD Actor 的不同消息
                               共享同一 Context 却可在 await 期间交错，EVENT_LOOP Actor 的 compose 续体同理，
                               按 Context 判会把「另一条消息的正常竞争」误判为自重入
```

所有“读链尾、入队、选后继、空闲删除”在元数据区（Actor 版 = 直接操作 HashMap；
并发版 = `cells.compute(key, ...)`）完成。元数据区内禁止：

- 用户 action；
- Future await；
- Promise completion；
- Vert.x 调度；
- 外部 I/O；
- 可能阻塞的日志。

入队：

```text
1. 捕获提交 Context 与 ContextSnapshot；
2. compute(key) 创建/取得 Cell；
3. 检查 per-key/global 上限；
4. 追加 Waiter；
5. 如果 Cell 原来 idle，标记首个 waiter；
6. 离开 compute；
7. 在 waiter 的提交 Context 上启动 action。
```

**无竞争快路径（v2，性能关键）**：步骤 2 发现 Cell 不存在或 `active=false && queue==null` 时，
直接置 `active=true`，**不创建 Waiter、不创建 queue、不注册 queueTimeout 定时器**，
在当前调用栈同步启动 action（Actor 版）或 `context.runOnContext`（提交 Context ≠ 当前 Context 时）。
只有真正需要排队的请求才分配 Waiter 与 timer。目标：无竞争 `execute` 的额外开销 ≈ 一次 HashMap 操作 +
一次 `Promise` 分配，与手写 `ShardWriteGate` 同量级。

完成：

```text
1. exactly-once 完成当前 result Promise；
2. compute(key) 递减 pending；
3. 跳过 cancelled tombstone；
4. 取一个后继，或按 Cell identity+generation 删除空 Cell；
5. 离开 compute；
6. 在后继提交 Context 上启动后继。
```

不得用 Caffeine TTL 缓存活跃 lock cell。只有 active=false 且 queue 为空时才能删除，避免同 key 同时出现两把锁。

### 5.5 Context 与调度

- action 在提交者的 Vert.x Context 执行；
- completion 来自任意线程时切回提交 Context 后交接；
- OTel/MDC/LockScope 使用显式 Snapshot 激活和恢复；
- 无 Vert.x Context 的调用必须显式提供 executor，不静默在 netty/jetcd callback 执行业务；
- 虚拟线程 Actor 可以：

```java
T result = Future.await(lock.executeSync(key, options, action));
```

- 普通 EventLoop 必须：

```java
return lock.execute(key, options, action).compose(...);
```

v2 核对：若某个 Actor 被显式覆盖为 EVENT_LOOP，
`PlayerActor` / `MongoDbActor` / `LoginActor` 等走 `DeployVerticleOptions` 默认 VIRTUAL_THREAD。两类 Actor 都可持有
`ActorLocalKeyedLock`（按 Context 判定归属），差别只在调用形态。

### 5.6 超时、取消与背压

区分：

1. `queueTimeout`：未开始执行前等待上限；
2. `actionDeadline`：业务 action 的 deadline；
3. `drainTimeout`：停机收敛上限。

规则：

- WAITING timeout：CAS 到 CANCELLED，失败调用方 Future；
- ACQUIRED 后取消：只通知 cooperative cancellation，不能立即交接；
- action 物理 Future 未结束前不启动后继；
- **timer 只给真正排队的 waiter 建**（§5.4 快路径不建 timer）；排队 waiter 用 `vertx.setTimer`（Vert.x 内部即分层时间轮），
  被唤醒时 `cancelTimer`；禁止每 waiter 创建独立线程；
- `actionDeadline` 默认 0（不建 timer）；开启时只做 cooperative：到期把 `LockScopeContext.cancelled=true`
  并记 `lock.action.deadline.exceeded`，不打断 action、不提前交接；
- per-key 默认最大 256；global 默认最大 65536；
- 溢出只允许 `REJECT_NEW`；关键操作不允许丢旧、随机丢或无界排队；
- 长持有告警：action 超过 `holdWarnMillis`（默认 2000ms）记一次 `lock.hold.slow` 并打 WARN（含 namespace / keyDigest / 持有时长 / 排队深度），
  与 `ActorMetric.MESSAGE_SLOW` 慢消息告警同一风格，用于定位「谁把 key 卡住了」。

### 5.7 重入身份：scopeId + branchPath 祖先规则（v2.1）

重入不以 Java Thread 为 owner，而以：

```text
holder = (scopeId, branchPath)          锁记录的持有者身份
incoming = (scopeId, branchPath)        请求携带（本地：LockScopeContext；跨进程：x-lock-scope header）
```

`branchPath` 是一条从根开始的路径（根 = 空；每次 fan-out 由 Owner runtime 给每个分支追加一个 1 字节序号；最深 8 级，
超过在 fork 点抛 `LockBranchDepthExceededException`）。判定规则只有一条：

```text
reentrant(incoming, holder) :=
    incoming.scopeId == holder.scopeId
 && incoming.branchPath startsWith holder.activeBranchPath
```

即**后代分支可以重入祖先持有的锁，兄弟分支之间互相排队**。这一条同时覆盖了三种情形：

| 情形 | holder.activeBranch | incoming.branch | 判定 | 效果 |
|---|---|---|---|---|
| 同步嵌套（同分支再进） | `[]` | `[]` | 重入，depth+1 | 不排队 |
| 回调：Owner 持有 K 并 `await` 远端 B，B 回调 Owner 要 K | `[]` | `[1]` | 后代 → 重入 | 放行，避免「持有者等回调、回调等持有者」自死锁 |
| fan-out：`all(callB(K), callC(K))` 两个分支到达同一把锁 | `[1]`（B 已进） | `[2]` | 非后代 → 排队 | 兄弟串行，不会并发改 K |

**activeBranch 栈**：重入进入时 `activeBranchPath` 推进为 incoming（push），该段结束时弹回（pop）。所以 B（`[1]`）进入后
C（`[2]`）排队；B 结束弹回 `[]`，C 是 `[]` 的后代 → 放行。这就是 §8.5 SAFE_OWNER_SERIALIZED 在本地锁层面的实现，
不需要额外协议。

- depth 只存在当前进程，不通过 header 让远端自行修改；
- `branchPath` 由 Owner runtime 在 `CompositeFuture` / 并行 `scope.call` 的 fork 点自动追加（`LockScopeContext.fork()`），
  业务代码不手写；未经 fork 直接并发发起两个 `scope.call` 的写法由 `LockScopeContext` 检测到「同一 branch 有两个在途远端调用」
  时抛 `ConcurrentBranchException`（fail-fast，逼迫业务显式 fork）。

**分层**：祖先规则由 Scope 层（`OwnerLockScope` / `LockStateTable` / Provider 侧 `LockScopeRuntime.enterLocal`）实施；
`AsyncKeyedLock` 核心保持**非重入、零 branch 记账**（§0.4）—— Scope 层判定为重入时内联执行、判定为兄弟时进
`queuedSections`，两种情况都不会对同一 key 再次调用 `execute`；只有新 root scope 才调用 `execute`。

**`AsyncKeyedLock` 层的自重入 fail-fast（v2，v2.1 修正身份）**：当前线程正处于该 key 的 action 同步执行栈内
（`Cell.runningActionThreadId == Thread.currentThread().threadId()`）时，`execute` 直接以 `AsyncLockReentryException`
失败，而不是入队等待自己 —— 否则 Actor 版会无限等待（自死锁），并发版则等到 `queueTimeout` 才暴露。
该判定对两种线程模型都精确：VIRTUAL_THREAD 的 action 在 `Future.await()` 期间整段留在同一虚拟线程栈上，另一条消息运行在
**另一条**虚拟线程 → 正常排队；EVENT_LOOP 的 `compose` 形态 action 返回 pending Future 后 `runningActionThreadId` 已清零，
后续消息 → 正常排队。原 `CoroutineLock` 的 `ReentrantLock` 语义下同步嵌套是静默放行的，迁移时要靠该异常把隐藏嵌套暴露出来
（§12.3.1 迁移分流、§23 P0/P1）；经 Scope 层的合法嵌套永远不会触发它。

正确的嵌套写法是让 `LockScopeContext` 隐式携带：

```java
// PlayerActor 内
lockRuntime.withRootScope(key, () -> {
    // 此处 LockScopeContext.current() 已存在，branch=[]，depth=1
    return innerService.doSomething();   // 其内部 withSection(key, ...) 识别同分支 → depth=2，不排队
});

// fan-out：runtime 在 fork 点给每个分支追加序号，业务只需用 scope 提供的并行 API
scope.parallel(
        () -> scope.call(chatClient, req1),    // branch=[1]
        () -> scope.call(rankClient, req2));   // branch=[2]
// chat 回调本 Actor 要 K → incoming=[1]，holder.active=[] → 后代 → 重入放行
// 若 chat 与 rank 都回调要 K → [1] 先进（active 推进为 [1]），[2] 非后代 → 排队至 [1] 结束
```

---

## 6. Owner 路由

### 6.1 玩家与场景资源

优先复用已有 Actor：

| 资源 | Owner | 路由键 |
|---|---|---|
| 玩家状态/玩家资产 | `PlayerActor` | roleId |

原则：

- 最终玩家内存状态只由 PlayerActor 修改；
- 远端服务返回计算结果或变更意图，PlayerActor 负责应用；
- 如果远端不直接写玩家资产，则通常不需要“分布式锁”，只需要 Owner scope 和 RPC 完成顺序；
- Actor 唯一性仍需激活代际/持久化 version 防止旧 Actor 迟到保存（v2：具体机制见 §10.3，
  `PlayerActivationService.loadSnapshot` 是唯一改动点）。

**PlayerActor 定点路由（v2 核对）**：现有客户端在无 hashKey 时用 `AffinityKey(roleId)` 一致性哈希
（`RpcVertxClientProxyFactory.invoke` 第 277～279 行），服务端 `EventBusCmdHandlerTarget.deliver` 按 roleId 投递到本地
`PlayerActor`（不存在则激活）。这条链路已经是「路由到 Owner 后本地执行」，本方案对 Natural Actor **不新增任何路由代码**，
只补齐激活代际 fence。

### 6.2 通用 Coordinator 分片

新增：

```text
api/src/main/java/org/playmore/api/lock/coordinator/
  LockCoordinatorActor.java          BaseVerticle 子类；每 shard 一个；mailbox 内执行 workflow
  LockCoordinatorRegistry.java       进程内 shard → Actor 部署/卸载
  LockCoordinatorRouter.java         调用侧：key → shard → ownerServerId → route_meta.target_server_id
  LockOwnerDirectory.java            SPI：shard → LockOwnerRecord（ACTIVE 视图）+ 变更监听
  LockOwnerRecord.java
  directory/StaticLockOwnerDirectory.java     lock.conf 静态表（P4 唯一实现）
```

命名遵守 `BaseVerticle` 子类以 `Actor` 结尾的规则。`LockCoordinatorActor` 消费地址走 `LockEvent` 枚举
（新增 `EventBusEntry.LOCK_INTERNAL_EVENT` + `@InternalEntry`），载荷为 proto（`PbLockCmd` / `PbLockAck`），
遵守 §1.1 / §1.3 白名单。

**`LockOwnerDirectory` 是扩展点（v2）**：接口只有 `Future<LockOwnerRecord> resolve(int shardId)`、
`LockOwnerRecord peek(int shardId)`（本地缓存，热路径）、`void onChange(Consumer<LockOwnerRecord>)`；
P4 只实现 `STATIC`；自动 failover 的 `ETCD` 实现见附录 A（后置可选）；未来 Redis / 数据库表实现只需新增一个类并在
`lock.conf` 切换 `owner-directory.mode`。

固定 `coordinatorShardCount`，发布后不能随意改变。扩容通过 shard owner 迁移，不通过改变 hash 模数。

Owner 路由记录：

```text
shardId
ownerServerType
ownerServerId
ownerInstanceId
ownerEpoch            v2.1：由 Mongo 分片元文档 $inc 得到（§6.3），不来自 etcd
state: ACTIVE | DRAINING
```

### 6.3 静态分片表 + Mongo 分片代际（v2.1，默认且唯一实现）

**路由**由 `lock.conf` 静态表决定（§15 `owner-directory.static-shards`），每个进程启动时把表载入内存，
调用侧 `LockCoordinatorRouter` 查表得到 `ownerServerId` → `route_meta.target_server_id`。表在所有进程间必须一致
（同一份配置分发），启动期对表做校验：shard 范围 0～N-1 全覆盖、无重叠（违反即启动失败）；`owner-server-id` 在服务发现的
本地缓存中不存在时只 WARN（对方进程可能尚未启动；只读现有缓存，不新增 etcd 访问）。

**代际**与 PlayerActor 同一机制（§10.3）：`LockCoordinatorActor.start()` 对 Mongo `lockshard` 集合做一次

```text
findOneAndUpdate({ _id: shardId },
                 { $inc: { ownerEpoch: 1 }, $set: { ownerServerId, ownerInstanceId }, $currentDate: { claimedAt: true } },
                 { upsert: true, returnNewDocument: true })
```

得到的 `ownerEpoch` 是该分片本代 Owner 的 epoch，随后进入所有 scopeId / permit / fence token。这带来两个性质：

- **静态表配错（两个进程都配了同一 shard）不会静默双活**：两者拿到 N 与 N+1，持 N 的实例在首次 `STORE_ANCHORED`
  写时被 `matchedCount=0` 拒绝 → 记 `lock.owner.epoch.stale` → 该 shard 的 Actor 自我停止并告警（不重新 `$inc` 抢回）；
  `NONE` fence 的 namespace 没有存储兜底，因此**配置校验期**就要拒绝重叠（上面的启动期校验），运行期仅依赖告警；
- **迁移不需要人工「提高 epoch」**：新 Owner 启动即 `$inc`，旧 Owner 的迟到写被拒。运维只需「改表 → 滚动重启」。

一次 `findOneAndUpdate` 发生在 Actor 启动，不在任何业务路径；Coordinator 进程本来就依赖 Mongo（`STORE_ANCHORED` 资产），
不引入新的基础设施依赖。

### 6.4 分片迁移（运维动作）

```text
1. 修改 lock.conf static-shards（把 shard 范围 R 从 game-1 改到 game-2），分发到所有进程；
2. 对 game-1 发 DrainShard(R)（§11.1 LockEvent.DRAIN_SHARD）：停止接受 R 的新 root scope（返回 OWNER_DRAINING），
   等待现有 scope 收敛（≤ drain-timeout-millis），未收敛的转 ORPHANED 并记日志；
3. 滚动重启 game-2 → 其 LockCoordinatorActor(R) 启动、$inc 得到更高 epoch；
4. 滚动重启其余进程刷新路由表（或热加载：LockConfig 支持 SIGHUP / GM 指令重读 static-shards，仅路由表可热更，
   shardCount 不可）；
5. 迁移窗口内路由到 game-1 的请求收到 OWNER_DRAINING / MOVED，调用方刷新表后重试一次（§6.5）。
```

不允许自动双活；owner 下线期间该分片的请求 fail closed（返回 `OWNER_UNAVAILABLE`），由业务层按幂等键重试。

### 6.5 路由陈旧处理

服务端校验（STATIC 模式下调用方**不**带 `expectedOwnerEpoch`，epoch 只在存储 fence 使用）：

- `ownerServerId` 不是本进程：返回 `MOVED`（附当前表版本号，调用方据此判断是否需要重读配置）；
- Owner 状态非 ACTIVE：返回 `OWNER_DRAINING`；
- 不得在错误进程上本地兜底加锁。

调用方刷新本地路由表后最多重试一次；业务幂等键必须保持不变。

---

## 7. Owner 本地状态机

### 7.1 LockStateTable

对于 Natural Actor，每个 Actor 通常只管理自己的资源；对于 Coordinator Actor，使用：

```text
Map<LockKeyDigest, LockState>
```

该 Map 仅由 owning Actor 的 mailbox 线程修改，不需要 JDK Lock。不得从 gRPC EventLoop 直接访问。

`LockState`：

```text
keyDigest
scopeId
ownerEpoch
state
rootRequestId
activeBranchPath      v2.1：当前进入本 key 的分支路径栈顶（§5.7 祖先规则），根为空
activePermit
nextPermitSeq
queuedScopes
queuedSections        同 scope 的兄弟分支 / 写权限请求在此排队
startedAt
maxHoldDeadline
storeLease
```

### 7.2 状态机

```text
FREE
  └─ ACQUIRE_ROOT
       → HELD_LOCAL

HELD_LOCAL
  ├─ LOCAL_SECTION → HELD_LOCAL
  ├─ PREPARE_REMOTE → PERMIT_RESERVED
  ├─ COMPLETE_ROOT → CLOSING → FREE
  └─ MAX_HOLD/OWNER_LOST → ORPHANED

PERMIT_RESERVED
  ├─ SEND_CONFIRMED → REMOTE_ACTIVE
  ├─ SEND_FAILED → HELD_LOCAL
  └─ EXPIRE → ORPHANED

REMOTE_ACTIVE
  ├─ REMOTE_SUCCESS/FAILURE_ACK → HELD_LOCAL
  ├─ TRANSFER_REQUEST → REMOTE_TRANSFER
  └─ TIMEOUT/CONNECTION_UNKNOWN → ORPHANED

REMOTE_TRANSFER
  ├─ CHILD_ACTIVE → REMOTE_ACTIVE(child)
  ├─ CHILD_DONE → REMOTE_ACTIVE(parent-resumed-with-new-permit)
  └─ UNKNOWN → ORPHANED

ORPHANED
  ├─ LATE_FINAL_ACK 且 permit 匹配 → CLOSING
  ├─ PERMIT_EXPIRED + STORE_FENCE_ADVANCED → CLOSING
  └─ 人工/自动对账继续
```

### 7.3 状态规则

1. 同一 key 任意时刻只有一个 root scope；
2. 同一 scope 任意时刻只有一个 active write permit；
3. `HELD_LOCAL` 才允许 Owner 本地执行受保护写；
4. `REMOTE_ACTIVE` 时 Owner 自己不得修改同一资源；
5. 不同 scope 始终排队；
6. 同 scope 请求按 §5.7 祖先规则判定：incoming.branchPath 是 `activeBranchPath` 的后代 → 重入进入并推进
   `activeBranchPath`（段结束弹回）；否则（兄弟分支）进入 `queuedSections`；写权限 fan-out 同样进入 `queuedSections`；
7. remote timeout 进入 ORPHANED，不能立即释放并启动新 scope；
8. 只有远端完成确认，或 permit 已过期且存储 fence/lease 已推进，才能关闭旧 scope；
9. 所有转换必须携带 expected state + scopeId + permitId，迟到回调不能修改新代状态；
10. Map 项只能在 FREE 且无 queued scope/section 时删除；
11. **Owner pin（v2）**：`LockStateTable` 从「全 FREE」变为「存在非 FREE 项」时，Actor 调用
    `ActorRegistry.pin(key)`，回到全 FREE 时 `unpin(key)`。pinned Actor 不参与 `maximumSize` / `expireAfterAccess`
    淘汰（实现：pinned 集合独立于 Caffeine，`removalListener` 收到 pinned key 的 SIZE/EXPIRED 事件时立即 `put` 回并跳过 undeploy）。
    pin 上限 `lock.owner.max-pinned-per-process`（默认 2000），超限记 `lock.owner.pin.rejected` 并拒绝新 root scope（fail closed）；
12. **stop-drain（v2）**：`BaseVerticle.stop()` 新增 `Future<Void> drainLockScopes(Duration)` 钩子（默认空实现），
    持有 `LockStateTable` 的 Actor 覆写：停止接受新 root scope → 等待所有非 FREE 项收敛（REMOTE_ACTIVE 等待回包，
    最长 `drainTimeout`）→ 未收敛的转 ORPHANED 并写 `lock.orphan` 日志 → 再执行原 `stop()`（`PlayerActor` 的 `saveNow()`）。
    这与 `ShutdownCoordinator` 的 `RpcInflightTracker.awaitDrain` 属于同层语义，接在它之后执行。

### 7.4 Root Scope

首次进入时：

```text
1. 请求按 key 到唯一 Owner；
2. 经 AsyncKeyedLock 排队；
3. 派生 scopeId = ownerInstanceId ‖ ownerEpoch ‖ 单调序号（v2，见 §9.2；不再 SecureRandom）；
4. 取得 ownerEpoch；
5. 若 namespace 要求 STORE_ANCHORED，原子获取存储 lease；
6. state=HELD_LOCAL，必要时 pin Owner（规则 11）；
7. 执行 workflow；
8. workflow Future 终态后关闭 scope；
9. 释放/结束存储 lease；
10. 交接下一个 scope；全 FREE 时 unpin。
```

`scopeId` 只在一次 root workflow 内有效，不跨用户重试长期复用。

---

## 8. 一次性 Permit 协议

### 8.1 Permit 字段

```text
version
namespace
keyDigest
scopeId
ownerInstanceId
ownerServerType
ownerServerId
ownerEpoch
permitId
permitSeq
branchPath
targetServerType
targetServerId
audienceMethod
issuedAt
validUntil
parentPermitId
idempotencyKeyHash
keyId
signature
```

不传播：

- 原始业务 key；
- HMAC secret；
- traceId 作为判断字段；
- 可以释放 Owner 根 scope 的能力。

### 8.2 发放

Owner 发放前必须：

1. 当前状态为 `HELD_LOCAL`；
2. scopeId/ownerEpoch 匹配；
3. 没有 active permit；
4. 先确定 RPC 的具体目标 serverId；
5. `permitSeq++`；
6. 生成唯一 permitId；
7. 绑定目标服务、节点、方法和业务幂等键摘要；
8. 计算短有效期；
9. HMAC-SHA256 签名；
10. 将状态切换为 `PERMIT_RESERVED`，然后才允许发送。

发送失败且可证明未送达时回到 `HELD_LOCAL`；发送结果未知时进入 `ORPHANED`。

**发放永远是 Owner 本地操作（v2）**：Natural Actor 与 Coordinator 两种模式下，需要 permit 的调用都发生在 Owner
进程的 Owner Actor mailbox 内（§6.2 B），所以发放 = 一次内存状态切换 + 一次 HMAC，无 RPC、无 EventBus。
不存在「调用方进程向远端 Owner 申请 permit」的路径；若业务代码在非 Owner 进程调用 `scope.callWithWriteAuthority`，
运行时抛 `NotOwnerException`（说明路由配置错误），不做远程申请兜底。

### 8.3 接收

远端 Provider 在调用业务代码前验证：

```text
签名有效
AND keyId 可识别
AND issuedAt/validUntil 合法
AND targetServerType/targetServerId 匹配当前实例
AND audienceMethod 匹配
AND namespace 在 allowlist
AND keyDigest 与业务重新计算结果一致
AND permitId 未被另一请求消费
```

失败必须 fail closed，不得移除 header 后按普通请求继续。

**校验挂点与成本（v2）**：挂在 `GrpcProviderCallRuntime` 每方法 `callHandler` 中、`ContextSnapshot.extract` 之后、
业务 Future 之前；没有 `x-lock-capability` header 的请求只做一次 `headers.get()` 判空即跳过（默认路径零成本）。
带 header 时：base64 解码 + 一次 HMAC-SHA256（≈ 1～2 μs）+ `PermitInbox` 一次 `putIfAbsent`。
反射回退路径 `ProviderFutureProxyFactory.handle` 调用同一个 `LockContextRuntime.verifyInbound(headers)`，
保证两条入口行为一致（由单测覆盖：同一 header 在两条路径得到同一 `LockScopeContext`）。

**接收端如何进入本地锁**：验证通过后 Provider 端以 `LockScopeContext` 进入自己的 `AsyncKeyedLock`（同 key），
`(scopeId, branchPath)` 作为 §5.7 的重入身份、`permitId` 作为写权限凭据；Provider 端本地对该 key 的其他排队者
（例如同节点的普通读写请求）照常与之互斥。

**仅带重入提示的请求（v2.1，`scope.call` 默认路径）**：无 `x-lock-capability`、有 `x-lock-scope` → 解码为
`mode = HINT_ONLY` 的 context（无签名验证、无 PermitInbox），进入 Provider 本地 `AsyncKeyedLock` 时按祖先规则判重入；
它拿不到 `FencingToken`，任何需要写权限的 DAO 在编译期就无法被它调用。若该 Provider 恰好是 scope 的 Owner
（回调场景），Owner 的 `LockStateTable` 用同一规则放行后代分支。

### 8.4 PermitInbox

每个 Provider 维护短期 `PermitInbox`：

```text
permitId → RUNNING | SUCCEEDED(resultDigest/response) | FAILED | EXPIRED
```

作用：

- 相同 permit 的网络重试不能重复执行业务；
- RUNNING 时重复请求复用同一 Future；
- COMPLETED 时在 TTL 内返回相同结果；
- permit 过期后拒绝重新执行；
- targetServerId 绑定确保负载均衡重试不能换节点后重复消费。

生命周期至少覆盖：

```text
permit validUntil + 最大网络重试窗口 + clock skew
```

不得使用会在 RUNNING 时被 TTL 驱逐的普通缓存；清理必须检查状态和 identity。

实现建议（v2）：`ConcurrentHashMap<PermitId, Entry>` + 单个周期性 sweep 定时器（`TimerDefine.LOCK_PERMIT_INBOX_SWEEP`，
`TraceMode.NONE`，每 1s 扫一遍只删除 `state != RUNNING && expireAt < now` 的项），不用 Caffeine。
`PermitId` 是 `(ownerInstanceId, ownerEpoch, seq)` 三个 long 的值对象，equals/hashCode 不做字符串拼接。

### 8.5 同 scope fan-out

默认模式：

```text
SAFE_OWNER_SERIALIZED
```

如果 root 代码同时发起 B、C 两个 Future：

```text
B：先获得 permit-101 并发送
C：在 Owner queuedSections 等待
B 完成后 Owner 收回 permit-101
C 获得 permit-102 并发送
```

因此即使业务经 `scope.parallel(B, C)` 并行发起，两个远端临界段也按 Owner 顺序执行，但调用本身不会阻塞 Actor 线程。
（v2.1）B、C 由 `scope.parallel` fork 出不同 `branchPath`（`[1]` / `[2]`）；若 B、C 回调 Owner 要同一 key，
Owner 按 §5.7 祖先规则让先到者重入、后到者在 `queuedSections` 排队 —— 与写权限 permit 队列是同一张队列、同一条规则。

### 8.6 嵌套跨进程调用

远端 B 在 permit 内需要调用 C 且仍访问同一 key 时，不能自行复制 permit。必须通过 Owner 做 baton transfer：

```text
1. B 暂停本地同 key 写；
2. B 向 Owner 发 TRANSFER_REQUEST(currentPermit, target=C)；
3. Owner 验证 activePermit==currentPermit；
4. Owner 将 B 标记 PAUSED，生成更大的 permitSeq 给 C；
5. C 执行并返回；
6. Owner 将 C permit 标记完成；
7. Owner 给 B 生成新的 resume permitSeq；
8. B 安装 resume permit 后才能继续写并最终回包。
```

任意时刻仍只有一个可写 permit。首期可禁止该能力，仅支持“Owner 直接调用叶子服务”；如果禁止，运行时抛 `NestedLockDelegationException`，不能静默复制上下文。

### 8.7 超时与未知结果

RPC timeout 不代表远端停止：

- 若明确发送失败：撤销 RESERVED permit；
- 若已发送但无应答：进入 ORPHANED；
- ORPHANED 期间不发放新 permit；
- 等待 late ACK、permit 到期和存储 lease/fence 收敛；
- 上游返回 UNKNOWN/RETRYABLE，而不是假装释放成功；
- 用户重试必须使用相同业务幂等键，但创建新的 root scope。

**ORPHANED 自动收敛（v2 新增，按 namespace 的 `FencePolicy` 分流）**：

| FencePolicy | 收敛规则 | 依据 |
|---|---|---|
| `ACTOR_EPOCH` / `STORE_ANCHORED` | 到 `permit.validUntil + clockSkew` 后**自动**转 CLOSING → FREE，放行下一个 scope | 迟到写必被存储层 fence 拒绝（§10），Owner 不需要再等它 |
| `NONE`（无存储 fence 的纯内存/外部系统资源） | 到 `orphan-wait-millis` 后转 `RECONCILE`：仍不放行、记 `lock.owner.orphaned{reason=reconcile}`、触发告警；由运维经 `QueryScope` / `ForceClose` 决策 | 没有存储层兜底时，自动放行等于放弃互斥 |

`RECONCILE` 是 ORPHANED 的子状态，不新增状态机顶层节点。`FencePolicy.NONE` 的 namespace 在 `lock.conf` 里必须显式写
`allow-orphan-reconcile = true` 才允许注册（默认拒绝），强迫业务在设计期就为关键资产选择可 fence 的存储。

---

## 9. `lockScopeId` 与安全上下文传播

### 9.1 Scope Context

```text
LockScopeContext
  scopeId                (ownerInstanceId, ownerEpoch, scopeSeq)
  branchPath             §5.7；根为空，fork 追加 1 字节序号，≤ 8 级
  namespace
  keyDigest
  ownerServerId
  currentPermitId        仅 callWithWriteAuthority 路径非空
  currentPermitSeq
  mode                   HINT_ONLY（默认，来自 x-lock-scope）| WRITE_AUTHORITY（来自验证过的 x-lock-capability）
```

业务代码不得构造该对象；只能由 Owner runtime 或 Provider runtime 创建。

**两级传播（v2.1）**：

| 级别 | header | 内容 | 签名 | 何时携带 | 下游用途 |
|---|---|---|---|---|---|
| 重入提示 | `x-lock-scope` | `scopeId` 三个 long + `branchPath` 字节串（proto `PbLockScopeHint`，base64 ≈ 30 字节） | 否 | 处于 scope 内的**每次** `scope.call` | 下游本地锁按 (scopeId, branchPath) 识别同流程后代 → 重入；回调到 Owner 时 Owner 据此放行 |
| 写权限 | `x-lock-capability` | §8.1 全部 permit 字段 | HMAC | 仅 `callWithWriteAuthority` | 下游获准写 Owner 的 key；PermitInbox 去重 |

`mode = HINT_ONLY` 的 context **不授予任何写权限**：它只能让下游的锁把这次请求当作「已持有者的后代」，其他一切
（fence token、写 Owner 资产）都不可用；关键 DAO 强制接收 `FencingToken`，HINT_ONLY context 拿不到 token，编译期即拒绝。

**信任假设**：`x-lock-scope` 未签名，伪造它可以让一个请求绕过 Owner 的排队与持有者并发执行。它只在内网 gRPC 与进程内
EventBus 传播；gateway `lock.role = DISABLED` 一律剥离 / fail closed（§9.2）；外部 HTTP 入口同样剥离。若未来需要，
`lock.reentry-hint.signed = true` 让 hint 走同一个 `CapabilitySigner`（协议不变，多 1～2 μs），P3 默认关闭。
**陈旧 hint 是安全的**：scope 已关闭则 scopeId 不再匹配任何持有者 → 按新请求排队；scope 仍开着则该请求本来就是它的一部分。

### 9.2 身份派生与 HMAC Capability

**ID 派生（v2）**：`scopeId` / `permitId` 不再用 `SecureRandom` 128-bit。理由：ID 的作用是「唯一 + 可关联」，
不可伪造性由 HMAC 签名保证而不是由 ID 的随机性保证；Actor 内每次 root scope 取 `SecureRandom` 会争用系统熵池
（`/dev/urandom` 或 `getrandom`），在高 QPS 下是可测的开销。

```text
ownerInstanceId : 进程启动时一次性生成（与 transport 实例注册 id 一致，64-bit）
ownerEpoch      : Natural Actor = 激活代际（§10.3）；Coordinator = lockshard 分片代际 $inc（§6.3）
scopeId         = (ownerInstanceId, ownerEpoch, scopeSeq)     scopeSeq 为 Owner Actor 内单调 long
permitId        = (ownerInstanceId, ownerEpoch, permitSeq)    permitSeq 为 scope 内单调 long（§7.1）
```

三个 long 组成值对象，跨进程用 proto 三字段传输；日志输出 `hex(ownerInstanceId).substring(0,6)-epoch-seq`，
天然可读、可关联、无需另做短 hash。唯一性由「Owner 单线程 + 单调序号 + epoch 隔离重启」保证：
同一 `ownerInstanceId` 进程重启会得到新的 instanceId；同一 Actor 被新代际接管会得到更大的 `ownerEpoch`。

```text
canonicalPayload = version | namespace | keyDigest | scopeId |
                   ownerInstance | ownerEpoch | permitId | permitSeq |
                   branchPath | target | audience | issuedAt | validUntil |
                   idempotencyKeyHash
signature = HMAC-SHA256(secret[keyId], canonicalPayload)
```

要求：

- 常量时间比较；
- active/previous 双 key 轮转；
- secret 仅来自环境变量或密钥系统；
- capability 不写日志；
- 外部 HTTP/WebSocket 的所有 `x-lock-*` header 必须剥离。v2 核对：`gateway` 的 `VertxWebSocketServerComponent`
  只消费二进制帧（`handleBinaryMessage(connCtx, buffer)` → 解码为 `RpcRequest` proto），WS 握手 header 不会进入
  出站 gRPC metadata，客户端**结构上无法**注入 `x-lock-*`；防御纵深：gateway 进程 `lock.capability.mode = "DISABLED"`
  （既不签发也不验证，收到带 `x-lock-capability` 的入站请求直接 fail closed），并在 P2 加一条 gateway 出站 RPC
  header 断言测试（不得出现 `x-lock-*`）；
- 对 HTTP 入口（`account` 的 `AccountHttpActor`、`api` 的 `HttpActor`）同样：这些 Actor 不透传 HTTP header 到 RPC，
  但需要在 `HttpEvent` 处理入口加同样的 deny 断言测试，防止未来有人把 header 原样转发；
- capability 只允许内部 gRPC/EventBus 使用；
- HMAC 不替代 mTLS，后续内部 gRPC 仍应补服务身份认证。

**`CapabilitySigner` SPI（v2 扩展点）**：

```java
public interface CapabilitySigner {
    byte[] sign(byte[] canonicalPayload, String keyId);
    boolean verify(byte[] canonicalPayload, byte[] signature, String keyId);   // 常量时间
    String activeKeyId();
}
```

默认 `HmacSha256CapabilitySigner`（双 key 轮转）；测试用 `NoopCapabilitySigner`（仅 `lock.capability.mode = "NOOP"`，
生产 profile 下启动 fail-fast）；未来 mTLS 就绪后可切到「以 TLS 身份为准、签名退化为完整性校验」的实现而不改协议。
`Mac` 实例按线程用 `ThreadLocal<Mac>` 复用（虚拟线程数量大，改为 `ConcurrentLinkedQueue<Mac>` 对象池，上限 64）。

### 9.3 EventBus

修改：

```text
api/src/main/java/org/playmore/api/util/VertxUtil.java
api/src/main/java/org/playmore/api/verticle/BaseVerticle.java
```

规则：

- request/reply 传播 scope（进程内以本地引用形式，见下）；
- send/publish 默认只传播 trace，不传播重入提示也不传播写 permit（fire-and-forget 不构成等待环，无需重入；且不应让
  一次性通知获得任何锁身份）；
- active permit 内调用 cast/broadcast 直接 fail-fast；
- trace header 与 lock header 使用不同 codec；
- BaseVerticle 在 dispatcher 前激活 context，在 finally 中恢复；
- `RpcCmdEnvelope` 不增加安全字段；
- EventBus payload 仍遵守 protobuf/JsonObject 白名单。

v2 核对与落点：

- 现有 `VertxUtil.buildOptionsWithTrace()`（第 298～302 行）只注入 trace header（`injectTraceContext`），
  `sendEventMustDeliver` 走 `MultiMap hints` 承载激活提示；lock header 走**新增**的 `LockHeaderCodec.inject(DeliveryOptions)`，
  仅由 `LockScopeRuntime` 内部在 request/reply 路径调用，不进 `buildOptionsWithTrace()` 的默认路径 —— 保证
  99% 的 EventBus 消息零额外 header；
- 进程内 EventBus 传递的 lock context 是**本地引用**（`DeliveryOptions.addHeader` 只放一个 `x-lock-ref` = scope 本地 id，
  接收方从 `LockScopeRuntime` 进程内表取回对象），不做 HMAC 签名/验签 —— 同进程内没有信任边界，签名是纯损耗；
  跨进程（gRPC）才用 §9.2 的完整 capability；
- `BaseVerticle` 的 dispatcher 包装点已有 `MdcUtil` / OTel 激活（`ContextSnapshot.activate()`），`LockScopeContext`
  作为 `ContextSnapshot` 的第三个成员一起 capture / activate / restore，不另起一套 ThreadLocal 生命周期。

### 9.4 gRPC

修改：

```text
transport/src/main/java/org/playmore/common/transport/grpc/interceptor/RpcContext.java
transport/src/main/java/org/playmore/common/transport/grpc/proxy/RpcVertxClientProxyFactory.java
transport/src/main/java/org/playmore/common/transport/grpc/provider/GrpcProviderCallRuntime.java        ← 主挂点（类型化 bind 路径）
transport/src/main/java/org/playmore/common/transport/grpc/provider/ProviderFutureProxyFactory.java     ← 反射回退路径同步补齐
transport/src/main/java/org/playmore/common/transport/grpc/tracing/ContextSnapshot.java               ← 新增 lock 成员
```

规则：

1. `RpcContext` 增加显式 lock snapshot 字段，不复用 `Object attachment`；
2. 在逻辑调用开始时捕获 snapshot，不在异步回调中临时读 ThreadLocal；
3. （v2.1）**重入提示注入**：`doInvoke` 在 `injectTraceHeaders` 处若 `LockScopeContext.current() != null`，追加一个
   `x-lock-scope` header（`PbLockScopeHint{ owner_instance_id, owner_epoch, scope_seq, branch_path }` base64）。无 scope 时
   是一次 ContextLocal 读 + 判空，零分配；有 scope 时 ≈ 30 字节编码，无 HMAC。fork 出的每个分支在各自 Context 中持有
   带不同 `branchPath` 的子 context，因此并行 `scope.call` 自动带不同路径；
4. 路由选定目标节点后再由 Owner **本地**签发目标绑定 permit（v2：`doInvoke` 在 `InvocationRoute` 解析出具体
   `targetServerId` 之后、`injectTraceHeaders` 之前，调用 `LockScopeRuntime.issuePermitIfRequired(route)`；
   当前调用未声明写权限时同样是一次读 + 判空）；
5. permit 写入独立 `x-lock-capability` header（一个 base64 值，不拆多 header，减少 HPACK 条目）；`callWithWriteAuthority`
   的请求同时带 `x-lock-scope` 与 `x-lock-capability`，二者 scopeId 必须一致（Provider 校验，不一致 fail closed）；
6. **Provider 侧的提示处理**（`GrpcProviderCallRuntime`，`ContextSnapshot.extract` 内完成）：有 `x-lock-scope` 则解码为
   `mode = HINT_ONLY` 的 `LockScopeContext` 放入 snapshot；解码失败（长度/版本非法）→ 丢弃提示并记
   `lock.hint.malformed`，请求按无 scope 处理（提示是优化而非授权，损坏时降级为排队是安全方向）；
7. Provider 在 handler 前验证 capability 并进入 PermitInbox；
8. RPC Future 完成后通知 Owner permit 结果（v2：因为调用方就是 Owner Actor，「通知」= 在 Owner Context 上完成
   `LockState` 转换，无 RPC）；
9. 同一个底层重试只能复用同 permit 且必须固定目标节点 —— v2 核对 `ClusterInvoker.allowedRetries(strategy, configuredRetries, idempotent)`：
   写权限调用由 `LockScopeRuntime` 在 `InvocationRoute` 上强制 `retries=0 + failfast + target_server_id`，
   不依赖 `transport.conf` 的方法级配置（配置可被人改错，运行时强制不可绕过）。仅带重入提示的 `scope.call` **不**改变
   重试/路由策略（提示可安全重放：同 scopeId 重试到达任何副本都只是「后代再来一次」）；
10. failover 到另一节点必须等待旧 permit 明确撤销或过期，再由 Owner 签发新 permit；
11. under-lock 禁止 hedging（写权限调用）；
12. cast/broadcast 不携带 `x-lock-scope`，且在 active permit 下直接拒绝（`doBroadcast` 入口检查
    `LockScopeContext.current().hasActivePermit()` → 抛 `LockAuthorityLeakException`；无 lock context 时零成本）。

### 9.5 Context 生命周期

`LockScopeStorage` 支持：

- 显式方法参数；
- 当前虚拟线程 scope；
- Vert.x Context local；
- execution domain snapshot；
- 嵌套 scope 栈；
- callback 精确恢复；
- 请求结束后无残留。

优先级：

```text
显式参数 > 已激活 scope > Vert.x context local > 无 scope
```

最终 DAO 不依赖隐式 Context，必须显式接收 `FencingToken/WritePermit`。

---

## 10. 存储层 Fencing

### 10.1 为什么仍然需要

Owner 内存状态不能阻止以下旧任务：

```text
A 发 permit 给 B
A 崩溃或网络分区
新 Owner 接管
B 恢复并迟到写入
```

Java 无法从另一进程强制终止 B。最终写入端必须拒绝旧 epoch、旧 permit 或已过期 lease。

### 10.2 Token

```java
public record FencingToken(
        long ownerEpoch,
        long permitSeq,
        long validUntilEpochMillis,
        String scopeIdHash) {
}
```

record 不作为 `@Subscribe` payload；跨边界使用生成 proto/header codec。也可以实现为 final class，避免被误当 EventBus payload。

比较规则：

```text
(ownerEpoch, permitSeq) 字典序单调
```

但仅比较“最后见到的 token”不能单独证明 lease 尚有效，因此关键资产还必须选择下面的 Store-Anchored 模式，或使用业务 version/idempotency 约束。

### 10.3 PlayerActor 激活代际

对玩家资产优先采用“Actor activation epoch”：

```text
PlayerActor 首次激活/接管
  → Mongo 对玩家 ownerEpoch 原子 +1
  → Actor 保存该 epoch
  → 后续所有玩家持久化带 ownerEpoch 条件
```

这样 Mongo 访问发生在 Actor 激活/接管，而不是每次锁进入。旧 PlayerActor 在新 Actor 激活后使用旧 epoch 保存会被拒绝。

要求：

- actor epoch 获取与玩家存档 identity 原子绑定；
- 所有玩家关键写路径都带 epoch filter；
- 不能保留绕过 epoch 的无条件 update；
- bulk upsert 中每个 model 都携带自己的 expected epoch；
- epoch mismatch 必须触发 Actor 自我停止/重新加载，不能无条件重试。

**落点与机制（v2，依据 CodeGraph 核对）**：

1. **唯一改动点 = `PlayerActivationService.loadSnapshot`**（`game/.../server/login/PlayerActivationService.java` 第 215～221 行，
   现为 `mongoManager.getDefaultClient().findOne(...)`）。改为一次 `findOneAndUpdateWithOptions`：

   ```text
   filter : { _id: roleId }
   update : { $inc: { ownerEpoch: 1 }, $set: { ownerInstanceId: <本进程 instanceId>, ownerClaimedAt: <$currentDate> } }
   options: returnNewDocument = true, upsert = false
   ```

   返回文档即快照，`ownerEpoch` 同时是 Actor 的激活代际 —— **一次往返**完成「读快照 + 抢代际」，比现状多 0 次 RPC。
   `AbstractActorActivator.deployIfAbsent` 的进程内在途去重不变；跨进程的两个激活者各拿到 N 与 N+1，
   持 N 的实例第一次带 epoch 条件写库时 `matchedCount=0`，触发自我停止。
2. **PlayerActor 持有 `ownerEpoch`**，所有玩家文档写（`saveDataIncrementalAsync` / `saveNow` / 停服 ACK）的 query
   追加 `ownerEpoch: <持有值>`。`BulkUpsertAggregator.offerRaw` 现为 `upsert=false / multi=false`（§2.6），追加条件安全。
   **例外**：玩家文档的**首次创建**（创角）走 insert，不带 epoch 条件。
3. **epoch 冲突处理**：Actor 收到 `FencedWriteRejectedException(EPOCH_STALE)` 后 → 记 `lock.fence.rejected{reason=epoch_stale}`
   → 停止接受新命令（`mailbox` 返回 `GameError.PLAYER_MIGRATED`）→ 丢弃本地脏数据（新代际已接管，本地状态已陈旧）
   → `ActorRegistry.remove` 自卸载。**不得**重新 `$inc` 抢回代际（会形成两个实例来回抢）。
   客户端收到 `PLAYER_MIGRATED` 后按现有断线重连流程重新登录，一致性哈希把它路由到新 Owner。
4. **多实例窄窗口**：新旧实例并存期间旧实例仍可能对**内存**做修改并向客户端回包，但无法落库；
   这是「最终由权威存储裁决」的可接受窗口，长度 ≤ 旧实例的下一次 flush 间隔（`tickFlushDbDirty` 周期）。
   对要求严格串行的资产操作（充值、交易），业务必须走 §12.3 的 fenced write 而非仅依赖 Actor 内存状态。

### 10.3.1 EVENT_LOOP Actor

被显式覆盖为 `ThreadingModel.EVENT_LOOP` 的 Actor **不是** `DeployVerticleOptions` 默认的 VIRTUAL_THREAD。
其内部若用 `AsyncKeyedLock`，只能走 `execute(...).compose(...)` 形态，`Future.await` 会被 Vert.x 抛 `IllegalStateException`；
`ActorLocalKeyedLock` 以 Context（而非线程模型）判定归属，两种模型均可用。`SuspensionCheckProcessor` 现有 `EVENTBUS_BLOCKING_APIS` 已覆盖 `Future.await` 在
`@Subscribe` 方法中的直接调用；对 EVENT_LOOP Actor 内经 lambda 间接调用的情况仍靠 Vert.x 运行时抛错兜底。

### 10.4 Store-Anchored Root Lease

对于没有 Natural Actor、但必须保护关键资产的资源，在权威 Mongo 文档或独立唯一索引文档中保存：

```text
lockOwnerScope
lockOwnerInstance
lockEpoch
lockLeaseAt          （v2：服务端 $currentDate；有效期 = lockLeaseAt + namespace ttl）
lastPermitSeq
businessVersion
lastIdempotencyKey
```

首次 root acquire 使用单条原子 `findOneAndUpdate`：

```text
条件：
  lease 已过期
  OR ownerScope == 当前 scope（框架内部恢复路径）

更新：
  ownerScope = 新 scope
  ownerInstance = 当前 Owner
  lockEpoch = lockEpoch + 1
  lockLeaseAt = $currentDate（服务端时间）
```

**Vert.x Mongo client 约束（v2 核对）**：`MongoClient.findOneAndUpdate*` 的 update 参数只接受 `JsonObject`（单文档更新算子），
**不支持** `JsonArray` 形态的 pipeline update，因此写不出 `lockLeaseUntil = $$NOW + ttl`。等价改写：

```text
update : { $currentDate: { lockLeaseAt: true }, $inc: { lockEpoch: 1 }, $set: { ownerScope, ownerInstance } }
filter : { _id: key,
           $expr: { $or: [
               { $lt: [ { $add: [ "$lockLeaseAt", <ttlMillis> ] }, "$$NOW" ] },   // lease 已过期（服务端时钟）
               { $eq: [ "$lockLeaseAt", null ] },                                  // 从未被持有
               { $eq: [ "$ownerScope", <currentScope> ] }                          // 恢复路径
           ] } }
```

`$expr` 中的 `$$NOW` 是 query 阶段可用的系统变量（Mongo ≥ 4.2），`$currentDate` 在 update 阶段取服务端时间，
二者都不依赖应用机器时钟。后续所有 lease 比较统一用 `lockLeaseAt + ttl` 而不是存 `lockLeaseUntil`，
ttl 作为 namespace 常量随 `FencePolicy` 下发，避免文档里保存一个与配置可能不一致的绝对时间。

关键点：

- 使用 Mongo 服务端时间（`$$NOW` / `$currentDate`），不依赖应用机器时钟；
- 唯一索引保证单资源单记录；
- 返回的新 `lockEpoch` 作为 ownerEpoch；
- reentry 不重复 acquire，不访问 Mongo；
- 长流程按 TTL/3 续租，条件必须包含 scopeId+epoch；
- release 条件包含 scopeId+epoch，迟到 release 不能清除新 Owner；
- 最终写入同时检查 scopeId、epoch、leaseAt+ttl、permitSeq、业务 version 和幂等键。

这把共享存储访问压缩为每个根流程的 acquire/必要 renew/release，而不是每个跨进程 section。

### 10.5 Mongo 写入条件

建议新增：

```text
api/src/main/java/org/playmore/api/db/fence/
  MongoFenceFilter.java
  MongoOwnerLeaseStore.java
  FencedMongoWrite.java
  FencedWriteRejectedException.java
```

原子条件：

```text
resource identity
AND lockOwnerScope == incoming.scope
AND lockEpoch == incoming.ownerEpoch
AND $expr: lockLeaseAt + ttl > $$NOW
AND lastPermitSeq <= incoming.permitSeq
AND businessVersion == expectedVersion
```

同一更新完成：

```text
$set 业务字段
$max lastPermitSeq
$inc/$set businessVersion
$set lastIdempotencyKey
```

matchedCount=0 必须区分：

- lease expired；
- owner epoch stale；
- permit stale；
- version conflict；
- idempotency duplicate。

区分方式：`matchedCount=0` 后**再发一次只读** `findOne(_id, projection={lockOwnerScope, lockEpoch, lockLeaseAt, lastPermitSeq, businessVersion, lastIdempotencyKey})`
做诊断分类（只在失败路径多一次读，成功路径不多任何往返）；分类结果进 `FencedWriteRejectedException.reason` 与
`lock.fence.rejected{reason}` 指标。

禁止 fence reject 后降级为无条件写。

**`FencedWriteStore` SPI（v2 扩展点）**：

```java
public interface FencedWriteStore {
    Future<FencedWriteResult> update(FencedWriteRequest req);      // 单条，可观察结果
    Future<FencedBulkResult>  bulkUpdate(List<FencedWriteRequest> reqs);
}
```

P1 实现 `MongoFencedWriteStore`；Redis 权威资产按 §10.6 实现 `RedisFencedWriteStore`（Lua）；业务 DAO 只依赖接口。

### 10.5.1 与 `BulkUpsertAggregator` 的对接（v2 新增，依据 §2.6 审计）

`BulkUpsertAggregator.bulkWriteWithRetry`（`api/.../verticle/db/BulkUpsertAggregator.java` 第 252～297 行）当前只按异常分支处理，
`MongoClientBulkWriteResult.matchedCount` 未被检查。fenced 写进入该聚合器后的规则：

1. **每条 fenced op 自带 expected 条件**（`ownerEpoch` 等已在 query 内），聚合器不需要理解 fence 语义；
2. **`bulkWrite` 返回后检查 `matchedCount == ops.size()`**：相等 → 全部成功，路径与现状一致（零额外成本）；
   不等 → 进入「逐条复核」：对本批内**带 fence 标记**的 op 逐条 `findOne` 诊断（同 §10.5 分类），
   对无 fence 标记的 op 保持现状（不匹配视为「文档不存在」的既有语义）。
   Mongo bulkWrite 结果不返回逐条 matched 明细，逐条复核是唯一可靠办法；因为只在 `matchedCount` 不等时触发，
   正常路径无成本；
3. **fence 拒绝不进失败 WAL**（`BulkUpsertFailureStore`）：被 fence 拒绝的写是「合法拒绝」，回放只会再次被拒并
   污染 WAL；改为回调 `FenceRejectionListener`（由 `PlayerActor` 注册，触发 §10.3 步骤 3 的自我停止）并记指标；
4. **强一致写不走聚合器**：`saveNow` / 停服 ACK / 资产交易 fenced 写走 `MongoFencedWriteStore.update` 单条 request/reply，
   同步拿到 `FencedWriteResult`。聚合器只承载「高频、可延迟观察」的脏数据 flush；
5. `offerRaw` 增加一个 `boolean fenced` 标记位（`BulkOperation` 外挂在聚合器自己的 op 元数据里，不改 Vert.x 类型），
   用于第 2 步筛选复核范围。

### 10.6 Redis

如果 Redis 是权威写入端，只能用 Lua 一次完成：

1. Redis `TIME` 获取服务端时间；
2. 校验 owner scope/epoch/leaseUntil；
3. 比较 permitSeq；
4. 校验幂等键和业务 version；
5. 更新值、fence 和 version；
6. 返回明确状态码。

禁止 `GET → Java 判断 → SET`。

### 10.7 外部系统

支付、邮件、第三方 HTTP 等无法验证 fence 的系统必须采用：

- 稳定 idempotency key；
- outbox/WAL；
- 可查询结果；
- UNKNOWN 状态和对账；
- 不因 RPC timeout 直接重新发一个不同幂等键请求。

---

## 11. Coordinator 控制协议

### 11.1 EventBus 域

若新增独立 `LockCoordinatorActor`，必须遵守项目 EventBus 规则：

```text
api/.../eventbus/event/impl/EventBusEntry.java
  + LOCK_INTERNAL_EVENT

api/.../eventbus/event/impl/LockEvent.java
  implements InternalAddress
  @InternalEntry("LOCK_INTERNAL_EVENT")
```

处理方法使用 `@Subscribe(lockEvent = ...)`，不得注册裸字符串 consumer。载荷使用 protobuf，不能传普通 POJO/record。

v2 精简后的事件（因 §6.2 B 把 workflow 搬进 Owner mailbox，`PREPARE/COMPLETE/CANCEL_PERMIT` 变为 Owner 内部方法，
不再是 EventBus 事件）：

```text
EXECUTE_ROOT        进程内把一条根命令投递到目标 shard 的 LockCoordinatorActor（payload：RpcCmdEnvelope 或 PbLockCmd）
TRANSFER_PERMIT     嵌套 baton transfer（nested-transfer-enabled=true 才注册）
RESUME_PERMIT       同上
QUERY_SCOPE         运维查询
DRAIN_SHARD         迁移/停机 drain
```

### 11.2 gRPC 控制契约

跨进程 Owner 控制消息必须通过 `playmore.rpc` 定义，禁止手改生成物。

v2 精简后的服务（热路径**不经过**它；业务根命令用各业务自己的 RPC 契约 + `route_meta.target_server_id` 定点即可）：

```text
RpcLockCoordinatorService
  TransferPermit      嵌套 transfer（P6 才启用）
  ResumePermit
  QueryScope          运维
  DrainShard          迁移
```

实施时只修改：

1. `common/src/main/resources/playmore.rpc`；
2. Provider/Sink 业务实现；
3. 执行 `generate.bat`；
4. 校验生成的 transport proto、契约、client、provider、配置和 rpc catalog。

首个 pilot（PlayerActor 作为 Owner）**不需要**该服务：Natural Actor 路径没有任何锁控制 RPC。`RpcLockCoordinatorService` 随
P4（Coordinator 分片）一起进 `playmore.rpc`；P6 若启用嵌套 transfer 再加 `TransferPermit/ResumePermit` 两个方法。
后续其他模块需要成为 Coordinator Owner 时，按同一 service 增加 Provider，不能复制一套协议。

### 11.3 控制 RPC 的约束

- 全部使用 request/reply，不使用 cast；
- `retries=0`，重试由 coordinator client 按 requestId 幂等控制；
- 必须按 ownerServerId 定点路由；
- deadline 小于业务 permit deadline；
- Owner 用 `(scopeId, requestId)` 缓存幂等结果；
- MOVED / OWNER_DRAINING 允许刷新路由表后重试一次；
- UNKNOWN 不自动创建新 scope。

### 11.4 根命令如何到达 Coordinator Owner（v2 新增）

```text
调用方进程：
  LockCoordinatorRouter.route(namespace, key)
    → shardId = hash % shardCount
    → LockOwnerDirectory.peek(shardId).ownerServerId        本地缓存，O(1)
    → InvocationRoute.withTargetServer(ownerServerId).withRetries(0)
    → 发业务 RPC（现有契约）

Owner 进程 Provider：
  GrpcProviderCallRuntime → 业务 Handler 的 route = LOCK_COORDINATOR(shardId)
    → EventBusCmdHandlerTarget 按 shardId 投递到 LockCoordinatorActor（LockEvent.EXECUTE_ROOT）
    → mailbox 内：目录校验（我是否仍是 ACTIVE owner，否则 MOVED）→ AsyncKeyedLock → scope → workflow
```

即：Coordinator 只是「一个有 mailbox 的 Owner 进程内 Actor」，业务 handler 通过 `@CmdHandler(route = "lock-coordinator")`
绑定即可，与现有 `GameHandlerRoutes.player()` 的 `EventBusHandlerRoute` 是同一机制（key 提取函数从 roleId 换成 shardId）。

---

## 12. API 使用方式

### 12.1 仅本地顺序

```java
return lock.executeSync(
        AsyncLockKey.of(PlayerLockNamespace.COMMAND, roleId),
        options,
        () -> mutateInMemory(request));
```

含异步 I/O：

```java
return lock.execute(
        key,
        options,
        () -> repository.update(request));
```

### 12.2 Natural Actor Root Scope

```java
return playerLockScopes.withScope(roleId, requestId, scope ->
        scope.localSection(() -> validateAndMutate(request))
             // 默认：传 trace + 未签名重入提示（scopeId/branchPath），不取 permit，不排队
             .compose(result -> scope.call(chatClient, result))
             // 显式：该远端会写本 key 的权威资产，取一次性 permit 并串行化
             .compose(result -> scope.callWithWriteAuthority(assetClient, result))
             .compose(remote -> scope.localSection(() -> applyRemoteResult(remote)))
);
```

v2 明确两种远端调用的语义差别：

| API | permit | 排队 | header | 目标 / 重试 | 适用 |
|---|---|---|---|---|---|
| `scope.call(...)` | 不发 | 不排队 | trace + `x-lock-scope`（未签名重入提示） | 不改变路由与重试策略 | 远端只读/只计算/写别的资源（**默认，绝大多数**）；远端可能回调本 Owner |
| `scope.callWithWriteAuthority(...)` | 发一次性 permit | 同 scope 串行 | trace + `x-lock-scope` + `x-lock-capability`（HMAC） | 定点 + retries=0 | 远端会写**本 key** 的权威资产 |

把「默认」定为不带写权限，是性能与安全同时受益的选择：多数跨服调用（聊天、排行榜、公会查询）本来不写调用方的资产，
不该为它们付 permit + 串行化的成本；需要写权限的调用被迫显式声明，代码审查一眼可见。

默认携带重入提示（v2.1）解决的是另一件事 —— **等待环**：`scope.call(chatClient)` 期间 chat 回调本 PlayerActor 要同一个 K，
若回调不被识别为同流程，它会排在持有者之后，而持有者正在等它 → 自死锁。提示让 Owner 把回调判为持有 scope 的后代分支放行
（§5.7）。它不授予任何写权限，也不改变 `scope.call` 的路由/重试行为。

`callWithWriteAuthority` 内部负责 permit 本地发放、目标绑定、header 注入和完成后的 `LockState` 转换。

`scope.parallel(...)`（v2.1）：并行分支的唯一合法入口 —— 为每个分支 fork 一个带独立 `branchPath` 的子 context，
业务在 lambda 内照常 `scope.call` / `callWithWriteAuthority`；直接用 `CompositeFuture.all(scope.call(a), scope.call(b))`
会被 `ConcurrentBranchException` 拦下（同一分支两个在途远端调用）。

### 12.3 Store-Anchored Scope

```java
return ownerScopes.withStoreAnchoredScope(key, requestId, scope ->
        scope.call(target, request)
             .compose(response -> fencedStore.update(FencedWriteRequest.of(
                     aggregateId,
                     scope.currentFencingToken(),
                     expectedVersion,
                     idempotencyKey,
                     response)))
);
```

### 12.3.1 首个业务落点：`LockHandler` 的替换形态（v2 新增）

现有 `game/.../rpc/handler/LockHandler.java`（第 42～47 行）在 Handler 内 `lock.lock()` 阻塞：

```java
// 现状（阻塞 Actor 虚拟线程，SuspensionCheckProcessor 抓不到）
CoroutineLock lock = AppContext.getBean(LockComponent.class).getLock(lockKey());
try (CoroutineLock.Hold ignored = lock.lock()) { return responseInLock(); }
```

**v2 核对的关键事实**：`lockKey()` 默认返回 `getClass().getSimpleName()`（第 32～34 行），`LockComponent` 的注释也明确要求
「低基数类别名、禁止携带玩家 id」。也就是说这把锁是 **进程级、跨所有玩家、按 handler 类型** 的粗粒度互斥，
而不是按 roleId 的细粒度锁 —— 同一 handler 的所有玩家请求在整个 game 进程里串行，是一个现成的热点。
同时它是 strict 模式（锁内禁止挂起），所以受保护的只能是纯内存段。

迁移不是机械替换，要先按「被保护的状态到底属于谁」分流：

| 被保护状态 | 现状锁 | 迁移后 |
|---|---|---|
| 只属于当前玩家（PlayerActor 字段/内存模型） | handler 类名锁（过度串行） | **删锁**：mailbox 已串行，`responseInLock()` 直接内联 |
| 进程内跨玩家共享的内存结构（排行榜快照、活动全局计数等） | handler 类名锁 | `ConcurrentKeyedLock.executeSync(AsyncLockKey.of(GameLockNamespace.SHARED_STATE, <该结构的 id>), ...)`，key 从「handler 类名」细化为「共享结构 id」 |
| 跨进程权威资产（Mongo/Redis） | handler 类名锁（**根本锁不住**其他进程） | §12.2 root scope + §12.3 fenced write |

```java
// 第二类的替换形态（在 PlayerActor 虚拟线程内，锁本身不阻塞，executeSync 的 Future 可 await）
return Future.await(sharedLocks.executeSync(
        AsyncLockKey.of(GameLockNamespace.SHARED_STATE, structureId),
        GameLockNamespace.SHARED_STATE.defaultOptions(),
        this::responseInLock));
```

`LockHandler` 接口保留但 `logicInLock()` 的默认实现换为上面第二类形态并标 `@Deprecated(forRemoval)`，
P0 内逐个实现类按表分流后删除该接口。`LockComponent`（Caffeine 缓存 `CoroutineLock`）随之删除 —— 它的
`expireAfterAccess(1min)` 会让同 key 出现两把锁实例，本身就是隐患。

`BaseVerticle` 上新增懒创建的 `actorLocks()`（`ActorLocalKeyedLock`，每 Actor 一把，随 Actor 卸载 `closeAsync`），
供 Actor 内需要「跨 await 保序」的场景使用（例如 PlayerActor 内一个命令中途 `await` 了远端调用，期间不允许同 key 的
另一命令插入 —— 这正是 mailbox 串行给不了的保证）。

### 12.4 禁止形式

```java
// Actor 上阻塞等待
reentrantLock.lock();

// traceId 作为 owner
if (traceId.equals(ownerTraceId)) enter();

// 任意非 Owner 进程本地无状态就自行 acquire
if (!localLocks.containsKey(key)) acquireLocally();

// timeout 后立即放行，但远端仍可能执行
rpc.timeout(...).onFailure(_ -> release());

// 复制同一个 permit 做 fan-out
all(callB(samePermit), callC(samePermit));

// cast 后认为临界段已完成
scope.cast(request);
```

---

## 13. 与当前 RPC/Actor 生命周期的接入

### 13.1 `RpcCmdExecutor`

不在 `RpcCmdExecutor` 自动猜 key 或给所有 handler 加锁。原因：

- key 是业务 invariant，不一定是 roleId；
- 有些 Handler 已在正确 Actor mailbox 中；
- 全局自动锁会制造热点；
- 是否需要 Store-Anchored fence 是业务决策。

首期由明确的业务服务/Handler 调用 scope API。后续如引入注解，只允许编译期生成 key extractor，禁止运行时反射。

### 13.2 `EventBusCmdHandlerTarget`

- 继续只负责路由；
- request/reply 的 trace 与 lock context 分开传播；
- 玩家路径优先让 PlayerActor 成为 Owner；
- 不在 Target 层按 handlerName 加全局锁；
- `RpcCmdEnvelope` 保持不可变且不新增安全字段。

### 13.3 `VirtualCmdHandlerTarget`

执行域 active permit 必须覆盖完整锁 workflow：

```text
execution-domain permit
  → owner/local queue wait
  → business Future
  → remote permit completion
  → store write completion
  → release execution-domain permit
```

不能先让 `RpcVirtualExecutionDomain` 认为任务结束，再由后台 Future 继续持有 scope。

### 13.4 cast/broadcast

- 关键资产流程必须使用 call；
- active **permit** 下 cast/broadcast 默认抛错；仅持有 HINT_ONLY / 本地 scope（无在途 permit）时允许 cast，但 cast 不携带
  `x-lock-scope`（fire-and-forget 不构成等待环，也不应让通知获得锁身份，§9.3）；
- 非关键通知必须显式 `withoutLockAuthority()`，只传播 trace；
- 异步通知携带业务 version/idempotency key，由接收端数据协议保证收敛。

---

## 14. 多锁与死锁预防

### 14.1 多锁

提供：

```java
withScopes(Collection<LockKey> keys, ...)
```

规则：

- 按 `(namespace, keyDigest)` 全序排序；
- 去重后顺序获取，逆序释放；
- 总 deadline 统一计算；
- 任一失败释放已获取 scope；
- action 内不得获取集合外 key；
- 默认最多 8 个 key；
- 更大集合改为数据层原子批处理、单 Coordinator 分片或业务 saga。

### 14.2 同 key 远端调用

- `HELD_LOCAL → REMOTE_ACTIVE` 是 baton handoff，不是并发持有；
- Owner 在 REMOTE_ACTIVE 时不得写同 key；
- 远端如需再调用同 key，必须 transfer；
- 禁止父 permit 持有者一边继续写、一边等待 child。

### 14.3 超时

- queue timeout：安全取消尚未开始的 waiter；
- remote timeout：进入 ORPHANED，不立即解锁；
- permit expiry：阻止迟到写，但仍需存储层验证；
- max scope hold：停止新 section并触发对账；
- 任何 timeout 都不能靠“假定对端已停止”恢复互斥。

---

## 15. 配置

配置不进入 `playmore.rpc`，也**不进入 `transport.conf`**（v2 修正：AGENTS.md §4 规定 `transport.conf` 只放环境项与
方法级治理覆盖，锁配置属于独立子系统）。新建每模块一份 `lock.conf`，由各模块 `application.conf` `include "lock.conf"`，
根命名空间为 `lock`：

```hocon
lock {
  enabled = false

  # 本进程 lock 子系统的角色能力（gateway = DISABLED；game = FULL；chat = VERIFY_ONLY 等）
  # DISABLED   : 不签发、不验证；收到 x-lock-capability 直接 fail closed
  # VERIFY_ONLY: 只做 Provider 侧验签（可被 Owner 委托写），不能成为 Owner
  # FULL       : 可成为 Owner（签发）也可验签
  role = "FULL"

  local {
    max-pending-per-key = 256
    max-pending-global = 65536
    max-active-keys = 100000
    queue-timeout-millis = 2000
    hold-warn-millis = 2000
  }

  # 每个 namespace 一段；未在此声明的 LockNamespace 注册即 fail-fast（防止业务私自加锁域绕过治理）
  namespaces {
    PLAYER_COMMAND    { owner = "PLAYER_ACTOR",  fence = "ACTOR_EPOCH",   queue-timeout-millis = 2000 }
    PLAYER_ASSET      { owner = "PLAYER_ACTOR",  fence = "ACTOR_EPOCH",   max-hold-millis = 10000 }
    GUILD             { owner = "COORDINATOR",   fence = "STORE_ANCHORED" }
    SHARED_STATE      { owner = "LOCAL_ONLY",    fence = "NONE" }
  }

  owner-directory {
    # STATIC（P4 唯一实现；PLAYER_ACTOR 不需要目录：路由即 roleId 一致性哈希）
    # ETCD 为后置可选实现（附录 A），届时再加 etcd-key-prefix 等键
    mode = "STATIC"
    coordinator-shard-count = 256
    drain-timeout-millis = 10000
    max-pinned-per-process = 2000

    # shardId 范围 → ownerServerId；启动期校验：0～N-1 全覆盖、无重叠（失败即拒启）；owner 不在服务发现缓存中仅 WARN
    # 仅路由表可热更（SIGHUP / GM 指令），coordinator-shard-count 不可
    static-shards = [
      { range = "0-127",   owner-server-id = "game-1" }
      { range = "128-255", owner-server-id = "game-2" }
    ]

    # 分片代际：LockCoordinatorActor 启动时对该集合 findOneAndUpdate $inc ownerEpoch（§6.3）
    shard-epoch-collection = "lockshard"
  }

  reentry-hint {
    # x-lock-scope 重入提示是否签名（默认不签；开启后走同一个 CapabilitySigner，协议不变）
    signed = false
    max-branch-depth = 8
  }

  scope {
    max-hold-millis = 30000
    permit-ttl-millis = 3000
    orphan-wait-millis = 5000
    same-scope-mode = "SAFE_OWNER_SERIALIZED"
    max-queued-sections = 64
  }

  store-anchor {
    enabled = true
    lease-ttl-millis = 15000
    renew-interval-millis = 5000
    acquire-timeout-millis = 2000
  }

  capability {
    # HMAC / NOOP（NOOP 仅测试 profile；生产 profile 下 fail-fast）
    mode = "HMAC"
    active-key-id = "k2"
    active-secret = ${?PLAYMORE_LOCK_CAPABILITY_SECRET}
    previous-key-id = ${?PLAYMORE_LOCK_CAPABILITY_PREVIOUS_KEY_ID}
    previous-secret = ${?PLAYMORE_LOCK_CAPABILITY_PREVIOUS_SECRET}
    clock-skew-millis = 500
  }

  # 首期禁止嵌套远端 transfer；专项验证后才开启
  nested-transfer-enabled = false
}
```

约束：

- `role = FULL` 且生产 profile 时缺 secret 必须 fail-fast；`role = DISABLED` 允许无 secret；
- `coordinator-shard-count` 固定，不可在线直接改；
- permit TTL 小于 scope max hold；
- store lease TTL 大于 permit TTL + 最大网络抖动；
- RPC deadline 覆盖排队、执行和回包预算；
- 首期仅对明确 pilot namespace 开启（`namespaces {}` 里没有的域，代码里注册即 fail-fast）；
- `lock.conf` 由 `LockConfig`（`api/.../lock/config/LockConfig.java`）一次性解析为不可变对象，热路径不读 HOCON。

---

## 16. 可观测性

### 16.1 指标

新增 `LockMetric implements Metric`，禁止裸字符串指标名。

```text
lock.local.acquire.total                 tags: namespace,result
lock.local.wait.duration                 tags: namespace,result
lock.local.hold.duration                 tags: namespace,result
lock.local.queue.depth                   tags: namespace,bucket
lock.local.rejected.total                tags: namespace,reason
lock.local.active.keys                   tags: namespace

lock.owner.scope.total                   tags: namespace,result
lock.owner.scope.duration                tags: namespace,result
lock.owner.permit.total                  tags: namespace,result
lock.owner.permit.wait.duration          tags: namespace,result
lock.owner.permit.duration               tags: namespace,result
lock.owner.orphaned.total                tags: namespace,reason
lock.owner.moved.total                   tags: namespace
lock.owner.epoch.stale.total             tags: namespace
lock.owner.shard.state                   tags: state

lock.capability.reject.total             tags: reason
lock.permit.duplicate.total              tags: result
lock.store.lease.total                   tags: namespace,result
lock.store.fence.rejected.total          tags: namespace,reason
lock.store.renew.failure.total           tags: namespace

# v2 新增
lock.local.fastpath.total                tags: namespace            无竞争快路径命中（与 acquire.total 之比 = 竞争率）
lock.local.reentry.rejected.total        tags: namespace            AsyncLockReentryException（迁移期定位隐藏嵌套）
lock.hold.slow.total                     tags: namespace            超过 hold-warn-millis 的持有
lock.owner.pin.total                     tags: result               pin / unpin / rejected
lock.owner.drain.duration                tags: result               stop-drain 收敛耗时
lock.actor.epoch.stale.total             tags: actor_type           Natural Actor 代际失效导致的自我停止
lock.bulk.recheck.total                  tags: result               BulkUpsertAggregator matchedCount 不等触发的逐条复核

# v2.1 新增
lock.reentry.total                       tags: namespace,kind       kind = same_branch | descendant（回调重入）| sibling_queued（兄弟排队）
lock.hint.malformed.total                tags: reason               x-lock-scope 解码失败 / 深度越界，已降级为无 scope
lock.branch.fork.total                   tags: namespace            scope.parallel fork 次数
lock.branch.concurrent.rejected.total    tags: namespace            ConcurrentBranchException（未 fork 的并发分支）
lock.shard.epoch.claim.total             tags: result               LockCoordinatorActor 启动 $inc（success / mongo_error）
lock.shard.route.table.reload.total      tags: result               static-shards 热更
```

禁止 tag：roleId、orderId、keyDigest、scopeId、permitId、traceId、leaseId。

指标记录路径统一走 `MetricsManager.cachedCounter/cachedTimer(LockMetric.XXX, tags...)`（预解析缓存，热路径零字符串拼接），
与 `ActorMetric` / `CacheMetric` 的用法一致（AGENTS.md §2）。

### 16.2 Trace

Span：

```text
Lock/LocalWait
Lock/Scope
Lock/PermitWait
Lock/RemoteSection
Lock/StoreLease
Lock/StoreWrite
```

属性仅使用低基数 namespace/mode/result；scope/permit 只记录短 hash。

### 16.3 告警

- ORPHANED scope > 0；
- fence reject > 0；
- store lease renew failure > 0；
- owner epoch stale 持续出现；
- acquire/permit queue timeout 比例持续 > 1%；
- active scope 接近 max hold；
- shard 长时间无 Owner 或双 Owner 告警；
- PermitInbox RUNNING 超过 permit TTL；
- （v2）`RECONCILE` 子状态存在 > 0；`lock.owner.pin.rejected` > 0；`lock.actor.epoch.stale` 在无发布/无扩缩容窗口内出现
  （说明一致性哈希 ring 漂移或路由策略配置错误）。

### 16.4 运维诊断（v2 新增）

- `LockDiagnostics.snapshot(topN)`：每把 `AsyncKeyedLock` 的 top-N 持有最久 / 排队最深 key（只含 `keyDigest` 前 8 位、
  持有毫秒、排队深度、持有者 scopeId 短格式 + branchPath），由 `GmEvent` 下的一个只读 handler 聚合本进程所有 Actor 的 `actorLocks()` 与
  共享 `ConcurrentKeyedLock` 输出（走现有 GM 后台，不新开 HTTP 端口）；
- `QueryScope(namespace, keyDigest)`：向 Owner 查询某 key 当前 `LockState`（状态、scopeId 短格式、activePermit 短格式、
  queuedScopes 数、startedAt）；Natural Actor 走 EventBus request 到对应 PlayerActor，Coordinator 走 `RpcLockCoordinatorService.QueryScope`；
- `ForceClose(namespace, keyDigest, reason)`：仅对 `RECONCILE` 子状态生效、写审计日志、需要 GM 二级权限；对非 RECONCILE 状态拒绝；
- 以上全部**只读或需显式二级权限**，不提供「远程加锁 / 远程解锁」这类可被误用的能力。

---

## 17. 故障语义

| 场景 | 处理 | 正确性来源 |
|---|---|---|
| Actor 等本地锁 | Future 排队并挂起 | 不阻塞 Actor 调度 |
| action 异常 | 当前失败，后继继续 | finally/exactly-once 交接 |
| 非 Owner 收到 root acquire | MOVED，禁止本地兜底 | 唯一 Owner 路由 |
| 同 scope fan-out | Owner permit 队列串行 | 单 active permit |
| permit 重复请求 | 复用 PermitInbox 结果 | permitId 幂等 |
| RPC 明确未发送 | 撤销 RESERVED | Owner 状态 CAS |
| RPC timeout/连接未知 | ORPHANED | 不提前放行 |
| permit 过期后迟到写 | 写入拒绝 | Store lease/fence |
| Owner 崩溃 | 新 Owner/Actor 接管并取得更高 epoch | 激活 epoch或 Store-Anchored lease |
| 旧 Owner 恢复 | 所有写 epoch mismatch | 最终存储 CAS |
| （v2.1）静态分片表配错：两个进程都配了同一 shard | 启动期校验拒绝重叠；若绕过，两者 `$inc` 得 N / N+1，持 N 者首个 fenced 写被拒 → 该 shard Actor 自我停止 + 告警 | Mongo 分片代际（§6.3） |
| （v2.1）分片 Owner 进程宕机 | 该分片 fail closed（`OWNER_UNAVAILABLE`），运维按 §6.4 迁移；自动接管属附录 A 后置能力 | 不自动双活 |
| 路由表陈旧 | 服务端返回 MOVED / OWNER_DRAINING | serverId 校验（STATIC 模式不带 epoch） |
| Store lease renew 失败 | 停止新 permit，scope ORPHANED | fail closed |
| cast/broadcast 位于 scope 中 | 拒绝或显式去 authority | 不产生虚假完成 |
| 服务停机 | drain scope/permit，再卸载 Actor | 状态机 + deadline |
| （v2）Owner Actor 在 scope 进行中被 `ActorRegistry` LRU/TTL 选中 | pinned，不淘汰；全 FREE 后 unpin | §7.3 规则 11 |
| （v2）同 roleId 在两个 game 进程各激活一个 PlayerActor | 各拿 epoch N / N+1；持 N 的实例首个存档写 `matchedCount=0` → 自我停止 → 客户端 `PLAYER_MIGRATED` 重连 | 激活代际 `$inc ownerEpoch`（§10.3） |
| （v2）fenced bulk 写被拒但 bulkWrite 未抛异常 | `matchedCount` 核对 → 逐条复核 → `FenceRejectionListener`；不进 WAL | §10.5.1 |
| （v2）action 同步栈内对同 key 再次 execute（绕过 Scope 层的隐藏嵌套） | `AsyncLockReentryException` 立即失败 | §5.7 自重入 fail-fast |
| （v2）无存储 fence 的 namespace 进入 ORPHANED | 到期转 `RECONCILE`，不自动放行，告警 + 运维 `ForceClose` | §8.7 |
| （v2.1）远端回调 Owner 要同一 key | 携带 `x-lock-scope`，branchPath 为持有分支后代 → 重入放行 | §5.7 祖先规则 |
| （v2.1）同 scope 两个兄弟分支到达同一把锁 | 后到者排队至先到者段结束 | §5.7 activeBranch 栈 |
| （v2.1）`x-lock-scope` 损坏 / 过深 | 丢弃提示，按无 scope 排队，记 `lock.hint.malformed` | 提示是优化而非授权，降级方向安全 |
| （v2.1）陈旧 `x-lock-scope`（scope 已关闭） | scopeId 不匹配任何持有者 → 按新请求排队 | 不会误放行 |

etcd 相关故障语义见附录 A（后置可选）。

---

## 18. 性能预算

### 18.1 本地路径

- 无竞争（v2 快路径）：Actor 版 = 一次 `HashMap` get/put + 一个 `Promise`，**无 Waiter、无 timer、无 Context 切换**
  （提交 Context == 当前 Context 时同步内联执行）；并发版 = 一次 `ConcurrentHashMap.compute` + 一个 `Promise`；
- 同 key 竞争：O(1) 入队 + 一个 `vertx.setTimer`（Vert.x 内部分层时间轮），不 park、不自旋；
- completion 只唤醒一个后继；
- 空 Cell 立即 identity-remove；
- 不同 key 无全局串行点；
- `AsyncLockKey` identity 为 long 时不装箱（`AsyncLockKey.of(namespace, long)` 走专用 `LongKey` 子类，
  `hashCode` = `namespace.ordinal() * 31 + Long.hashCode(id)`）。

### 18.2 跨进程路径

Natural Actor / Coordinator 正常路径（v2：两者一致）：

```text
0 次 etcd 请求
1 次原业务 RPC（定点到 Owner 进程，本来就要发）
0 次锁控制面 RPC
0 次跨进程 permit 申请（permit 在 Owner 本地签发）
scope.call（默认，不带写权限）：+1 个 ≈30 字节 header（x-lock-scope，proto 编码 + base64，无 HMAC）；
                               Provider 侧 1 次解码（~100 ns 量级）；不排队、不改路由/重试；
                               无 scope 的普通 RPC 完全不受影响（一次 ContextLocal 判空）
scope.callWithWriteAuthority：+1 次 HMAC（≈1～2 μs）+ 1 个 header + Provider 侧 1 次验签 + PermitInbox putIfAbsent
```

Store-Anchored 根流程：

```text
root 开始：1 次 Mongo 原子 acquire
长流程：按 TTL/3 低频 renew
root 结束：1 次条件 release（可与最终写合并）
跨进程 reentry：0 次 Mongo/etcd 锁查询
```

Coordinator 控制面（v2.1，STATIC）：

```text
启动：每 shard 1 次 Mongo findOneAndUpdate（分片代际）
运行：0 次外部访问（路由表在内存）
迁移：DrainShard 1 次 EventBus request + 滚动重启
etcd：0 次（附录 A 的 ETCD 目录实现启用前）
```

### 18.3 基准准入线

- 本地无竞争 P99 不高于现有 Future-chain 基线 2 倍；
- 1 万动态 key 使用后 active cell 回到 0；
- 热 key 排队时 Actor 非相关消息仍在 deadline 内执行；
- 不同 key 吞吐随执行域并行度增长；
- 同 scope 100 路 fan-out 最终只观察到一个 active permit；
- （v2.1）带 `x-lock-scope` 的 `scope.call` 与不带 scope 的同一 RPC 相比，P99 差值 < 20 μs（header 编解码上限）；
- （v2.1）业务压测期间锁子系统对 etcd 的请求数 = 0（用 jetcd client 拦截器计数）；
- kill -9、网络分区、长暂停后旧 epoch 写入拒绝率 100%；
- 24 小时无 cell、scope、permit、inbox、timer 泄漏。

---

## 19. 代码改动清单

### P0：复现与静态约束

新增：

```text
api/src/test/java/org/playmore/api/concurrent/lock/ActorBlockingLockReproducerTest.java
api/src/test/java/org/playmore/api/arch/ActorBlockingLockArchTest.java
```

修改：

```text
docs/concurrency-guidelines.md
processor/src/main/java/org/playmore/processor/SuspensionCheckProcessor.java
processor/src/test/java/org/playmore/processor/SuspensionCheckProcessorTest.java
```

`SuspensionCheckProcessor` 的两处补强（v2 依据源码核对，第 102～142 行）：

1. `EVENTBUS_BLOCKING_APIS` 增加 `org.playmore.common.concurrent.CoroutineLock` 的 `lock` / `lockInterruptibly` /
   `tryLock(long, TimeUnit)` / `withLock`（当前表只列 JDK `Lock`/`ReentrantLock`，而 `CoroutineLock` 不实现 `Lock` 接口，
   处理器按 FQN 字符串匹配所以**完全抓不到**它）；`tryLock()` 无参不阻塞、不列入；
2. 新增第三个根集合：`org.playmore.api.rpc.BaseRpcHandler` 的子类中 `action()` / `response()` 覆写方法
   （`RpcCmdExecutor` 反射实例化 handler，这些方法没有 `@Subscribe`，现有两个根集合都不覆盖；`LockHandler.logicInLock`
   就是这样漏网的）。判定方式沿用现有 FQN 字符串比对，不引入跨模块类型解析。

完成条件：稳定复现 blocking lock 卡住 Actor 后续任务，并只禁止 Actor/handler 业务路径，不误伤 `WalWriter` 等非 Actor 底层同步代码。
P0 同时按 §12.3.1 的三分表把现有 `LockHandler` 实现类逐个分流（第一类直接删锁，第二类待 P1 的 `ConcurrentKeyedLock`）。

### P1：`AsyncKeyedLock`

新增（v2：落 core 模块 `org.playmore.common.concurrent.lock`，与 `CoroutineLock` 同包族；见 §5.1）：

```text
common/src/main/java/org/playmore/common/concurrent/lock/*            接口 + ActorLocalKeyedLock + ConcurrentKeyedLock + 值类型/异常
common/src/main/java/org/playmore/common/metrics/impl/LockMetric.java
common/src/test/java/org/playmore/common/concurrent/lock/AsyncKeyedLockTest.java              两种实现共用的契约测试（参数化）
common/src/test/java/org/playmore/common/concurrent/lock/ActorLocalKeyedLockContextGuardTest.java   跨 Context 调用抛错
api/src/test/java/org/playmore/api/concurrent/lock/AsyncKeyedLockActorIntegrationTest.java   VIRTUAL_THREAD 与 EVENT_LOOP 两种 Actor
benchmark/src/main/java/org/playmore/benchmark/AsyncKeyedLockBenchmark.java                  对照组：ShardWriteGate 手写链 / CoroutineLock
```

修改：

```text
api/src/main/java/org/playmore/api/verticle/BaseVerticle.java
  + actorLocks() 懒创建 ActorLocalKeyedLock；undeploy 时 closeAsync
game/src/main/java/org/playmore/game/rpc/handler/LockHandler.java
  logicInLock() 默认实现切到 ConcurrentKeyedLock（§12.3.1 第二类），标 @Deprecated(forRemoval)
```

`TimerDefine`（`transport/.../transport/util/TimerDefine.java`，v2 修正路径：不在 `common/util`）**P1 不改**：
per-waiter queue-timeout 不是入口级定时器、不产生 root trace，核心锁直接 `vertx.setTimer`（core 也不能依赖 transport）。
P3 的 `PermitInbox` 周期清扫才新增 `LOCK_PERMIT_INBOX_SWEEP`（`TraceMode.NONE`）。

P1 完成即解决本次 Actor 阻塞问题。

### P2：Scope、Owner 状态与 PlayerActor Pilot

新增纯值类型：

```text
common/src/main/java/org/playmore/common/lock/          （LockNamespace 已随 P1 落在 concurrent.lock，此处不重复）
  LockKeyDigest.java
  LockScopeId.java / LockPermitId.java                  (ownerInstanceId, ownerEpoch, seq) 三 long 值对象（§9.2）
  LockScopeSnapshot.java
  LockPermitSnapshot.java
  FencingToken.java
  LockFailureCode.java
```

新增 API：

```text
api/src/main/java/org/playmore/api/lock/
  OwnerLockScope.java
  OwnerLockScopeManager.java
  LockScopeStorage.java
  LockContextSnapshot.java
  LockPermitSequencer.java
  PermitInbox.java
```

修改首个 PlayerActor pilot：

```text
game/src/main/java/org/playmore/game/domain/logic/playerservice/PlayerActor.java
game/src/main/java/org/playmore/game/server/login/PlayerActivationService.java     loadSnapshot → findOneAndUpdate $inc ownerEpoch（§10.3）
game/src/main/java/org/playmore/game/lock/GameLockNamespace.java                   枚举实现 LockNamespace（PLAYER_COMMAND / PLAYER_ASSET / SHARED_STATE）
api/src/main/java/org/playmore/api/actor/ActorRegistry.java                        + pin/unpin（§7.3 规则 11）
api/src/main/java/org/playmore/api/verticle/BaseVerticle.java                      + drainLockScopes 钩子（§7.3 规则 12）
api/src/main/java/org/playmore/api/lock/config/LockConfig.java                     解析 lock.conf
game/src/main/resources/lock.conf                                                  + application.conf include
```

要求：

- 先只保护一个明确业务 invariant；
- 不给全部玩家协议统一套锁；
- PlayerActor 作为 Owner；
- 无远端调用的普通协议继续只依赖 mailbox；
- P2 结束时 PlayerActor 的所有存档写都带 `ownerEpoch` 条件（§10.3 步骤 2），即使 pilot 只保护一个 invariant ——
  代际 fence 是 Owner 语义成立的前提，不能只给 pilot 加。

### P3：安全传播与 Permit

新增 transport codec：

```text
transport/src/main/java/org/playmore/common/transport/lock/
  LockCapabilityCodec.java
  LockScopeHintCodec.java          （v2.1）x-lock-scope ↔ PbLockScopeHint，无签名；解码失败返回 empty 并计数
  LockContextHeaders.java
  LockContextRuntime.java          verifyInbound(headers) —— 两条 Provider 入口共用；先 hint 后 capability，二者 scopeId 必须一致
  LockCapabilityException.java
  CapabilitySigner.java            SPI（§9.2）
  HmacSha256CapabilitySigner.java
  NoopCapabilitySigner.java        仅测试 profile
transport/src/main/proto/lock.proto （v2.1）PbLockScopeHint { fixed64 owner_instance_id; int64 owner_epoch; int64 scope_seq; bytes branch_path; }
```

修改：

```text
transport/src/main/java/org/playmore/common/transport/grpc/interceptor/RpcContext.java
transport/src/main/java/org/playmore/common/transport/grpc/proxy/RpcVertxClientProxyFactory.java    doInvoke：有 scope 则注入 x-lock-scope；目标确定后 issuePermitIfRequired；doBroadcast：不注入 hint，拒绝 active permit
transport/src/main/java/org/playmore/common/transport/grpc/provider/GrpcProviderCallRuntime.java   主挂点（类型化 bind 路径，v2 已核对为热路径）
transport/src/main/java/org/playmore/common/transport/grpc/provider/ProviderFutureProxyFactory.java 反射回退路径同步补齐（两条路径必须都改）
transport/src/main/java/org/playmore/common/transport/grpc/tracing/ContextSnapshot.java           + lock 成员，随 capture/activate/restore
api/src/main/java/org/playmore/api/util/VertxUtil.java                                            不改 buildOptionsWithTrace 默认路径；新增 LockHeaderCodec 仅 request/reply 用
api/src/main/java/org/playmore/api/verticle/BaseVerticle.java
```

测试补充（v2）：`GrpcProviderCallRuntime` 与 `ProviderFutureProxyFactory.handle` 对同一 header 必须得到相同的
`LockScopeContext` / 相同的拒绝码；gateway 出站 RPC header 不含 `x-lock-*`（§9.2）。
（v2.1）`scope.call` 出站必带 `x-lock-scope` 且不带 `x-lock-capability`；无 scope 的调用两者皆无；
`callWithWriteAuthority` 两者皆有且 scopeId 一致；hint 与 capability scopeId 不一致 → fail closed。

测试：

```text
transport/src/test/java/.../LockCapabilityCodecTest.java
transport/src/test/java/.../LockScopeHintCodecTest.java             （v2.1）编解码 / 损坏输入 / 深度越界
transport/src/test/java/.../LockContextGrpcPropagationTest.java
api/src/test/java/.../LockContextEventBusPropagationTest.java
api/src/test/java/.../PermitInboxTest.java
```

### P4：Coordinator 分片 Owner（v2：与原 P6 合并，控制协议大幅精简；v2.1：仅 STATIC，零 etcd）

新增：

```text
api/src/main/java/org/playmore/api/lock/coordinator/*                      LockCoordinatorActor / Registry / Router / LockOwnerDirectory SPI / LockOwnerRecord
api/src/main/java/org/playmore/api/lock/coordinator/directory/StaticLockOwnerDirectory.java   lock.conf 静态表 + 启动期校验 + 路由表热更
api/src/main/java/org/playmore/api/lock/coordinator/ShardEpochStore.java   （v2.1）LockCoordinatorActor.start() 的 lockshard findOneAndUpdate $inc（§6.3）
api/src/main/java/org/playmore/api/verticle/eventbus/event/impl/LockEvent.java             EXECUTE_ROOT / QUERY_SCOPE / DRAIN_SHARD
```

修改：

```text
api/src/main/java/org/playmore/api/verticle/eventbus/event/impl/EventBusEntry.java     + LOCK_INTERNAL_EVENT
api/src/main/java/org/playmore/api/annotation/Subscribe.java                            + lockEvent 属性
transport/src/main/java/org/playmore/common/transport/grpc/GrpcTransportLauncher.java  停机顺序：drain Owner → 关 registry
common/src/main/resources/playmore.rpc                                                 + RpcLockCoordinatorService { QueryScope, DrainShard }（运维/迁移，非热路径）
```

然后执行 `generate.bat`，不手改生成文件。

热路径**不新增** RPC 契约：业务根命令用各自契约 + `route_meta.target_server_id` 定点到 Owner（§11.4）。
Natural Actor（PlayerActor）路径不依赖本阶段任何产物。

**不在本阶段**（v2.1）：`EtcdLockOwnerDirectory`、`EtcdServiceRegistry` 暴露 lease/watch、etcd claim 释放顺序 —— 全部移入附录 A，
等「分片自动 failover」成为真实需求再立项。`transport` 模块在 P0～P8 内对锁子系统的贡献只有 §P3 的 codec / 传播，
不触碰任何 etcd 代码；`LockCoordinatorArchTest` 断言 `org.playmore.api.lock..` 不 import `io.etcd..`。

### P5：Store-Anchored fencing

新增：

```text
api/src/main/java/org/playmore/api/db/fence/
  FencedWriteStore.java                 SPI（§10.5）
  MongoFencedWriteStore.java
  MongoFenceFilter.java
  MongoOwnerLeaseStore.java             acquire/renew/release（$currentDate + $expr $$NOW，§10.4）
  FencedWriteRequest.java / FencedWriteResult.java / FencedBulkResult.java
  FencedWriteRejectedException.java     reason 分类（§10.5）
  FenceRejectionListener.java
api/src/test/java/org/playmore/api/db/fence/*
```

修改：

```text
api/src/main/java/org/playmore/api/verticle/db/BulkUpsertAggregator.java   matchedCount 核对 + fenced op 标记 + 逐条复核 + fence 拒绝不进 WAL（§10.5.1）
api/src/main/java/org/playmore/api/verticle/db/BulkUpsertFailureStore.java 增加「不可回放原因」过滤（fence 拒绝不落 WAL）
```

修改 pilot 对应 DAO/存档模型：

- 增加 owner epoch/lease/permit/version 字段；
- 原子 acquire/renew/release；
- 所有关键写入增加 fence filter；
- bulk 路径不能漏校验（§10.5.1 的 5 条规则全部落实）。

### P6：嵌套 transfer（可选，默认关闭）

仅在 `nested-transfer-enabled = true` 的专项验证后进行：`playmore.rpc` 追加 `TransferPermit / ResumePermit`，
`LockEvent` 追加 `TRANSFER_PERMIT / RESUME_PERMIT`，状态机启用 `REMOTE_TRANSFER` 分支（§8.6）。
未开启前运行时抛 `NestedLockDelegationException`。

### P7：遗留清理

删除：

```text
game/src/main/java/org/playmore/game/rpc/handler/LockHandler.java
game/src/main/java/org/playmore/game/component/lock/LockComponent.java
```

保持删除：

```text
game/src/main/java/org/playmore/game/rpc/handler/BaseLockHandler.java
```

扩展 ArchUnit：

- Actor/Handler 禁止 JDK blocking lock；
- Actor 路径禁止调用 `CoroutineLock.lock/tryLock`；
- 业务禁止直接写 `x-lock-*`；
- 只有 transport codec 可编码 capability；
- 关键 DAO 方法显式接收 fencing token；
- （v2）`LockNamespace` 实现类只能位于各模块 `*.lock` 包且必须是枚举；
- （v2）`AsyncKeyedLock` 的实现类只能在 `org.playmore.common.concurrent.lock`（禁止业务自造第三种实现绕过契约测试）；
- （v2）`ActorRegistry.pin/unpin` 只允许 `LockScopeRuntime` 调用（防止业务借 pin 让 Actor 长驻内存）。

### P8：`CoroutineLock` 的最终去向（v2 新增）

`CoroutineLock` 不是本方案要删的对象：它服务于**非 Actor** 的同步临界区（`WalWriter`、`MapDbWalStore` 等底层组件），
`SuspensionScope` 检测在那些场景仍有价值。P7 之后的规则：

- Actor / Handler / 虚拟执行域业务代码：只允许 `AsyncKeyedLock`（ArchUnit + `SuspensionCheckProcessor` 双重上锁）；
- 底层基础设施（无 Vert.x Context 的线程、启动期一次性代码）：允许 `CoroutineLock.strict`；
- `CoroutineLock.lenient` 不再新增使用，存量按 §12.3.1 的分流表逐个转 strict 或转 `AsyncKeyedLock`。

---

## 20. 测试矩阵

### 20.1 本地锁

1. 同 key 1000 个任务 FIFO；
2. 不同 key 并行；
3. 同步异常后继继续；
4. failed Future 后继继续；
5. null Future 契约错误；
6. 同步完成 Future exactly-once；
7. queue timeout 与 acquire 竞态；
8. WAITING cancel；
9. ACQUIRED cancel 不提前放行；
10. per-key/global overflow；
11. close/drain；
12. 旧代 completion 不删新 cell；
13. 10 万动态 key 清零；
14. Context、MDC、OTel、scope 不串线；
15. Actor 等待 K 时仍处理非 K 消息；
16. （v2）无竞争路径不分配 Waiter、不注册 timer（用 `vertx` mock / `TestVertx` 计数 `setTimer` 调用为 0）；
17. （v2）`ActorLocalKeyedLock` 跨 Context 调用抛 `IllegalStateException`；
18. （v2.1）action 同步栈内对同 key 再 `execute` 抛 `AsyncLockReentryException`；VIRTUAL_THREAD Actor 中持有者 `await` 期间
    另一条消息对同 key `execute` **正常排队不抛**；EVENT_LOOP Actor 中 action 返回 pending Future 后另一条消息同样正常排队；
    经 Scope 层的同分支嵌套 depth+1 不排队；
19. （v2）契约测试对 `ActorLocalKeyedLock` / `ConcurrentKeyedLock` 参数化运行，两者语义一致；
20. （v2）EVENT_LOOP Actor 内 `execute(...).compose(...)` 正确；`Future.await` 抛 Vert.x `IllegalStateException`（回归防线）；
21. （v2）`hold-warn-millis` 超时记 `lock.hold.slow` 且不影响交接。

### 20.2 Owner 状态机

1. FREE→HELD_LOCAL→FREE；
2. RESERVED 发送失败回滚；
3. REMOTE_ACTIVE 时 Owner 本地写被拒；
4. 同 scope fan-out 串行；
5. 不同 scope 排队；
6. 迟到 ACK 不修改新 scope；
7. timeout 进入 ORPHANED；
8. permit expiry 后正确收敛；
9. maxHold；
10. shutdown drain；
11. nested transfer/resume；
12. 错误 parentPermit 被拒；
13. （v2）非 FREE 时 `ActorRegistry` 触发 SIZE/EXPIRED 淘汰，Owner 不被 undeploy；全 FREE 后可淘汰；
14. （v2）pin 数超 `max-pinned-per-process`，新 root scope 被拒且记 `lock.owner.pin.rejected`；
15. （v2）`drainLockScopes` 在 REMOTE_ACTIVE 等待回包后才让 `stop()` 继续；超 `drainTimeout` 转 ORPHANED 并放行 `stop()`；
16. （v2）ORPHANED 自动收敛：`ACTOR_EPOCH` namespace 到 `validUntil + skew` 自动 FREE；`NONE` namespace 转 RECONCILE 且不放行。

### 20.3 Permit 与安全

- payload 任一 bit 修改失败；
- 过期、未来时间、错误 audience；
- target server/type/method 不匹配；
- keyDigest 不匹配；
- active/previous secret 轮换；
- 未知 key id；
- 超长/乱码 header；
- 外部入口剥离；
- 同 permit 同节点重试只执行一次；
- 同 permit 换节点失败；
- traceId 相同但无 permit 不能重入；
- capability/scope/业务 key 日志脱敏。

### 20.4 跨进程

两种测试形态（v2）：

- **CI 默认**：同一 JVM 内启动两个独立 `Vertx` 实例 + 两个 `GrpcServer`（不同端口），各自装配独立的 `LockScopeRuntime` /
  `PermitInbox` / `CapabilitySigner`，走真实 gRPC 与 header 编解码；进程内不共享任何 lock 状态对象（用 ArchUnit-free 的
  运行期断言：两侧 `LockScopeRuntime` identity 不同）。秒级完成，覆盖协议正确性；
- **夜间**：真双 JVM（`benchmark` 模块脚本拉起两个 game 进程 + 一个 chat 进程），叠加 `kill -9` / `tc netem` 分区 /
  `jcmd Thread.print` 长暂停注入，覆盖故障语义（§17）。

用例（两种形态共用）：

1. Owner A 发 permit 给 B；
2. B 执行时 A 不得进入同 key；
3. B 回包后 A 恢复；
4. A 同时调用 B/C，实际 section 串行；
5. B 超时但仍运行，A 进入 ORPHANED；
6. 网络重试不重复执行业务；
7. B→C transfer 时 B 写权限暂停；
8. 错误 Owner/epoch 返回 MOVED/STALE；
9. cast/broadcast under scope 被拒；
10. 不同 key/不同 Owner 并行；
11. （v2.1）`scope.call`（默认）出站只多一个 `x-lock-scope`，无 `x-lock-capability`；不在 scope 内的普通 RPC 与基线字节级一致（无 `x-lock-*`）；
12. （v2）`callWithWriteAuthority` 在非 Owner 进程调用抛 `NotOwnerException`，不做远程申请；
13. （v2）类型化 bind 路径与反射回退路径对同一 header 得到相同 `LockScopeContext` / 相同拒绝码；
14. （v2）`lock.role = DISABLED` 的进程收到带 capability **或** hint 的请求 fail closed / 剥离；`VERIFY_ONLY` 可验签但 `issuePermit` 抛错；
15. （v2）Coordinator 根命令定点到 Owner 进程后在 `LockCoordinatorActor` mailbox 内执行，全程 0 次锁控制 RPC（用 gRPC 拦截器计数断言）；
16. （v2.1）**回调重入**：A 持有 K 并 `scope.call(B)`，B 回调 A 要 K → 回调带 `[1]`，A 判为后代 → 放行，整链不超时；
    对照组去掉 `x-lock-scope` → 回调排队 → 以 `queueTimeout` 失败（证明提示是必要的，而不是碰巧通过）；
17. （v2.1）**兄弟排队**：A `scope.parallel(call(B), call(C))`，B、C 都回调 A 写 K → A 上观察到严格串行（B 段结束前 C 不进入），
    最终 K 的两次修改都生效且顺序确定；
18. （v2.1）**未 fork 的并发分支**：直接 `CompositeFuture.all(scope.call(B), scope.call(C))` → `ConcurrentBranchException`；
19. （v2.1）**hint 伪造/损坏/陈旧**：伪造 scopeId 不匹配任何持有者 → 排队；截断 base64 → `lock.hint.malformed` +1，请求正常排队执行；
    scope 关闭后重放旧 hint → 排队，不放行；
20. （v2.1）hint 与 capability 的 scopeId 不一致 → Provider fail closed，`lock.capability.rejected{reason=SCOPE_MISMATCH}`。

### 20.5 Fencing

Natural Actor：

```text
Actor A epoch=100 暂停
Actor B 激活并取得 epoch=101
B 写成功
A 恢复写入
→ A 必须被 Mongo 拒绝
```

（v2）激活代际具体用例：

1. `PlayerActivationService.loadSnapshot` 一次 `findOneAndUpdate` 返回含新 `ownerEpoch` 的完整快照；并发两进程激活得到 N / N+1；
2. 持 N 的 Actor 首个 `saveDataIncrementalAsync` flush → `BulkUpsertAggregator` `matchedCount` 少 1 → 逐条复核定位 → `FenceRejectionListener`
   → Actor 记 `lock.actor.epoch.stale` → 拒绝新命令返回 `PLAYER_MIGRATED` → 自卸载；**不**重新 `$inc`；
3. 持 N 的 Actor `saveNow`（单条 request/reply）→ 直接拿到 `FencedWriteResult(EPOCH_STALE)`，同上处理；
4. fence 拒绝的 op **不出现**在 `BulkUpsertFailureStore`；
5. 创角 insert 路径不带 epoch 条件且成功；
6. `$currentDate` + `$expr $$NOW` 的 lease acquire 在 lease 未过期时 `matchedCount=0`、过期后成功，且不依赖测试机时钟（用 Mongo 服务端时间偏移验证）。

Store-Anchored：

```text
scope A epoch=200 lease 过期
scope B acquire 得 epoch=201
B 写成功
A/旧远端迟到写入
→ 必须拒绝
```

同 epoch permit：

```text
permit 10 过期/暂停
permit 11 生效并写入
permit 10 恢复
→ 必须拒绝
```

### 20.6 Shard 控制面（v2.1：STATIC）

1. shard 单 Owner：静态表校验拒绝范围重叠 / 缺口 / 未知 serverId（启动失败，错误信息指出冲突行）；
2. `ownerEpoch` 单调增长：同一 shard 连续重启 3 次，`lockshard` 文档 epoch 严格 +1；
3. 双活兜底：两进程绕过校验配同一 shard → 低 epoch 者首个 fenced 写 `matchedCount=0` → 该 shard Actor 自我停止 + `lock.owner.epoch.stale`；
4. 路由表陈旧：请求到达非 Owner → `MOVED`（附表版本号）→ 调用方重读表后重试一次成功；
5. DRAINING 不接受新 scope；drain 超时后剩余 scope 转 ORPHANED 并记日志；
6. 分片迁移全流程（§6.4）：改表 → Drain → 新 Owner 启动 → 期间无双写、无丢命令（幂等键重试）；
7. 路由表热更：SIGHUP / GM 指令后新表生效，`coordinator-shard-count` 变更被拒绝；
8. 锁子系统对 etcd 的请求数在全部用例中 = 0（jetcd client 拦截器计数）。

`EtcdLockOwnerDirectory` 的用例（lease 共享、自动接管、etcd 不可用禁止接管、leader 切换、watch 对账）随附录 A 实施时补充。

### 20.7 幂等与重试

- 第一次 RPC timeout 但服务端成功；
- retry 使用同业务幂等键；
- PermitInbox 返回同一结果；
- 新 scope 重试不重复业务副作用；
- fence reject 与 duplicate 返回不同状态；
- UNKNOWN 进入对账，不生成新幂等键。

---

## 21. 验收标准

### 21.1 Actor 安全

- 竞争路径无 `ReentrantLock.lock`、monitor wait、sleep、busy loop；
- Actor 等锁时后续非冲突任务可执行；
- action Future 未完成前不交接；
- 普通 EventLoop 不调用 await；
- 虚拟线程只使用 Vert.x Future await。

### 21.2 跨进程顺序

- 每个 key 只有唯一 Owner；
- 非 Owner 永不本地兜底 acquire；
- 一个 scope 同时只有一个 active permit；
- fan-out 默认串行；
- timeout 不提前释放；
- duplicate permit 不重复执行。

### 21.3 性能

- 锁子系统全程零 etcd 请求（热路径与控制面，v2.1）；
- Coordinator 控制面外部访问只有 Actor 启动时每 shard 1 次 Mongo `findOneAndUpdate`；
- `scope.call` 相对基线 RPC 的 P99 增量 < 20 μs；
- 本地锁达到第 18.3 节基准；
- 24 小时无内存和状态泄漏。

### 21.4 强一致

- 关键资产使用 Actor epoch 或 Store-Anchored lease；
- 最终存储原子校验 ownerEpoch、permitSeq、lease/version；
- 旧 Actor、旧 scope、旧 permit 的迟到写全部拒绝；
- RPC 重试有业务幂等键；
- 无 fence 的路径不得标记为 STRONG。

### 21.5 工程质量

- `mvn -pl common,transport,api,game -am test` 通过；
- ArchUnit/processor 测试通过；
- Metrics 全部枚举化；
- EventBus 地址经枚举，处理器用 `@Subscribe`；
- `BaseVerticle` 新子类以 Actor 结尾；
- `playmore.rpc` 生成物不手改；
- 无 transport→api 反向依赖。

---

## 22. 发布与回滚

### 22.1 发布

1. P0/P1 合入，先解决本地 Actor 阻塞；
2. 启用一个 PlayerActor pilot，仅记录 scope/permit 指标；
3. 加入 Actor activation epoch 或 Store-Anchored 字段，先双写不拒绝；
4. 开启 fence reject；
5. 开启单个下游 CALL permit；
6. 开启 fan-out 排队；
7. 完成 kill -9、长暂停、RPC timeout 演练；
8. 再扩展到其他 namespace；
9. 最后才启用通用 Coordinator shard。

### 22.2 回滚

- 关闭新 scope，不中断 active scope；
- drain 或进入 ORPHANED 对账；
- fence 字段保留，不回滚删除；
- 已上线 fence filter 后，不懂 epoch 的旧版本不得直接恢复流量；
- capability previous key 保留超过最大 permit TTL 和网络窗口；
- shard owner 迁移必须先 DRAINING 再交接；
- 禁止从 Owner-Coordinated 瞬间降级为“任意进程本地加锁”。

---

## 23. 实施顺序与完成定义

### P0：问题复现和规则

完成：Actor blocking lock 复现稳定，静态规则能拦截回流。

### P1：本地异步锁

完成：FIFO、Future 生命周期、超时取消、背压清理和 Actor 集成测试通过。此阶段解决“后续任务停止不前”。

### P2：PlayerActor Owner Scope + 激活代际

完成：一个明确玩家业务由 PlayerActor 本地状态协调，scope 生命周期正确，无 etcd 热路径；
`PlayerActivationService.loadSnapshot` 一次往返完成「读快照 + `$inc ownerEpoch`」，PlayerActor 全部存档写带 epoch 条件，
Owner pin / stop-drain 生效（两进程同 roleId 激活 → 旧代际首个写被拒 → 自我停止，测试可复现）。

### P3：Permit 和跨进程传播

完成：一个 Owner→叶子服务 `callWithWriteAuthority` 可安全继续同 scope；permit 目标绑定、HMAC、重复抑制、timeout ORPHANED
全部通过；`scope.call`（默认）只多一个未签名 `x-lock-scope`，不在 scope 内的 RPC 与基线字节级一致；
（v2.1）§20.4 第 16～20 项通过：回调重入放行、兄弟分支排队、未 fork 并发分支 fail-fast、hint 伪造/损坏/陈旧均不放行；
同 scope fan-out 在 Owner permit 队列串行。

### P4：通用 Coordinator 分片 Owner

完成：固定 shard、`LockOwnerDirectory` STATIC 实现（启动期校验 + 热更）、`ShardEpochStore` Mongo 分片代际、
根命令定点路由到 Owner mailbox、MOVED / OWNER_DRAINING、drain 与 §6.4 迁移流程测试通过；热路径 0 次锁控制 RPC；
锁子系统对 etcd 请求数 = 0；`LockCoordinatorArchTest` 断言 `api.lock..` 不依赖 `io.etcd..`。
（`EtcdLockOwnerDirectory` 自动 failover 为附录 A 后置可选，不在本阶段完成定义内。）

### P5：存储 Fencing

完成：旧 Actor/旧 scope/旧 permit 的迟到写被权威存储 100% 拒绝；`BulkUpsertAggregator` 的 fence 拒绝可观察、不进 WAL。

### P6：嵌套 Transfer（可选）

完成：如业务需要，完成 B→C baton transfer 并通过 §20.2 第 11～12 项；否则维持 `NestedLockDelegationException` fail-fast。

### P7：遗留清理

完成：删除 `LockHandler`/`LockComponent`，保持 `BaseLockHandler` 删除，架构规则阻止 blocking lock 回流。

### P8：`CoroutineLock` 边界固化

完成：`CoroutineLock` 仅存在于非 Actor 基础设施代码，ArchUnit 与 `SuspensionCheckProcessor` 双重阻止其回流到 Actor / Handler / 虚拟执行域。

**阶段依赖**：P0 → P1 → P2 → P3 → {P4, P5 可并行} → P6（可选）→ P7 → P8。P1 结束即消除本次「Actor 后续任务停止不前」的直接原因；
P2 结束即建立 Owner 语义；P3 结束即具备跨进程安全；P5 结束即具备故障下的最终正确性。

---

## 24. 开发检查单

### 开发前

- [ ] 资源是否已有 Natural Actor Owner？
- [ ] 是否真的需要跨进程锁，而不是把最终修改路由回 Owner？
- [ ] 唯一 lock key 和 namespace 是什么？
- [ ] 权威存储是什么？
- [ ] 业务幂等键是什么？
- [ ] 是否可能 fan-out、retry、hedging、cast？
- [ ] 写入端能否原子校验 epoch/permit/version？

### 编码时

- [ ] 不使用 blocking lock 等待；
- [ ] （v2）远端调用默认 `scope.call`；只有远端会写**本 key** 的权威资产才 `callWithWriteAuthority`；
- [ ] （v2.1）并行分支一律经 `scope.parallel(...)` fork，不直接 `CompositeFuture.all(scope.call(...), scope.call(...))`；
- [ ] （v2.1）不把 `mode = HINT_ONLY` 的 context 当作写权限 —— 需要写就显式 `callWithWriteAuthority`；
- [ ] （v2）Actor 内用 `actorLocks()`（`ActorLocalKeyedLock`）；虚拟执行域 / 非 Actor 用 `ConcurrentKeyedLock`；EVENT_LOOP Actor 只用 `compose` 形态；
- [ ] （v2）新 `LockNamespace` 先写进 `lock.conf` 的 `namespaces {}`，再在模块枚举里实现；
- [ ] 非 Owner 不本地兜底 acquire；
- [ ] 不使用 traceId 作为 owner；
- [ ] 不手拼 lock header；
- [ ] action Future 完成后才交接；
- [ ] 同 scope 同时只有一个 active permit；
- [ ] timeout 进入 UNKNOWN/ORPHANED，而不是假释放；
- [ ] DAO 显式接收 fencing token；
- [ ] 动态 key 不进入 metrics；
- [ ] 所有状态转换使用 identity+expected-state CAS/Actor 串行语义。

### 上线前

- [ ] Actor 阻塞复现测试转绿；
- [ ] 两 JVM permit 测试通过；
- [ ] fan-out 测试通过；
- [ ] kill -9/长暂停/failover fencing 测试通过；
- [ ] （v2.1）回调重入 / 兄弟排队 / hint 伪造三组用例通过；
- [ ] （v2.1）锁子系统 etcd 请求数 = 0；`static-shards` 通过启动期校验且已分发到全部进程；
- [ ] 24 小时泄漏测试通过；
- [ ] 告警、看板、UNKNOWN 对账就绪；
- [ ] 回滚版本理解 fence 字段。

---

## 25. 最终推荐

当前项目按以下顺序选型：

1. 玩家状态优先依赖现有 `PlayerActor` 的唯一 Owner；
2. Actor 内需要跨 await 保持顺序时使用 `AsyncKeyedLock`（Actor 本地版；虚拟执行域用并发版）；mailbox 已能保证的顺序不再加锁；
3. 跨进程时由 Owner 根据本地锁状态和 `lockScopeId` **在本地**发放一次性 permit；Coordinator 模式把整条命令定点路由到 Owner 进程执行，热路径 0 次锁控制 RPC；
4. 处于 scope 内的远端调用默认携带未签名的 `scopeId + branchPath` 重入提示（`scope.call`），下游本地锁与回调到 Owner 的请求据此识别同一流程的后代分支；只有显式 `callWithWriteAuthority` 才携带签名 permit 并串行；
5. 接收进程只能消费 permit，不能自行成为同 key Owner；
6. 同 scope 写权限 fan-out 由 Owner 的 permit 队列串行；同 scope 兄弟分支在任何本地锁上互相排队（branchPath 祖先规则，§5.7）；
7. 玩家故障接管使用 Actor activation epoch（`loadSnapshot` 一次 `findOneAndUpdate $inc`，Owner 非 FREE 时 pin、`stop()` 前 drain）；其他关键资产使用 Store-Anchored lease/CAS；
8. 锁子系统零 etcd 依赖：Owner 由路由决定（roleId 一致性哈希 / 静态分片表）；分片自动 failover 的 etcd 目录实现为后置可选（附录 A）；
9. 最终正确性由 `ownerEpoch + permitSeq + lease/version + 幂等键` 在权威写入端保证，且拒绝必须**可观察**（bulk 路径核对 `matchedCount`，不进 WAL）；
10. `LockNamespace` / `CapabilitySigner` / `LockOwnerDirectory` / `FencedWriteStore` 四个 SPI 是扩展面，业务代码只依赖接口。

该方案保留了用户提出的“依据当前进程锁状态和 `lockScopeId` 判断是否可以继续”的高性能方向，同时补齐唯一 Owner、并行 fan-out、进程失效、迟到写入和安全传播等必要条件。

---

## 附录 A. 后置可选：etcd 分片 Owner 自动 failover 目录（`EtcdLockOwnerDirectory`）

> v2.1 起不在 P0～P8 范围内。只有当「分片 Owner 进程宕机后需要**无人工介入**自动接管」成为真实需求时才实施；
> 在此之前分片迁移按 §6.4 的运维流程执行。接口 `LockOwnerDirectory` 已在 P4 预留，本附录实现不改任何调用方代码。

### A.1 定位

- 仅替换 `owner-directory.mode = "STATIC"` 的**路由表来源**：shard → ownerServerId 从静态配置变为 etcd 目录 + watch；
- **不**替换 §6.3 的 Mongo 分片代际：`ownerEpoch` 仍由 `lockshard` 集合 `$inc` 得到，etcd 只回答「谁是 Owner」，
  不回答「哪一代」。这样 etcd 故障不影响 fence 正确性，只影响自动接管；
- 业务热路径仍然只读本地目录缓存，0 次 etcd 访问；
- 位于 `transport` 模块（core / api 禁止依赖 etcd，§3）。

### A.2 Claim

```text
{namespace}/lock-coordinator/v1/shards/{shardId} → ownerRecord（ownerServerId / ownerInstanceId / state）
```

- 绑定 `EtcdServiceRegistry` 已有的进程级 lease（多一个 key，不多一条 lease；keepalive 数不变）；
- `Txn: version(shardKey)==0 → put(ownerRecord, processLease)`；claim 成功且本地 lease 健康后才部署 `LockCoordinatorActor`，
  Actor 启动时照常做 §6.3 的 Mongo `$inc`；
- 目录 watch 复用 `EtcdServiceRegistry` 的重连/重放循环，更新本地缓存并触发 `LockOwnerDirectory.onChange`；
- 非 Owner 收到请求返回 `MOVED`；Owner 进入 DRAINING 后停止新 scope，完成或终止现有 scope，再释放 claim。

### A.3 故障语义

| 场景 | 处理 |
|---|---|
| etcd 不可用、现有 Owner 健康 | 现有 Owner 继续服务（路由缓存有效）；不允许任何新 claim |
| etcd 不可用、需要接管 | 禁止接管，分片 fail closed；不能凭本地旧状态自认 Owner |
| lease 过期（Owner 进程假死后恢复） | 旧 Owner 发现 lease 丢失 → 立即转 DRAINING → 拒绝新 scope；其迟到写由 Mongo epoch fence 拒绝 |
| 双 claim 竞争 | etcd Txn 保证只有一个成功；失败方不部署 Actor |

### A.4 验收

- claim KV 数 = shard 数，keepalive 数 = 进程数，watch 数 ≈ 进程数；业务 QPS 增长不增加任何一项；
- kill -9 Owner 进程后，接管延迟 ≤ lease TTL + 部署时间；接管期间旧 Owner 的所有 fenced 写拒绝率 100%；
- etcd 整体不可用 30 分钟：现有 Owner 业务不受影响，仅「自动接管」能力丢失并告警。
