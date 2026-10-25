# Playmore 项目改造记录

> 本文档为改造日志的索引。详细内容已按主题拆分到 `docs/refactor/` 目录下。

---

## 改造日志索引

| 序号 | 文件 | 主题 | 状态 |
|:----:|------|------|:----:|
| 01 | [01-spring-to-guice.md](docs/refactor/01-spring-to-guice.md) | Spring Boot + Dubbo → Guice + Vert.x（DI 容器、配置管理、@AutoBind 自动扫描） | ✅ |
| 02 | [02-cluster-messaging.md](docs/refactor/02-cluster-messaging.md) | 集群消息消费者、优雅停服 GracefulShutdown、EventBus 事件归并 | ✅ |
| 03 | [03-infinispan-upgrade.md](docs/refactor/03-infinispan-upgrade.md) | Infinispan 13→14→15 集群升级（JDK 25 兼容性） | ✅ |
| 04 | [04-mongodb-migration.md](docs/refactor/04-mongodb-migration.md) | MySQL + MyBatis-Plus → MongoDB（vertx-mongo-client）全量迁移 | ✅ |
| 05 | [05-metrics-and-error-codes.md](docs/refactor/05-metrics-and-error-codes.md) | 监控指标框架（vertx-micrometer-metrics）& 统一错误码体系 | ✅ |
| 06 | [06-eventbus-to-grpc.md](docs/refactor/06-eventbus-to-grpc.md) | Vert.x EventBus 集群通讯 → gRPC + etcd 重构 | ✅ |
| 07 | [07-group-and-hot-reload.md](docs/refactor/07-group-and-hot-reload.md) | Group 分组/环境隔离 + etcd 配置热更新 | ✅ |
| 10 | [10-distributed-tracing.md](docs/refactor/10-distributed-tracing.md) | 分布式链路追踪（gRPC Metadata + RpcRequest.trace_id 双通道传播） | ✅ |
| 11 | [11-opentelemetry-tracing.md](docs/refactor/11-opentelemetry-tracing.md) | OpenTelemetry 分布式追踪（OTel SDK + Jaeger，完整 Span 树 + 可视化） | ✅ |
| 12 | [12-traceid-eventbus-headers.md](docs/refactor/12-traceid-eventbus-headers.md) | traceId 传播从 RpcRequest.trace_id 迁移到 EventBus Headers（proto 不再承载传输层元数据） | ✅ |
| 15 | [15-actor-scope-isolation.md](docs/refactor/15-actor-scope-isolation.md) | Actor 作用域隔离（playerservice / globalservice / shared 三分包 + 编译期强制） | ✅ |
| 16 | — | PlayerActor 整棵树硬迁至 playerservice + etcd Watch 三处 onError 自动重连加固 | ✅ |
| 18 | [18-logutil-removal.md](docs/refactor/18-logutil-removal.md) | 日志框架改造：删除 LogUtil → SLF4J → Log4j2 原生 API（GC-free + Lambda 延迟求值） | ✅ |
| 19 | [19-vertx5-upgrade.md](docs/refactor/19-vertx5-upgrade.md) | Vert.x 4.5.23 → 5.0.10 升级（Context API 清晰化 + 虚拟线程原生支持） | ✅ |
| 20 | [20-jvm-memory-estimation.md](docs/refactor/20-jvm-memory-estimation.md) | JVM 内存评估与业务级内存监控（MemoryMetricsRegistrar + JvmMemoryEstimator） | ✅ |
| 21 | [21-mapdb-wal-backup.md](docs/refactor/21-mapdb-wal-backup.md) | MapDB + WAL 数据备份与恢复机制（本地 WAL + MapDB 备份 + 全量 Dump + 启动恢复） | ✅ |
| 30 | — | gRPC 框架迭代升级：(A1) GatewayMessage/BatchGatewayMessage 回包语义清晰化 + (A2) Provider 业务接口化 | ✅ |
| 31 | [31-account-login-flow.md](docs/refactor/31-account-login-flow.md) | 账号服与登录流程闭环（account 模块 + begingame/rolelogin + Caffeine PlayerManager + Redis 公共缓存 + playerId 含区服 id） | ✅ |
| 32 | [32-db-write-reliability-observability.md](docs/refactor/32-db-write-reliability-observability.md) | 玩家数据层三件套：高频存档 bulkWrite 微批合并 + saveNow 事务性存档（修复增量丢失）+ 存档/恢复全链路可观测 | ✅ |
| 34 | [34-subscribe-codegen.md](docs/refactor/34-subscribe-codegen.md) | `@Subscribe`/`@ExternalSubscribe` 方法发现从运行时反射迁至编译期生成 `$$SubscribeDispatcher` | 🚧 |
| 35 | [35-eventbus-actor-domain-split.md](docs/refactor/35-eventbus-actor-domain-split.md) | EventBus 事件按 Actor 域重构：`InternalAddress`/`BroadcastAddress` marker 判据 + 删除 `GameEvent` + 每域独立归并入口 + 清理 `BaseVerticle` 反射回退层 | ✅ |
| 36 | [36-source-hotfix-automation.md](docs/refactor/36-source-hotfix-automation.md) | 源码级自动化热更：`.java` 投放固定目录 → 进程内内存编译（`InMemoryJavaCompiler`）→ Agent/子类自动路由 → processed/failed 归档；修复降级重读 codeSource bug；`get{Service}()` + setter repoint 使 `@ExternalSubscribe` 服务子类热更生效 | ✅ |
| 37 | — | 注解处理器拆分为独立子模块 `playmore_processor`：解决 api 模块内 processor 无法自举（`MongoDbActor` 未生成 `$$SubscribeDispatcher`）；4 个 processor（`SubscribeCodegenProcessor` / `ExternalSubscribeProcessor` / `EventBusPayloadProcessor` / `ScopeIsolationProcessor`）迁移到 `org.playmore.processor` 包 | ✅ |
| 41 | [protocol-id-codegen.md](docs/requirements/protocol-id-codegen.md) | 协议 ID（cmdId）端到端生成：proto 后缀推导 + registry 账本 + `*Cmd.java` / `ProtocolMessages` / catalog 生成 + `@CmdHandler` 一致性校验 | ✅ |
| 43 | [module-split-payload-and-grpc-refactor.md](docs/requirements/module-split-payload-and-grpc-refactor.md) | 模块三分（core/transport/api）+ EventBus 载荷白名单 + gRPC 接口清晰化 + 退役 VertxGrpcStubRunner。已完成 S1（删 gRPC 死代码/别名包/旧生成器；`GrpcHandlerRegistrar` 空 SPI 删除；`api.metrics.MetricsManager` 拆分：记录门面下沉 `common.metrics.MetricsManager` + 装配器 `VertxMetricsBootstrap`）+ S2（`SubscribeCodegenProcessor` 载荷白名单编译期硬约束；Hotfix/Groovy 6 方法直传 proto 消灭 Base64+JSON 转换链；`MongoDbActor` 3 处去 `Object`：OPERATE→Boolean ACK / QUERY→JsonObject 包装 / BATCH→Integer）+ S3（后缀词表落地：生成骨架 `*ProviderImpl` → `*Provider`，生成器/3 个生成物/3 个 transport.conf/注释引用同步）+ S3.5（议题四：退役 `VertxGrpcStubRunner`，换用 `io.github.ascopes:protobuf-maven-plugin:5.1.8`，JVM 插件在 JVM 内运行不产生 wrapper exe；25 个 Vert.x stub 从源码树移入 `target/`（与基线 diff 24/25 逐字节一致，RpcHotfixService 仅多无用 import）；删除 `proto-include` 11 个手工 wkt 副本（新插件自动发现）；`common/pom.xml` 构建段收敛为 1 插件 1 execution；`generate.bat` 清理 8 处配套） | 🚧 |
| 44 | — | 六项可靠性/可观测性收口（P0-P5）：①热点广播断点续传（观察者快照+游标，批次截断不再丢 delta）；③邮箱溢出丢弃看门狗（`MailboxDiscardWatchdog` 采样 `eventbus.discarded` + EB_ADDRESS 归因/Match 别名收敛）；④bulkUpsert 失败 WAL（`BulkUpsertFailureStore` JSONL 落盘+顺序回放+临界水位只读保护/CRITICAL）+ 乐观版本条件更新；⑤环境隔离（`EnvironmentGuard` 生产守卫 + `application-release.conf` 密钥 `${?ENV}` 注入 + etcd namespace 环境后缀）+ 网关轻量化增强（出向合帧器/流式多帧入口/WS PING/热路径日志降级/http2 池显式配置）+ Game 侧出向带宽治理（`OutboundLoadGovernor` EWMA 速率 60% 水位降 L3/热点周期）+ 持久化看板补齐（dirty age/WAL bytes/age/bulk batch size gauge） | ✅ |
| 45 | [45-chat-private-blacklist-full-stack-plan.md](docs/refactor/45-chat-private-blacklist-full-stack-plan.md) | 私聊黑名单全栈（P0~P5）：协议 4 条（ChatBlockRq/Rs、ChatBlockListRq/Rs，6011~6014）+ 内部 RPC `Block`/`BlockList` + account consumer `AccountToChat`；chat 侧 Mongo `chat_block` 权威（一玩家一文档、`$inc v` 版本）+ Redis Hash `chat:blk:` 版本化缓存（三段 Lua：check/write/fill，墓碑防脏读）+ `ChatBlockStore`/`ChatBlockService` + `BlockGuard` 修正（仅私聊、fail-open 可配）；game 侧 `ChatBlockHandler`/`ChatBlockListHandler`（PlayerActor 串行 + 内存限流）；h5 前端 `PlayerActionMenu`/`BlockListPanel` + store/session 扩展；gm-admin 页面 + account `/chat-block/*`（HMAC+CIDR 独立密钥）。**后置收口：错误码全栈统一 GameError**（成功恒 200）：chat pipeline String 拒绝码与 0~9/0~6 小码全部退役（`Verdict`/`PublishOutcome` 改 GameError，删 `toClientCode` 双份映射，修复 game 限流 8001 vs chat 限流 3 两套码不一致 bug）；GameError 补 chat 段 8003~8014；前端新增 `net/errors.ts`（码表+文案）+ 全局自动消失 toast（`stores/toast.ts`，非 200 错误码统一弹提示）；gm-admin 判断同步 200/8012 | ✅ |
| 47 | [47-rpc-virtual-thread-execution-domain-plan.md](docs/refactor/47-rpc-virtual-thread-execution-domain-plan.md) | RPC Provider 虚拟线程执行域（裁决版：跳转决策在业务 Provider，不在代理层）：代理层 `ProviderFutureProxyFactory` 恢复 EventLoop 直调契约方法（game 的 PlayerEvent 分发等既有路径零额外跳转）；新增 `transport/.../grpc/execution/` 执行域原语（`RpcVirtualExecutionDomain` thread-per-task 虚拟线程池（`Thread.ofVirtual`，无 Verticle 载体）+ 两级有界准入 max-active/max-queued + queue-wait 超时拒绝 + 停机 draining；`execute(service, method, Callable, busySupplier)` 高层 API：入口捕获 OTel/MDC 快照 → 虚拟线程恢复执行（`RpcExecutionContext` + `requireVirtual()` 断言）→ Future 完成显式派发回调用线程 Vert.x Context（4.5 Promise 不绑 context，回包必须回 EventLoop）；拒绝回业务自构造的 `SERVER_IS_BUSY(106)` 响应）；chat 侧 `ChatVirtualExecutionComponent`（components.conf 登记，先于 gRPC bind 启动、逆序停机 draining）+ `api/.../rpc/VirtualRpcExecutor` 执行模式收口（对标 RpcCmdExecutor 定位：绑定域/服务名/超载码，`call(method, body, responseType)` 一行完成抛入虚拟线程 + requireVirtual 断言 + busy 响应按响应类型反射预构造缓存，`ChatMessageSinkImpl` 6 个强类型方法业务体直写、cast/call 等无 await 直通保持 EventLoop）；`RpcMetric` 执行域 5 指标；`currentTraceId/currentOtelContext` 优先读 OTel ThreadLocal（虚拟线程路径）；21 个执行域单测（域 15 + 执行器 6：虚拟线程 thread-per-task 断言/execute API/边界/超时/停机/ThreadLocal 隔离/回 EventLoop 回调/busy 缓存） | ✅ |
| 48 | [48-grpc-provider-common-ingress-and-chat-sink-plan.md](docs/refactor/48-grpc-provider-common-ingress-and-chat-sink-plan.md) | gRPC Provider 通用承接入口 + 命名路由绑定最终 target（P0~P4/P6，P5 login 按 §10.4 保守分支保留 EventBus）：P0 修 Sink 正确性缺口（chat 空 cast 吞 `EVENT_BUS_FORWARD_RQ` / 未知 cmd call 伪成功）→ 新增 `AbstractRpcCommandSink` final 公共入口（cast/call 统一走 `RpcCmdRouter`，子类不可绕过），`Game/ChatMessageSinkImpl` 继承收敛；P1 抽冻结 `RpcHandlerBinding`（rqCmd/rsCmd/handlerName/handlerType/factory/rqParser/callCapable + `create(request)` 统一 Handler 构造规则），`RpcCmdExecutor` 双入口（`execute(binding, request, actor)` 显式 Actor + `execute(envelope)` EventBus 兼容经 `BindingResolver`，信封 rsCmd 漂移以 binding 为准），`HandlerFactory` SPI 收敛为 `BindingResolver`；P2 route 绑定最终 target（`HandlerRoute` 接口改 `bind(binding)→RpcDispatchTarget` 启动期工厂语义，`SimpleHandlerRoute`/`CmdHandlerTarget` 替换为 `EventBusHandlerRoute`+`EventBusCmdHandlerTarget`，`CmdDispatchTable.Builder.handler(rqCmd, handlerName, target)` 不感知 target 类型，Router 运行期零 target 类型分支零字符串查路由）；P3 新增 `VirtualCmdHandlerTarget`（EventLoop 只提交不运行、Handler 虚拟线程创建执行、call 超载回预构造 busy 响应、cast immediate reject 同步抛 `RpcDispatchRejectedException`）+ `RpcSubmission` 准入返回（`submit` 区分 STARTED/QUEUED/REJECTED_*）+ `RpcExecutionSettings.load(basePath)` 业务域独立容量；P4 ops 迁移虚拟执行域（`GameRpcVirtualExecutionComponent` game-ops 域 + `GameHandlerRoutes.ops(domain)` VirtualHandlerRoute + `CircuitStateSyncHandler implements ActorIndependentRpcHandler`，删除 `OpsActor`/`OpsVerticleDeployer`/`OpsComponent`/`OpsEvent`/`Subscribe.opsEvent`/`EventBusEntry.OPS_INTERNAL_EVENT` 壳与事件）；P6 ArchUnit 上锁（`VirtualHandlerArchTest`：ops 路由 handler 必须 Actor 无关、不得依赖 PlayerActor/调 `VertxUtil.actor()`、EventBus target 与虚拟域物理隔离、Sink 不得直调 RpcCmdExecutor）+ `RpcMetric` 收编 Router 裸字符串指标（`ROUTER_UNKNOWN_CMD`/`ROUTER_UNKNOWN_CLOSE_STATUS`）+ `AbstractRpcDispatcherComponent.stop` 恢复 framework-only 表防同 JVM 重启引用旧组件 | ✅ |
| 53 | [53-jdk-style-reentrant-async-readwrite-lock-plan.md](docs/refactor/53-jdk-style-reentrant-async-readwrite-lock-plan.md) | JDK 风格协程可重入读写锁：`CoroutineLineage` + `StripedCoroutineLock` + 句柄式 `CoroutineLock`。R7 已删 `AsyncKeyedLock*` 适配层与旧阻塞式 `concurrent.CoroutineLock` / `CoroutineSync`；档 2 剩余 `AsyncLockOptions`/`Mode`/`Lane`/`Limits`/`Key` 已迁到 `CoroutineLock*`。门面现为 `lock.CoroutineLock`。**唯一行为破坏**：同 lineage 嵌套重入成功。CH 混沌仍待做 | 🚧 |
| 54 | [54-coroutine-lock-correctness-hardening-and-simplification-plan.md](docs/refactor/54-coroutine-lock-correctness-hardening-and-simplification-plan.md) | 协程锁正确性收口与策略瘦身：①同步订阅契约（`@Subscribe` 禁 Future 返回，编译期/注册期/运行期三道防线 + `HotfixActor` 迁虚拟线程）；②Hold 统一释放状态机（`AbstractCoroutineLockHold` + `UpgradeBundle` 升级闭包 + `HoldStack.mark/forceCloseFrom` 水位清扫）；③`LockAcquireDeadline` 显式等待预算（删除 queue-timeout 默认，waiter 超时收口锁状态机，R54-4/R54-5 编译期规则）；④删除 fence/owner 域（`FencePolicy`/`OwnerKind`/coordinator 全目录/`RpcLockCoordinatorService`，`fencingToken()` 恒 0，`LockFenceIssuer` SPI 预留）；⑤`LockConfig` 精简 + 遗留键 fail-fast + stop 期 drain await。R54-4 permit/capability 细化与 R54-6 基准回归留后续 | 🚧 |
| 49 | [49-chat-reliability-hardening-plan.md](docs/refactor/49-chat-reliability-hardening-plan.md) | 聊天可靠性加固（P0+P1 全量实施，P3 未做）：**D1** `ChatBroadcastRq` 加 `mid`（chat `ChatFanout` 填充）+ `ChatFanoutIndex` lane 拒绝不再静默——按 (ck, broadcastAll) 合并最大 mid 进 per-lane `hintInbox`（event-loop 写 / lane 线程 drain），`hint-flush-ms` 窗口合并一条 6303 `ChatHintNtf`，客户端 `chatGapDetector.ts`（contiguous/seen 双水位 + 1s 节流 + seenLimit 强制重同步）驱动主动补洞；**D2** per-lane per-频道 reorder buffer（`LaneState`/`ChannelState`：expectedMid + TreeMap pending + deadline；首见不判缺口 / 迟到旧 mid 丢弃计 FANOUT_DUPLICATE / 窗口超时与 pending 超限强制下发 + Hint / LRU 封顶淘汰前先发 pending；`chat.hint-mode.enabled` 一行切拉模式 B4）；**D3** 网关离线进程唯一化：新增 `GatewayOfflineHandler`（route=ops，`ActorIndependentRpcHandler`）+ `GatewayOfflineDedup`（compute 幂等窗口 30s，修同毫秒误放行）+ `GatewayOfflineNotifier`（分片 200 条/20ms 复用 `CLIENT_DISCONNECT` 下线链路）+ `ChatFanoutIndex.removeGatewayAndCollect`（一次扫描清索引 + 收集 victims，顶号安全）；删 `PlayerActor.onGatewayOffline`，`ShareEvent.GATEWAY_SERVER_OFFLINE` 墓碑；**D4** 归档 `ackAndDelete` XACK→XDEL compose 串联（修 map 包装致 XDEL fire-and-forget、lag 永不下降）；**D5** `ChatArchiveSwitch` 生产/消费双开关（排空模式 + 非法组合归一告警）+ 背压 `max-stream-len`（私聊永不跳过）；**D6** `common/.../chat/ChatKeys` 键布局唯一真相源（cell hash tag `{cN}`：发布 Lua 4 KEYS 同 slot、per-cell 归档；用户域 `{u:roleId}`；legacy 一键回滚）+ `ChatCellConfig`（Redis 指纹 `chat:cfg:cell-count` 启动期 fail-fast）；**D7** `ChatMidRepairService` mid 重建闭环（publish Lua -4 NEED_REBUILD → 单飞锁 + 三源取 max(checkpoint/stream/cold)+gap → HSETNX + epoch → 重试一次 → `CHAT_CHANNEL_REBUILDING(8015)`）+ 归档落库后 `chat_channel_meta` checkpoint（$max upsert）；**D8** `chat_plist_touch.lua` 会话 ZSET 原子 ZADD+裁剪+续期；**D9** `latestMid` 本地缓存 Caffeine 有界化；**D10** `chat_mark_read.lua` 已读水位原子钳制（零下界/单调/上界）返回 (readMid, unread) 省二次查询；**D11~D14** `ChatBlockStore` 条件更新重写（`findOneAndUpdate` 条件过滤器原子完成上限+幂等+成员变更+版本递增并返回权威文档；classifyAddMiss 竞态重试 D12；`chat_block_write.lua` v2 统一版本裁决含 clear D13；`list` 失败传播 D14）；**D15** chat 执行域显式容量（128/256/50ms + `ChatExecutionCapacityGuardTest` 守卫）；**D16** `ChatFanoutComponent` 生命周期化（startLanes/stopAccepting/stopLanes 限时 drain + interrupt + join，`chat.fanout.*` 全配置化，FANOUT_LANE_ALIVE gauge）；**B2** `chat.publish.enabled` 冻结开关接入；**B3** `ChatGuard.historyAllowed` S3 节流 + `ChatHistoryHandler` limit∈[20,50]；**B6** h5 `chatGapDetector` 全接线（ServerView hooks + chat.ts reset）。Lua × 7 重写（publish v2 / guard / mid_rebuild / unlock / mark_read / plist_touch / block_write v2）；指标 +23（ChatMetric 21 / GatewayMetric 2）；新增 28 个 L1 测试全绿（game 18 + chat 10）。上线 SOP（冻结→排空→停服→迁移→切 cell→冒烟）见 doc/49 §10。**评审修复 R1**（8 项全部核实属实）：①历史冷回源重写——`ChatHistoryRq`/`ChatHistoryReq` 加 `before_mid`（协议重新生成），history 判定矩阵：beforeMid>0 直查 Mongo `$lt` 冷路径、热态空无条件回落且 **Mongo 失败传播**（不再吞空）、有洞/首页不足补齐失败降级热页、hasMore 按查满保守 true；h5 store 增 `hasMoreByCk` + ChatPanel「加载更早」入口（beforeMid=最老 mid）；②归档降级索引错位修复——`ValidEntry(entryId, doc)` 绑对结构，degradeIfFlood 遍历绑对（脏 Entry 不再错位 ACK/XDEL 私聊）；③`.gitignore` `cache/`→`/cache/` 锚定（原裸模式误排 `api/.../cache/` 源码目录致 AsyncLoadCache 未跟踪、干净构建失败）；④mid 重建 Probe 区分 EMPTY/ERROR——checkpoint/stream 失败降级、cold 失败 fail-closed 拒绝发布（不再以 0+gap 覆盖已有频道水位）；⑤ackAndDelete 拆分——XACK 失败保留 pending 重投（原语义正确）、XACK 成功 XDEL 失败登记 `pendingXdel` 周期重删（修「永久滞留 Stream」）；⑥会话列表 Mongo 重建——归档文档加 `pr:[lo,hi]` 参与者多键索引 + `idx_chat_msg_pr_ts`，sessions() ZSET 空时 `find({pr: roleId})` 反查按 ck 聚合最新一条 ZADD 重建（chat_private_room 已退役，pr 是唯一重建源）；⑦联盟聊天维持 allianceId=0（业务数据源缺失，独立立项，代码已标注接入点）；⑧归档轮询 per-cell `inFlight` CAS 门闩（consume/reclaim 双路径，drainEntry 完成回调复位，防慢 Redis 下同 cell 并发读放大）。验证：干净构建（clean test）五模块编译全过；chat 10/10、game 新增测试全绿；game 全量 3F+13E 为既有 VertxHolder 静态依赖问题（与修复前完全一致，无新增回归）。**二轮评审修复 R2**（8 项）：①P0 干净构建——`AsyncLoadCache.java` 已 git add 入索引（恢复版本控制），全仓 ignore 误伤排查确认无其他源码遗漏，`mvn clean test` chat/game 编译通过；②会话重建同步重建 meta（只重建 ZSET 会让二次查询 buildView 全跳过）；③aggregation 替代扫描（`$match pr → $sort ts → $group ck first → $limit`，高频会话不再挤占窗口漏会话）；④旧数据回填——doc/49 §12.5.1 幂等迁移脚本（`pr:{$exists:false}` 批量 $set，可重复跑）；⑤专项 L1 测试 +3 类 11 例（`ChatHistoryAssembleTest` 组装/hasMore 矩阵、`ChatCursorValidationTest` 游标互斥/负数、`ChatArchivePmPairTest` 参与者解析），chat 21/21 全绿；⑥poison Entry 防护——`toDocument` 单条 try-catch 隔离（ARCHIVE_POISON 指标）+ 结构残缺 Entry 进 dirtyIds（不再永久 pending 阻塞整批）；⑦历史游标互斥校验（Sink 边界 `cursorInvalid`：同传 >0 或负数 ⇒ PARAM_ERROR，拒绝静默优先级）；⑧pendingXdel 工程化——per-stream 单飞门闩 + 批量上限 500/轮（防 100ms 周期 XDEL 风暴；重启丢失语义已注释）。**三轮评审修复 R3**（8 项）：①P0 干净构建根因坐实为「文件 stage 未 commit」（HEAD 无 `AsyncLoadCache.java`），同批漏跟踪 `api/src/test/.../cache/` 测试目录与 doc/43 设计文档已一并指出，待 commit 闭环；②迁移脚本落入源码树 `scripts/migrations/`（`migrate_chat_keys.py` cell 搬键 + `migrate_chat_msg_pr.py` pr 回填——工程化：dry-run 统计 / `_id` 游标断点续跑+进度文件 / `--sleep-ms` 限速 / bulk 失败逐条降级+`.failed.log` / 完成写 `chat_migration_meta` 版本标记），doc/49 §12.5/§12.5.1 改为引用真实文件；③会话重建 Meta 补 PEXPIRE（频道保留期+1 天，与发布路径 metaTtlMs 同语义，防恢复后长期无消息频道永久驻留）；④Cluster 路由安全——重建写回按 hash tag 分组分别 batch（玩家域 `{u:roleId}` 一组、meta 按 `{cN}` 分组，`hashTagOf` 提取），消除未来 Cluster 升级的跨 slot pipeline 隐患；⑤L2 真连测试落地（本机 Redis/Mongo 探测 + Assume skip）：`ChatLuaMarkReadL2Test` 5/5（Lua 已读钳制四边界+meta 缺失语义真实验证）、`ChatSessionRebuildL2Test` 2/2（高频会话不挤占聚合窗口、limit 取最新会话——`sessionRebuildPipeline` 包私有化生产同源），chat 28/28 全绿；⑥readMid 低频持久化——markRead 成功后 fire-and-forget upsert `chat_read_mark{_id:"ck|roleId",readMid,expireAt=保留期+7天}`（TTL 索引已声明），重建时批量读回写进 meta `read:{roleId}`（Redis 全丢不再未读虚高）；⑦昵称/头像降级维持现状（chat 无玩家档案数据源，真实快照需 ChatPublishRq 协议+game 配套，列为已知限制待立项）；⑧`MongoIndexComponent` 加 `required` 索引语义（与 unique 同级 fail-fast），chat 核心索引 `idx_chat_msg_ck_mid`/`idx_chat_msg_pr_ts` 标注 required（缺失拒绝启动，防退化为昂贵扫描）。 | ✅ |

---

## 改造时间线（速览）

| # | 改造内容 | 对应文档 |
|:-:|----------|:--------:|
| 1 | 移除 Spring Boot + Dubbo，引入 Guice + Lightbend Config | 01 |
| 2 | 补充 protobuf-java、fastjson2 依赖 | 01 |
| 3 | Protobuf 本地生成 | 01 |
| 4 | 修复 Lombok 注解处理器 | 01 |
| 5 | 修复 Gateway 编译问题 | 01 |
| 6 | @AutoBind + ClassGraph 自动扫描 | 01 |
| 7 | Actor 模型安全性分析 | 01 |
| 8 | 补全集群消息消费者（Gateway ↔ Game） | 02 |
| 9 | 统一优雅停服机制 | 02 |
| 10 | EventBus 内部事件归并 | 02 |
| 11 | Infinispan 13→14→15 升级 + JGroups 修复 | 03 |
| 12 | MySQL + MyBatis-Plus → MongoDB 全量迁移 | 04 |
| 13 | 监控指标框架 + 统一错误码体系 | 05 |
| 14 | EventBus 集群通讯 → gRPC + etcd 重构（配置驱动 Provider/Consumer） | 06 |
| 15 | Consumer 配置驱动 + RpcModule 自动注入（对标 Dubbo @DubboReference） | 06-10.1 |
| 16 | 方法级治理配置（对标 Dubbo @Method，三级覆盖查找） | 06-10.2 |
| 17 | Provider 实现类支持 Guice 依赖注入 | 06-10.3 |
| 18 | RpcResponse + oneof 通用回包（一个 Call 接口覆盖所有返回值场景） | 06-10.4 |
| 19 | Gateway/Game 切换本地 Vertx 模式（移除集群 EventBus 依赖） | 06-10.5 |
| 20 | Chat 去除 EventBus 集群，切换 gRPC + etcd（移除 Infinispan 依赖） | 06-10.7 |
| 21 | Gateway Netty → Vertx WebSocket（统一 EventLoop，移除 Netty ServerBootstrap） | 06-10.8 |
| 22 | Group 分组/环境隔离（对标 Dubbo group，etcd Key 增加 group 维度） | 07 |
| 23 | etcd 配置热更新（运行时动态更新 timeout/cluster/retries，5 级优先级覆盖） | 07 |
| 24 | 分布式链路追踪（gRPC Metadata + RpcRequest.trace_id 双通道传播，TraceClient/ServerInterceptor） | 10 |
| 25 | OpenTelemetry SDK 接入（OTel Span 创建/传播/导出，Jaeger 可视化，traceId 升级 32 位 W3C 标准） | 11 |
| 26 | traceId 传播从 RpcRequest.trace_id 迁移到 EventBus Headers（移除 proto 字段，统一传输层传播） | 12 |
| 34 | Actor 作用域隔离：`domain.logic` 下新增 `playerservice`/`globalservice`/`shared` 三作用域包 | 15 |
| 35 | 新增 `ScopeIsolationProcessor` 注解处理器：编译期强制跨作用域 import 禁区 + shared 字段收紧 | 15 |
| 36 | `PlayerManager` 从 `role/` 硬迁至 `shared/`；清理 `role/` 空目录 | 15 |
| 37 | 清理死代码：移除 `common/.../verticle/InJvmEncoder.java`（当前统一使用 `api/.../InJvmMessageCodec`） | 15 |
| 38 | PlayerActor 整棵树从 `domain.entity` 硬迁至 `domain.logic.playerservice`（全量迁移，包括外部引用更新） | 16 |
| 39 | `EtcdServiceRegistry` Watch onError 新增指数退避自动重连（最多 10 次 + 监控指标） | 16 |
| 40 | `EtcdConfigWatcher` Watch onError 新增指数退避自动重连（最多 10 次 + 监控指标） | 16 |
| 42 | 日志框架改造：删除 LogUtil 静态方法 → SLF4J → Log4j2 原生 API（GC-free + Lambda 延迟求值，90+ 文件改造） | 18 |
| 43 | Vert.x 4.5.23 → 5.0.10 升级：Context.put/get → putLocal/getLocal，版本号更新 | 19 |
| 44 | JVM 内存评估：MemoryMetricsRegistrar（内存池细分 + 直接内存 + 使用率 Gauge）+ JvmMemoryEstimator（纯计算估算工具） | 20 |
| 45 | MapDB + WAL 数据备份与恢复机制：本地 WAL（同步 + fsync）+ MapDB 备份 + 全量 Dump + 启动自动恢复 + Checkpoint 截断 | 21 |
| 47 | 反外挂系统标记暂不接入（AntiCheatManager @Deprecated + enabled=false） | 22 |
| 48 | WalWriteBenchmark 标记为 PLACEHOLDER 占位状态 | 22 |
| 64 | gRPC 框架迭代升级 A1：新增 `GatewayMessage`/`BatchGatewayMessage` 消息类型，Game→Gateway 回包/推送不再误用 `RpcRequest`，语义清晰 | 30 |
| 65 | gRPC 框架迭代升级 A2：新增 GrpcServiceAliasGenerator 代码生成器，自动扫描 proto 编译产物生成 Provider 类型别名接口（GameTransportService/GatewayTransportService/ChatTransportService）到 common/.../gen/grpc/ 包下，Provider 实现类声明更直观 | 30 |
| 66 | 高频存档 bulkWrite 微批合并：新增 BulkUpsertAggregator（按 collection 分组 + 定时/阈值/背压三重 flush + swap 缓冲 + 失败重试 + 优雅停服 flush）；仅优化 fire-and-forget 路径，saveNow+WAL 强一致路径不变；配置开关可回退；依赖 MongoDbActor 单实例保证同玩家存档顺序 | 32 |
| 67 | saveNow 事务性存档修复：重构为"收集快照（不清标记）→ 写 DB → 成功后才按版本号 resetDirty"，修复 DB 写失败导致增量永久丢失的既有 bug；saveDataIncremental 标 @Deprecated；异步 fire-and-forget 路径刻意保留 | 32 |
| 68 | 存档/恢复全链路可观测：dbDirty 收敛为 setDbDirty() + LongAdder 零漂移计数（player.db.dirty.count）；存档成功/失败/延迟 + 异步失败 + 宕机恢复检出/成功/失败指标 | 32 |
| 69 | 四元组潜入 Consumer 代理链路：`RpcRequest.route_meta` 线上携带（新增 RpcRouteMeta 消息）+ RpcRouteContext 补齐 version/tags/hashKey 并导出 RoutePlan + Watch 粒度 (serverType,group)→serverType 级（interfaceGroups defaultGroup 机制保证默认 LB 不跨组）+ RouteStrategy 组内分桶重构（RoutePlan/RouteNode/RouteTarget/AbstractRouteStrategy）+ least_active（onCallStart/onCallEnd 代理接线）与 consistent_hash（hashKey，roleId 兜底）半接线缺陷修复 + Provider 侧调度层恢复 RoutePlan（GrpcMessageDispatcher + GrpcHelper.routePlanOf） | 38 |
| 70 | 四元组 Consumer 封装下沉框架层与代码生成器：RpcConsumer 新增泛型四元组方法（cast/castAny/broadcast + call/callAny 阻塞 errorMapper 形式）；RpcCodeGenerator  Consumer 模板升级（每方法自动追加 xxxOn/xxxAny/xxxAll 及 Async 变体 + INTERFACE_NAME 常量 + newXxxError errorMapper 辅助，消除"待实现"UnsupportedOperationException 死角）；DSL 新增 RpcGroovyConsumer 块，手写 RpcGroovyConsumer 消除（生成物覆盖）；GroovyScriptService 迁移 executeOn/executeOnAny/executeOnAll → executeGroovyOn/executeGroovyAny/executeGroovyAll | 38 |
| 72 |慢玩家 Gateway 物理断连——GatewayTransportService.Disconnect 控制协议 + PlayerActor 精确 ChannelId 捕获/幂等 kick + Gateway 条件删除与 closeConnection 统一清理 | 34（World 补强） |
| 76 | 协议 ID 端到端生成：`ProtocolIdCodeGenerator` 按 proto message 后缀（Rq/Rs/Ntf/Sync）自动分配 cmdId，账本 `codegen/protocol-id-registry.yml` 保证已分配号永不漂移（删除只打墓碑）；`LoginCmd` / `ChatCmd` / `ChatNtfCmd` 转为生成物；`generate.bat` 8→9 步；生成期校验撞号/越界/Rq-Rs 漏配/`@CmdHandler` 挂错常量；`PlayerActor` 推送号迁出私有魔法数 | 41 |
| 77 | 框架 Cmd 全量纳管：`framework_cmd.proto` + `PbEventBusForward`→`EventBusForwardRq`；reserved 四段升为 segments（`audience=internal`）；catalog 增 `audience`；旧 cmdId 零漂移；客户端以 catalog 过滤 + 共享 proto 为准 | 41 |
| 78 | EventBus 直通钩子下沉 `api.EventBusForwardHook`；game/chat 对称：`Sink → *RpcCmdRouter`（先 FORWARD 再业务）；新增 `ChatRpcCmdRouter`；gateway 不接；account 仍为纯 Consumer | — |
| 79 | 分发层通用化：各服务 `*RpcCmdRouter` 合并为 `api.rpc.dispatch.RpcCmdRouter`（归一化 → 一次冻结表查表 → 投递）；框架直通钩子（`RpcDispatchHook`/`RpcDispatchHooks`）与业务 cmd 同表、撞号 fail-fast；`AbstractRpcDispatcherComponent` 抽出 `@CmdHandler` 扫描与分发表冻结，game/chat 各剩 30 行声明；路由字符串在启动期解析为引用，热路径去掉 getBean/装箱/字符串查表 | — |
| 80 | JDK 风格可重入异步读写锁：`StripedCoroutineLock` + `LockEntry`/`LockWaiter` 状态机（§7 语义矩阵 24/24）、lineage 换装（hint/permit/autoRoot 前态机制、空栈回收、同值保栈）、编译期 R1–R6 + ArchUnit A1–A11；旧 `AsyncKeyedLock` 家族删除；裸名 `CoroutineLock` 归新门面 | 53 |
| 81 | 锁跨进程传播：`x-lock-scope`/`x-lock-capability` header 编解码（HMAC permit）、EventBus 本地引用、**§9.5 回环重入**（A→B→A：出站存在必转发 + 入站 lineage 激活，T-DIST-07..13；hint 读重入放行 / hint 写 FORGED_LINEAGE / permit 读写均放行） | 53 |
| 82 | **锁跨进程归属纪律（§14.3，2026-09-03 架构修正）**：「进入锁的逻辑由自己的进程决定，不由 RPC 控制」——`LockOwnerDiscipline` SPI + `RouterOwnerDiscipline`（router 判定 key 归属）；远端 key **fail-fast `NOT_OWNER`**（同步 throw / async failed Future），跨进程操作走命令路由（操作到 owner 本地取锁）或 §9.5 permit 授权传播（`PermitReentryHold` 本地重入）；v1 远端取锁数据面（`LockAcquire`/`LockRelease` RPC、permit 表、过期清扫）实现后经开发者裁决整体回退删除 | 53 |
| 83 | 锁性能与治理收口：NamespaceSlot 预解析指标句柄 + 惰性 grants + HolderSnap.EMPTY（快路径 566/598→187/187ns ≈3×）+ HOLD_DURATION 慢持有直方图（`-Dplaymore.lock.holdMetricsAll=true` 恢复全量）+ CH-01..03 混沌长稳（`CoroutineLockChaosTest`，时长可配）+ `AGENTS.md` §7 锁规范 + `docs/lock-benchmark-report.md` 基线归档 | 53 |
| 84 | `LockCoordinatorComponent` 退役（摘除 game components.conf 装配，代码保留）：远端取锁数据面删除后零消费者——COORDINATOR 域（GUILD/COORDINATOR_SHARD）生产代码无调用点、epoch claim 退化为纯 Mongo 写、归属纪律单服恒 no-op（未装配时锁走设计好的本地回落）。多服部署恢复装配一行 + lock.conf 分片表即可重启分片骨架 | 53 |

---

## 依赖变更汇总

### 移除的主要依赖
- `spring-boot-starter-*`（Spring Boot 全套）
- `dubbo-*`（Apache Dubbo RPC）
- `mybatis-plus` / `mybatis-plus-extension`（MyBatis-Plus ORM）
- `HikariCP`（连接池）
- `vertx-mysql-client` / `mysql-connector-j`（MySQL 驱动）
- `shardingsphere-jdbc`（分库分表）

### 新增的主要依赖
- `guice`（Google Guice DI）
- `config`（Lightbend HOCON 配置）
- `classgraph`（高性能 classpath 扫描）
- `vertx-mongo-client`（MongoDB 异步驱动）
- `infinispan-*:15.0.12.Final`（集群管理）
- `netty-transport-native-epoll`（Linux epoll 优化）
- `opentelemetry-api/sdk/exporter-otlp`（OpenTelemetry 分布式追踪）
- `mapdb:3.1.0`（MapDB 嵌入式数据库，本地 WAL + 全量快照备份）
- `snakeyaml:2.3`（**provided**，仅 `ProtocolIdCodeGenerator` 构建期读 `codegen/*.yml`，不进 fat jar）
