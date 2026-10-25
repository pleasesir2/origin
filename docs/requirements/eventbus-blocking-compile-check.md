# 需求文档:EventBus handler 禁止非 `Future.await` 阻塞 —— 编译期静态检查

> 状态:✅ 已实施（双模式处理器 + 行为测试落地；存量已清零，默认 severity 已切 ERROR）
> 定位:需求/设计文档(非改造日记)
> 关联:`docs/VIRTUAL_THREAD_SUSPENSION_DETECTION_REQUIREMENTS.md`(运行期体系,本方案不依赖)、
> `processor/.../SuspensionCheckProcessor.java`(复用载体)

---

## 1. 背景与需求

目标:**EventBus handler(`@Subscribe` / `@ExternalSubscribe` 方法)的调用链中,禁止使用除
`io.vertx.core.Future.await` 以外的任何阻塞 API,在编译期以诊断错误拦截。**

### 1.1 为什么要禁(问题机理)

Actor(虚拟线程 Verticle)上下文由 Vert.x `WorkerTaskQueue` 串行调度。挂起分两类:

| 挂起方式 | Vert.x 是否感知 | 调度名额 | 后果 |
|---|---|---|---|
| `Future.await(fut)`(内部经 `WorkerTaskQueue.suspend(Continuation)`) | 是,显式交还 | 让出 | 等待期间 Actor 继续处理后续消息,应答回调可达 |
| `CompletableFuture.get()` / `Thread.sleep` / 锁等待等(裸 park) | 否 | 一直占用 | 邮箱停滞;若等待的恰是「本 Actor 要处理的应答回调」→ **自死锁** |

证据链:
- `BaseVerticle.replyResult` javadoc(api/.../verticle/BaseVerticle.java:483-498)明确记录该死锁机理;
- vertx-core 4.5.11 反编译确认 `Future.await` → `WorkerExecutor.unwrapWorkerExecutor()` →
  `WorkerTaskQueue.suspend(Consumer<Continuation>)`,这是唯一「让名额」通道;
- `tmp_probe/vertx45/.../Vertx45Probe.java` 探针 A/B 实测:`await` 期间 Actor 持续服务后续消息。

裸 park 类阻塞对游戏服是高危:轻则消息积压(如 `BulkUpsertAggregator` 退避 `Thread.sleep` 期间
`MongoDbActor` 整个邮箱卡住),重则循环请求死锁。

### 1.2 已确认的设计决策

| 决策项 | 结论 |
|---|---|
| 实现载体 | 扩展现有 `SuspensionCheckProcessor`,不新建处理器 |
| 触发方式 | 按**字符串 FQN** 匹配 `@Subscribe` + `@ExternalSubscribe` 注解,自动扫描,无需业务方加新注解 |
| 黑名单 | 第二张表 = `@NonSuspending` 黑名单**剔除 `io.vertx.core.Future.await`** + 补充同步 IO 常见项 |
| 合法等待 | 仅 `io.vertx.core.Future.await`(含 `Future.await(vertx.timer(ms))` 睡眠形态) |
| 豁免通道 | 沿用 `@SuppressSuspensionCheck(reason="...")`,reason 必须非空 |
| severity | 新增独立选项 `-ASuspensionCheck.eventbus.severity`；初版默认 WARNING 摸底，**存量清零后已切默认 ERROR**（2026-08-16） |
| 范围边界 | 仅 handler 调用链;`start()`/部署期代码不受约束;`@NonSuspending` 模式行为完全不变(await 仍全禁) |
| 运行期检测 | **本轮不做**。suspension-agent 保持「按需开启的诊断工具」定位,不常开、不进默认链路 |
| pom 影响 | 零。`playmore_processor` 已通过 `annotationProcessorPaths` + `@AutoService` 覆盖全部业务模块 |

---

## 2. 现状分析(关键事实)

1. **处理器已就位**:`processor/src/main/java/org/playmore/processor/SuspensionCheckProcessor.java`
   已实现 `@NonSuspending` 静态检查:直接调用 + 项目内源码递归调用链(深度上限 8)、
   反射/动态代理标记「未知」告警、`@SuppressSuspensionCheck(reason)` 豁免、
   `-ASuspensionCheck.severity` 与 `-ASuspensionCheck.blocking=owner#method,...` 选项。
   本方案 90% 复用这套 scanner。
2. **现有黑名单对 EventBus 场景不可直接用**:`BLOCKING_APIS` 包含 `io.vertx.core.Future.await`
   (服务于 `@NonSuspending` 的「禁止一切挂起」语义);EventBus 禁令允许 await,必须分表。
3. **IO 类 API 完全缺失**:现有表只覆盖并发原语,`InputStream.read` 等同步 IO 不在表内。
4. **processor 模块无测试基建**:`src/test` 不存在,规则正确性目前无自动验证。

---

## 3. 需求详述

### FR-1 触发范围

处理器扫描**本轮编译源码**中所有标注下列任一注解的非抽象方法,作为检查入口:

- `org.playmore.api.annotation.Subscribe`
- `org.playmore.api.annotation.ExternalSubscribe`

与 `@NonSuspending` 入口并存:同一方法同时标注两者时,按更严格的 `@NonSuspending` 规则检查
(await 也禁),不重复报告。

### FR-2 检查语义

沿用现有扫描语义,不新增实现:

- **直接调用** + **项目内源码间接调用链**递归分析,深度上限 8(`MAX_DEPTH` 不变);
- owner 类型及其**父类型链**匹配(如 `ReentrantLock → Lock`、`FileInputStream → InputStream`);
- 反射(`Method.invoke` / `Constructor.newInstance` / `Proxy.newProxyInstance`)命中 → MANDATORY_WARNING
  「无法静态分析」(沿用现有 UNKNOWN_APIS 行为);
- 报告格式沿用现有 `SuspensionCheckError:` 调用链格式,reason 文案区分:
  `EventBus handler 调用链内禁止非 Future.await 的阻塞(占住 TaskQueue 调度名额,可致邮箱停滞/自死锁)`。

### FR-3 EventBus 阻塞 API 黑名单(第二张表)

表 A —— 并发原语(继承自现有 `BLOCKING_APIS`,**剔除 `io.vertx.core.Future.await`**):

| owner FQN | 方法 |
|---|---|
| `java.util.concurrent.Future` | `get` |
| `java.util.concurrent.CompletableFuture` | `join`、`get` |
| `java.lang.Thread` | `sleep`、`join` |
| `java.lang.Object` | `wait` |
| `java.util.concurrent.locks.LockSupport` | `park`、`parkNanos`、`parkUntil` |
| `java.util.concurrent.locks.Lock` | `lock`、`lockInterruptibly` |
| `java.util.concurrent.Semaphore` | `acquire`、`acquireUninterruptibly` |
| `java.util.concurrent.CountDownLatch` | `await` |
| `java.util.concurrent.CyclicBarrier` | `await` |
| `java.util.concurrent.Exchanger` | `exchange` |
| `java.util.concurrent.BlockingQueue` | `take`、`put` |
| `java.util.concurrent.locks.Condition` | `await`、`awaitNanos`、`awaitUntil`、`awaitUninterruptibly` |

表 B —— 同步 IO(本方案新增,经父类型匹配覆盖 `FileInputStream`/`Socket` 流等):

| owner FQN | 方法 |
|---|---|
| `java.io.InputStream` | `read`(全部重载) |
| `java.io.Reader` | `read`(全部重载) |
| `java.lang.Process` | `waitFor` |

表 B 亦并入 `-ASuspensionCheck.blocking=owner#method,...` 扩展黑名单机制,业务方可继续追加
(如 JDBC 驱动类)。

说明:`synchronized` / monitor 竞争(比 park 更糟,会 pin 住 carrier)无法用本表静态识别
(不是方法调用),靠运行期 PINNED 指标(已存在)+ 评审把关,文档明示该边界。

### FR-4 豁免通道

- 沿用 `@SuppressSuspensionCheck(reason="...")`,方法级或方法所在类级;
- reason 为空 → 编译错误(现有行为不变);
- **建议**(非强制实现):告警日志统计豁免点,供后续治理;初版不实现亦可。

### FR-5 severity 与选项

| 选项 | 取值 | 默认 | 说明 |
|---|---|---|---|
| `SuspensionCheck.severity` | `ERROR`/`WARNING` | `ERROR`(不变) | `@NonSuspending` 模式专用,行为不变 |
| `SuspensionCheck.eventbus.severity` | `ERROR`/`WARNING` | **`ERROR`** | EventBus 模式专用；存量已清零（2026-08-16 切默认 ERROR），摸底/回退可显式传 `WARNING` |
| `SuspensionCheck.blocking` | `owner#method,...` | 空(不变) | 追加项同时作用于两张表 |

### FR-6 与 `@NonSuspending` 的关系

两套规则独立触发、独立定级、互不干扰:

| | `@NonSuspending` 模式 | EventBus 模式(本方案) |
|---|---|---|
| 入口 | `@NonSuspending` 方法 | `@Subscribe` / `@ExternalSubscribe` 方法 |
| `Future.await` | 禁止 | **允许(唯一合法阻塞)** |
| IO / 并发原语 | 禁止 | 禁止 |
| 默认 severity | ERROR | WARNING(迁移期) |

---

## 4. 设计方案

### 4.1 改动点(单文件为主)

全部落在 `SuspensionCheckProcessor.java`:

1. 新增常量:`SUBSCRIBE_FQN` / `EXTERNAL_SUBSCRIBE_FQN`、表 A/表 B 合并的
   `EVENTBUS_BLOCKING_APIS`、选项 `OPT_EVENTBUS_SEVERITY`;
2. `scanType`:入口判断扩展为「`@NonSuspending` → 原逻辑;`@Subscribe`/`@ExternalSubscribe`
   → EventBus 模式」;两模式命中同一方法时取严格方,去重报告;
3. `BlockingCallScanner` 参数化:构造器增加「阻塞表 + severity + 模式文案」参数,
   递归子扫描器继承同一配置(核心改动);
4. `getSupportedOptions()` 注册新选项。

### 4.2 不改动

- `BLOCKING_APIS`(原表保持含 `Future.await`,服务 `@NonSuspending`);
- 递归深度、visited 剪枝、`findMethodTree` 定位逻辑;
- 所有 pom(`@AutoService` 自动注册已覆盖);
- `BaseVerticle` / 生成 dispatcher / 运行期任何代码。

---

## 5. 静态盲区声明(文档级承诺,防止误以为全量覆盖)

本检查是「可能阻塞」的保守近似,以下四类**检测不到**,是已知接受的边界:

| 盲区 | 原因 | 兜底 |
|---|---|---|
| 跨模块调用链(handler → 二进制依赖 jar 内方法 → 阻塞) | 递归仅见本轮编译源码 | 底层模块自身入口被查 + 评审 + 按需运行期检测 |
| 反射 / 动态代理 | 无法静态分析 | 已有「未知」WARNING 提示 |
| Groovy 脚本 / 热更类 | 编译期不存在于受检源码 | 评审 + 按需运行期检测 |
| `synchronized` 竞争 / 无显式方法调用的阻塞 | 非方法调用形态 | 运行期 PINNED 指标(已存在) |

误报方向(可接受,走豁免):内存流(`ByteArrayInputStream.read` 不阻塞)、
无竞争快速路径的 `ReentrantLock`。

---

## 6. 验证方案

### 6.1 处理器行为测试(新增 `processor/src/test`)

参考 `codegen` 模块测试做法,用内存编译 + 断言 Diagnostic。最小用例集:

| 用例 | 输入 | 预期 |
|---|---|---|
| 合法:直接 await | `@Subscribe` 方法体调 `Future.await(fut)` | 无诊断 |
| 合法:间接 await | `@Subscribe` → 项目内工具方法 → `Future.await` | 无诊断 |
| 合法:timer 睡眠 | `Future.await(vertx.timer(100))` | 无诊断 |
| 合法:VertxUtil 往返 | `VertxUtil.requestEvent(...)` 调用链 | 无诊断 |
| 违规:直接 sleep | `@Subscribe` 方法体调 `Thread.sleep` | 按 eventbus severity 报告 |
| 违规:间接 CF.get | `@Subscribe` → 3 层内项目方法 → `cf.get()` | 报告含完整调用链 |
| 违规:IO | `@Subscribe` → `new FileInputStream(f).read()` | 报告(父类型匹配) |
| 豁免 | 违规方法标 `@SuppressSuspensionCheck(reason="x")` | 无诊断;reason 空则报错 |
| NonSuspending 不回归 | `@NonSuspending` 方法调 `Future.await` | 仍报 ERROR(行为不变) |
| severity 选项 | `-ASuspensionCheck.eventbus.severity=ERROR` | 违规用例变 ERROR |

### 6.2 全仓摸底（已完成，2026-08-16）

1. 全仓 `mvn clean compile` 摸底结果：**静态可达链路上零违规**（处理器经探针法验证在真实构建中生效）；
2. 文档预估的存量中，`MongoDbActor.mongoOperateWithRetry` 退避此前已修复为
   `VertxUtil.sleep`（即 `Future.await(vertx.timer)`）；
3. `BulkUpsertAggregator.bulkWriteWithRetry` 退避 `Thread.sleep` 入口是裸 consumer / 定时器回调
   （非 `@Subscribe`，属静态盲区），但运行在 `MongoDbActor` TaskQueue 上同样占调度名额，
   已按修复方向替换为 `VertxUtil.sleep(backoffMs)`；
4. 其余 `Thread.sleep` 残留（`GracefulShutdown` / `ThreadWatchdog` / `ActorRegistry` 停服存档 /
   Disruptor 线程）均为平台线程或部署/停服期代码，属 §8 非目标，不处理；
5. 存量清零后默认 severity 已切 `ERROR`（本次实施一并完成）。

---

## 7. 实施步骤

| 步骤 | 内容 | 产出 |
|---|---|---|
| 1 ✅ | `SuspensionCheckProcessor` 双模式改造(§4.1) | 处理器代码 |
| 2 ✅ | 行为测试用例(§6.1) | `processor/src/test`（13 用例） |
| 3 ✅ | 全仓摸底 + 存量清单 | 静态可达链路零违规（见 §6.2） |
| 4 ✅ | 存量修复（`BulkUpsertAggregator` 退避 → `VertxUtil.sleep`） | 业务代码小改 |
| 5 ✅ | 默认 severity 切 ERROR + 本文档状态更新 | 随本次实施一并提交 |

预估:步骤 1~2 半天,步骤 3~4 视存量数量。

## 8. 非目标(明确不做)

- 运行期「裸挂起」检测(suspension-agent 保持按需诊断定位,不常开);
- `@NonSuspending` 语义/黑名单变更;
- `start()` / 部署期 / 非 Actor 线程(如 `ThreadWatchdog`、`GracefulShutdown` 平台线程)的阻塞限制;
- `synchronized` 静态识别;
- 跨模块字节码级调用链分析(成本远超收益)。
