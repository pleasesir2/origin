# 虚拟线程挂起检测 - 使用指南与实现原理

> 对应需求文档：[VIRTUAL_THREAD_SUSPENSION_DETECTION_REQUIREMENTS.md](../docs/VIRTUAL_THREAD_SUSPENSION_DETECTION_REQUIREMENTS.md)
> 首期验证基线：**Eclipse Adoptium Temurin 25.0.3+9 LTS**

---

## 1. 快速开始

### 1.1 启动方式（自启动为默认，免 -javaagent）

**方式一：自启动（默认，与 hotfix 同款，推荐）**

`ServerBootstrap` 已在启动流程（Step 2.5，Guice 装配之前）自动完成：

- 反射调用 `SuspensionAgentBootstrap.ensureAgentLoaded()` 加载 Agent 并插桩
- 反射调用 `SuspensionDetector.init()` 初始化检测运行时

game 模块已打包 `suspension-agent` / `suspension-runtime` 依赖，
**不需要任何 -javaagent 参数**，与 hotfix 一样只需允许 self-attach：

```powershell
java -Djdk.attach.allowAttachSelf=true -jar playmore_game.jar
```

未引入 suspension 模块的服务静默跳过；`suspension-agent.enabled=false` 时完全关闭（零占用）。

**方式二：-javaagent（可选，最稳的生产路径）**

不依赖 ServerBootstrap 或希望类加载期即完成插桩时使用：

```powershell
java -javaagent:playmore-suspension-agent.jar -jar playmore_game.jar
```

Agent jar 由 `suspension-agent` 模块构建（`mvn -pl suspension-agent -am install`），
产物位于 `suspension-agent/target/playmore-suspension-agent.jar`。
两种方式幂等：重复加载会被检测并忽略。

启动成功时日志输出：

```text
[suspension-agent] 启动，版本=1.0.0
[suspension-agent] 运行时: jdk=25.0.3, vendor=Eclipse Adoptium, vm=OpenJDK 64-Bit Server VM
[suspension-agent] 兼容性校验: COMPATIBLE
[suspension-agent] java.lang.VirtualThread 挂起路径插桩完成
[suspension-agent] monitor/Object.wait 挂起路径检测: supported
[suspension-agent] 安装完成，检测已激活
```

若不兼容（非白名单 JDK），只输出一次明确告警并 **fail-open**，业务正常启动不受影响。

### 1.2 初始化（ServerBootstrap 场景已自动完成）

使用 `ServerBootstrap` 的服务**无需手动初始化**（Step 2.5 已处理）。
仅在不走 ServerBootstrap 的场景（独立工具、测试等）需要手动调用：

```java
import org.playmore.suspension.api.SuspensionDetector;

SuspensionDetector.init();   // 或 init(AppConfig.getConfig()) 复用 profile 配置
```

### 1.3 三种接入方式

**方式 A：手动 API（推荐，零框架依赖）**

```java
import org.playmore.suspension.api.SuspensionScope;

try (SuspensionScope scope = SuspensionScope.open("PlayerActor.handleCommand")) {
    return executeCommand(command);
}
// close 时自动完成：嵌套传播、线程本地清理、异步汇总（指标+日志）
```

挂起结果可同步查询（不依赖 JFR 异步回调）：

```java
if (scope.hasSuspended()) { ... }          // 本次执行是否发生过挂起
scope.suspendCount();                      // 挂起次数
scope.suspendTypes();                      // 类型集合：PARK/TIMED_PARK/SLEEP/PINNED_OR_CARRIER_BLOCK/UNKNOWN
SuspensionSummary summary = scope.result();
```

**方式 B：注解 + Guice AOP**

```java
// Guice 装配处
install(new SuspensionGuiceModule());

// 业务方法
@DetectSuspension(logic = "PlayerActor.handleCommand", sampleRate = 0.10)
public void handleCommand(Command cmd) { ... }
```

> Guice AOP 限制：仅对 Guice 管理的实例生效；类与方法不得 final/private。

**方式 C：@NonSuspending 硬约束（编译期 + 运行时双重）**

```java
@NonSuspending
void updateState() { ... }   // 编译期静态检查调用链；运行时挂起则输出违规指标+限频告警
```

### 1.4 fail-fast：挂起时中止业务逻辑（框架内置）

**注解方式（推荐，业务零样板代码）** —— `@NonSuspending(failFast = true)`：

```java
@NonSuspending(failFast = true)
void updateState() { ... }
// 调用方视角：方法正常返回 = 未挂起；
// 抛 SuspensionViolationException = 业务执行期间发生过挂起（框架自动抛出）
```

**手动 API** —— 严格作用域 `openStrict`，close() 自动抛出：

```java
try (SuspensionScope scope = SuspensionScope.openStrict("PlayerActor.update")) {
    doWork();
}   // 挂起则 close() 自动抛 SuspensionViolationException
```

**业务手动检查**（自定义处理逻辑时）：

```java
try (SuspensionScope scope = SuspensionScope.openNonSuspending("PlayerActor.update")) {
    doWork();
    scope.throwIfSuspended();   // 若发生过挂起，抛 SuspensionViolationException
}
```

框架语义保证：

- **先上报后抛出**：违规指标（`virtual_thread.non_suspending.violation`）与限频日志在抛出前已记录；
- **业务异常优先**：业务自身抛出的异常不会被违规异常掩盖，
  违规异常仅作为 suppressed 附加（`Throwable.getSuppressed()` 可读）；
- **清理完备**：抛出时线程本地状态已清理、嵌套传播已完成；
- NOOP（未采样/已禁用）作用域永远不会抛出。

**为什么不能 park 瞬间自动抛异常？**
异常若从 `Continuation.yield` 返回处注入，会跳过 `VirtualThread.park()` 中剩余的
状态机迁移（如 `setState(RUNNING)`），线程实际在运行但内部状态停在 `PARKED`；
之后任何 `unpark` 都可能把这个"正在运行的虚拟线程"重复提交调度，导致挂死或状态损坏。
因此检测只负责观测，**中止动作在业务执行完成后的正常执行点完成**（close/return 处），
异常沿业务调用栈正常传播，JDK 内部状态完好。

> 注意：fail-fast 意味着本次 park 已经等待过一次。若目标是"根本不允许发生等待"，
> 应优先依靠 `@NonSuspending` 编译期静态检查消除阻塞调用，fail-fast 作为运行时兜底。

---

## 2. 配置（application.conf，键名 `suspension-agent.*`）

```hocon
suspension-agent {
  enabled = true                 # 检测总开关（false 时 API 全部短路为 NOOP，自启动也跳过）
  service-name = "game-1"        # virtual_thread.pinned.total{service} 标签
  default-sample-rate = 0.01     # 全局采样率：生产灰度建议 0.01，压测达标后提升

  logic-overrides {              # 按逻辑名覆盖采样率
    "PlayerActor.handleCommand" = 0.10
  }

  non-suspending {               # @NonSuspending 约束
    violation-log-enabled = true
    violation-metric-enabled = true
    violation-log-interval-seconds = 60
    violation-stack-enabled = true  # 违规时采集挂起点堆栈（告警日志 / 异常 cause 输出）
    sample-rate = 1.0            # 约束类默认全量（违规必须可见）
  }

  reporter { queue-capacity = 4096 }       # 异步汇总有界队列（满则丢弃诊断数据）
  degradation { max-reporter-errors = 32 } # 上报端连续异常阈值，触发自动降级

  jfr-pinned {                   # JFR pinning 常驻监控（低频长阈值）
    enabled = false
    threshold-ms = 20
  }
  jfr-diagnose {                 # 详细诊断会话（仅问题排查期间开）
    enabled = false
    auto-off-minutes = 15        # 到期自动关闭
  }
}
```

Agent 自身参数（-javaagent 方式时传入，内联或 properties 文件）：

```powershell
# 内联
-javaagent:playmore-suspension-agent.jar=enabled=true,fail-open=true,allow-version=25.0.3
# 或指定文件
-javaagent:playmore-suspension-agent.jar=config/suspension-agent.properties
```

自启动方式下等效配置可用系统属性：`-Dsuspension.agent.enabled=true` 等
（键名见 `AgentConfig`：`suspension.agent.enabled / fail-open / allow-feature / allow-vendor / allow-version`）。

| 键 | 默认 | 说明 |
|---|---|---|
| `enabled` | true | Agent 是否插桩 |
| `fail-open` | true | 校验失败时关闭检测但允许业务启动 |
| `allow-feature` | 25 | 已验证 JDK 主版本（逗号分隔） |
| `allow-vendor` | Eclipse Adoptium | 已验证厂商（子串匹配） |
| `allow-version` | 25.0.3 | 已验证补丁版本前缀 |

运行期动态降级（运维手段）：

```java
SuspensionDetector.disable("性能保护");   // 关闭：钩子一次静态读后直接返回
SuspensionDetector.enable();              // 恢复
SuspensionDetector.agentStatus();         // compatible / incompatible / disabled / not-loaded
```

---

## 3. 可观测性

### 指标（Micrometer，与 MetricsManager 同一 globalRegistry）

| 指标 | 标签 | 含义 |
|---|---|---|
| `virtual_thread.suspension.scope.total` | logic, result | 作用域计数（result: suspended/clean/violation） |
| `virtual_thread.suspension.event.total` | logic, type | 挂起类型出现的作用域数 |
| `virtual_thread.suspension.agent.compatible` | - | Agent 兼容性 Gauge（0/1） |
| `virtual_thread.suspension.scope.dropped.total` | reason | 诊断数据丢弃（如 queue_full） |
| `virtual_thread.non_suspending.violation` | logic | @NonSuspending 违规计数 |
| `virtual_thread.pinned.total` | service | JFR VirtualThreadPinned 事件计数 |

标签禁止使用 roleId / traceId / 线程 ID / 请求 ID / 完整异常消息（防高基数）。

### 日志（限频，按逻辑名）

```text
WARN NonSuspending 逻辑发生虚拟线程挂起: logic=PlayerActor.updateState, suspendTypes=[PARK], suspendCount=1
```

### 挂起类型（FR-006 位图）

| 类型 | 含义 |
|---|---|
| `PARK` | 无限期 park（Future.get、锁、同步器、阻塞 I/O、synchronized 竞争、Object.wait） |
| `TIMED_PARK` | 定时 park（parkNanos、限时 Object.wait） |
| `SLEEP` | Thread.sleep |
| `PINNED_OR_CARRIER_BLOCK` | 无法卸载转为 carrier 阻塞（pinning） |
| `UNKNOWN` | 无法低成本归类（如 Thread.yield） |

---

## 4. 背后做了哪些事（实现原理）

### 4.1 分层结构

```text
┌────────────────────────────────────────────────────────────┐
│ 业务代码：SuspensionScope / @DetectSuspension / @NonSuspending   │
├────────────────────────────────────────────────────────────┤
│ suspension-runtime：采样、嵌套作用域、异步汇总、指标、降级       │
├────────────────────────────────────────────────────────────┤
│ suspension-bootstrap（追加到 Bootstrap ClassLoader）：         │
│   SuspensionHook 热路径钩子 / ScopeRegistry 线程本地状态        │
├────────────────────────────────────────────────────────────┤
│ suspension-agent（-javaagent 或 ServerBootstrap 自启动）：      │
│   兼容性校验 → VirtualThread 字节码插桩 → 立即注销 Transformer   │
├────────────────────────────────────────────────────────────┤
│ JDK 25：java.lang.VirtualThread / Continuation / VM freeze     │
└────────────────────────────────────────────────────────────┘
（processor 模块在编译期提供 @NonSuspending 静态检查，独立于运行时）
```

Bootstrap 追加的原因：被插桩的 `java.lang.VirtualThread` 由启动类加载器加载，
它引用的钩子类必须对启动类加载器可见；业务侧类经双亲委派共享同一份静态状态。

### 4.2 字节码插桩点（已在 Temurin 25.0.3+9 逐一核实）

| 目标方法 | 插入内容 | 语义 |
|---|---|---|
| `park()` / `parkNanos(J)` / `sleepNanos(J)` | 入口压入类型、所有 return/athrow 前弹出 | 记录"待定挂起类型"（4-bit 类型栈；sleep 内嵌 parkNanos 时外层优先） |
| `yieldContinuation()` 内 `Continuation.yield` 调用后 | `dup + onYieldResume(Z)` | 返回 true = 虚拟线程真实经历"卸载→恢复"，提交一次挂起事件；终止路径不经过、pinned 返回 false，均不误报 |
| `parkOnCarrierThread(ZJ)` 入口 | `onCarrierBlock()` | 无法卸载（pinned）转为 carrier 阻塞 |
| `afterYield()` 所有正常出口 | `onAfterYield(this, originalState)` | 传入局部变量保存的原始状态，覆盖 synchronized 竞争与 Object.wait（见 4.3） |

**安全性设计**：所有插入序列满足"栈平衡、零新局部变量、零新分支"，
原方法的 StackMapTable 保持有效，**不需要重算栈帧（COMPUTE_FRAMES）**，
避免启动期加载 JDK 内部类的风险；仅在 visitMaxs 上追加 +2 栈深余量。
插桩前先做一遍结构预扫描（目标方法齐全 + yield 调用点存在），
任何不匹配都拒绝模糊插桩并 fail-open。
目标类插桩完成后 transformer 会**自注销**（removeTransformer），
后续类加载不再产生任何分发开销。

**park/sleep 热路径钩子只允许**：读全局 volatile 开关 → 一次 ThreadLocal 读 → 空判 →
布尔/整数/位图写入。monitor/Object.wait 的 carrier 路径仅在状态匹配后做一次
活动虚拟线程 CHM O(1) 查询；无 ThreadLocalMap 扫描。所有钩子禁止日志、调用栈、IO。

### 4.3 synchronized / Object.wait 为什么特殊处理

JDK 24+（JEP 491）中，synchronized 竞争与 Object.wait 由 **VM 在 native 层**
完成 freeze/thaw（已用单 carrier 探针实证：竞争时 carrier 确实被释放），
不经过 `VirtualThread.park()` 等 Java 方法，业务线程本地钩子看不到。

但这些路径同样会回调 `VirtualThread.afterYield()`（carrier 上下文，
`this` 是刚冻结的虚拟线程），且其内部 `state` 字段精确区分路径：

```text
PARKING/TIMED_PARKING/YIELDING  → 跳过（park 主路径钩子已计数，天然去重）
BLOCKING(12)                    → monitor enter      记 PARK
WAITING(15)                     → Object.wait        记 PARK
TIMED_WAITING(17)               → 限时 Object.wait   记 TIMED_PARK
```

afterYield 在 carrier 上下文执行。业务作用域开启时，`ScopeRegistry` 仅把
**被采样且仍处于活动作用域的虚拟线程**登记到 `ConcurrentHashMap<Thread, ScopeState>`；
afterYield 按目标 Thread 做 O(1) 查询，未采样线程不会登记。嵌套作用域更新 value，
最外层关闭立即 remove。

原始状态由 afterYield 自身已存在的局部变量 1 提供：插桩前会预扫描确认
`state()I → ISTORE 1` 结构，变化即 fail-open；不读取任何 JDK 私有字段，
**无 Unsafe、无 VarHandle、无 ThreadLocalMap 扫描、无 redefineModule/--add-opens**。
相比旧方案还消除了所有 CPU 竞争单一 AtomicInteger 活动计数缓存行的问题。

### 4.4 采样与零开销语义

- 检测关闭（未初始化 / enabled=false / 已降级）：`open()` 返回 NOOP 单例，
  不创建作用域对象、不写线程本地；
- 未采样：同样返回 NOOP 单例（父作用域不存在时按采样率决策一次）；
- 嵌套：父作用域存在时子作用域直接继承采样决策，保证同一执行链一致；
- 全局开关：挂起钩子读一个 volatile 静态字段，JIT 可内联消除。

### 4.5 嵌套传播与线程本地清理

内层作用域 close 时把 suspended / count / 类型位图 / 首次挂起时间合并进父状态；
最外层 close 后 `ThreadLocal.remove()` 彻底清理，Vert.x 等线程上下文复用无串扰；
乱序关闭有防御性摘除。异常退出同样经 try-with-resources 的 close 路径保证清理。

### 4.6 异步汇总与降级

作用域 close 仅做一次过滤 + 一次有界队列 offer；消费守护线程统一记录
Micrometer 指标与限频日志。队列满 → 丢弃并计数（绝不反向阻塞业务虚拟线程）；
指标/日志系统连续异常超过阈值 → 自动 `disable()`（FR-013），检测关闭不影响业务。

### 4.7 编译期静态检查（processor 模块）

`SuspensionCheckProcessor` 用 Trees API 扫描 `@NonSuspending` 方法体：
已知阻塞 API 表（Future.get/join、Vert.x await、sleep、wait、park、Lock、
Semaphore、Latch、BlockingQueue、Condition 等 + 可配置黑名单）按声明类型
及其父类型匹配；项目内方法递归分析（深度上限 8），输出完整调用链；
反射/动态代理标记为"未知"告警；`@SuppressSuspensionCheck(reason=...)` 白名单
（空 reason 编译报错）；`-ASuspensionCheck.severity=WARNING` 可降级为告警。

### 4.8 兼容性保障（fail-open 矩阵）

| 场景 | 行为 |
|---|---|
| JDK 版本/厂商/补丁不在白名单 | 不插桩，告警 + `agent.compatible=0`，业务正常 |
| VirtualThread 方法签名/字节码结构变化 | 拒绝模糊插桩，fail-open |
| afterYield 原始 state 不再位于局部变量 1 | 结构预扫描失败，拒绝模糊插桩并 fail-open |
| Agent 重复加载（-javaagent + 自启动叠加） | 忽略并告警 |
| agentmain 时 bootstrap 类已被应用加载 | fail-open 并明确告警（防双份静态状态） |
| 指标/日志系统异常 | 自动降级关闭检测 |

### 4.9 性能开销与实测

Temurin 25.0.3、当前开发机、JIT 充分预热后的微基准中位数（用于量级判断，
不是生产 SLA；真实结果应以业务压测为准）：

| 路径 | 实测开销 |
|---|---:|
| 检测关闭：`enterWait + exitWait` | 约 **0.32 ns/对**（基线循环 0.27 ns） |
| 检测开启、当前线程无作用域：`enterWait + exitWait` | 约 **2.03 ns/对** |
| 活动作用域：完整 `enterWait + onYieldResume + exitWait` | 约 **4.17 ns/次** |
| afterYield：活动索引空/未命中 | 约 **2.06 ns/次** |
| afterYield：CHM 命中并更新状态 | 约 **3.07 ns/次** |
| 虚拟线程索引 put+remove | 约 **54.27 ns/作用域** |
| 完整干净作用域 open+close（含对象分配+TL+索引） | 约 **79.56 ns/次** |
| 完整挂起作用域 open+mark+close（上报器未启动） | 约 **101.96 ns/次** |
| 检测未初始化/关闭：`open()` NOOP | 约 **7.98 ns/次**（含探针防消除写） |

结论：对真实 park（通常微秒至毫秒）而言，2~4ns 钩子增量远低于 0.1%；
主要成本在**被采样作用域**的约 80~100ns 与两个小对象分配。
默认 1% 采样时，摊销到所有调用约 0.8~1ns/调用，通常可忽略。
100% 采样用于 `@NonSuspending` 硬约束时，极短的纯计算方法需要单独压测。

本轮性能优化包括：

1. VirtualThread retransform 返回后立即 `removeTransformer`，后续类加载分发为 0；
2. monitor 路径从“AtomicInteger 门闩 + 线性扫描 ThreadLocalMap”改为活动虚拟线程 CHM O(1) 索引；
3. 普通 `@DetectSuspension` 干净作用域不再创建无用 `SuspensionSummary`；
4. 删除 suspension-runtime 重复注册的 `SimpleMeterRegistry`，避免指标双写；
5. Micrometer Counter 按有界逻辑名缓存，消费路径不再每事件创建 Builder/Tags/Meter.Id；
6. queue_full/degraded Counter 预注册，队列过载时业务线程指标路径无分配。

仍需关注的压力点：异步上报使用有界 `ArrayBlockingQueue`（单锁）。默认 1% 采样下
通常不是瓶颈；若生产出现 `scope.dropped.total{reason=queue_full}`，应先降低采样率或扩大队列，
再考虑替换为 JCTools MPSC 有界队列。不要无界队列，以免诊断流量引发内存风险。

---

## 5. 测试与自行验证

```powershell
# 需 JDK 25（JAVA_HOME 指向 Temurin 25.0.3+9）
mvn -pl suspension-agent,suspension-runtime -am install
```

- `JdkCompatibilityTest`（5）：版本/厂商/补丁白名单 fail-open、真实 JDK 签名校验
- `SuspensionApiTest`（7）：采样链、NOOP 零分配、状态暴露
- `SuspensionInterceptorTest`（5）：`@NonSuspending(failFast=true)` 框架自动抛出、
  观测模式不抛、`@DetectSuspension` 不抛、业务异常优先
- `SuspensionScopeAgentTest`（24）：未完成/已完成 Future、join、park/parkNanos、
  park 许可不误报、ReentrantLock、synchronized 竞争、Object.wait、Semaphore、
  CountDownLatch、Thread.sleep→SLEEP 分类、纯计算不误报、第三方隐藏等待、
  嵌套传播、异常清理、线程本地无串扰、throwIfSuspended、openStrict 自动抛出

集成测试通过 Attach API 自引导加载 Agent（surefire 已配
`-Djdk.attach.allowAttachSelf=true`），在真实 JDK 25 上验证插桩正确性；
JDK 不兼容时按 fail-open 语义跳过。

## 6. 常见问题

**Q：还需要 -javaagent 参数吗？**
不需要。`ServerBootstrap` 启动时已通过反射自启动 Agent 并完成初始化
（与 hotfix 同款，只需 `-Djdk.attach.allowAttachSelf=true`）。
`-javaagent` 仍作为最稳的可选路径保留；两种方式幂等，叠加不会重复插桩。

**Q：不用 Agent 只用 API 会怎样？**
作用域 API 正常工作但永远观测不到挂起（`hasSuspended` 恒 false），
初始化时会告警 "agent 未加载"。

**Q：能用于 JDK 21/22/23/24？**
当前白名单仅 25.0.3（需求基线）。扩展需先核对该发行版 VirtualThread
结构，再将其加入 `allow-feature/allow-version` 并通过集成测试。

**Q：检测开启后性能开销？**
未采样/关闭态：NOOP 单例 + 钩子空转（一次静态读 + 一次 TL 读）；
采样内：每次挂起若干原始字段写；汇总在独立守护线程；
插桩完成后类加载 transformer 已自注销，无分发开销。
生产灰度建议 `default-sample-rate = 0.01` 起步，压测达标后提升。

**Q：检测结果能用于业务分支（如决定是否重试）吗？**
设计上仅用于诊断与约束验证。fail-fast（`openStrict` /
`@NonSuspending(failFast=true)` / `throwIfSuspended`）是唯一的例外：
它面向"硬约束"场景的中止语义，而不是常规业务流程控制。
