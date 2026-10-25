# 虚拟线程挂起检测生产方案需求文档

## 1. 文档信息

| 项目 | 内容 |
|---|---|
| 文档状态 | 草案 |
| 目标项目 | Playmore |
| 目标运行时 | Java 25 |
| Vert.x 版本 | 5.0.10 |
| 核心方案 | Java Agent + 轻量作用域 + 静态检查 + JFR 辅助诊断 |
| 主要用途 | 识别指定业务逻辑执行期间是否发生虚拟线程挂起 |

## 2. 背景

项目使用 Vert.x 虚拟线程模型。业务逻辑除了显式调用 `Future.await()`，还可能通过以下方式进入等待：

- `Future.get()`、`CompletableFuture.join()`
- `ReentrantLock`、`synchronized`、`Object.wait()`
- `Semaphore`、`CountDownLatch`
- `Thread.sleep()`
- Socket、文件、数据库等阻塞 I/O
- 第三方工具包内部的阻塞操作

Vert.x 和 JDK 没有公开的同步 API，可以在方法返回时直接判断该方法执行期间是否发生过任意虚拟线程挂起。JFR 能覆盖较多等待事件，但事件异步交付，全量采集调用栈在高并发场景可能带来明显开销。

生产方案采用 Java Agent 在 Java 25 虚拟线程底层挂起路径进行轻量插桩，只在指定业务作用域激活时记录布尔值、计数和类型位图；静态检查用于识别可能挂起的调用链；JFR 仅作为 pinning 和问题诊断的辅助能力。

## 3. 术语定义

### 3.1 业务作用域

由目标方法进入到退出所形成的执行区间。作用域与当前 Java 虚拟线程绑定，支持嵌套。

### 3.2 挂起

本方案中的“挂起”是指虚拟线程因为等待、阻塞或调度操作进入 JDK 虚拟线程 park/unmount 路径，并在之后恢复执行。

以下情况属于检测目标：

- Future 等待
- 锁和同步器等待
- sleep
- 支持虚拟线程的阻塞 I/O
- 第三方代码最终触发的虚拟线程 park/unmount

### 3.3 Pinning

虚拟线程阻塞时无法从 carrier 平台线程卸载，导致 carrier 被持续占用。Pinning 与正常挂起是不同问题，需要单独统计和告警。

### 3.4 非挂起

以下情况不属于本方案的挂起事件：

- CPU 密集计算
- 忙循环
- 普通方法调用
- 已完成 Future 的立即返回
- 操作系统或 JVM 的普通 CPU 调度抢占

## 4. 建设目标

1. 对指定业务方法的单次执行，同步返回“是否发生过虚拟线程挂起”。
2. 覆盖最终进入 JDK 虚拟线程 park/unmount 路径的第三方阻塞操作。
3. 在高并发生产环境保持较低性能开销。
4. 支持嵌套作用域、异常退出和采样检测。
5. 不采集每次挂起的完整调用栈，不在挂起热路径打印日志。
6. 对不兼容的 JDK 版本安全降级，不影响业务服务启动和运行。
7. 通过静态检查补充识别“可能挂起”的调用链。
8. 通过 JFR 辅助监控 `VirtualThreadPinned` 和问题现场。

## 5. 非目标

1. 不承诺检测所有 JNI、FFM 或 native 方法中的直接阻塞。
2. 不将检测结果作为事务提交、并发控制或核心业务分支依据。
3. 不在生产环境默认采集每一次挂起的完整调用栈。
4. 不提供通用 Java profiler 或完整线程调度分析能力。
5. 不保证兼容未经验证的 JDK 厂商、主版本或补丁版本。
6. 不把 CPU 抢占、GC safepoint 停顿定义为业务挂起。

## 6. 生产方案总览

### 6.1 Java Agent

Java Agent 负责在服务启动阶段对 Java 25 虚拟线程相关内部类进行插桩。

插桩目标应覆盖：

- 正常 park/unmount 路径
- 定时 park/sleep 路径
- 无法卸载而转为 carrier 阻塞的关键路径（若当前 JDK 实现可稳定识别）

具体类名、方法名和字节码位置必须通过目标 Java 25 发行版源码与集成测试确认，不得仅依赖假设硬编码。

### 6.2 轻量业务作用域

业务通过手动 API 或注解开启检测作用域：

- 手动 API：`SuspensionScope.open(logicName)`
- 注解方式：`@DetectSuspension`
- 策略注解：`@NonSuspending`

作用域使用虚拟线程本地状态保存，不在挂起热路径访问全局 `ConcurrentHashMap`。

### 6.3 静态检查

构建阶段检查 `@NonSuspending` 方法的直接和间接调用链，识别已知阻塞 API，并输出编译错误或告警。

静态检查用于判断“可能挂起”，运行时 Agent 用于判断“本次执行实际发生挂起”。

### 6.4 JFR 辅助诊断

生产环境默认仅保留低频、长阈值的 `jdk.VirtualThreadPinned` 监控。详细的 `ThreadPark`、Monitor、Socket 和 File 事件仅在灰度、测试或问题诊断期间临时开启。

## 7. 功能需求

### FR-001 Agent 启动

- Agent 必须支持通过 `-javaagent` 启动。
- Agent 必须在业务类初始化前完成虚拟线程关键路径插桩。
- Agent 启动日志必须输出自身版本、JDK 版本、JDK 厂商和兼容性结果。
- Agent 不得输出敏感参数、令牌或完整 JVM 环境变量。

### FR-002 JDK 兼容性校验

- Agent 必须维护经过验证的 JDK 版本范围。
- 启动时必须校验目标类、方法签名和关键字节码结构。
- 校验失败时必须采用 fail-open：关闭检测功能并允许业务继续启动。
- 校验失败必须输出一次明确告警和一个可观测指标。
- 不得在未知字节码结构上继续执行模糊插桩。

### FR-003 作用域 API

作用域必须提供：

- 开启作用域
- 查询当前作用域
- 查询是否发生挂起
- 查询挂起次数
- 查询挂起类型位图
- 正常关闭
- 异常关闭

推荐使用 `AutoCloseable`，确保 `try-with-resources` 下可靠清理。

### FR-004 同步结果

- 目标方法退出时必须能够同步读取当前作用域结果。
- 结果不得依赖 JFR 异步回调。
- 结果至少包含：
  - `suspended`
  - `suspendCount`
  - `suspendTypeBits`
  - `firstSuspendNanos`（可选）
- 未发生挂起时不得创建事件明细对象。

### FR-005 嵌套作用域

- 同一虚拟线程必须支持嵌套作用域。
- 内层作用域挂起时，内层结果必须标记为挂起。
- 内层作用域关闭时，其挂起结果必须向外层传播。
- 外层作用域关闭后必须清理全部线程本地状态。
- 异常退出不得造成作用域泄漏或污染后续请求。

### FR-006 挂起分类

在不增加明显热路径开销的前提下，至少支持以下位图分类：

- `PARK`
- `TIMED_PARK`
- `SLEEP`
- `PINNED_OR_CARRIER_BLOCK`
- `UNKNOWN`

若 JDK 底层路径无法低成本区分 Future、锁和 I/O，不要求在运行时进一步细分；详细分类交由诊断模式或 JFR 完成。

### FR-007 注解接入

- 支持 `@DetectSuspension` 标记需要运行时检测的方法。
- 支持 `@NonSuspending` 标记原则上不允许挂起的方法。
- `@NonSuspending` 方法实际发生挂起时，必须输出采样告警和指标。
- 注解接入不得通过每次调用的反射解析实现。
- 注解信息应在编译期、类加载期或代理初始化阶段缓存。

### FR-008 采样

- 支持全局采样率。
- 支持按逻辑名称覆盖采样率。
- 未采样请求不得创建作用域对象或执行指标标签拼接。
- 同一个作用域及其子作用域应保持一致的采样决策。

### FR-009 日志

- 挂起热路径禁止同步日志。
- 作用域结束后允许按采样策略输出摘要日志。
- `@NonSuspending` 违规日志必须支持频率限制。
- 日志允许包含逻辑名称、挂起类型和次数。
- 日志不得默认包含 roleId、玩家数据、完整请求体或敏感信息。

### FR-010 指标

至少提供：

- `virtual_thread.suspension.scope.total{logic,result}`
- `virtual_thread.suspension.event.total{logic,type}`
- `virtual_thread.suspension.agent.compatible`
- `virtual_thread.suspension.scope.dropped.total{reason}`
- `virtual_thread.pinned.total{service}`

指标标签禁止使用：

- roleId
- traceId
- Java thread ID
- 请求 ID
- 完整异常消息

### FR-011 静态检查

静态检查必须支持识别以下已知调用：

- Vert.x `Future.await()`
- JDK `Future.get()`
- `CompletableFuture.join()`
- `Thread.sleep()`
- `Object.wait()`
- `LockSupport.park*()`
- 常见锁、Latch、Semaphore 阻塞方法
- 项目维护的第三方阻塞 API 黑名单

静态检查必须：

- 支持直接调用检测。
- 尽可能支持项目内跨方法调用链检测。
- 对无法分析的反射和动态代理调用明确标记为未知。
- 支持白名单及带原因的抑制配置。

### FR-012 JFR 辅助模式

- 默认不全量开启 `jdk.ThreadPark` 调用栈采集。
- 支持按配置开启 `jdk.VirtualThreadPinned`。
- 支持问题诊断时临时开启详细事件。
- JFR 回调不得参与业务作用域同步结果计算。
- 详细诊断模式必须有启用时长和自动关闭机制。

### FR-013 动态降级

出现以下情况时必须支持自动关闭或手动关闭检测：

- Agent 兼容性校验失败
- 指标或日志系统异常
- 检测异常率超过阈值
- 性能保护开关触发

降级不得影响虚拟线程原有调度语义。

## 8. 热路径约束

在虚拟线程挂起钩子中只允许执行：

1. 获取当前线程本地检测状态。
2. 空值判断。
3. 更新布尔值、整数计数或位图。
4. 必要的父作用域状态标记。

热路径禁止：

- 日志输出
- 调用栈采集
- 对象创建
- 字符串拼接
- JSON 序列化
- Micrometer 标签构造
- 全局锁
- 全局 Map 写入
- Socket、文件或数据库操作
- JFR 自定义事件提交（除非压测证明满足指标且默认关闭）

## 9. 性能需求

### NFR-PERF-001 关闭状态

检测功能关闭时：

- 不得创建业务作用域对象。
- 不得写入线程本地状态。
- 不得生成检测日志和指标。
- 相对无 Agent 基线的 CPU、吞吐和延迟变化必须在压测噪声范围内。

### NFR-PERF-002 开启状态

在生产建议配置和代表性压测流量下，目标为：

- CPU 增幅不超过 1%。
- 整体吞吐下降不超过 1%。
- P99 延迟增幅不超过 2%。
- GC 次数和停顿无显著增长。
- 对象分配速率增幅不超过 1%。

以上为验收目标，不是未经压测的性能承诺。

### NFR-PERF-003 挂起钩子

- 每次挂起事件原则上只允许一次线程本地读取、一次分支和若干原始类型写入。
- 不得为每次挂起分配事件对象。
- 未启用作用域的虚拟线程必须快速返回。

### NFR-PERF-004 默认采样

- 首次生产灰度默认采样率建议为 1%。
- 只有压测和灰度满足指标后才能提高采样率。
- `@NonSuspending` 关键逻辑可单独配置更高采样率。

## 10. 可靠性需求

- Agent 或检测模块异常不得导致业务请求失败。
- Agent 不得改变虚拟线程的异常、超时、中断和取消语义。
- Agent 不得吞掉业务异常。
- Agent 不得改变锁和 Future 的完成顺序。
- 作用域清理必须在 `finally` 路径执行。
- 检测计数溢出时应饱和或安全回绕，不得抛出异常。
- 指标系统不可用时检测逻辑必须继续安全运行或自动降级。

## 11. 兼容性需求

首期兼容范围：

- 项目当前使用的 Java 25 发行版和补丁版本。
- Vert.x 5.0.10。
- Windows 开发环境和项目生产运行环境。

每次升级以下组件时必须重新执行兼容性测试：

- JDK 主版本或补丁版本
- JDK 厂商
- Vert.x 版本
- Java Agent 字节码框架版本
- 构建插件或混淆配置

## 12. 安全需求

- Agent 包必须通过项目依赖和制品校验流程。
- 生产启动参数不得从不可信路径加载 Agent。
- 检测日志不得泄露用户数据、鉴权信息或请求正文。
- 诊断模式必须受配置和运维权限控制。
- 禁止通过远程输入动态指定任意待插桩类或方法。

## 13. 测试需求

### 13.1 正确性测试

- 未完成 `Future.get()`：必须标记挂起。
- 已完成 `Future.get()`：不得标记挂起。
- Vert.x `Future.await()`：Future 未完成时必须标记。
- `CompletableFuture.join()`：未完成时必须标记。
- `ReentrantLock` 竞争：必须标记。
- Java 25 `synchronized` 竞争：必须标记。
- `Object.wait()`：必须标记。
- `Semaphore.acquire()`：许可证不足时必须标记。
- `CountDownLatch.await()`：计数未归零时必须标记。
- `Thread.sleep()`：必须标记并分类。
- 阻塞 Socket/File I/O：在目标 JDK 支持 unmount 时必须标记。
- 普通计算方法：不得误报。
- 第三方库内部 Future 等待：最终进入挂起路径时必须标记。

### 13.2 作用域测试

- 单层作用域结果正确。
- 多层嵌套作用域结果向父级传播。
- 内层未挂起、外层挂起时结果正确。
- 异常退出后线程本地状态被清理。
- 取消、中断和超时场景结果正确。
- 连续复用 Vert.x 业务线程上下文时无状态串扰。

### 13.3 兼容性测试

- 支持版本可成功插桩。
- 不支持版本自动 fail-open。
- 方法签名变化时拒绝模糊插桩。
- Agent 重复加载或配置错误时给出明确提示。

### 13.4 性能测试

至少对比：

1. 不加载 Agent。
2. 加载 Agent但关闭检测。
3. 开启 Agent，采样率 1%。
4. 开启 Agent，采样率 10%。
5. 开启 Agent，采样率 100%。
6. JFR pinning 常驻模式。
7. JFR 详细诊断模式。

测试指标包括：

- CPU
- 吞吐
- P50/P95/P99 延迟
- 对象分配速率
- GC 次数和停顿
- carrier 使用情况
- 虚拟线程数量
- 挂起事件频率

## 14. 可观测性与告警

以下情况需要告警：

- Agent 与 JDK 不兼容。
- Agent 插桩失败。
- `@NonSuspending` 逻辑检测到实际挂起。
- `VirtualThreadPinned` 超过阈值。
- 检测模块自动降级。
- 采样或指标数据被丢弃。

告警必须频率限制，禁止单次挂起产生单条生产告警。

## 15. 发布计划

### 阶段一：原型验证

- 锁定目标 Java 25 发行版和补丁版本。
- 定位并验证虚拟线程实际 park/unmount 路径。
- 完成 Future、锁、sleep、I/O 最小测试集。
- 验证同步返回结果能力。

### 阶段二：测试环境

- 接入少量明确的业务入口。
- 默认采样率 1%。
- 完成正确性、异常和兼容性测试。
- 完成基线性能压测。

### 阶段三：灰度环境

- 单节点或少量节点启用。
- 观察 CPU、P99、GC、pinning 和误报。
- 验证自动降级开关。
- 逐步将采样率从 1% 提升到 10%。

### 阶段四：生产启用

- 默认保持低采样率。
- 仅关键 `@NonSuspending` 逻辑提高采样率。
- JFR 常驻只监控 pinning 和长阈值事件。
- 详细 JFR 诊断必须限时开启。

## 16. 验收标准

1. 指定方法退出时可同步获得本次执行是否发生挂起。
2. 能覆盖 Future、锁、同步器、sleep 和支持虚拟线程的阻塞 I/O。
3. 第三方库只要最终进入虚拟线程挂起路径即可被识别。
4. 已完成 Future 和纯计算逻辑不得误报。
5. 嵌套作用域和异常清理正确。
6. 不兼容 JDK 自动 fail-open，不影响服务启动。
7. 挂起热路径无日志、无调用栈采集、无全局 Map 写入和无事件对象分配。
8. 生产配置满足性能验收目标。
9. `@NonSuspending` 静态检查能够识别主要已知阻塞 API。
10. JFR 只作为 pinning 和限时诊断辅助，不参与同步结果计算。

## 17. 风险与应对

| 风险 | 影响 | 应对措施 |
|---|---|---|
| 依赖 JDK 内部实现 | JDK 升级后插桩失效 | 版本白名单、签名校验、集成测试、fail-open |
| Bootstrap 类插桩错误 | 可能影响 JVM 稳定性 | 精确匹配、禁止模糊插桩、灰度发布 |
| native 阻塞无法完整检测 | 出现漏报 | JFR pinning 辅助监控并明确能力边界 |
| 高频作用域产生分配 | 增加 GC | 采样、轻量状态、避免每次挂起分配 |
| 热路径日志或指标 | 延迟和吞吐下降 | 作用域结束后异步汇总、频率限制 |
| 静态分析误报 | 影响研发体验 | 白名单、原因注释、分级告警 |
| 检测结果被误用于业务控制 | 引入正确性风险 | API 和文档明确仅用于诊断与约束验证 |

## 18. 待确认事项

- [ ] 生产使用的 JDK 25 厂商及准确补丁版本。
- [ ] 首批接入的业务逻辑清单。
- [ ] `@NonSuspending` 违规是日志、指标还是测试环境直接失败。
- [ ] 首次灰度采样率及性能验收流量模型。
- [ ] Java Agent 独立模块还是放入现有 `hotfix`/新建 instrumentation 模块。
- [ ] 静态检查使用注解处理器、ArchUnit、Error Prone 还是 CodeGraph 辅助工具。

## 19. 落地后的使用伪代码

以下代码只描述预期接口、调用关系和行为，不代表最终类名或可直接编译的实现。

### 19.1 服务启动

生产进程通过 `-javaagent` 加载检测 Agent：

```powershell
java `
  -javaagent:playmore-suspension-agent.jar=config/suspension-agent.conf `
  -jar game-server.jar
```

建议配置：

```hocon
suspension-agent {
  enabled = true
  default-sample-rate = 0.01
  fail-open = true

  logic-overrides {
    "PlayerActor.handleCommand" = 0.10
    "PlayerFlushDb" = 0.01
  }

  non-suspending {
    violation-log-enabled = true
    violation-metric-enabled = true
    violation-log-interval-seconds = 60
  }

  jfr-pinned {
    enabled = true
    threshold-ms = 20
  }
}
```

启动时 Agent 执行兼容性校验：

```java
agentmain(instrumentation, config):
    runtime = RuntimeInfo.current()
    compatibility = JdkCompatibility.verify(runtime)

    if compatibility.unsupported():
        Metrics.agentCompatible(0)
        Log.warnOnce("虚拟线程检测已关闭", compatibility.reason())
        return                         // fail-open，不影响业务启动

    transformer = VirtualThreadTransformer.forRuntime(runtime)
    instrumentation.install(transformer)
    Metrics.agentCompatible(1)
```

### 19.2 手动作用域接入

适合首批灰度入口和需要显式处理结果的代码：

```java
PlayerResult handleCommand(PlayerCommand command):
    if !SuspensionDetector.shouldSample("PlayerActor.handleCommand"):
        return executeCommand(command)

    try scope = SuspensionScope.open("PlayerActor.handleCommand"):
        try:
            result = executeCommand(command)
            return result
        finally:
            summary = scope.result()
            SuspensionReporter.publish(summary)
```

`executeCommand()` 内无论直接还是通过第三方库触发等待，只要最终进入目标 JDK 的虚拟线程挂起路径，当前作用域都会被标记。

### 19.3 读取同步结果

方法退出前可以同步读取本次执行结果：

```java
try scope = SuspensionScope.open("LoginHandler.beginGame"):
    result = loginService.beginGame(request)

    if scope.hasSuspended():
        debugContext.put("suspendCount", scope.suspendCount())
        debugContext.put("suspendTypes", scope.suspendTypes())

    return result
```

检测结果只能用于诊断信息，不得写成：

```java
// 禁止：不能用检测结果决定事务、锁或核心业务流程
if scope.hasSuspended():
    rollbackBusinessTransaction()
```

### 19.4 注解方式接入

适合接口稳定、调用频率和采样策略明确的入口：

```java
@DetectSuspension(
    logic = "PlayerActor.handleCommand",
    sampleRate = 0.10
)
PlayerResult handleCommand(PlayerCommand command):
    return executeCommand(command)
```

编译期或类加载期生成的等价逻辑：

```java
invokeWithDetection(target, arguments):
    if !sampler.shouldSample(logicName):
        return target.invoke(arguments)

    try scope = SuspensionScope.open(logicName):
        try:
            return target.invoke(arguments)
        finally:
            reporter.publish(scope.result())
```

运行时不得为每次调用反射解析注解。

### 19.5 `@NonSuspending` 约束

适合明确要求执行期间不能等待的 Actor 状态修改或关键计算逻辑：

```java
@NonSuspending(logic = "PlayerActor.applyReward")
void applyDamage(Entity attacker, Entity target, long damage):
    target.changeHp(-damage)
    updateBattleState(attacker, target)
```

若运行时实际发生挂起：

```java
onScopeClosed(scope):
    if scope.nonSuspending() && scope.hasSuspended():
        Metrics.increment(
            "virtual_thread.non_suspending.violation",
            "logic", scope.logicName()
        )

        RateLimitedLogger.warn(
            key = scope.logicName(),
            message = "NonSuspending 逻辑发生虚拟线程挂起",
            suspendTypes = scope.suspendTypes(),
            suspendCount = scope.suspendCount()
        )
```

不得在实际挂起钩子中直接执行上述日志和指标逻辑。

### 19.6 嵌套作用域

```java
try outer = SuspensionScope.open("PlayerActor.handleRequest"):
    validateRequest()

    try inner = SuspensionScope.open("PlayerActor.loadRemoteData"):
        remoteData = thirdPartyClient.load().get()   // 发生挂起

    updatePlayer(remoteData)

    assert inner.hasSuspended() == true
    assert outer.hasSuspended() == true              // 子作用域结果向父级传播
```

作用域关闭逻辑：

```java
close(scope):
    current = ScopeLocal.current()
    assert current == scope

    parent = scope.parent()
    if parent != null && scope.hasSuspended():
        parent.mergePrimitiveState(scope)

    ScopeLocal.set(parent)
```

### 19.7 Agent 挂起钩子

Agent 插入到经过验证的 Java 25 虚拟线程挂起路径中的逻辑必须保持极简：

```java
onVirtualThreadSuspend(suspendType):
    state = ScopeLocal.currentState()

    if state == null:
        return

    state.suspended = true
    state.suspendCount = saturatingIncrement(state.suspendCount)
    state.suspendTypeBits |= suspendType.bit

    if state.firstSuspendNanos == 0:
        state.firstSuspendNanos = System.nanoTime()
```

钩子中禁止：

```java
onVirtualThreadSuspend(type):
    Log.warn(...)                    // 禁止
    Metrics.increment(...)           // 禁止
    Thread.currentThread().getStackTrace() // 禁止
    new SuspensionEvent(...)         // 禁止
    globalMap.put(...)               // 禁止
```

### 19.8 未采样调用

```java
invokeBusinessLogic(logicName, action):
    if !Sampler.shouldSample(logicName):
        return action.run()           // 不创建作用域，不写 ThreadLocal

    try scope = SuspensionScope.open(logicName):
        return action.run()
```

一次外层采样决策应传递给子作用域，避免同一调用链反复计算随机数。

### 19.9 异步汇总

作用域关闭后才允许产生摘要，并通过有界队列异步汇总：

```java
publish(summary):
    if !summary.hasSuspended() && !summary.nonSuspending():
        return

    compact = CompactSummary.fromPrimitiveFields(summary)

    if !boundedQueue.offer(compact):
        droppedCounter.increment()
```

消费端：

```java
reportLoop():
    while running:
        summary = boundedQueue.take()
        metrics.record(summary)

        if summary.requiresWarning():
            rateLimitedLogger.warn(summary)
```

队列已满时必须丢弃诊断数据，不能反向阻塞业务虚拟线程。

### 19.10 静态检查使用

```java
@NonSuspending
void updateState():
    repository.loadAsync().join()     // 构建失败：调用已知阻塞方法
```

允许的抑制必须填写原因：

```java
@SuppressSuspensionCheck(
    reason = "仅在服务关闭阶段调用，不位于 Actor 请求处理链"
)
void flushOnShutdown():
    saveFuture.get()
```

构建输出示例：

```text
SuspensionCheckError:
  method: PlayerActor.updateState
  call chain:
    PlayerActor.updateState
      -> PlayerRepository.load
      -> CompletableFuture.join
  reason: @NonSuspending 方法可能发生等待
```

### 19.11 JFR pinning 辅助监控

JFR 不参与 `scope.hasSuspended()` 的同步计算，只负责低频 pinning 诊断：

```java
startPinnedMonitor():
    if !config.jfrPinnedEnabled():
        return

    stream = new RecordingStream()
    stream.enable("jdk.VirtualThreadPinned")
          .withThreshold(Duration.ofMillis(config.pinnedThresholdMs()))
          .withStackTrace()

    stream.onEvent("jdk.VirtualThreadPinned", event ->
        pinnedReporter.publish(event)
    )

    stream.startAsync()
```

`PinnedReporter` 必须采样、限频，并禁止在 JFR 回调中执行慢速 I/O。

### 19.12 业务测试伪代码

```java
test "未完成 Future 应标记挂起":
    future = new CompletableFuture()

    Thread.startVirtualThread(() ->
        try scope = SuspensionScope.openForTest("future-get"):
            scheduleLater(() -> future.complete("ok"))
            value = future.get()

            assert value == "ok"
            assert scope.hasSuspended() == true
            assert scope.suspendCount() >= 1
    ).join()
```

```java
test "已完成 Future 不应误报":
    future = CompletableFuture.completedFuture("ok")

    Thread.startVirtualThread(() ->
        try scope = SuspensionScope.openForTest("completed-future"):
            value = future.get()

            assert value == "ok"
            assert scope.hasSuspended() == false
    ).join()
```

```java
test "纯计算逻辑不应误报":
    Thread.startVirtualThread(() ->
        try scope = SuspensionScope.openForTest("calculation"):
            result = calculateDamage()

            assert result > 0
            assert scope.hasSuspended() == false
    ).join()
```

### 19.13 推荐的首批业务接入方式

```java
@DetectSuspension(logic = "BeginGameHandler.handle", sampleRate = 0.01)
handleBeginGame(request)

@DetectSuspension(logic = "PlayerActor.handleCommand", sampleRate = 0.01)
handlePlayerCommand(command)

@NonSuspending(logic = "PlayerActor.flushDb")
applyTickMutation()
```

首批只接入少量入口，确认正确性和性能后再扩大范围，不建议首次发布即对所有方法进行自动代理。
