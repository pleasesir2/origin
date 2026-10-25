# 55 · ThreadLocal 治理与虚拟线程安全方案

> 状态：**待评审 / 未实施**
> 前置文档：`47-rpc-virtual-thread-execution-domain-plan.md`（虚拟执行域）、
> `53-jdk-style-reentrant-async-readwrite-lock-plan.md` §9.1 / §12（lineage 与任务边界）、
> `54-coroutine-lock-correctness-hardening-and-simplification-plan.md` §5.4（forceCloseFrom）、
> `opentelemetry-tracing-unification-plan.md` §9.2（ContextSnapshot 快照模型）
> 关联规范：`AGENTS.md` §1（EventBus）/ §2（Metrics 枚举）/ §3（模块依赖）/ §7（协程锁）

---

## 0. 阅读指引（TL;DR）

本方案解决一个问题：**`ThreadLocal` 的声明点在当前工程里不可枚举、清理契约靠注释、虚拟线程化后成本模型反转。**

三句话结论：

1. **临时虚拟线程（thread-per-task）不会因"忘记清理"泄漏** —— 线程死亡即整个 `ThreadLocalMap` 变垃圾。它的真实代价是**分配放大**，而放大量已被 `RpcVirtualExecutionDomain` 的 `max-active` 有界准入夹住，是**可算、可配、可观测**的有限值。
2. **常驻虚拟线程数量是启动期常量（个位数～十几条）**，内存上限固定；但它们是**真泄漏的唯一入口**（长命 + 循环复用），必须在循环体末尾清扫。
3. **真正会串数据、会泄漏的是平台线程池**（Vert.x EventLoop / WORKER / Disruptor 消费线程），这些线程永生。

因此治理重点排序是：**声明点收口（P0）> 任务边界统一清扫（P1）> 缓存型 TL 线程模型解耦（P2）> 长命线程循环清扫（P3）> 第三方库缓解（P4）**。

新增的核心原语只有一个：**`TaskLocal` —— 全部任务级上下文共用「单个 ThreadLocal 承载的槽位数组」**，
由此得到三个结构性收益：
- 虚拟线程的 `ThreadLocalMap` 只有 **1 个 entry**（而非 N 个），分配量最小且与 TL 数量无关；
- 清扫是 **O(1) 的一次 `remove()`**，**不可能遗漏某个 TL**；
- 读写是「1 次 TL 读 + 数组索引」，比 N 个独立 TL 的 N 次 hash 探测**更快**。

---

## 1. 风险模型：把"担心"拆成三类可判定的事实

### 1.1 JDK 事实基线（结论的依据，不可跳过）

| 事实 | 含义 |
|---|---|
| `ThreadLocalMap` 的 **key 是弱引用，value 是强引用** | value 的存活期 = **线程存活期**（不是 TL 对象存活期）。这是"忘记 remove 就泄漏"的唯一机制 |
| 虚拟线程是 **thread-per-task**，任务结束线程终止 | 线程对象不可达 → `threadLocals` 字段整体不可达 → **value 一起被回收**。**不清理 ≠ 泄漏** |
| 虚拟线程**不复用**（carrier 复用，虚拟线程本身不复用） | 上一个任务的 TL 值**不可能**被下一个任务读到 → **不存在脏数据串线** |
| `ThreadLocalRandom` 的状态存在 `Thread` 的**字段**上，不走 `ThreadLocalMap` | 项目中 4 处 `ThreadLocalRandom` **无需任何治理** |
| `InheritableThreadLocal` 在**创建**子线程时复制引用 | 虚拟线程创建频率极高 → 复制成本 × N，且父任务对象被子任务强引用 → **真泄漏**。必须全面禁止 |
| JDK 25 的 `Thread.Builder.OfVirtual` **没有**禁用 ThreadLocal 的开关（预览期的 `allowSetThreadLocals` 已移除） | 不能靠 JVM 层"关掉 TL"，只能靠工程约束 |

### 1.2 三类风险与项目对应

| # | 风险 | 成立条件 | 后果 | 项目现状 |
|---|---|---|---|---|
| **R1** | 内存**放大**（非泄漏） | 高并发虚拟线程 × 每线程重 value | GC 压力上升；TL 缓存收益归零、成本翻倍 | 已有硬闸：`RpcVirtualExecutionDomain` 的 `max-active` / `max-queued` 两级有界准入（`transport/.../execution/RpcVirtualExecutionDomain.java:209-236`）→ **峰值有上界** |
| **R2** | **真泄漏**：长命虚拟线程 | 虚拟线程内跑 `while` 循环，TL 只增不清 | 与平台线程等价的泄漏 | `ChatFanoutIndex` lane（`game/.../chat/ChatFanoutIndex.java:242`）、`EtcdServiceRegistry` 3 处（`:571/:634/:674`）、`EtcdConfigWatcher:254`、`HotfixReconciler:71` |
| **R3** | **真泄漏 + 脏数据串线**：平台线程池 | 常驻复用线程忘记 remove | 泄漏 + 上一个请求的上下文串到下一个请求（**比泄漏更危险**：会串错 roleId / traceId / 锁身份） | Vert.x EventLoop、WORKER（`DoGroovyActor`）、Disruptor 消费线程 |

### 1.3 R1 的定量公式（回答"到底会不会爆"）

```
虚拟线程侧 TL 峰值内存
  ≈ max-active × ( ThreadLocalMap 开销 + Σ 各 TL value 大小 )

ThreadLocalMap 开销 ≈ Entry[16] 数组头 + N × Entry(WeakRef + value 引用)
                     ≈ 96B + N × 32B      （N = 该线程实际 set 过的 TL 数）
```

以本工程为例：假设 `max-active = 256`，虚拟执行域内活跃 TL 为 `RpcExecutionContext` +
`CoroutineLineages`(2) + `LockContexts` + OTel Context + Log4j2 MDC ≈ 6 个：

- **现状**：`256 × (96B + 6×32B) ≈ 256 × 288B ≈ 72 KB`（TL 骨架）+ value 自身。
- **本方案 P1 后**（6 个业务 TL 合并为 1 个槽位数组 entry）：
  `256 × (96B + 1×32B + Object[16]=96B) ≈ 256 × 224B ≈ 57 KB`，且**槽位数量再增长不改变 entry 数**。

**结论**：R1 在有界准入下**根本不是内存问题**（KB 量级），真正值得关心的是
**每任务的分配次数（GC 频率）**，而这一项的最大贡献者不是业务 TL，而是**第三方库**
（Log4j2 garbage-free 的 `MutableLogEvent` + `StringBuilder`、Netty `PoolThreadCache`），见 §3。

> ✅ **正式回答用户的两个判断**：
> - "临时的虚拟线程这点不用担心" —— **正确**，且已有 `max-active` 兜住上界，本方案 P1 会把这个上界再压低一档并使其与 TL 数量解耦。
> - "常驻的创建也不会太多" —— **正确**，常驻虚拟线程数 = `chat.fanout.lanes` + 4 个固定守护线程，是**启动期常量**、个位数～十几条。但**恰恰因为它们长命，它们是 R2 的唯一入口**，必须显式清扫（P3）。

---

## 2. 现状全量盘点（主干代码 13 个 `ThreadLocal` 字段）

> 盘点方法：`ThreadLocal` 全仓检索 + 排除 `src/test`、`gm-admin`（独立 RuoYi 后台，不在本方案范围）、
> `benchmark`。`ThreadLocalRandom` 不计入（§1.1）。

### 2.1 A 类：上下文型（task-scoped）—— 虚拟线程下是**正确**用法

| # | 位置 | 字段 | 清理契约 | 评级 |
|---|---|---|---|---|
| A1 | `transport/.../grpc/execution/RpcExecutionContext.java:15` | `CURRENT` | `RpcVirtualExecutionDomain.execute` 的 `finally { exit() }`（`:169-171`） | ✅ 健康 |
| A2 | `common/.../lock/CoroutineLineages.java:22` | `TL`（lineage） | 三道防线：`clearTaskLocal()` + `CoroutineLockTaskBoundary`（`api/.../lock/CoroutineLockTaskBoundary.java:50`）+ 空闲回收器 | ✅ 健康（最佳范例） |
| A3 | `common/.../lock/CoroutineLineages.java:23` | `INBOUND_HINT` | 同上 | ✅ 健康 |
| A4 | `common/.../lock/LockContexts.java:11` | `CURRENT` | 与 `ContextSnapshot.activate()` 共生命周期（`transport/.../ContextSnapshot.java:183-211`） | ✅ 健康 |
| A5 | `transport/.../grpc/proxy/FanOutScope.java:19` | `CURRENT` | `RpcFanOut` 调用前 `set`、`finally { clear }`；仅同步窗口有效 | ⚠️ 契约仅注释 |
| A6 | `common/.../groovy/ScriptExecutionGuard.java:35` | `DEADLINE_NANOS` | `enter/exit` 成对（`:57-73`） | ⚠️ 契约仅注释；跑在 **WORKER 平台线程**（R3） |
| A7 | `common/.../groovy/ScriptExecutionGuard.java:38` | `CHECKPOINT_COUNT` | 同上 | ⚠️ 同上 |
| A8 | `suspension-bootstrap/.../ScopeRegistry.java:25` | `CURRENT` | 最外层 `close` 即 `remove` + `ACTIVE_VIRTUAL_THREADS` map 同步移除 | ✅ 健康 |

### 2.2 B 类：缓存型（thread-cached）—— 虚拟线程下语义**直接失效**

| # | 位置 | 字段 | 问题 | 评级 |
|---|---|---|---|---|
| B1 | `common/.../util/KryoUtils.java:15,16,17` | `OUTPUT_LOCAL` / `INPUT_LOCAL` / `KRYO_LOCAL` | **从不 `remove`**；`Kryo` 是重对象（class 解析器 + 注册表 + 引用图），一旦落到虚拟线程就是「每请求 `new Kryo()` + 一份 `ThreadLocalMap`」。全仓仅 `common/.../util/FileUtil.java:38` 一处调用 | 🔴 最严重（但近似死代码） |
| B2 | `gateway/.../util/CodecUtil.java:58` | `CIPHER` | 注释声明"只在常驻 event-loop 线程"，**无任何机器上锁**。网关加解密若迁入虚拟执行域，立刻退化为每请求一次 `Cipher.getInstance`（JCA provider 查找，昂贵） | 🟠 高（约束靠注释） |
| B3 | `common/.../util/JwtUtil.java:93` | `CIPHER_THREAD_LOCAL` | 已用 `SoftReference` 包裹（内存压力可回收），风险最低；但同样是"注释即约束" | 🟡 中 |

### 2.3 附带发现（本方案顺带修的既有粗糙点）

| # | 位置 | 问题 |
|---|---|---|
| D1 | `common/.../util/KryoUtils.java:24,32` | `serialize` 返回 `output.getBuffer()`（整个 1024B 缓冲区，含尾部垃圾）而非 `output.toBytes()`。**这是一个正确性 bug**，恰好因当前唯一调用方 `FileUtil` 的读侧用 Kryo 反序列化（自带长度信息）而未暴露 |
| D2 | `api/.../handler/BaseRpcHandler.java:164` | 收尾用 `MdcUtil.clear()`（= `ThreadContext.clearAll()`，**清整表**）而非"精确还原前态"。不泄漏，但嵌套调用时会清掉外层 MDC。项目已有正确原语 `OTelInitializer.restoreMdc(previousMdc)`（`:224-229`），此处未用 |
| D3 | `ScriptExecutionGuard` | 跑在 `DoGroovyActor` 的 WORKER **平台线程**上，`exit()` 若因异常路径被跳过 → R3 泄漏 + 下一个脚本继承错误 deadline（**会导致正常脚本被误杀**） |

### 2.4 已验证为**健康、无需改动**的路径（避免执行者返工）

- `ContextSnapshot`（`transport/.../tracing/ContextSnapshot.java`）：capture → activate → **精确还原**（`activate()` 的 close 会 `restoreMdc(previousMdc)`），是本项目跨异步边界的正确范式。
- `OTelInitializer.activate(ctx)`（`:204-219`）：`finally { restoreMdc }`，因此 `GrpcProviderCallRuntime.applyBusinessMdc`（`:279-290`）写入的 `roleId` 会在 Scope close 时被还原，**不是缺陷**。
- `TracingInterceptor` / `RpcInterceptor` / `RpcContext`：已显式声明"禁止 ThreadLocal 跨线程保存状态"，状态挂在 `RpcInvocation` 上传递。**这是本项目已建立的正确方向，本方案与之一致。**

---

## 3. 第三方库的 ThreadLocal（用户特别关注项）

> 这一节是本方案**最容易被忽略、实际影响最大**的部分：业务 TL 一共 13 个，
> 而第三方库在一次请求里可能触碰的 TL 数量与 value 体积都更大，且**我们无法给它们加清理契约**。
> 唯一手段是：**JVM 参数 / 配置降级 + 线程模型约束（不让虚拟线程走到那条路径）+ 实测验证**。

### 3.1 Log4j2 —— 第三方里的头号项（项目版本 2.24.3，全异步）

**机制**：Log4j2 的 garbage-free 模式建立在「per-thread 复用可变对象」之上，这些 TL **设计上永不 remove**：

| TL 持有者 | value | 典型体积 |
|---|---|---|
| `ReusableLogEventFactory` | `MutableLogEvent`（含可增长 `StringBuilder`，用后 trim 到 ~518 chars） | ~1–2 KB |
| `AbstractStringLayout`（`PatternLayout` 基类） | 格式化用 `StringBuilder`（trim 到 2048 chars） | ~4 KB |
| `ReusableParameterizedMessage` / `ParameterFormatter` | 可重用 message + 参数数组 | 数百 B |
| `ThreadContext`（MDC） | `DefaultThreadContextMap` / `CopyOnWriteSortedArrayThreadContextMap` | 视 key 数 |

**虚拟线程下的成本反转**：每条虚拟线程**首次打日志**就要分配上面整套（≈ 5–8 KB + `ThreadLocalMap`），
任务结束全部变垃圾 → **garbage-free 的收益（复用）完全丧失，只剩它的成本（首次分配 + 大缓冲区）**。
这正是 Log4j2 官方 garbage-free 文档所述"线程数远大于并发数时不适用"的场景。

**开关**：`Constants.ENABLE_THREADLOCALS` 是**启动期静态常量**，只能由系统属性
`-Dlog4j2.enableThreadlocals=false` 改变（无法运行期切换；Web 容器环境下 Log4j2 会自动置 false 以防泄漏）。
置 false 后回到「每次 new LogEvent」路径 —— 分配更"碎"但**每次都更小**，且**无 TL 骨架**。

**决策矩阵**（不硬下结论，按实测选）：

| 场景 | 建议 |
|---|---|
| 日志几乎全部发生在平台线程（EventLoop / WORKER / Disruptor 消费）——**本项目当前形态** | 保持 `true`（garbage-free 有效） |
| 虚拟执行域内日志量大（chat provider 等已迁入虚拟线程的路径持续放量） | 实测后考虑 `false` |
| 无法判断 | 按 §9.4 的 heap dump / JFR 步骤实测，**用数据决策** |

**MDC 侧结论**：项目的 `MdcUtil` → `ThreadContext` 已由 `ContextSnapshot.activate()` /
`OTelInitializer.activate()` 做**精确还原**（§2.4），健康。唯一粗糙点是 D2。

### 3.2 Netty —— 第二号项（`netty-bom 4.1.137.Final`）

**机制**：
- 虚拟线程**不是** `FastThreadLocalThread` → `InternalThreadLocalMap` 退化到 `slowThreadLocalMap`（一个普通 `ThreadLocal`），内部是一个**可增长的 `Object[]`（初始 32 槽）**；
- `PooledByteBufAllocator` 的 `PoolThreadCache` 是 per-thread 的 **arena 缓存**（`useCacheForAllThreads` 默认 `true`）→ 每条碰过 pooled 分配的虚拟线程各挂一份 small/normal cache（**MB 级放大的潜在来源**）；
- `Recycler`（`ObjectPool`）同样 per-thread。

**本项目当前是否中招**：Vert.x 4.5 的 EventLoop 线程是 `FastThreadLocalThread`（安全路径）。
**风险点是"虚拟线程内分配 pooled ByteBuf"** —— 例如在虚拟执行域里做
`Buffer.buffer()` / protobuf → `ByteBuf` 编码。

**处置**（P4）：
1. **首选**：约束「虚拟线程内不做 pooled ByteBuf 分配」（编解码留在 EventLoop），并加 ArchUnit 提示规则；
2. **兜底 JVM 参数**：`-Dio.netty.allocator.useCacheForAllThreads=false`
   （关闭非 EventLoop 线程的 arena 缓存；EventLoop 侧仍走 arena，吞吐影响可忽略）；
3 . **禁用项**：不要用 `-Dio.netty.allocator.type=unpooled` 全局降级（会显著抬高 GC）。

### 3.3 JDK / OTel / 其他

| 库 | TL | 虚拟线程影响 | 处置 |
|---|---|---|---|
| `sun.nio.ch.Util.BufferCache` | per-thread direct `ByteBuffer` 缓存 | 虚拟线程直接做 NIO 会放大 direct 内存 | 本项目 I/O 全在 Vert.x EventLoop → **风险低**，仅纳入观测 |
| OpenTelemetry `ThreadLocalContextStorage` | `Context` | per-task，`makeCurrent` / `Scope.close` 已配对 | ✅ 已由 `ContextSnapshot` 统一管理，无需改动 |
| Groovy（`4.0.27`） | `MetaClassRegistry` / `InvokerHelper` 相关 | `DoGroovyActor` 是 WORKER **平台线程** | 风险低；纳入 §9.4 观测清单 |
| Disruptor（`3.4.4`） | 无自有 TL | 消费线程是常驻**平台线程** → 属 R3 | 由 `BaseTask` 的 `ContextSnapshot` 精确还原覆盖 ✅ |
| MongoDB driver / Vert.x gRPC / Guice / Micrometer / protobuf | 无显著 per-thread 重缓存 | — | 无需处置 |
| hutool（`5.8.40`） | `RandomUtil` → `ThreadLocalRandom` | 不走 `ThreadLocalMap` | 无需处置 |

---

## 4. 目标架构：三层治理

```
┌─────────────────────────────────────────────────────────────────────┐
│ L3 上锁层（编译期 + 构建期，零运行期成本）                              │
│   ThreadLocalUsageArchTest（T1–T6 白名单）                            │
│   ScopeIsolationProcessor 复用（已含 ThreadLocal 黑名单）              │
│   → 目标：新增 ThreadLocal「加不进来」                                 │
├─────────────────────────────────────────────────────────────────────┤
│ L2 边界层（一处接入，全路径受益）                                       │
│   TaskLocalBoundary.run/call  ← 接入 CoroutineLockTaskBoundary        │
│   → @Subscribe dispatcher（生成代码）/ 虚拟执行域 / 长命线程循环体        │
│   → 目标：清理「不需要各处记得」                                        │
├─────────────────────────────────────────────────────────────────────┤
│ L1 原语层（common / playmore-core，零第三方依赖）                       │
│   ① TaskLocal<T>        单 TL 槽位数组，承载全部任务级上下文             │
│   ② PlatformThreadCache<T>  线程模型自适应缓存（虚拟线程走有界池）        │
│   ③ TaskLocalRegistry   槽位注册表 + 诊断视图                          │
│   → 目标：语义「用对了就不可能错」                                       │
└─────────────────────────────────────────────────────────────────────┘
```

### 4.1 L1-① `TaskLocal`：单 TL 槽位数组

**设计动机**（为什么不是"给每个 TL 加个 remove"）：

| 维度 | N 个独立 `ThreadLocal` | 单 TL + 槽位数组（本方案） |
|---|---|---|
| 虚拟线程 `ThreadLocalMap` entry 数 | N | **1**（与 TL 数量无关） |
| 一次任务的清理操作数 | N 次 `remove()`，**漏一个就泄漏** | **1 次 `remove()`，结构上不可能漏** |
| `get()` 成本 | 每个 TL 一次 hash 探测（可能线性探测冲突） | 1 次 hash 探测（唯一 key，无冲突）+ 数组索引 |
| 新增一个上下文 | 新增一个 TL 字段 + 新增一处清理点 + 改边界代码 | `TaskLocals.of("name")` 一行，**边界零改动** |
| 诊断"当前哪些上下文没清" | 无法枚举 | 遍历槽位数组即得，**天然可观测** |

**实现**（`common/src/main/java/org/playmore/common/concurrent/tasklocal/`，仅依赖 JDK）：

```java
package org.playmore.common.concurrent.tasklocal;

/**
 * 任务级上下文的槽位载体：全工程<b>唯一</b>的业务 ThreadLocal。
 * <p>
 * 所有 {@link TaskLocal} 的值存放在本类持有的单个 {@code Object[]} 槽位数组里，
 * 因此：① 虚拟线程的 ThreadLocalMap 只有 1 个 entry；② 清理是 O(1) 的一次
 * {@code remove()}，不存在"漏清某个 TL"的可能；③ 多个上下文读写共享同一次
 * ThreadLocal 探测，缓存局部性优于 N 个独立 TL。
 * <p>
 * <b>可见性语义</b>（务必理解）：值绑定在<b>线程</b>上，因此
 * <ul>
 *   <li>✅ 虚拟线程内跨 {@code Future.await()} 挂起/恢复仍可见（同一 Thread 对象）；</li>
 *   <li>❌ 跨 {@code Future.compose} / EventBus / Disruptor 等<b>换线程</b>的异步边界不可见
 *       —— 这类传播必须显式用 {@code ContextSnapshot} 或 Vert.x context local。</li>
 * </ul>
 *
 * @author playmore
 */
final class TaskLocalSlots {

    /** 区分「未设置」与「显式设置为 null」 */
    static final Object NULL_SENTINEL = new Object();

    private static final int MIN_CAPACITY = 16;

    /** 全工程唯一的业务 ThreadLocal（不要新增第二个） */
    private static final ThreadLocal<Object[]> SLOTS = new ThreadLocal<>();

    private TaskLocalSlots() {
    }

    /** 只读访问：无槽位数组时返回 null（零分配，热路径） */
    static Object[] peek() {
        return SLOTS.get();
    }

    /** 写访问：惰性创建 / 按需扩容（扩容仅在启动期新槽位注册后首次写时发生） */
    static Object[] ensure(int index) {
        Object[] slots = SLOTS.get();
        if (slots == null) {
            slots = new Object[Math.max(MIN_CAPACITY, TaskLocalRegistry.capacityHint())];
            SLOTS.set(slots);
            return slots;
        }
        if (index >= slots.length) {
            slots = java.util.Arrays.copyOf(slots,
                    Math.max(index + 1, TaskLocalRegistry.capacityHint()));
            SLOTS.set(slots);
        }
        return slots;
    }

    /**
     * 任务边界清理：一次 remove 清空全部任务级上下文。
     * <p>无槽位数组时是一次廉价的 ThreadLocal 探测（未走过 TaskLocal 的路径近零成本）。
     */
    static void clear() {
        if (SLOTS.get() != null) {
            SLOTS.remove();
        }
    }

    /**
     * 嵌套边界用：捕获当前槽位浅拷贝（无值时返回 null，零分配）。
     * <p>常规路径（非嵌套）恒为 null，因此本方法在热路径上不产生分配。
     */
    static Object[] snapshotOrNull() {
        Object[] slots = SLOTS.get();
        return slots == null ? null : java.util.Arrays.copyOf(slots, slots.length);
    }

    /** 与 {@link #snapshotOrNull()} 成对：null 表示"进入前本无上下文"→ 直接清空 */
    static void restore(Object[] snapshot) {
        if (snapshot == null) {
            clear();
        } else {
            SLOTS.set(snapshot);
        }
    }
}
```

```java
package org.playmore.common.concurrent.tasklocal;

import java.util.function.Supplier;

/**
 * 任务级上下文句柄（替代裸 {@code ThreadLocal}）。
 * <p>
 * 经 {@link TaskLocals#of} 创建，创建即在 {@link TaskLocalRegistry} 登记并分配固定槽位。
 * 值随任务边界（{@code TaskLocalBoundary}）统一清理 —— <b>调用方无需、也不应
 * 承担"记得 remove"的责任</b>；{@link #remove()} 仅用于提前收窄可见范围。
 *
 * @param <T> 上下文类型
 * @author playmore
 */
public final class TaskLocal<T> {

    private final String name;
    private final int slot;
    private final Supplier<T> initial;

    TaskLocal(String name, int slot, Supplier<T> initial) {
        this.name = name;
        this.slot = slot;
        this.initial = initial;
    }

    /** 当前值；未设置时：有 initial 则求值并写入，否则返回 null */
    @SuppressWarnings("unchecked")
    public T get() {
        Object[] slots = TaskLocalSlots.peek();
        if (slots == null || slot >= slots.length) {
            return initialOrNull();
        }
        Object value = slots[slot];
        if (value == null) {
            return initialOrNull();
        }
        return value == TaskLocalSlots.NULL_SENTINEL ? null : (T) value;
    }

    /** 当前值；未设置时返回 null 且<b>不触发</b> initial（诊断 / 快路径判定用） */
    @SuppressWarnings("unchecked")
    public T peek() {
        Object[] slots = TaskLocalSlots.peek();
        if (slots == null || slot >= slots.length) {
            return null;
        }
        Object value = slots[slot];
        return (value == null || value == TaskLocalSlots.NULL_SENTINEL) ? null : (T) value;
    }

    /** 是否已在本任务内显式设置过（含设置为 null） */
    public boolean isSet() {
        Object[] slots = TaskLocalSlots.peek();
        return slots != null && slot < slots.length && slots[slot] != null;
    }

    public void set(T value) {
        TaskLocalSlots.ensure(slot)[slot] = value == null ? TaskLocalSlots.NULL_SENTINEL : value;
    }

    /** 提前收窄可见范围（任务边界会兜底清理，正常路径无需调用） */
    public void remove() {
        Object[] slots = TaskLocalSlots.peek();
        if (slots != null && slot < slots.length) {
            slots[slot] = null;
        }
    }

    /**
     * 词法作用域式设值：{@code try (var ignored = local.bind(v)) { ... }}，
     * close 精确还原前值（嵌套安全）。
     */
    public Binding bind(T value) {
        Object[] slots = TaskLocalSlots.ensure(slot);
        Object previous = slots[slot];
        slots[slot] = value == null ? TaskLocalSlots.NULL_SENTINEL : value;
        return () -> {
            Object[] current = TaskLocalSlots.peek();
            if (current != null && slot < current.length) {
                current[slot] = previous;
            }
        };
    }

    public String name() {
        return name;
    }

    private T initialOrNull() {
        if (initial == null) {
            return null;
        }
        T created = initial.get();
        set(created);
        return created;
    }

    /** {@link #bind} 的还原句柄（close 不抛检查异常，可直接 try-with-resources） */
    public interface Binding extends AutoCloseable {
        @Override
        void close();
    }
}
```

```java
package org.playmore.common.concurrent.tasklocal;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;

/**
 * {@link TaskLocal} 的唯一工厂 + 槽位注册表。
 * <p>
 * 槽位在类初始化期（各 {@code static final TaskLocal} 字段初始化）单调分配，
 * 运行期不再变化 —— 因此 {@link TaskLocal#get()} 只需一次数组索引，无同步、无查表。
 *
 * @author playmore
 */
public final class TaskLocalRegistry {

    /** 只在启动期增长；运行期只读遍历（诊断用），热路径不访问 */
    private static final List<TaskLocal<?>> REGISTERED = new CopyOnWriteArrayList<>();

    /** 槽位上限：超出即视为「TaskLocal 被滥用」，fail-fast（正常工程 < 32） */
    private static final int MAX_SLOTS = 64;

    private TaskLocalRegistry() {
    }

    static synchronized <T> TaskLocal<T> register(String name, Supplier<T> initial) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("TaskLocal 必须命名（用于泄漏诊断与指标标签）");
        }
        for (TaskLocal<?> existing : REGISTERED) {
            if (existing.name().equals(name)) {
                throw new IllegalStateException("TaskLocal 名称重复: " + name);
            }
        }
        int slot = REGISTERED.size();
        if (slot >= MAX_SLOTS) {
            throw new IllegalStateException("TaskLocal 槽位耗尽(" + MAX_SLOTS
                    + ")：任务级上下文数量异常，请复查是否应合并为一个聚合上下文");
        }
        TaskLocal<T> created = new TaskLocal<>(name, slot, initial);
        REGISTERED.add(created);
        return created;
    }

    static int capacityHint() {
        return Math.max(16, REGISTERED.size());
    }

    /** 诊断：当前线程仍有值的上下文名（任务边界后应为空） */
    public static List<String> liveNames() {
        Object[] slots = TaskLocalSlots.peek();
        if (slots == null) {
            return List.of();
        }
        List<String> live = new ArrayList<>(2);
        for (TaskLocal<?> local : REGISTERED) {
            if (local.isSet()) {
                live.add(local.name());
            }
        }
        return live;
    }

    /** 诊断：已注册的槽位数（gauge 用） */
    public static int registeredCount() {
        return REGISTERED.size();
    }
}
```

```java
package org.playmore.common.concurrent.tasklocal;

import java.util.function.Supplier;

/**
 * {@link TaskLocal} 的<b>唯一</b>创建入口（ArchUnit T1/T2 只放行本包）。
 *
 * <pre>{@code
 * private static final TaskLocal<RpcExecutionContext> CURRENT =
 *         TaskLocals.of("rpc.execution.context");
 * }</pre>
 *
 * @author playmore
 */
public final class TaskLocals {

    private TaskLocals() {
    }

    /** 无默认值的任务级上下文 */
    public static <T> TaskLocal<T> of(String name) {
        return TaskLocalRegistry.register(name, null);
    }

    /** 带惰性默认值的任务级上下文（首次 get 时求值并写入本任务） */
    public static <T> TaskLocal<T> of(String name, Supplier<T> initial) {
        return TaskLocalRegistry.register(name, initial);
    }
}
```

### 4.2 L1-② `PlatformThreadCache`：线程模型自适应缓存

**解决 B1/B2/B3**：缓存型 TL 的正确形态不是"TL + 注释约束"，而是**按线程种类分流**：

- **平台线程**（EventLoop / WORKER，永生且数量固定）→ 走 TL 缓存，收益最大化；
- **虚拟线程**（thread-per-task）→ **完全不写 TL**，从有界对象池借还 → 结构上不可能放大。

```java
package org.playmore.common.concurrent.tasklocal;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * 线程模型自适应的重对象缓存（替代裸 {@code ThreadLocal} 做 per-thread 缓存）。
 * <p>
 * <b>为什么需要它</b>：{@code ThreadLocal} 做缓存的收益前提是「线程少且长命」。
 * 虚拟线程是 thread-per-task —— 缓存命中率归零，只剩「首次创建 + ThreadLocalMap 分配」
 * 的成本，即<b>成本模型反转</b>。本类把这个判断从「注释约定」变成「运行期分流」：
 * <ul>
 *   <li>平台线程：ThreadLocal 缓存（数量 = 固定线程数，上界天然可控）；</li>
 *   <li>虚拟线程：<b>不触碰任何 ThreadLocal</b>，从有界池借用，用后归还；
 *       池空则新建（不阻塞），池满则丢弃（不无界增长）。</li>
 * </ul>
 * 因此同一份调用代码搬到任何线程模型上都<b>既正确又高效</b>，无需再写"本类只能在
 * event-loop 使用"这类无法上锁的注释。
 *
 * @param <T> 被缓存的重对象（如 {@code Cipher} / {@code Kryo}）
 * @author playmore
 */
public final class PlatformThreadCache<T> {

    private final String name;
    private final Supplier<T> factory;
    /** 归还前重置（如 {@code Kryo::reset}）；null 表示无需重置（如 Cipher，每次 init 重置） */
    private final Consumer<T> onRelease;
    private final int maxPooled;

    private final ThreadLocal<T> platformLocal;
    private final ConcurrentLinkedQueue<T> pool = new ConcurrentLinkedQueue<>();
    private final AtomicInteger pooled = new AtomicInteger();

    private PlatformThreadCache(String name, Supplier<T> factory, Consumer<T> onRelease, int maxPooled) {
        this.name = name;
        this.factory = factory;
        this.onRelease = onRelease;
        this.maxPooled = maxPooled;
        this.platformLocal = ThreadLocal.withInitial(factory);
    }

    public static <T> PlatformThreadCache<T> of(String name, Supplier<T> factory, int maxPooled) {
        return new PlatformThreadCache<>(name, factory, null, maxPooled);
    }

    public static <T> PlatformThreadCache<T> of(String name, Supplier<T> factory,
                                                Consumer<T> onRelease, int maxPooled) {
        return new PlatformThreadCache<>(name, factory, onRelease, maxPooled);
    }

    /**
     * 借用一个实例，<b>必须</b> try-with-resources：
     * <pre>{@code
     * try (var lease = CIPHER.acquire()) {
     *     Cipher cipher = lease.get();
     *     ...
     * }
     * }</pre>
     */
    public Lease<T> acquire() {
        if (Thread.currentThread().isVirtual()) {
            T borrowed = pool.poll();
            if (borrowed != null) {
                pooled.decrementAndGet();
                TaskLocalMetrics.poolHit(name);
            } else {
                borrowed = factory.get();
                TaskLocalMetrics.poolMiss(name);
            }
            final T instance = borrowed;
            return new Lease<>(instance, () -> release(instance));
        }
        // 平台线程：TL 缓存，租约 close 为空操作
        return new Lease<>(platformLocal.get(), null);
    }

    private void release(T instance) {
        if (onRelease != null) {
            try {
                onRelease.accept(instance);
            } catch (RuntimeException e) {
                TaskLocalMetrics.poolDiscarded(name);
                return;                       // 重置失败：丢弃，不污染池
            }
        }
        if (pooled.get() >= maxPooled) {
            TaskLocalMetrics.poolDiscarded(name);
            return;                           // 池满：丢弃（有界，绝不无界增长）
        }
        pooled.incrementAndGet();
        pool.offer(instance);
    }

    public String name() {
        return name;
    }

    /** 诊断：池中空闲实例数 */
    public int pooledCount() {
        return pooled.get();
    }

    /** 借用租约（close 归还；平台线程路径 close 为空操作） */
    public static final class Lease<T> implements AutoCloseable {
        private final T instance;
        private final Runnable releaser;

        Lease(T instance, Runnable releaser) {
            this.instance = instance;
            this.releaser = releaser;
        }

        public T get() {
            return instance;
        }

        @Override
        public void close() {
            if (releaser != null) {
                releaser.run();
            }
        }
    }
}
```

### 4.3 L2 `TaskLocalBoundary`：一处接入，全路径受益

```java
package org.playmore.common.concurrent.tasklocal;

import java.util.List;
import java.util.function.Supplier;

/**
 * 任务边界：任务结束时统一清空全部 {@link TaskLocal}（嵌套安全）。
 * <p>
 * 常规（非嵌套）路径开销 = 1～2 次 ThreadLocal 探测；未使用过 TaskLocal 的路径
 * 更是零分配、零写入。<b>接入点见 §6.2</b>：一处接入即覆盖全部 @Subscribe 消费路径。
 *
 * @author playmore
 */
public final class TaskLocalBoundary {

    /** 泄漏诊断开关（默认关；开启后对边界结束时仍有残留的上下文计指标 + 限频日志） */
    private static volatile boolean leakDetection =
            Boolean.getBoolean("playmore.tasklocal.leakDetection");

    private TaskLocalBoundary() {
    }

    public static void setLeakDetection(boolean enabled) {
        leakDetection = enabled;
    }

    public static void run(Runnable task) {
        call(() -> {
            task.run();
            return null;
        });
    }

    public static <T> T call(Supplier<T> task) {
        Object[] outer = TaskLocalSlots.snapshotOrNull();   // 非嵌套时为 null（零分配）
        try {
            return task.get();
        } finally {
            if (leakDetection) {
                detect(outer);
            }
            TaskLocalSlots.restore(outer);
        }
    }

    /** 仅诊断路径调用（默认关闭，热路径不进入） */
    private static void detect(Object[] outer) {
        if (outer != null) {
            return;                                  // 嵌套边界：残留归外层，不判泄漏
        }
        List<String> live = TaskLocalRegistry.liveNames();
        if (!live.isEmpty()) {
            TaskLocalMetrics.leakDetected(live);
        }
    }
}
```

### 4.4 观测：`TaskLocalMetric` 枚举（遵循 `AGENTS.md` §2）

新建 `common/src/main/java/org/playmore/common/metrics/impl/TaskLocalMetric.java`：

```java
package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.MetricName;

/**
 * TaskLocal 治理域指标（doc/refactor/55 §4.4）。
 *
 * @author playmore
 */
public enum TaskLocalMetric implements MetricName {

    /** 任务边界结束时仍有残留上下文（tag: context=槽位名）——契约违例，应为 0 */
    LEAK_DETECTED("task.local.leak.detected.total"),
    /** 已注册槽位数（gauge，启动后恒定；异常增长即滥用信号） */
    SLOT_REGISTERED("task.local.slot.registered"),
    /** PlatformThreadCache 虚拟线程路径命中池（tag: cache） */
    CACHE_POOL_HIT("thread.cache.pool.hit.total"),
    /** PlatformThreadCache 虚拟线程路径池空新建（tag: cache）——持续高企说明池容量偏小 */
    CACHE_POOL_MISS("thread.cache.pool.miss.total"),
    /** 归还时池满 / 重置失败被丢弃（tag: cache） */
    CACHE_POOL_DISCARDED("thread.cache.pool.discarded.total"),
    ;

    private final String metricName;

    TaskLocalMetric(String metricName) {
        this.metricName = metricName;
    }

    @Override
    public String metricName() {
        return metricName;
    }
}
```

配套 `TaskLocalMetrics`（薄门面，隔离 `tasklocal` 包对 metrics 的直接依赖，并做日志限频）：

```java
package org.playmore.common.concurrent.tasklocal;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.TaskLocalMetric;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/** TaskLocal 治理域指标记录（限频日志，避免泄漏风暴打爆磁盘） */
final class TaskLocalMetrics {

    private static final Logger log = LogManager.getLogger(TaskLocalMetrics.class);
    private static final long LOG_INTERVAL_MS = 60_000L;
    private static final AtomicLong LAST_LOG_AT = new AtomicLong();

    private TaskLocalMetrics() {
    }

    static void leakDetected(List<String> contexts) {
        for (String context : contexts) {
            MetricsManager.increment(TaskLocalMetric.LEAK_DETECTED, "context", context);
        }
        long now = System.currentTimeMillis();
        long last = LAST_LOG_AT.get();
        if (now - last >= LOG_INTERVAL_MS && LAST_LOG_AT.compareAndSet(last, now)) {
            log.error("[tasklocal] 任务边界残留上下文（契约违例，已强制清理）: {}", contexts);
        }
    }

    static void poolHit(String cache) {
        MetricsManager.increment(TaskLocalMetric.CACHE_POOL_HIT, "cache", cache);
    }

    static void poolMiss(String cache) {
        MetricsManager.increment(TaskLocalMetric.CACHE_POOL_MISS, "cache", cache);
    }

    static void poolDiscarded(String cache) {
        MetricsManager.increment(TaskLocalMetric.CACHE_POOL_DISCARDED, "cache", cache);
    }
}
```

> ⚠️ **模块依赖校验**（`AGENTS.md` §3）：新增代码全部落在 `common`（= playmore-core），
> 只依赖 JDK + `log4j-api` + 同模块 `MetricsManager`，**不引入** vertx / grpc / etcd / OTel。
> 满足 `CoreModuleArchTest` 的禁止清单。若 `MetricName` 接口尚不存在，需按 §7.1-P1 先补建。

---

## 5. 迁移判定表：哪个 TL 迁到哪里

| 现有 TL | 目标 | 理由 |
|---|---|---|
| A1 `RpcExecutionContext.CURRENT` | **`TaskLocal`** | 纯任务级；虚拟线程内跨 `await` 同线程可见 ✅ |
| A2/A3 `CoroutineLineages.TL` / `INBOUND_HINT` | **`TaskLocal`**（仅替换 TL 层，**Vert.x Context 层保持不变**） | 需跨 EventLoop 异步边界传播 → Context 层不可去；TL 层换槽位后与 `clearTaskLocal()` 语义一致 |
| A4 `LockContexts.CURRENT` | **`TaskLocal`** | 同 A2 |
| A5 `FanOutScope.CURRENT` | **`TaskLocal`** + `bind()` 词法作用域 | 同步窗口内传递，`bind()` 天然 try-with-resources 化 |
| A6/A7 `ScriptExecutionGuard` × 2 | **`TaskLocal`** | 修 D3：WORKER 平台线程上的 `exit()` 漏调风险由边界兜底 |
| A8 `ScopeRegistry.CURRENT` | **保持不变** | 位于 `suspension-bootstrap`（Java agent 引导模块，classpath 必须极薄，**不得依赖 common**）。已有正确清理，登记进 ArchUnit 白名单即可 |
| B1 `KryoUtils` × 3 | **删除**（推荐）或 `PlatformThreadCache` | 全仓仅 1 处调用，属历史遗留；同时修 D1 |
| B2 `CodecUtil.CIPHER` | **`PlatformThreadCache`** | 线程模型自适应，去掉"只能在 event-loop 用"的不可上锁注释 |
| B3 `JwtUtil.CIPHER_THREAD_LOCAL` | **`PlatformThreadCache`** | 同上；顺带去掉 `SoftReference` 包装（池已有界，无需 GC 兜底） |
| 第三方（Log4j2 / Netty / OTel / NIO） | **不可迁**，走 §3 的参数与线程模型约束 | 无法给第三方加清理契约 |

### 5.1 关于 `ScopedValue`（JDK 25 已正式）的取舍

`ScopedValue` 结构上不可能忘记清理（词法作用域），且不分配 `ThreadLocalMap`。但：

| 判据 | 结论 |
|---|---|
| 需要 `enter/exit` 分离（跨方法、非词法闭合）的点 | **不能用**（`ScopedValue.where(..).run(..)` 必须包住整段） |
| 需要 mutable swap / restore（`CoroutineLineages.swap`）的点 | **不能用**（`ScopedValue` 不可变） |
| 跨 `Future.compose` 换线程边界 | **同样不可见**（与 TL 一样），不是升级项 |
| 真正词法闭合的点（`RpcVirtualExecutionDomain.dispatch` 任务体、`ScriptExecutionGuard` 执行段） | **可用**，收益是"结构性不可泄漏" |

**决策**：本方案主推 `TaskLocal`（渐进、无侵入、可 mutable、可诊断、可统一清扫），
把 `ScopedValue` 列为 **P4 可选增强**，仅在 §7.5 列出的 2 个词法闭合点试点，
**不作为主线**。理由：`TaskLocal` 已经把"忘记清理"从"每处的责任"变成"边界的责任"，
剩余收益不足以支撑全量重写的风险。

---

## 6. 关键接入点（执行者必须逐一落地）

### 6.1 已有的白捡收益

`SubscribeCodegenProcessor` 生成的 `{Class}$$SubscribeDispatcher` **已统一包了
`CoroutineLockTaskBoundary`**（`AGENTS.md` §7.2）。因此只要在
`api/src/main/java/org/playmore/api/lock/CoroutineLockTaskBoundary.java` 的
`call(...)` 里增加一次 `TaskLocalBoundary` 包裹，**全部 `@Subscribe` 消费路径
（= 项目绝大多数业务入口）自动获得全量 TaskLocal 清扫**，业务代码零改动。

改造后（`CoroutineLockTaskBoundary.call`，对应现有 `:39-52`）：

```java
public static <T> T call(Supplier<T> task, PinSession pin) {
    // TaskLocal 边界在最外层：锁的 hold 栈强制释放 / lineage 清理发生在内层，
    // 释放逻辑仍能读到 lineage 上下文，顺序不可颠倒。
    return TaskLocalBoundary.call(() -> {
        CoroutineLockHoldStack stack = CoroutineLineages.holdStackOrNull();
        int mark = stack == null ? 0 : stack.mark();
        boolean pinned = pin != null && pin.pin();
        try {
            return task.get();
        } finally {
            if (pinned) {
                pin.unpin();
            }
            forceCloseFromMark(mark);
            CoroutineLineages.clearTaskLocal();
        }
    });
}
```

> ⚠️ **顺序约束（易错点）**：`TaskLocalBoundary` 必须在**最外层**。若放内层，
> `forceCloseFromMark` / `clearTaskLocal` 读取 lineage 时上下文已被清空，
> 会导致锁泄漏兜底失效。P1 的单测必须覆盖这个顺序。

### 6.2 接入点清单

| # | 接入点 | 文件 | 做法 |
|---|---|---|---|
| I1 | 协程锁任务边界（**覆盖全部 @Subscribe**） | `api/.../lock/CoroutineLockTaskBoundary.java:39` | §6.1 |
| I2 | RPC 虚拟执行域任务体 | `transport/.../execution/RpcVirtualExecutionDomain.java:335-351`（`dispatch` 的 `executor.execute`） | `task.run()` 外包 `TaskLocalBoundary.run(...)`（虚拟线程会死，但保证诊断一致性 + 为将来池化留余量） |
| I3 | Disruptor 任务 | `api/.../disruptor/task/BaseTask.java`（`run()`） | 与既有 `ContextSnapshot` 恢复**并列**包一层边界（消费线程是**常驻平台线程**，R3 主战场） |
| I4 | chat fanout lane 循环体 | `game/.../chat/ChatFanoutIndex.java` `laneLoop(int)` **每轮迭代末尾** | `TaskLocalBoundary.run(() -> handleOne(...))`，关死 R2 |
| I5 | etcd 守护线程循环体 | `transport/.../EtcdServiceRegistry.java:571/:634/:674`、`EtcdConfigWatcher.java:254` | 同 I4 |
| I6 | hotfix 对账 | `account/.../HotfixReconciler.java:71` 提交的任务体 | 同 I2 |
| I7 | Groovy 脚本执行段 | `DoGroovyActor` 调 `ScriptExecutionGuard.enter/exit` 处 | 改为边界包裹（修 D3） |
| I8 | Handler MDC 收尾（修 D2） | `api/.../handler/BaseRpcHandler.java:164` | `MdcUtil.clear()` → 进入时 `ThreadContext.getImmutableContext()` 存快照，收尾 `OTelInitializer.restoreMdc(snapshot)`；注意 `restoreMdc` 在 transport 模块，`api` 可依赖 ✅ |

---

## 7. 分阶段实施计划

> 每个阶段**独立可交付、独立可回滚**。执行者按 P0 → P4 顺序，**不要跳阶**。
> 每阶段结束必须跑：`mvn -q -DskipTests=false test -pl <涉及模块> -am`。

### P0 · 声明点收口上锁（零运行期改动，立即止血）

**目标**：让"ThreadLocal 越用越多"从**担心**变成**加不进来**。

**新增文件**：`api/src/test/java/org/playmore/api/arch/ThreadLocalUsageArchTest.java`

规则集（风格对齐既有 `CacheUsageArchTest` / `LockSubsystemArchTest`，含"扫到 0 个类即失败"兜底）：

| ID | 规则 | because |
|---|---|---|
| **T1** | `org.playmore..` 下**禁止声明** `ThreadLocal` / `InheritableThreadLocal` 类型字段，白名单例外 | 声明点必须可枚举；任务级上下文走 `TaskLocals.of`，per-thread 缓存走 `PlatformThreadCache` |
| **T2** | 禁止调用 `new ThreadLocal<>()` / `ThreadLocal.withInitial(..)`，白名单例外 | 堵住"用局部变量绕过字段声明"的口子 |
| **T3** | **无条件禁止** `InheritableThreadLocal`（无白名单） | 虚拟线程创建即复制引用 → 真泄漏 + 每次创建额外成本（§1.1） |
| **T4** | `Thread.ofVirtual()` / `Executors.newThreadPerTaskExecutor` 调用点白名单化 | 长命虚拟线程必须登记（R2 入口），新增须评审并落 §6.2 接入 |
| **T5** | `org.playmore.common.concurrent.tasklocal` 包内**禁止**依赖 vertx / grpc / otel | 原语层零依赖，保证 core 模块边界（`AGENTS.md` §3） |
| **T6** | 非空断言：`org.playmore` 类数 > 0，且 `tasklocal` 包存在（P1 后启用） | ArchUnit 空跑假绿防线 |

**白名单初值**（T1/T2，每条注明类别与清理契约，即"活的盘点表"）：

```java
/**
 * ThreadLocal 声明点白名单 —— 本表即 §2 盘点表的机器可执行版本。
 * 新增条目必须：① 注明 CONTEXT / CACHE 类别；② 注明清理契约；③ 经代码评审。
 */
private static final Set<String> THREAD_LOCAL_DECLARATION_WHITELIST = Set.of(
        // ── 原语层：全工程唯一允许持有 ThreadLocal 的地方（P1 起） ──
        "org.playmore.common.concurrent.tasklocal.TaskLocalSlots",        // CONTEXT，槽位载体，边界 O(1) 清
        "org.playmore.common.concurrent.tasklocal.PlatformThreadCache",   // CACHE，仅平台线程写，虚拟线程走池

        // ── agent 引导模块：不得依赖 common（classpath 必须极薄），保留自持 TL ──
        "org.playmore.suspension.bootstrap.ScopeRegistry",                // CONTEXT，最外层 close 即 remove

        // ── 迁移过渡期条目（P1/P2 完成后必须逐条删除，删空即治理收敛） ──
        "org.playmore.common.transport.grpc.execution.RpcExecutionContext",
        "org.playmore.common.lock.CoroutineLineages",
        "org.playmore.common.lock.LockContexts",
        "org.playmore.common.transport.grpc.proxy.FanOutScope",
        "org.playmore.common.groovy.ScriptExecutionGuard",
        "org.playmore.common.util.KryoUtils",
        "org.playmore.common.util.JwtUtil",
        "org.playmore.gateway.util.CodecUtil"
);
```

**T4 白名单初值**：`RpcVirtualExecutionDomain`、`ThreadUtil`、`EtcdServiceRegistry`、
`EtcdConfigWatcher`、`ChatFanoutIndex`、`HotfixReconciler`、`JdkCompatibility`（探针）。

**验收**：
- [ ] `mvn -q test -pl api -am -Dtest=ThreadLocalUsageArchTest` 通过；
- [ ] 故意新增一个 `private static final ThreadLocal<String> X = new ThreadLocal<>();` 到任意 `org.playmore` 类 → **T1/T2 必须失败**（负向验证，防空跑）；
- [ ] 故意新增 `InheritableThreadLocal` → **T3 必须失败**；
- [ ] 白名单条目数 = **13 个字段所在的 8 个类 + 2 个原语类 + 1 个 bootstrap 类**，与 §2 表格逐条对齐。

**回滚**：删除该测试文件（无生产代码改动）。

---

### P1 · `TaskLocal` 原语 + 边界统一清扫

**新增文件**（全部在 `common/src/main/java/org/playmore/common/concurrent/tasklocal/`）：

| 文件 | 内容 |
|---|---|
| `TaskLocalSlots.java` | §4.1（包私有） |
| `TaskLocal.java` | §4.1 |
| `TaskLocals.java` | §4.1（唯一工厂） |
| `TaskLocalRegistry.java` | §4.1 |
| `TaskLocalBoundary.java` | §4.3 |
| `TaskLocalMetrics.java` | §4.4（包私有） |
| `package-info.java` | 包级说明：语义、可见性边界、禁止事项 |

**新增**：`common/src/main/java/org/playmore/common/metrics/impl/TaskLocalMetric.java`（§4.4）

> **前置检查**：`AGENTS.md` §2 提到的 `MetricName` 接口（约定 `String metricName()`）。
> 执行者先确认 `org.playmore.common.metrics.MetricName` 是否存在：
> ```
> codegraph_explore "MetricName"
> ```
> 若不存在则先补建接口 + `MetricsManager` 的 `MetricName` 重载，再继续。

**改动文件**：

1. `api/src/main/java/org/playmore/api/lock/CoroutineLockTaskBoundary.java:39-52` → §6.1（注意顺序约束）
2. `transport/.../execution/RpcVirtualExecutionDomain.java:335-351` → 包 `TaskLocalBoundary.run`
3. `api/src/main/java/org/playmore/api/disruptor/task/BaseTask.java` `run()` → 包边界
4. 迁移 A1/A4/A5：
   - `RpcExecutionContext`：`ThreadLocal<RpcExecutionContext> CURRENT` → `TaskLocal<RpcExecutionContext> CURRENT = TaskLocals.of("rpc.execution.context")`，`enter/exit` 语义不变
   - `LockContexts`：`CURRENT` → `TaskLocals.of("lock.propagation")`
   - `FanOutScope`：`CURRENT` → `TaskLocals.of("rpc.fanout.observer")`，新增 `bind()` 用法并让 `RpcFanOut` 改用 try-with-resources

> ⚠️ **`transport` 依赖方向检查**：`RpcExecutionContext` / `FanOutScope` 在 transport 模块，
> 引用 `org.playmore.common.concurrent.tasklocal.*`（core）→ 方向 core ← transport ✅ 合法。

**新增测试**（`common/src/test/java/org/playmore/common/concurrent/tasklocal/`）：

| 测试 | 断言 |
|---|---|
| `TaskLocalBasicTest` | set/get/peek/isSet/remove 语义；`NULL_SENTINEL` 正确区分"未设置"与"设为 null"；`initial` 只求值一次 |
| `TaskLocalBoundaryTest` | ① 边界后 `liveNames()` 为空；② **嵌套边界**：内层结束后外层值完整保留；③ 任务抛异常时仍清理；④ 未使用 TaskLocal 的任务边界不分配槽位数组（`TaskLocalSlots.peek() == null`） |
| `TaskLocalVirtualThreadTest` | ① 1 万条虚拟线程各写各的值，**零串扰**；② 虚拟线程内跨 `Future.await()` 挂起恢复后值仍可见；③ 换线程回调（`compose` 到 EventLoop）后**不可见**（负向断言，锁死语义） |
| `TaskLocalSlotCapacityTest` | 槽位扩容正确性；超 `MAX_SLOTS` 抛异常；名称重复抛异常 |
| `CoroutineLockTaskBoundaryOrderTest`（`api` 模块，扩充既有 `CoroutineLockTaskBoundaryTest`） | **TaskLocal 边界在最外层**：任务内故意泄漏一个 hold，断言 `forceCloseFrom` 仍能读到 lineage 并强制释放（若顺序错则此测试失败） |

**验收**：
- [ ] 上述全部测试通过；
- [ ] `mvn -q test -pl common,api,transport -am` 全绿（含既有 `LockSubsystemArchTest` / `CoroutineLockLeakTest` / `ActorRegistryPinTest` 不回归）；
- [ ] P0 白名单删除 3 条（`RpcExecutionContext` / `LockContexts` / `FanOutScope`），`ThreadLocalUsageArchTest` 仍绿；
- [ ] JMH（`benchmark` 模块）新增 `TaskLocalBenchmark`：`TaskLocal.get()` 与裸 `ThreadLocal.get()` 单次读**同数量级**（允许 ±15%）；6 个上下文的**批量读**场景 `TaskLocal` 更快；边界 `clear` 为 O(1)。

**回滚**：`git revert` 本阶段提交；新增包无外部引用（除 3 个迁移点），回滚面小。

---

### P2 · 缓存型 TL 线程模型解耦

**B1 `KryoUtils`（推荐：删除）**

1. `codegraph_explore "KryoUtils"` + `codegraph impact` 再确认调用面（预期：仅 `FileUtil:38`）；
2. 确认 `FileUtil` 的 Kryo 序列化产物**无持久化落盘依赖**（若有历史文件需兼容，则不能改格式）；
3. 处置分支：
   - **3a 无外部依赖** → 删除 `KryoUtils`，`FileUtil` 改用现有序列化手段（protobuf / JsonObject）；
   - **3b 有依赖** → 保留但改 `PlatformThreadCache<Kryo>`（`onRelease = Kryo::reset`，`maxPooled = 32`），`Output` / `Input` 改**方法局部变量**（本就不该跨调用复用），**同时修 D1**：`getBuffer()` → `toBytes()`。

**B2 `CodecUtil`**：

```java
private static final PlatformThreadCache<Cipher> CIPHER = PlatformThreadCache.of(
        "gateway.aes.gcm.cipher",
        () -> {
            try {
                return Cipher.getInstance(ALGORITHM);
            } catch (GeneralSecurityException e) {
                throw new CryptoException(e);
            }
        },
        /* maxPooled = */ 64);

private static byte[] doCipher(int mode, SecretKeySpec key, byte[] nonce, byte[] data, byte[] aad) {
    try (PlatformThreadCache.Lease<Cipher> lease = CIPHER.acquire()) {
        Cipher cipher = lease.get();
        cipher.init(mode, key, new GCMParameterSpec(TAG_LENGTH_BITS, nonce));
        if (aad != null && aad.length > 0) {
            cipher.updateAAD(aad);
        }
        return cipher.doFinal(data);
    } catch (GeneralSecurityException e) {
        throw new CryptoException(e);
    }
}
```
同时**更新类注释**：删掉"只发生在固定且常驻的 event-loop 线程上"这一不可上锁的前提，改述为"线程模型自适应"。

**B3 `JwtUtil`**：同构改造，`maxPooled = 32`，去掉 `SoftReference`。

**新增测试**：
- `PlatformThreadCacheTest`：① 平台线程走 TL、`pooledCount()` 恒 0；② 虚拟线程借还，池不超上限；③ 池满丢弃计数正确；④ `onRelease` 抛异常时实例被丢弃而非入池；⑤ **1 万条虚拟线程并发借还，实例不被两条线程同时持有**（正确性核心）。
- `CodecUtilVirtualThreadTest`：虚拟线程与 EventLoop 交叉加解密，结果正确、无 `AEADBadTagException`。

**验收**：
- [ ] 上述测试 + `gateway` 模块既有测试全绿；
- [ ] P0 白名单再删 3 条（`KryoUtils` / `JwtUtil` / `CodecUtil`）；
- [ ] `GatewayCryptoBenchmark`（`benchmark` 已存在）对比：平台线程路径吞吐**无退化**（±5%）；虚拟线程路径相对"每次 `getInstance`"有**显著提升**。

---

### P3 · 长命线程与 R3 收尾

1. **I4/I5**：`ChatFanoutIndex.laneLoop` 与 4 处 etcd/hotfix 守护循环，**每轮迭代**包 `TaskLocalBoundary.run(...)`；
2. **I7 + D3**：`ScriptExecutionGuard` 迁 `TaskLocal`，`DoGroovyActor` 调用处改边界包裹（异常路径也保证清理）；
3. **I8 + D2**：`BaseRpcHandler` 的 `MdcUtil.clear()` → MDC 快照精确还原；
4. **A2/A3 迁移**：`CoroutineLineages` 的 `TL` / `INBOUND_HINT` 换成 `TaskLocal`，**Vert.x Context 层完全不动**，`captureState/restoreState/install/clearTaskLocal` 逐一对齐。

> ⚠️ **A2/A3 是全项目锁语义的地基**，风险最高，务必**单独一个提交**，并全量跑：
> `CoroutineLockSemanticsTest` / `CoroutineLockLeakTest` / `CoroutineLockChaosTest` /
> `LockCloseResultTest` / `CoroutineLockTaskBoundaryTest` / `CoroutineLockGlobalTest` /
> `CoroutineLockDistributionTest` / `OwnerLockScopeTest` / `LockSubsystemArchTest`。
> 任一失败即回滚本项（P3 其余项可独立保留）。

**验收**：
- [ ] 上述锁测试全套绿；
- [ ] 新增 `LongLivedThreadTaskLocalTest`：模拟 lane 循环 10 万轮，开启 `playmore.tasklocal.leakDetection=true`，断言 `LEAK_DETECTED` 计数为 0 且 `TaskLocalSlots.peek()` 每轮后为 null；
- [ ] P0 白名单删至只剩 3 条（2 个原语类 + `ScopeRegistry`）→ **治理收敛达成**。

---

### P4 · 第三方缓解 + 实测验证 + 看板

1. **Log4j2**：按 §9.4 实测后决策 `-Dlog4j2.enableThreadlocals`。无论取值，都在启动脚本里**显式写出**（避免隐式默认漂移），并加注释说明依据与实测日期。
2. **Netty**：加 `-Dio.netty.allocator.useCacheForAllThreads=false`；新增 ArchUnit **提示级**规则：虚拟执行域相关包内不出现 `PooledByteBufAllocator` 直接引用。
3. **看板**：Grafana 加 4 个图 —— `task.local.leak.detected.total`（**应恒为 0，非 0 即告警**）、`thread.cache.pool.miss.total` 率、`task.local.slot.registered`（应恒定）、`rpc.execution.active`（对照 R1 上界）。
4. **告警规则**：`task.local.leak.detected.total > 0` 持续 5min → P2 告警。
5. **可选（ScopedValue 试点）**：仅在 `RpcVirtualExecutionDomain` 任务体与 `ScriptExecutionGuard` 执行段试点，A/B 压测后决定是否推广。**默认不做。**

---

## 8. 性能与扩展性论证（回应"性能极好 / 扩展性极好"）

### 8.1 性能

| 操作 | 现状 | 本方案 | 说明 |
|---|---|---|---|
| 单个上下文 `get()` | 1× TL hash 探测 | 1× TL hash 探测 + 1× 数组索引 | 数组索引 ≈ 1ns，且 **TL entry 唯一 → 无线性探测冲突**，实测通常**更快** |
| 6 个上下文批量读 | 6× TL 探测 | 1× TL 探测 + 6× 数组索引 | **明显更快**（可提供 `peek()` 数组复用 API 进一步优化） |
| 任务边界清理 | N× `remove()`（且可能漏） | **1× `remove()`** | O(N) → O(1) |
| 未使用上下文的任务 | N× `remove()` 空探测 | 1× `peek()` 判空即返回，**零写入零分配** | 冷路径近零成本 |
| 虚拟线程 `ThreadLocalMap` | N 个 entry | **1 个 entry** | 分配量与上下文数量**解耦** |
| 泄漏诊断 | 无法枚举 | `liveNames()` 遍历（默认关，热路径不进入） | 零常态成本 |
| `PlatformThreadCache` 平台线程 | — | 1× TL 读 + 空 `close()`（JIT 可完全内联消除） | 与现状等价 |
| `PlatformThreadCache` 虚拟线程 | 每任务 `new` 重对象 + TL 写 | 无锁队列 poll/offer，**零 TL 触碰** | 明显更优 |

### 8.2 扩展性

- **新增一个任务级上下文** = `TaskLocals.of("name")` **一行**。边界代码、清理逻辑、诊断视图、指标标签**全部零改动**（对比现状：需新增 TL 字段 + 找齐所有清理点 + 改边界）。
- **新增一个 per-thread 重对象缓存** = `PlatformThreadCache.of(...)` 一行，**自动**获得线程模型自适应 + 有界池 + 指标。
- **新增一条长命虚拟线程** = ArchUnit T4 强制评审 → 强制在循环体接入边界，**不会静默引入 R2**。
- **新增第三方库** → §3 表格是可增长的检查清单，配 §9.4 实测流程。
- **上锁不会腐化**：白名单条目数**只减不增**（每完成一项迁移就删一条），最终收敛到 3 条。任何回流都会被 T1–T3 拦下。

---

## 9. 测试与验证

### 9.1 单元测试矩阵（见各阶段"新增测试"）

### 9.2 ArchUnit 负向验证（必做，防"空跑假绿"）

对每条规则 T1/T2/T3/T4，各写一个**故意违规**的临时类，确认规则失败，然后删除。
> `AGENTS.md` §3 已警示：ArchUnit **不可降到 1.4 以下**（1.3.x 内置 ASM 读不懂 Java 25 字节码会静默跳过全部类）。项目当前为 `1.4.1` ✅。

### 9.3 混跑 / 压测

```powershell
# 虚拟执行域打满 max-active，观察 TL 相关指标与 GC
cd e:\github\20260907\playmore
mvn -q -pl benchmark -am package
java -jar benchmark\target\benchmarks.jar TaskLocalBenchmark -f 1 -wi 3 -i 5
```

### 9.4 第三方 TL 实测流程（决策 Log4j2 / Netty 参数的依据）

```powershell
# 1) 压测中抓 heap histogram，观察第三方 per-thread 对象实例数
jcmd <pid> GC.class_histogram | Select-String "MutableLogEvent|PoolThreadCache|StringBuilder|InternalThreadLocalMap"

# 2) 对照虚拟线程活跃数（应与实例数同量级 → 证实 per-task 分配）
jcmd <pid> Thread.dump_to_file -format=json vt.json

# 3) JFR 抓分配热点，看 TLAB 分配 top-N 是否被 Log4j2 / Netty per-thread 对象占据
jcmd <pid> JFR.start name=tl settings=profile duration=120s filename=tl.jfr
```

**判据**：
- `MutableLogEvent` / `AbstractStringLayout$StringBuilder` 实例数 ≈ 峰值虚拟线程数 → **`log4j2.enableThreadlocals=false` 收益为正**；
- `PoolThreadCache` 实例数 > EventLoop 线程数 → **虚拟线程在分配 pooled ByteBuf**，落 §3.2 处置。

### 9.5 泄漏回归防线（长期）

生产 / 预发环境常开 `-Dplaymore.tasklocal.leakDetection=true`
（成本：每个任务边界一次 `liveNames()` 遍历，N≤64 的数组扫描，**仅在非嵌套边界执行**），
配 §7-P4 告警。压测环境可关闭以测极限吞吐。

---

## 10. 风险与回滚

| 风险 | 概率 | 影响 | 缓解 |
|---|---|---|---|
| `TaskLocalBoundary` 与 `CoroutineLockTaskBoundary` **嵌套顺序错误** → 锁泄漏兜底失效 | 中 | **高** | §6.1 顺序约束 + `CoroutineLockTaskBoundaryOrderTest` 专测 |
| `CoroutineLineages` 迁移引入锁语义回归 | 中 | **极高** | P3 单独提交 + 9 套锁测试全跑 + 可独立回滚 |
| 槽位数组在嵌套边界下被误清（外层值丢失） | 低 | 高 | `snapshotOrNull/restore` 成对 + `TaskLocalBoundaryTest` 嵌套用例 |
| `PlatformThreadCache` 池化实例被两线程同时持有 | 低 | **高**（加解密错乱） | `Lease` 强制 try-with-resources + 1 万虚拟线程并发正确性测试 + ArchUnit 可加"`acquire()` 必须在 try-with-resources"规则 |
| `log4j2.enableThreadlocals=false` 反而抬高 GC | 中 | 中 | **先实测后改**（§9.4），改动只是启动参数，回滚成本 = 重启 |
| 白名单成为"垃圾桶"（只增不减） | 中 | 中 | 每阶段验收强制**删除对应白名单条目**，并在 CR 检查条目数递减 |
| `MetricName` 接口尚不存在导致 P1 卡住 | 中 | 低 | P1 前置检查步骤已写明（§7-P1） |

**总体回滚策略**：P0/P1/P2/P3/P4 各自独立提交；P3 内部再拆（A2/A3 迁移单独一提交）。
任一阶段失败 `git revert` 该提交即可，不影响前序阶段收益。

---

## 11. 验收总清单（Definition of Done）

- [ ] `docs/refactor/55` 全部阶段实施完毕，`REFACTOR_LOG.md` 追加记录
- [ ] `ThreadLocalUsageArchTest` T1–T6 全绿，白名单**仅剩 3 条**（`TaskLocalSlots` / `PlatformThreadCache` / `ScopeRegistry`）
- [ ] 全工程 `InheritableThreadLocal` 使用数 = **0**（T3 无白名单）
- [ ] 全部 `@Subscribe` 消费路径、Disruptor 任务、虚拟执行域任务、5 处长命线程循环体均已接入 `TaskLocalBoundary`
- [ ] 3 个缓存型 TL（Kryo / gateway Cipher / Jwt Cipher）已删除或迁 `PlatformThreadCache`
- [ ] D1（`getBuffer` → `toBytes`）、D2（MDC 精确还原）、D3（Groovy guard 边界化）已修
- [ ] 9 套锁测试 + 新增 5 套 TaskLocal 测试 + `PlatformThreadCacheTest` 全绿
- [ ] `TaskLocalBenchmark` 数据达标（§7-P1 验收项）
- [ ] §9.4 第三方实测报告归档（含结论与生效参数），启动脚本显式写出相关 JVM 参数
- [ ] Grafana 看板 4 图 + `task.local.leak.detected.total > 0` 告警上线
- [ ] `AGENTS.md` 新增 **§8 ThreadLocal / 任务级上下文规范**（内容见 §12）

---

## 12. `AGENTS.md` 待新增章节（P1 完成后写入）

```markdown
## 8. ThreadLocal / 任务级上下文规范（强制）

> 参考：`docs/refactor/55-threadlocal-governance-and-virtual-thread-safety-plan.md`。
> 机器上锁：`ThreadLocalUsageArchTest`（T1–T6）。

### 8.1 禁止裸 ThreadLocal，按用途二选一

- **任务级上下文**（一次请求 / 一次消息内有效）→ `TaskLocals.of("域.名称")`，
  值随 `TaskLocalBoundary` 统一清理，**调用方不承担 remove 责任**。
- **per-thread 重对象缓存**（Cipher / Kryo 等）→ `PlatformThreadCache.of(...)`，
  `acquire()` 必须 try-with-resources。平台线程走 TL、虚拟线程走有界池，**线程模型自适应**。
- `InheritableThreadLocal` **无条件禁止**（虚拟线程创建即复制 → 真泄漏）。
- `ThreadLocalRandom` 不在管控范围（状态在 Thread 字段，不走 ThreadLocalMap）。

### 8.2 可见性边界（写代码前必须清楚）

`TaskLocal` 绑定在**线程**上：虚拟线程内跨 `Future.await()` 挂起恢复**可见**；
跨 `Future.compose` / EventBus / Disruptor 等**换线程**边界**不可见** ——
这类传播一律用 `ContextSnapshot` 或 Vert.x context local，**禁止**寄望 TL 自动跟随。

### 8.3 新增长命线程必须登记并接入边界

新增 `Thread.ofVirtual()` 长循环线程（lane / watcher / reconciler）须过 T4 白名单评审，
且**每轮迭代**包 `TaskLocalBoundary.run(...)` —— 长命线程是 ThreadLocal 真泄漏的唯一入口。

**✅ 正面例子** — `private static final TaskLocal<RpcExecutionContext> CURRENT = TaskLocals.of("rpc.execution.context");`
**❌ 反面例子** — `private static final ThreadLocal<Cipher> CIPHER = ThreadLocal.withInitial(...)` 配注释"只在 event-loop 用"（约束无法上锁，路径一变即退化）。
```

---

## 13. 给执行者（AI 或人类）的操作手册

### 13.1 开工前

```powershell
cd e:\github\20260907\playmore

# 1) 同步代码地图（AGENTS.md §0 强制）
codegraph sync

# 2) 复核 §2 盘点表是否仍准确（代码可能已变动）
codegraph_explore "ThreadLocal"

# 3) 确认基线全绿
mvn -q -T 1C -DskipTests package
mvn -q test -pl api,common,transport -am
```

### 13.2 每阶段收尾

```powershell
mvn -q test -pl <本阶段涉及模块> -am      # 单测 + ArchUnit
codegraph sync                            # 更新代码地图
git add -A; git commit -m "doc/55 P<n>: <一句话>"
```

### 13.3 常见误区（**执行者请逐条自检**）

1. ❌ 把 `TaskLocalBoundary` 放在 `CoroutineLockTaskBoundary` **内层** → 锁泄漏兜底失效（§6.1）。
2. ❌ 以为 `TaskLocal` 能跨 `Future.compose` 传播 → 换线程即丢，必须用 `ContextSnapshot`。
3. ❌ 迁移 `CoroutineLineages` 时把 **Vert.x Context 层**一起删掉 → 跨 EventLoop 异步边界的锁身份传播断裂。
4. ❌ 给 `PlatformThreadCache.acquire()` 的返回值不 try-with-resources → 虚拟线程路径实例不归还，池永远 miss。
5. ❌ 在 `tasklocal` 包内 import vertx / grpc / otel → 破坏 core 模块边界（T5 + `CoreModuleArchTest` 会拦）。
6. ❌ 只加 ArchUnit 规则不做**负向验证** → 规则可能空跑假绿（§9.2）。
7. ❌ 未跑 §9.4 实测就直接改 `log4j2.enableThreadlocals` → 可能把 GC 改得更差。
8. ❌ 完成迁移却忘记**删白名单条目** → 治理无法收敛，规则退化成装饰。

---

## 14. 变更记录

| 日期 | 内容 |
|---|---|
| 2026-09-07 | 初版：现状盘点（13 个业务 TL + 4 类第三方）、风险三分类与定量、`TaskLocal` 槽位架构、`PlatformThreadCache`、P0–P4 实施计划 |
