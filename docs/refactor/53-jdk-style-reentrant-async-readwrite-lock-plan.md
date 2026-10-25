# 53. JDK 风格协程可重入读写锁（Actor 安全 / 跨进程重入）实施方案

> 前置文档：`docs/refactor/52-vertx-actor-safe-reentrant-distributed-lock-plan.md`（已实施，60+ 类落地）
> 本文档是 52 的**语义升级 + API 换形**，不是推翻重来。52 的分布式骨架（Owner 归属、permit、fencing、
> coordinator 分片、header 传播）**全部保留**；被替换的只有「核心锁单元的状态机 + 对业务暴露的 API 形态」。
>
> 状态：R1–R7 已落地（适配层 / 旧阻塞式 `org.playmore.common.concurrent.CoroutineLock` /
> `CoroutineSync` 已删；门面现为 `org.playmore.common.concurrent.lock.CoroutineLock`）。
> 档 2 剩余 `AsyncLockOptions` / `Mode` / `Lane` / `Limits` / `Key` 已迁到 `CoroutineLock*` 并删除。
> D6 裸名保留已由开发者收回：裸名归新门面。
>
> **2026-09-03 复审**：§9.5 回环重入（A→B→A）已打通（T-DIST-07..13）；§7 语义矩阵补齐
> SEM-19/20 达 **24/24**；§14.3.1 新增「permit 快路径 vs 远端 acquire」唯一裁决规则；
> §21.1 性能预算拆分为本地/远端两层。**剩余任务与逐项核对结果见 §30 实施现状总账**
> （下一步：JMH 基线归档 → `AGENTS.md` 锁规范 → §14.3 跨进程 acquire）。
>
> **2026-09-03 续**：§21.2 基准全跑通并归档 `docs/lock-benchmark-report.md`（含快路径
> 3× 优化：无竞争写/读 566/598 → 187ns）；`AGENTS.md` §7 锁使用规范已追加。
>
> **2026-09-03 终（架构修正）**：§14.3 经开发者裁决**重写**——「进入锁的逻辑由自己的
> 进程决定，不由 RPC 控制」：远端 key **fail-fast NOT_OWNER**，跨进程操作走
> **命令路由**（操作到 owner 本地取锁）或 **§9.5 permit 授权传播**；v1 远端取锁
> 数据面（LockAcquire RPC/permit 表/过期清扫）整体回退删除。CH-01..03 混沌、
> HOLD_DURATION 慢持有直方图完成。**§30.2 除 §28.1 CAS 无锁化（独立立项）外全部收口。**

---

## 0. 决策记录（Decision Log）

本方案的 4 个关键决策已与开发者确认，实施时**不得擅自变更**；如需变更须回到本节追加记录。

| 编号 | 决策 | 结论 | 理由 |
|---|---|---|---|
| **D1** | 锁 key 的粒度 | **枚举 = namespace（域 + 策略），identity 单独给** —— `lockWrite(GameLockNamespace.PLAYER_ASSET, roleId)` | 纯枚举 key 等于把「同域全部资源」串成一把锁，会退回 `LockComponent`「handler 类名做锁 = 全进程玩家串行」的热点问题 |
| **D2** | 读锁 → 写锁升级 | **默认 `FORBID` + fail-fast**（抛异常，不死锁）；`INSTANT_ONLY` 作为 per-namespace opt-in；`RESERVE` 延后 | 语义上遵循 JDK「不支持升级」，行为上改良 —— JDK 的升级是**永久静默死锁**，在协程模型里会演变成「持锁 Actor 卡死 + 该 key 全量排队雪崩」，绝不能照搬 |
| **D3** | P1 API 面 | **只做句柄式**：`lock()` / `tryLock()` / `tryLock(timeout)` / `lockAsync()` + `CoroutineLockHold implements AutoCloseable`。**不做** 结构化 `withLock`（新增）、`multiLock`、`AsyncCondition` | 与 JDK `Lock` 直觉一致，业务迁移零心智负担；结构化形态由 `execute` 适配层向后兼容，`multiLock`/`Condition` 留作 §22 扩展位 |
| **D4** | 落地方式 | **就地演进**：重写 `org.playmore.common.concurrent.lock` 核心；`AsyncKeyedLock.execute*` 保留为 `@Deprecated` 适配层（内部 = 写锁 + 句柄）；现有调用方与测试不立刻改，末期删适配层 | 风险最低；既有调用点在过渡期零改动 |
| **D5** | 锁管理器的宿主 | **单一进程级全局管理器**（identity 哈希条带化）。删除 per-Actor 锁实例（`BaseVerticle.actorLocks()`）与 `LockCoordinatorActor`（Actor 壳） | ① per-Actor 实例**无法**对跨 Actor 的同一 identity 提供互斥（两个 Actor 各持一份 → 双双成功），是靠文档约定兜的正确性漏洞；② key = (namespace, identity) 之后按 identity 分辨互斥单元，per-Actor 实例失去存在理由；③ Actor 壳的唯一作用「单线程改锁状态」被条带化注册表取代，退役方式照抄项目已有先例（`OpsActor` / `ChatDataActor`）。详见 §28 |
| **D6** | 新锁家族命名 | **统一 `Coroutine` 词根**。R7 起裸名 `CoroutineLock` **就是** `org.playmore.common.concurrent.lock.CoroutineLock`（原 `CoroutineKeyedLock`）。旧阻塞式 `org.playmore.common.concurrent.CoroutineLock` / `CoroutineSync` 已删除（生产零调用）。 | 开发者 2026-09-03 收回「裸名留给基础设施锁」；业务只认一把协程锁 |

---

## 1. 目标与非目标

### 1.1 目标

| # | 目标 | 可度量验收 |
|---|---|---|
| G1 | **JDK 直觉的 API** —— `try (var h = lock.writeLock().lock())`，无回调嵌套 | 业务代码不再出现 `Supplier<Future<T>>` 嵌套；§21 用例 T-API-* 全绿 |
| G2 | **真可重入** —— 同一「协程链路」重复取同一把锁必成功，不排队、不死锁 | T-RE-01..09；重入路径 0 Promise、0 timer 分配 |
| G3 | **完整读写语义** —— 读共享 / 写独占 / 读重入 / 写重入 / 写→读降级 / 升级 fail-fast | §7 语义矩阵 24 格全部有对应用例 |
| G4 | **挂起不占 Actor** —— `lock()` 等待期间该 Actor 继续处理后续消息 | T-SUSP-01：持锁 await 期间同 Actor 后续消息被处理，探针计数 > 0 |
| G5 | **跨进程重入** —— A 进程持锁 → RPC 到 B → B 回调 A 取同锁 → 立即获得 | T-DIST-01..06 |
| G6 | **极致快路径** —— 无竞争获取零 Promise / 零 timer / 零 key 对象 | JMH：无竞争 `lockWrite+close` ≤ 45 ns、分配 ≤ 1 对象（`CoroutineLockHold`，多数被标量替换） |
| G7 | **主动死锁检测** —— 本地环路立即失败，不靠超时干等 | T-DL-01..05：环形依赖 < 1 ms 抛 `DEADLOCK` |
| G8 | **泄漏兜底** —— 忘记 `close()` 不会永久毒化 key | T-LEAK-01..04：任务边界强制释放 + 指标 + 定位日志 |
| G9 | **扩展性** —— 新增业务锁 = 加一个枚举常量 + 一行 conf，无中心化改动 | §22 扩展位清单；新增 namespace 不改核心任何一行 |

### 1.2 非目标（明确不做）

| 不做 | 原因 |
|---|---|
| 实现 `java.util.concurrent.locks.Lock` 接口 | 其 `lock()` 签名承诺「线程阻塞」，我们是协程挂起；`newCondition()` / `lockInterruptibly()` 语义无法对齐。**形似而不 implements**，避免误用于 `synchronized` 式场景 |
| `AsyncCondition`（await/signal） | D3 排除。实现需「释放当前 lineage 全部 hold → 等信号 → 按全序重取」，复杂度高、当前无业务需求 |
| `multiLock` 多 key 原子获取 | D3 排除。留 §22.2 扩展位（已给出全序算法） |
| 跨进程死锁检测 | 本地图 + `queueTimeout` 兜底；全局 wait-for 图需 coordinator 聚合，延后 |
| 替换 `CoroutineLock` | 二者语义正交：`CoroutineLock` = **禁止挂起**的短临界区（自旋/同步块语义）；本锁 = **允许挂起**的长临界区。并存，见 §19.3 |
| 公平车道 `CoroutineLockLane.HIGH` 落地 | 结构预留（waiter 双车道队列已设计），P1 不启用 |

### 1.3 硬约束（违反即方案失败）

1. **C1 不得阻塞 EVENT_LOOP**：跑在 `EVENT_LOOP` 上的 Actor，`lock()` 必须 fail-fast，不得 park。
2. **C2 不得破坏 Actor 单线程假设**：本地锁状态只由 owner 线程读写，禁止在核心状态机里加 `synchronized`/CAS（`ConcurrentKeyedLock` 变体除外，见 §6.6）。
3. **C3 AGENTS.md §2**：所有指标名走 `LockMetric` 枚举，禁止裸字符串。
4. **C4 AGENTS.md §3**：新代码落在 `playmore-core`（`common/`），**禁止** import `org.playmore.api.*` / `org.playmore.common.transport.*` / gRPC / etcd / OTel。跨进程部分落 `transport/`。
5. **C5 AGENTS.md §1.3**：跨 Actor 传参只用白名单类型；`CoroutineLineage` 跨 EventBus 传播必须编码为 `String` / `JsonObject` / proto，**禁止**直接传对象。
6. **C6 向后兼容**：过渡期 `AsyncKeyedLock.execute*` 的可观测行为不得变化，**唯一例外**是重入语义翻转（见 §17.3，需同步改 1 个测试）。

---

## 2. 现状审计（精确到文件）

### 2.1 doc/52 已落地的资产（保留）

| 层 | 位置 | 关键类 | 本次处置 |
|---|---|---|---|
| 核心锁 | `common/.../concurrent/lock/` | `AsyncKeyedLock`(接口)、`AbstractAsyncKeyedLock`、`ActorLocalKeyedLock`、`ConcurrentKeyedLock`、`AsyncLockCell`、`AsyncLockWaiter`、`AsyncKeyedLocks`(工厂) | **重写状态机**，接口降级为适配层 |
| 键与策略 | `common/.../concurrent/lock/` | `AsyncLockKey`(+`LongKey`/`StringKey`)、`LockNamespace`、`LockNamespaces`、`AsyncLockOptions`、`AsyncLockMode`、`AsyncLockLane`、`FencePolicy`、`OwnerKind`、`AsyncLockLimits`、`LockDiagnostics` | **扩展 + 改名**（`AsyncLock*` / `LockDiagnostics` → `CoroutineLock*`，映射见 §29.2；`LockNamespace` / `FencePolicy` / `OwnerKind` 不改名） |
| 链路身份 | `common/.../lock/` | `LockScopeId`、`LockScopeSnapshot`（含 `byte[] branchPath` + 前缀祖先判定）、`LockPropagation`、`LockContexts`、`LockKeyDigest`、`LockFailureCode`、`FencingToken`、`PermitInbox`、`LockPermitSnapshot` | **复用为 lineage 底座** |
| Scope 层 | `api/.../lock/` | `OwnerLockScope`、`OwnerLockScopeManager`、`LockScopeStorage`、`LockContextSnapshot`、`LockOwnerIds`、`ApiLockNamespace`、`config/LockConfig` | **改造**（§16） |
| 分布式 | `api/.../lock/coordinator/`、`transport/.../lock/` | `LockCoordinatorActor`、`LockCoordinatorRouter`、`StaticLockOwnerDirectory`、`ShardEpochStore`、`LockContextRuntime`、`LockContextHeaders`、`LockScopeHintCodec`、`LockCapabilityCodec` | **扩展 mode 维度**（§14）；`LockCoordinatorActor` **退役**（§28.3），`LockCoordinatorRouter` / `ShardEpochStore` **必须保留**（§28.5） |
| 协议 | `transport/src/main/proto/lock.proto` | permit / scope 消息 | **加 mode 字段**（§14.1） |
| 配置 | `game/src/main/resources/lock.conf` | namespace allowlist + 策略 | **加读写键**（§16） |
| 上锁 | `game/src/test/.../LockSubsystemArchTest`、`api/src/test/.../ActorBlockingLockArchTest` | ArchUnit | **加规则**（§18.2） |

### 2.2 与目标的 6 个硬缺口

| 缺口 | 现状证据 | 影响 |
|---|---|---|
| **缺口 1：API 是回调式** | `AsyncKeyedLock` 接口只有 `execute(K, AsyncLockOptions, Supplier<Future<T>>)` / `executeSync` / `tryExecute`，javadoc 明写「不实现 JDK `Lock`，不提供裸 `unlock()`，只提供结构化 action API」 | 业务写法与 JDK 直觉差异大（用户诉求 #1） |
| **缺口 2：核心非重入** | `AsyncKeyedLockTest#reentryFailFast`：同 key 嵌套 `execute` 直接失败 | 重入语义只存在于 `OwnerLockScope` 层，核心锁不认识「链路」（用户诉求 #2） |
| **缺口 3：读写锁未实现** | `AsyncLockMode` javadoc：「P1 只实现 `EXCLUSIVE`；`SHARED` 为预留扩展位」；`AsyncLockCell` 只有 `locked` 布尔 + 单 `ownerToken` | 读多写少场景全串行（用户诉求 #3） |
| **缺口 4：无升级/降级概念** | 全代码无 upgrade / downgrade 相关符号 | 用户诉求 #4 |
| **缺口 5：每次获取必分配 Promise** | `execute` 契约是返回 `Future<T>`，无竞争也要建 Promise | 快路径成本偏高（G6） |
| **缺口 6：key 每次新建对象** | `AsyncLockKey.of(ns, id)` 每次 `new LongKey(...)`，再进 `HashMap` | 热路径分配 + 装箱式哈希查找 |

---

## 3. 核心概念模型

理解这 5 个概念是实施本方案的前提。**实施者必须先读完本节再动手。**

### 3.1 `CoroutineLineage` —— 重入身份（取代「线程」）

JDK 用 `Thread` 作为重入身份。在协程 + 跨进程模型里，`Thread` 完全失效：

- 同一虚拟线程可能被复用给无关任务 → 用 Thread 会**错误地**判定重入（安全事故）；
- 同一业务链路 `A→RPC→B→RPC→A` 跨了 3 个线程、2 个进程 → 用 Thread 会**漏判**重入（死锁）。

因此重入身份定义为 **`CoroutineLineage` = 根临界流程身份 + 分支路径**：

```
CoroutineLineage
├── LockScopeId root          // (ownerInstanceId, ownerEpoch, scopeSeq) —— 复用 doc/52 已有 record
└── byte[] branchPath         // 分支路径，语义与 LockScopeSnapshot#branchPath 完全一致
```

- `root` 唯一标识「一次根业务临界流程」，由 Owner 单线程单调序号派生，全局唯一且不可伪造（HMAC permit 保证，doc/52 §9.2）。
- `branchPath` 记录该流程内的**并发分支**路径。`scope.call(...)` 派生子分支时 append 一个字节。
- **祖先关系判定 = byte 数组前缀比较**（`LockScopeSnapshot#isDescendantOf` 已实现该算法，直接复用）。

**重入判定规则（唯一真相）**：

> 请求方 lineage `R` 可重入持有者 lineage `H`，**当且仅当**
> `R.root.equals(H.root) && H.branchPath 是 R.branchPath 的前缀`（含相等）。

即：**只有持有者自己或其后代分支能重入**。兄弟分支不能重入 —— 它们是真并发，必须排队（这点与 JDK「不同线程必须竞争」同构）。

> ⚠️ **实施陷阱**：`branchPath` 在 `LockScopeSnapshot` 里是防御性拷贝（`Arrays.copyOf`）。
> `CoroutineLineage` 必须持有**不可变共享**的 `byte[]`（构造后永不修改、不对外暴露原数组），
> 并缓存 `hashCode`。否则热路径每次比较都要拷贝，G6 达不成。

### 3.2 `LockEntry` —— 一把锁的完整状态

每个 `(namespace, identity)` 对应一个 `LockEntry`。它是本方案的心脏：

```
LockEntry
├── 身份
│   ├── int      nsIndex          // namespace.index()
│   ├── long     longIdentity     // LongKey 用
│   └── String   strIdentity      // StringKey 用（二者互斥）
├── 写状态（独占）
│   ├── CoroutineLineage writeOwner    // null = 无写者
│   ├── int         writeHolds    // 写重入计数
│   └── long        writeFence    // fencing token（FencePolicy 非 NONE 时）
├── 读状态（共享，内联小表 → 溢出转 HashMap）
│   ├── CoroutineLineage[] readerLineages   // 长度 = INLINE_READERS(8)
│   ├── int[]         readerHolds      // 与上并列，重入计数
│   ├── int           readerSlots      // 已用内联槽位数
│   ├── Map<CoroutineLineage,int[]> readerOverflow  // 惰性，仅 > 8 个不同读者时创建
│   └── int           totalReadHolds   // 所有读者 holds 之和（O(1) 判空）
├── 等待队列（侵入式双向链表，FIFO）
│   ├── LockWaiter head / tail
│   ├── int     pending            // 队列长度（背压用）
│   └── int     pendingWriters     // 队列中写等待者数（读者阻塞判定用）
└── 生命周期
    ├── long freeSinceNanos        // 完全空闲起始时刻（清理器用），0 = 非空闲
    └── int  version               // 单调递增，诊断/ABA 检测
```

**关键不变式（必须写成 assert + 单测）**：

| ID | 不变式 |
|---|---|
| INV-1 | `writeOwner != null` ⟹ `writeHolds >= 1` |
| INV-2 | `writeOwner != null` ⟹ 所有读者 lineage 都是 `writeOwner` 的自身或后代（即写者降级/写者自身读，不可能有无关读者） |
| INV-3 | `totalReadHolds` == 内联槽 + overflow 的 holds 之和 |
| INV-4 | `writeOwner == null && totalReadHolds == 0 && pending == 0` ⟺ 该 entry 可被清理 |
| INV-5 | 队列中任一 waiter 的 lineage **不**可重入当前持有者（否则它本该走快路径） |
| INV-6 | `pendingWriters` == 队列中 `mode == EXCLUSIVE` 的 waiter 数 |

### 3.3 `CoroutineLockHold` —— 释放凭证

```
CoroutineLockHold (AutoCloseable)
├── close()        // 幂等；释放一层持有
├── isHeld()
├── mode()         // SHARED / EXCLUSIVE
├── fencingToken() // 0 = 无
└── downgrade()    // 仅写句柄：原子降级为读，返回新读句柄（见 §8.2）
```

三种实现，按成本递增：

| 实现 | 何时返回 | 成本 |
|---|---|---|
| `FirstHold` | 首次获得（`holds` 0→1） | 1 对象；`close()` 触发真实释放 + 唤醒后继 |
| `ReentrantHold` | 重入（`holds` n→n+1） | 1 对象；`close()` 仅 `holds--` |
| `NoopHold`（单例） | 已被祖先持有且策略为 `PROPAGATE_NO_COUNT`（仅内部快捷路径，业务不可见） | 0 分配 |

> **为什么不复用一个可变 Hold 对象？** 因为 `close()` 必须幂等且能检测「跨任务边界误用」。
> 复用会引入 ABA。`FirstHold`/`ReentrantHold` 都是短命对象，逃逸分析下多数被标量替换。

### 3.4 `CoroutineLockHoldStack` —— 泄漏兜底与升级检测

每个 lineage 挂一个 hold 栈（存在 `LockScopeStorage` 的 context local 里）：

```
CoroutineLockHoldStack
├── LockEntry[] entries      // 按获取顺序
├── byte[]      modes
├── int         size
└── StackTraceElement[][] acquireSites   // 仅 diagnostics.capture-stack=true 时填充
```

三个用途：

1. **升级检测（D2 关键）**：请求写锁前扫栈 —— 若当前 lineage 已持有该 entry 的**读**锁 → 立即抛 `UPGRADE_FORBIDDEN`。**注意：无论锁当时是否空闲都要抛**（§8.1 解释为什么）。
2. **泄漏兜底**：任务边界检查 `size == 0`，非 0 则强制释放 + 告警。
3. **死锁诊断**：环路报错时打印每一环的获取点。

栈深上限 `max-hold-depth`（默认 32），超限抛 `HOLD_DEPTH_EXCEEDED` —— 防止递归业务把栈打爆。

### 3.5 `LockWaiter` —— 等待者

```
LockWaiter
├── LockWaiter prev / next     // 侵入式链表，O(1) 摘除（超时/取消）
├── CoroutineLineage lineage
├── CoroutineLockMode mode
├── CoroutineLockLane lane
├── Promise<CoroutineLockHold> promise
├── long   deadlineTimerId     // -1 = 未武装（queueTimeout=0 或无限等待）
├── long   enqueueNanos
└── byte   state               // WAITING / GRANTED / TIMEOUT / CANCELLED
```

**state 字段是防「双重完成」的唯一屏障**：timer 触发与 `grantNext` 可能竞态（同 Actor 线程内串行，但 timer 回调是另一次任务调度）。所有完成路径必须先 CAS 式检查 `state == WAITING`。

---

## 4. 公共 API（完整签名，可直接抄进代码）

全部位于 `org.playmore.common.concurrent.lock`（模块 `playmore-core`，遵守 C4）。

### 4.1 `CoroutineLock<K>` —— 注册表门面（业务主入口）

```java
package org.playmore.common.concurrent.lock;

import io.vertx.core.Future;
import java.util.concurrent.TimeUnit;

/**
 * per-key 协程可重入读写锁的注册表门面（docs/refactor/53 §4.1）。
 * <p>
 * 形似 JDK {@link java.util.concurrent.locks.ReentrantReadWriteLock}，但：
 * <ul>
 *   <li>重入身份是 {@link org.playmore.common.lock.CoroutineLineage}（协程链路），不是 {@code Thread}；</li>
 *   <li>{@code lock()} 是协程挂起（{@code Future.await}），挂起期间当前 Actor 继续处理后续消息；</li>
 *   <li>读锁升级为写锁 fail-fast（默认），不像 JDK 那样静默死锁。</li>
 * </ul>
 * 本接口不 {@code implements} JDK {@code Lock}，避免被误用在 {@code synchronized} 语义处。
 *
 * @param <K> 键类型（推荐 {@link CoroutineLockKey}）
 * @author playmore
 */
public interface CoroutineLock<K> extends AutoCloseable {

    // ---------- 主入口：取到某个 key 的读写锁视图 ----------

    /** 返回该 key 的读写锁视图。视图是轻量 flyweight，可缓存复用。 */
    CoroutineReadWriteLock rwLock(K key);

    // ---------- 快捷方法（热路径推荐，省掉视图对象） ----------

    /** 阻塞式获写锁；仅虚拟线程 Actor 可用，EVENT_LOOP 上抛 BLOCKING_NOT_ALLOWED。 */
    CoroutineLockHold lockWrite(K key);

    CoroutineLockHold lockWrite(K key, CoroutineLockOptions options);

    CoroutineLockHold lockRead(K key);

    CoroutineLockHold lockRead(K key, CoroutineLockOptions options);

    /** 立即尝试；失败返回 null（不抛异常，热路径无异常开销）。 */
    CoroutineLockHold tryLockWrite(K key);

    CoroutineLockHold tryLockRead(K key);

    /** 限时尝试；超时返回 null。timeout <= 0 等价 tryLockWrite。 */
    CoroutineLockHold tryLockWrite(K key, long timeout, TimeUnit unit);

    CoroutineLockHold tryLockRead(K key, long timeout, TimeUnit unit);

    /** 异步式获取；EVENT_LOOP Actor 唯一可用形态。 */
    Future<CoroutineLockHold> lockWriteAsync(K key);

    Future<CoroutineLockHold> lockWriteAsync(K key, CoroutineLockOptions options);

    Future<CoroutineLockHold> lockReadAsync(K key);

    Future<CoroutineLockHold> lockReadAsync(K key, CoroutineLockOptions options);

    // ---------- 观测 ----------

    boolean isWriteLocked(K key);

    int readHoldCount(K key);

    /** 当前 lineage 在该 key 上的持有层数（读+写），0 = 未持有。 */
    int holdCount(K key);

    int activeKeyCount();

    int pendingCount();

    /** 已武装的超时 timer 数；无竞争路径必须为 0（G6 断言点）。 */
    int armedTimerCount();

    CoroutineLockDiagnostics diagnostics(int topN);

    Future<Void> closeAsync();

    @Override
    default void close() {
        closeAsync();
    }
}
```

### 4.2 `CoroutineReadWriteLock` / `CoroutineLockView` —— JDK 形态视图

```java
package org.playmore.common.concurrent.lock;

/** 形似 ReentrantReadWriteLock 的双视图。 */
public interface CoroutineReadWriteLock {

    CoroutineLockView readLock();

    CoroutineLockView writeLock();

    /** 该 key 的诊断快照（无副作用）。 */
    CoroutineLockStateView state();
}
```

```java
package org.playmore.common.concurrent.lock;

import io.vertx.core.Future;
import java.util.concurrent.TimeUnit;

/**
 * 单一模式的锁视图。用法：
 * <pre>{@code
 * try (CoroutineLockHold h = rw.writeLock().lock()) {
 *     Result r = Future.await(remoteCall());   // 允许挂起：Actor 继续处理其它消息
 *     apply(r);
 * }
 * }</pre>
 */
public interface CoroutineLockView {

    /**
     * 获取锁，必要时协程挂起。
     *
     * @throws CoroutineLockRejectedException BLOCKING_NOT_ALLOWED（非虚拟线程）、UPGRADE_FORBIDDEN、
     *                                    DEADLOCK、QUEUE_TIMEOUT、OVERFLOW、CLOSED、LINEAGE_MISSING
     */
    CoroutineLockHold lock();

    CoroutineLockHold lock(CoroutineLockOptions options);

    /** 立即尝试；不可得返回 {@code null}。不会抛 BUSY。 */
    CoroutineLockHold tryLock();

    /** 限时尝试；超时返回 {@code null}。 */
    CoroutineLockHold tryLock(long timeout, TimeUnit unit);

    /** 异步获取；EVENT_LOOP Actor 使用。 */
    Future<CoroutineLockHold> lockAsync();

    Future<CoroutineLockHold> lockAsync(CoroutineLockOptions options);

    /** 当前 lineage 是否持有本模式（重入判定用）。 */
    boolean isHeldByCurrentLineage();

    /** 当前 lineage 在本模式上的重入层数。 */
    int holdCount();

    CoroutineLockMode mode();
}
```

### 4.3 `CoroutineLockHold`

```java
package org.playmore.common.concurrent.lock;

/**
 * 持有凭证。必须 try-with-resources 使用；忘记 close 由任务边界兜底强制释放（§12）。
 */
public interface CoroutineLockHold extends AutoCloseable {

    /** 幂等；重复调用只记一次 duplicate-close 指标。 */
    @Override
    void close();

    boolean isHeld();

    CoroutineLockMode mode();

    /** 是否为重入层（非最外层）。 */
    boolean reentrant();

    /** fencing token；FencePolicy.NONE 或读锁时为 0。 */
    long fencingToken();

    /**
     * 写锁原子降级为读锁（JDK 同语义）。
     * 调用后本句柄失效（isHeld()=false），返回的读句柄接管释放责任。
     * 降级瞬间不释放 entry，因此不可能被其它写者插入。
     *
     * @throws CoroutineLockRejectedException ILLEGAL_STATE（非写句柄 / 已释放 / 写重入层 > 1）
     */
    CoroutineLockHold downgrade();
}
```

### 4.4 用法示例（写进 javadoc 与 `docs/`）

```java
// 业务经 Guice 注入进程级全局管理器（D5 / §28.2），不再 per-Actor 创建
@Inject private CoroutineLock<CoroutineLockKey> locks;

// ✅ 虚拟线程 Actor（PlayerActor / MongoDbActor / LoginActor）—— JDK 直觉写法
@Subscribe(playerEvent = PlayerEvent.TRADE)
public Boolean trade(TradeReq req) {
    try (CoroutineLockHold h = locks.lockWrite(GameLockNamespace.PLAYER_ASSET, req.getRoleId())) {
        // 持锁期间允许挂起，本 Actor 继续处理其它消息
        var quote = Future.await(marketClient.quote(req.getItemId()));
        // 跨进程重入：远端回调本进程取同一把锁 → 命中 lineage 祖先规则，立即获得
        Future.await(billingClient.settle(req.getRoleId(), quote));
        return applyTrade(req, quote);
    }
}

// ✅ 读多写少
try (CoroutineLockHold h = locks.lockRead(GameLockNamespace.GUILD_MEMBER, guildId)) {
    return snapshotMembers(guildId);          // 多个读者并发
}

// ✅ EVENT_LOOP Actor —— 必须异步式
locks.lockWriteAsync(GameLockNamespace.PLAYER_ASSET, roleId)
        .compose(h -> doWork().eventually(h::close));

// ✅ 写后降级读（长时间只读收尾，放行其它读者）
CoroutineLockHold w = locks.lockWrite(ns, id);
try {
    mutate();
    try (CoroutineLockHold r = w.downgrade()) {        // w 失效，r 接管
        Future.await(publishSnapshot());      // 其它读者可并发进入
    }
} finally {
    w.close();                                // 幂等：已 downgrade 则 no-op
}

// ❌ 禁止：读锁内取写锁（D2 → 立即抛 UPGRADE_FORBIDDEN，而非 JDK 的静默死锁）
try (CoroutineLockHold r = locks.lockRead(ns, id)) {
    if (needFix()) {
        try (CoroutineLockHold w = locks.lockWrite(ns, id)) { ... }   // 抛 UPGRADE_FORBIDDEN
    }
}
// ✅ 正确改法 A：一开始就取写锁
try (CoroutineLockHold w = locks.lockWrite(ns, id)) {
    if (needFix()) { fix(); }
}
// ✅ 正确改法 B：先释放读锁，再取写锁并重新校验（乐观重试）
boolean need;
try (CoroutineLockHold r = locks.lockRead(ns, id)) { need = needFix(); }
if (need) {
    try (CoroutineLockHold w = locks.lockWrite(ns, id)) {
        if (needFix()) { fix(); }             // 必须重新校验：读写之间状态可能已变
    }
}
```

---

## 5. 键与注册表：零分配查找

### 5.1 问题

现状 `AsyncLockKey.of(ns, identity)` 每次 `new LongKey(...)`，再 `HashMap.get` → 每次获取锁至少 1 个 key 对象 + 一次哈希桶遍历（`equals` 里还要走两次虚调用 `namespace().index()`）。该类随本方案改名 `CoroutineLockKey`（§29.2）。

### 5.2 方案：全局单例 + namespace 数组下标 + identity 条带 + long 开放寻址

> 本节体现 **D5**：注册表是**进程级单例**，不再 per-Actor。

```
CoroutineLockRegistry（进程级单例，见 §28.2 的持有方式）
└── NamespaceSlot[] slots                  // 下标 = namespace.index()，惰性扩容（COW，仅注册期发生）
    └── NamespaceSlot
        ├── LockNamespace ns
        ├── CoroutineLockOptions defaults      // 该域生效配置（§16）
        ├── FencingEpochResolver epochs    // §9.4，fence token 的 epoch 来源
        └── Stripe[] stripes               // 长度 = ceilPow2(availableProcessors * 4)，默认 256
            └── Stripe
                ├── ReentrantLock guard    // 无竞争时 ≈ 1 次 CAS
                ├── LongOpenTable  longTable   // 该条带私有：long[] keys + LockEntry[] values
                └── HashMap<String, LockEntry> strTable   // 惰性，仅 StringKey 域创建
```

**条带定位**：`stripe = mix64(identity) & (stripeCount - 1)`，其中 `mix64` 用
splitmix64 finalizer。同一 identity 恒定落同一条带 → 互斥正确；不同 identity 散列到不同条带 → 并行。

> ⚠️ **为什么必须按 identity 条带、不能按 namespace 加一把段锁**：
> `PLAYER_ASSET` 是**一个** namespace 但装着全服玩家。若整个 `NamespaceSlot` 共用一把锁，
> 全部玩家的取锁操作会挤在同一把锁上 —— 等于亲手制造一个全局串行点，比 per-Actor 方案更差。
> 条带数必须显著大于核数（默认 `cores * 4`），使无竞争成为常态。

**为什么条带锁的实际成本很低**：同一 identity 的取锁请求**绝大多数来自同一个 Actor**
（`roleId` → PlayerActor），因此该条带锁几乎永不竞争，
CAS 打在该核已缓存的 cache line 上（≈ 5–10 ns）。

**`LongOpenTable`（新增，package-private）**：

- `long[] keys`、`LockEntry[] values`，容量为 2 的幂，负载因子 0.5；
- 哈希：`h = identity * 0x9E3779B97F4A7C15L; idx = (int)(h >>> shift)`（Fibonacci hashing，抗低位聚集）；
- 线性探测；空槽哨兵用**独立 `boolean[] used`**（不能用 `key==0` 当空，identity 可能合法为 0）；
- 删除用**向后位移（backward-shift）**而非墓碑，避免长期退化；
- 查找命中 = 1 次数组访问 + 1 次 long 比较，**零分配、零虚调用**。

**临界区纪律（C2 的替代保证）**：`guard` 持有期间**只做状态转移**，
绝不 complete promise、绝不回调业务、绝不做 IO。所有 promise 完成一律经
`completeOnOwner`（§6.4）投递到 waiter 自己的 context 后再执行。

**API 形态收益**：`lockWrite(ns, roleId)` 全程不构造 `CoroutineLockKey`。`CoroutineLockKey` 仅保留给
① 适配层 `execute(K, ...)`；② 诊断/日志；③ owner 路由（`LockCoordinatorRouter.shardOf(key)`）。

### 5.3 entry 生命周期与清理

- **创建**：首次获取时 `getOrCreate`。
- **空闲标记**：`close()` 后若满足 INV-4，设 `freeSinceNanos = System.nanoTime()`，**不立即摘除**（热 key 反复创建会抖）。
- **清理器**：每 `entry-sweep-interval-ms`（默认 30_000）扫一遍，摘除 `freeSince` 超过 `entry-idle-ttl-ms`（默认 60_000）的 entry。单次扫描摊还（每次最多扫 `sweep-batch`=1024 槽，游标续扫），避免长尾停顿。
- **上限**：`CoroutineLockLimits` 增加 `maxEntriesPerNamespace`（默认 200_000）；超限时先强制清理，仍超限则新 key 获取以 `OVERFLOW` 失败（防 identity 打散攻击导致 OOM）。

---

## 6. 核心算法（可直接翻译成代码的伪码）

> 所有伪码运行在 **owner 线程**（Actor 变体：Actor 的 EventLoop/虚拟线程载体线程；
> Concurrent 变体：见 §6.6 加锁差异）。

### 6.1 获取写锁

```
CoroutineLockHold acquireWrite(nsSlot, identity, options, blocking):
    // ── 0. 前置校验（全部 O(1)，失败即抛，不产生任何副作用）
    lineage = currentLineage()                       // §9.1，缺失即 LINEAGE_MISSING
    if closed:                    throw CLOSED
    if blocking && !isVirtualThreadContext():        throw BLOCKING_NOT_ALLOWED
    stack = holdStack(lineage)
    if stack.size >= maxHoldDepth:                   throw HOLD_DEPTH_EXCEEDED

    entry = nsSlot.getOrCreate(identity)             // §5.2

    // ── 1. 升级拦截（D2）—— 必须在快路径之前，且与锁当前是否空闲无关
    if entry.readHoldsOf(lineage) > 0:
        metric(UPGRADE_REJECTED, ns)
        throw UPGRADE_FORBIDDEN(entry, lineage)      // §8.1 解释为何无条件抛

    // ── 2. 写重入（快路径 A）
    if entry.writeOwner != null && lineage.isSelfOrDescendantOf(entry.writeOwner):
        entry.writeHolds++
        stack.push(entry, EXCLUSIVE)
        metric(REENTRANT, ns, "write")
        return new ReentrantHold(entry, EXCLUSIVE, stack)     // 0 Promise / 0 timer

    // ── 3. 无竞争获取（快路径 B）
    if entry.writeOwner == null && entry.totalReadHolds == 0 && entry.pending == 0:
        entry.writeOwner = lineage
        entry.writeHolds = 1
        entry.writeFence = nextFence(nsSlot)         // FencePolicy != NONE 时
        entry.freeSinceNanos = 0
        stack.push(entry, EXCLUSIVE)
        metric(FASTPATH, ns, "write")
        return new FirstHold(entry, EXCLUSIVE, stack, entry.writeFence)

    // ── 4. 慢路径：排队
    if !blocking && options.queueTimeoutMillis == 0:
        metric(BUSY, ns, "write")
        return null                                   // tryLock 语义：返回 null 不抛

    if entry.pending >= options.maxPendingPerKey:
        metric(OVERFLOW, ns, "write"); throw OVERFLOW

    deadlockPathCheck(lineage, entry)                 // §11，成环立即抛 DEADLOCK

    waiter = new LockWaiter(lineage, EXCLUSIVE, options.lane, Promise.promise())
    entry.enqueue(waiter)                             // 尾插；pendingWriters++
    if options.queueTimeoutMillis > 0:
        waiter.deadlineTimerId = armTimer(options.queueTimeoutMillis, () -> onTimeout(entry, waiter))
    registerWaitEdge(lineage, entry)                  // 死锁图：lineage --waits--> entry

    if blocking:
        return Future.await(waiter.promise.future())  // ★ 让出 Actor 调度名额
    else:
        return waiter.promise.future()                // 由 lockWriteAsync 返回
```

### 6.2 获取读锁

```
CoroutineLockHold acquireRead(nsSlot, identity, options, blocking):
    lineage = currentLineage()
    ...同 §6.1 步骤 0...
    entry = nsSlot.getOrCreate(identity)

    // ── 1. 读重入（快路径 A）
    if entry.readHoldsOf(lineage) > 0:
        entry.incReadHolds(lineage)
        stack.push(entry, SHARED)
        metric(REENTRANT, ns, "read")
        return new ReentrantHold(entry, SHARED, stack)

    // ── 2. 写者持有中，且我是写者自身/后代 → 允许（写内读，JDK 同语义）
    if entry.writeOwner != null:
        if lineage.isSelfOrDescendantOf(entry.writeOwner):
            entry.incReadHolds(lineage)               // INV-2 成立
            stack.push(entry, SHARED)
            metric(REENTRANT, ns, "read-in-write")
            return new ReentrantHold(entry, SHARED, stack)
        else:
            goto SLOW                                 // 别人在写 → 必须等

    // ── 3. 公平性闸门：有写者在排队则新读者不得插队（防写饥饿）
    //     例外：readBatchMax 批量放行窗口内（§10.2）
    if entry.pendingWriters > 0 && !inReadBatchWindow(entry, options):
        goto SLOW

    // ── 4. 无冲突获取（快路径 B）
    entry.incReadHolds(lineage)
    entry.freeSinceNanos = 0
    stack.push(entry, SHARED)
    metric(FASTPATH, ns, "read")
    return new FirstHold(entry, SHARED, stack, 0)

SLOW:
    ...同 §6.1 步骤 4，mode = SHARED（不增 pendingWriters）...
```

### 6.3 释放

```
void release(entry, mode, stack, holdObj):
    if holdObj.released: metric(DUPLICATE_CLOSE); return      // 幂等
    holdObj.released = true
    stack.remove(entry, mode)                                 // 非 LIFO 时记 warn 指标但照常处理

    if mode == EXCLUSIVE:
        entry.writeHolds--
        if entry.writeHolds == 0:
            entry.writeOwner = null
            entry.writeFence = 0
    else:
        entry.decReadHolds(lineage)                           // 归零则回收槽位

    recordHoldDuration(entry, mode)
    if entry.writeOwner == null && entry.totalReadHolds == 0:
        grantNext(entry)                                      // §6.4
    else if entry.writeOwner == null && mode == EXCLUSIVE:
        // 写者释放后仍有读者（降级场景）→ 尝试放行队首连续读者
        grantReadersOnly(entry)

    if INV-4 holds:  entry.freeSinceNanos = now()
    entry.version++
```

### 6.4 唤醒后继（`grantNext`）—— FIFO + 读批量

```
void grantNext(entry):
    // 前置：entry 完全空闲
    w = entry.head
    if w == null: return

    if w.mode == EXCLUSIVE:
        // 单个写者独占放行
        if !w.tryTransition(WAITING -> GRANTED): { entry.dequeue(w); grantNext(entry); return }
        entry.dequeue(w)                       // pendingWriters--
        cancelTimer(w)
        clearWaitEdge(w.lineage)
        entry.writeOwner = w.lineage
        entry.writeHolds = 1
        entry.writeFence = nextFence(...)
        holdStack(w.lineage).push(entry, EXCLUSIVE)
        completeOnOwner(w.promise, new FirstHold(entry, EXCLUSIVE, ...))
    else:
        // 批量放行队首连续的读者（最多 readBatchMax 个），遇到写者停止
        granted = 0
        while (w = entry.head) != null && w.mode == SHARED && granted < readBatchMax:
            entry.dequeue(w)
            if !w.tryTransition(WAITING -> GRANTED): continue
            cancelTimer(w); clearWaitEdge(w.lineage)
            entry.incReadHolds(w.lineage)
            holdStack(w.lineage).push(entry, SHARED)
            completeOnOwner(w.promise, new FirstHold(entry, SHARED, ...))
            granted++
        entry.readBatchWindowUntil = now() + readBatchWindowNanos    // §10.2
```

> **`completeOnOwner` 的必要性**：`promise.complete()` 会同步执行下游 `await` 恢复。若在
> `grantNext` 递归中直接 complete，被唤醒者可能立刻再次操作同一 `entry`，造成
> **重入状态机**（栈上有两层 `grantNext`）。必须把 complete 投递为 owner 线程的下一个任务
> （`context.runOnContext` / `WorkerTaskQueue.execute`），保证状态机调用不嵌套。
> 这是 doc/52 `AbstractAsyncKeyedLock` 已采用的 handover 模式，**必须沿用**。

### 6.5 超时与取消

```
void onTimeout(entry, waiter):
    if !waiter.tryTransition(WAITING -> TIMEOUT): return     // 已被 grant，忽略
    entry.dequeue(waiter)
    clearWaitEdge(waiter.lineage)
    metric(QUEUE_TIMEOUT, ns, modeTag)
    waiter.promise.fail(CoroutineLockRejectedException.QUEUE_TIMEOUT(...))
    // ★ 关键：超时的等待者不持有锁，不得触发 grantNext（否则会错误地把锁交给下一个而绕过当前持有者）
    // 但若队首因摘除而变成可放行的读者批，且 entry 恰好空闲，则需补一次 grantNext：
    if entry.writeOwner == null && entry.totalReadHolds == 0: grantNext(entry)
```

`tryLock(timeout)` 超时返回 `null` 而非抛异常：内部捕获 `QUEUE_TIMEOUT` → 转 `null`。
`lock()`（无限等待，`queueTimeoutMillis` 来自 namespace 默认，通常 2000 ms）超时则抛。

### 6.6 唯一实现：全局条带化（D5）

doc/52 的「ActorLocal 变体 + Concurrent 变体」双实现**取消**，只保留一个
`StripedCoroutineLock`（进程级单例）。理由见 §28.1。

| 项 | 结论 |
|---|---|
| 实例数 | 进程 1 个 |
| 状态保护 | per-identity 条带锁（§5.2），无竞争 ≈ 1 次 CAS |
| 调用线程 | **任意线程**（EventLoop / 虚拟线程 / worker）均可，无 `WRONG_CONTEXT` 失败模式 |
| promise 完成 | 一律 `completeOnOwner` 投递到 waiter 自己的 context，绝不在 `guard` 内执行 |

**延后优化位（不预先实现）**：若 R2 的 JMH 显示某 namespace 的条带 CAS 成本不可接受，
再为该域加 `thread-confined = true` 配置 —— 该 slot 改为无锁 + 调用线程断言。
**触发条件必须是实测数据**，不得凭猜测提前引入第二套实现。

---

## 7. 读写语义矩阵（完整 24 格，逐格对应测试）

**行 = 当前 entry 状态；列 = 请求。R=请求方 lineage，H=持有者 lineage。**

| # | 当前状态 | 请求 | 结果 | 用例 |
|---|---|---|---|---|
| 1 | 空闲 | 读 | 立即获得（快路径 B） | T-SEM-01 |
| 2 | 空闲 | 写 | 立即获得（快路径 B） | T-SEM-02 |
| 3 | 读者 = {H}，R=H | 读 | 立即获得，读 holds++ | T-SEM-03 |
| 4 | 读者 = {H}，R 是 H 后代 | 读 | 立即获得（后代视为同链路） | T-SEM-04 |
| 5 | 读者 = {H}，R 与 H 无关 | 读 | 立即获得（读共享） | T-SEM-05 |
| 6 | 读者 = {H}，R=H | 写 | **抛 UPGRADE_FORBIDDEN** | T-SEM-06 |
| 7 | 读者 = {H}，R 是 H 后代 | 写 | **抛 UPGRADE_FORBIDDEN**（后代升级同样禁止，见 §8.1） | T-SEM-07 |
| 8 | 读者 = {H}，R 与 H 无关 | 写 | 排队等读者排空 | T-SEM-08 |
| 9 | 写者 = H，R=H | 写 | 立即获得，写 holds++（写重入） | T-SEM-09 |
| 10 | 写者 = H，R 是 H 后代 | 写 | 立即获得（跨分支/跨进程重入核心） | T-SEM-10 |
| 11 | 写者 = H，R 是 H 兄弟分支 | 写 | 排队（真并发，必须互斥） | T-SEM-11 |
| 12 | 写者 = H，R 与 H 无关 | 写 | 排队 | T-SEM-12 |
| 13 | 写者 = H，R=H | 读 | 立即获得（写内读，JDK 同语义） | T-SEM-13 |
| 14 | 写者 = H，R 是 H 后代 | 读 | 立即获得 | T-SEM-14 |
| 15 | 写者 = H，R 与 H 无关 | 读 | 排队 | T-SEM-15 |
| 16 | 写者 = H 且 H 已持读（降级中） | H 释放写 | 保留读，放行队首读者批 | T-SEM-16 |
| 17 | 读者 = {A,B}，队列 = [W(写)] | 新读者 C | 排队（写者优先，防饥饿） | T-SEM-17 |
| 18 | 读者 = {A,B}，队列 = [W(写)] | A 再次读（重入） | **立即获得**（重入优先于公平闸门，否则自我死锁） | T-SEM-18 |
| 19 | 空闲，队列 = [R1,R2,W,R3] | — | 放行 {R1,R2}，W 与 R3 继续等 | T-SEM-19 |
| 20 | 空闲，队列 = [W,R1,R2] | — | 只放行 W | T-SEM-20 |
| 21 | 写者 = H，H 调 `downgrade()` | — | 原子转读，其它写者仍不可入，读者批放行 | T-SEM-21 |
| 22 | 写者 = H，writeHolds=2，H 调 `downgrade()` | — | **抛 ILLEGAL_STATE**（重入层未退完不可降级） | T-SEM-22 |
| 23 | 读者 = {H}（读 holds=2），R=H | 写 | 抛 UPGRADE_FORBIDDEN | T-SEM-23 |
| 24 | 已 closed | 读/写 | 抛 CLOSED | T-SEM-24 |

### 与 JDK `ReentrantReadWriteLock` 的语义对照

| 语义点 | JDK RRWL | 本方案 | 是否对齐 |
|---|---|---|---|
| 重入身份 | `Thread` | `CoroutineLineage`（协程链路，跨进程） | 概念对齐，载体升级 |
| 写重入 | ✅ | ✅ | 对齐 |
| 读重入 | ✅ | ✅ | 对齐 |
| 写内取读 | ✅ | ✅ | 对齐 |
| 写→读降级 | ✅（取读后释放写） | ✅（`downgrade()` 原子完成） | 对齐且更安全 |
| 读→写升级 | ❌ **永久静默死锁** | ❌ **立即抛 UPGRADE_FORBIDDEN** | 语义对齐（都不支持），**行为改良** |
| 公平模式 | 构造参数 | per-namespace `fair` 配置 | 对齐 |
| 读者上限 | 65535（16 bit） | `max-read-holders`（默认 65535） | 对齐 |
| `Condition` | 写锁支持 | 不支持（§22.3 扩展位） | 有差异，已文档化 |
| 等待期间占用 | 线程 park | **协程挂起，Actor 继续干活** | **本方案核心优势** |
| 死锁 | 干等到超时/永久 | 主动检测成环即失败 | 本方案更强 |

---

## 8. 升级与降级

### 8.1 升级：`FORBID` + fail-fast（默认）

**为什么无条件抛，即使锁当时空闲？**

若只在「有其它读者时」才抛，则同一段业务代码会**在低负载时正常、在高负载时抛异常** —— 这是最坏的一类
bug（测试环境永远测不出）。**确定性失败**让问题在开发期第一次运行就暴露。

因此规则是：**请求写锁时，只要当前 lineage 在该 entry 上 `readHolds > 0`，无条件抛。**

异常信息必须可定位（这是开发者修复的唯一依据）：

```
CoroutineLockRejectedException: UPGRADE_FORBIDDEN
  namespace = PLAYER_ASSET
  keyDigest = 3f8a1c2d              (不打印原始 identity，隐私/日志体积)
  lineage   = 7f3a91-12-4837 [0,1]
  readHolds = 2
  读锁获取点（capture-stack=true 时）:
    at org.playmore.game...PlayerAssetLogic.check(PlayerAssetLogic.java:88)
  写锁请求点:
    at org.playmore.game...PlayerAssetLogic.fix(PlayerAssetLogic.java:131)
  修复建议:
    A) 一开始就取写锁（推荐）：lockWrite(PLAYER_ASSET, roleId)
    B) 先释放读锁再取写锁，并在写锁内重新校验条件
    C) 若该域确认「读后立即写」是主流程，可在 lock.conf 中为该 namespace 声明
       upgrade-policy = instant-only（仅当独占读者时原子转写；有其它读者仍 fail-fast）
```

### 8.2 `UpgradePolicy` 三档（枚举全量声明，P1 实现前两档）

```java
public enum UpgradePolicy {
    /** 默认：无条件 fail-fast。确定性最好。 */
    FORBID,
    /**
     * opt-in：当前 lineage 是唯一读者且无写者、无等待写者 → 原子转为写锁（零等待，不可能死锁）；
     * 否则 fail-fast。适合「读校验 → 决定写」的主流程。
     */
    INSTANT_ONLY,
    /**
     * 【P1 不实现，注册期拒绝】排队升级：升级者插队并阻止新读者，等现有读者排空后转写。
     * 吞吐更好但有优先级反转与「双升级者互等」风险，需配额 + 单升级者约束。见 §22.4。
     */
    RESERVE
}
```

`INSTANT_ONLY` 实现（约 15 行）：

```
if policy == INSTANT_ONLY
   && entry.readHoldsOf(lineage) == entry.totalReadHolds     // 我是唯一读者（含我的全部重入层）
   && entry.writeOwner == null
   && entry.pendingWriters == 0:
        n = entry.readHoldsOf(lineage)
        entry.clearReadHolds(lineage)
        entry.writeOwner = lineage
        entry.writeHolds = 1
        entry.writeFence = nextFence(...)
        stack.replaceReadWithWrite(entry, n)   // 记录以便 close 时恢复读层（见下）
        metric(UPGRADE_INSTANT, ns)
        return new UpgradedHold(entry, n)      // close() 时：写→读回滚 n 层，语义闭合
```

> **`UpgradedHold` 的释放语义**：`close()` 时不是直接释放，而是**还原为原先的 n 层读锁**
> （因为外层代码还持有那 n 个读句柄，它们仍会各自 `close()`）。这保证「升级」对外层不可见。
> 必须有专门用例 T-UP-05..08 覆盖。

`RESERVE` 在注册期校验：若某 namespace 声明了它 → 启动 fail-fast，错误信息指向本节。
这是**诚实的扩展位**：枚举齐全、语义已定义、未实现则拒绝启动，绝不静默降级。

### 8.3 降级：`downgrade()`

```
CoroutineLockHold downgrade():
    require mode == EXCLUSIVE && isHeld && entry.writeHolds == 1   // 否则 ILLEGAL_STATE
    entry.incReadHolds(lineage)      // ★ 先加读，后清写 —— 顺序不可颠倒，否则中间态锁空闲会被写者抢入
    entry.writeOwner = null
    entry.writeHolds = 0
    entry.writeFence = 0
    this.released = true             // 本写句柄失效
    stack.replace(entry, EXCLUSIVE -> SHARED)
    grantReadersOnly(entry)          // 放行队首连续读者，写者仍需等
    metric(DOWNGRADE, ns)
    return new FirstHold(entry, SHARED, stack, 0)
```

---

## 9. 重入身份的获取与传播

### 9.1 本地：`currentLineage()`

复用 doc/52 的 `LockScopeStorage`（context local）。新增一层缓存：

```
CoroutineLineage currentLineage():
    ctx = ContextInternal.current()
    if ctx == null: throw LINEAGE_MISSING("锁调用必须在 Vert.x Context 内")
    holder = ctx.localContextData().get(LINEAGE_KEY)
    if holder != null: return holder
    // 惰性根：无显式 scope 时，用「当前任务」自动派生一个根 lineage
    return autoRootLineage(ctx)        // §9.2
```

**惰性根 lineage（重要设计）**：不强制业务先建 `OwnerLockScope`。首次取锁时若无 lineage，
自动以 `(ownerInstanceId, ownerEpoch, nextScopeSeq())` 建根、`branchPath = []`，
并**绑定到当前任务**（任务结束清理）。这样：

- 简单场景（单 Actor 内取锁）零样板；
- 需要跨进程重入的场景，`OwnerLockScope` 显式建根并负责传播；
- **一旦 lineage 存在，全链路必须转发**（doc/52 已有的「惰性创建 + 存在必转发」原则）。

**任务边界绑定**：lineage 的生命周期 = 一次 Actor 消息处理（或一次 RPC handler 调用）。
在 `BaseVerticle` 的消息分发包装 / `BaseRpcHandler` 的调用包装里 `try/finally` 清理，
同一位置做 §12 的 hold 泄漏检查。

### 9.2 分支派生

```
CoroutineLineage derive(parent, byte childIndex):
    byte[] path = Arrays.copyOf(parent.branchPath, parent.branchPath.length + 1)
    path[len] = childIndex
    return new CoroutineLineage(parent.root, path)
```

派生点：`OwnerLockScope#call(...)` 等「并发分支」API（doc/52 已有）。
`branchPath` 长度上限 `max-branch-depth`（默认 16）—— 超限抛 `BRANCH_DEPTH_EXCEEDED`。

### 9.3 跨进程传播（C5 合规）

lineage 编码为字符串走 header，**不传对象**。复用现有 `LockScopeHintCodec` / `LockContextHeaders`：

```
header  x-lock-lineage : <ownerInstanceId>:<ownerEpoch>:<scopeSeq>:<base64url(branchPath)>
header  x-lock-permit   : <existing permit encoding>   // 扩展 mode 字段，§14.1
```

- **出站**：`LockContextRuntime` 在 RPC/EventBus 出站拦截点写 header（doc/52 已有钩子）。
- **入站**：解码 → 重建 `CoroutineLineage` → 存入本次任务的 context local。
- **验签**：仅 hint（重入判定）不需签名？**不行** —— 伪造 lineage 可以偷别人的锁。
  规则：**读重入可凭 hint**（读共享，偷不到独占权）；**写重入必须凭 permit 验签**（HMAC，doc/52 §9.2 已实现）。
  这条是本方案的安全边界，必须有用例 T-DIST-05（伪造 lineage 请求写重入 → 拒绝）。

### 9.4 `FencingEpochResolver` —— 全局化必须补的缺口（D5 衍生）

**问题**：doc/52 的 `OwnerLockScopeManager` 是**构造时传入 `ownerEpoch`** 的
（PlayerActor 传自己的激活代际，Coordinator 传分片代际）—— 因为它 per-Actor，epoch 是个构造常量。
锁管理器全局化后，**它不知道某个 key 的 epoch 从哪来**，而 fencing token 必须带对的 epoch，
否则 §14.4 的 owner 故障隔离（用 epoch 递增作废旧 permit）直接失效。

**这是全局化最容易漏掉的一环，必须显式设计。**

```java
package org.playmore.common.concurrent.lock;

/** 给定 key 解析其 owner 的当前代际；0 = 该域不需要 fencing。 */
public interface FencingEpochResolver {

    long epochOf(int nsIndex, long identity);

    long epochOf(int nsIndex, String identity);

    /** FencePolicy.NONE 的域用这个。 */
    FencingEpochResolver NONE = new FencingEpochResolver() { /* 恒返回 0 */ };
}
```

按 namespace 注册（注册期绑定，运行期只读）：

| namespace 类别 | epoch 来源 | 登记时机 |
|---|---|---|
| `PLAYER_ASSET` 等 entity-actor 域 | `roleId → 激活代际`（全局 `long` 表，`LongOpenTable` 复用） | PlayerActor 激活时 put，去激活时 remove |
| `COORDINATOR_SHARD` 等 shard 域 | `shardId → 分片代际`（`ShardEpochRegistry`，见 §28.3） | 组件启动 `$inc ownerEpoch` 后 put |
| `FencePolicy.NONE` 的域（如纯本地缓存锁） | 恒 0 | — |

**校验**：`FencePolicy != NONE` 的 namespace 若未注册 resolver → **注册期 fail-fast**
（错误信息指向本节）。绝不允许静默返回 0 —— 那会让 fencing 变成假保护。

### 9.5 回环重入（A→B→A）实施记录（2026-09-03）

§9.3 只写了 header 编解码与验签规则，落到代码时发现两处断层：**出站没把裸持锁 lineage
带出去**、**入站只恢复了 `LockContexts` 而没恢复 `CoroutineLineages`** —— 结果 A→B→A
回到 A 时重入判定用的 lineage 是 autoRoot 新根，与持有者无关，回环重入失效。本轮修复：

1. **出站「存在必转发」补全**（§9.1 原则落地）：
   - gRPC：`RpcVertxClientProxyFactory#doInvoke` 在 `LockContexts.current() == null`
     且持锁 lineage 在场时，经 `LockContexts.hintFromCurrentLineage()` 合成
     HINT_ONLY hint 随请求带走（广播路径照旧不传播）。
   - EventBus（进程内）：`LockHeaderCodec#inject` 同样兜底——裸 `lockWrite` 持锁任务发出的
     request/reply 也携带 hint 本地引用。
2. **入站 lineage 激活**：`LockContextRuntime#activateInboundLineage(inbound)` 与
   `verifyInbound` 配对，在 Provider 入口（`GrpcProviderCallRuntime` / `ProviderFutureProxyFactory`）
   与 EventBus 消费入口（`BaseVerticle#activateEventTraceContext`）把传播回来的 scope 身份
   装回 `CoroutineLineages`：
   - **验签 permit 在身** → 完整激活（无 hint 标记），读写重入均放行；
   - **仅 hint** → `activateInboundHint`：读重入放行，写重入 FORGED_LINEAGE 拒绝（T-DIST-05 边界不变）。
3. **持锁身份与 scopeId 合一**：`OwnerLockScopeManager#withScope` 先建 scopeId，lineage
   以**同步括号**包住 `lockWriteAsync` 调用——writeOwner（快路径）与 waiter.lineage
   （慢路径排队）都在该调用内同步捕获，**不跨异步边界持 Scope**（跨线程 close 会把捕获
   线程的前值写进完成线程，污染无关任务）。action 体内的 lineage 由 `runRoot` 的
   `scope.activate()` / `finish` 成对换装（`LockContextSnapshot.Activation` 前态句柄，
   同时携带 lock context 与 lineage 双前态），换装为**本地完整身份并清入站 hint 标记**
   ——hint 只约束「凭传播身份写重入他人锁」，不约束本地自建 scope 的写重入；
   换出 lineage 的空 hold 栈即时回收（`CoroutineLineages.recycleIfEmpty`），杜绝
   withScope / 入站激活路径的栈泄漏。

**由此确立的回环语义**（`T-DIST-07..09`）：

| 回环形态 | 读重入 | 写重入 |
|---|---|---|
| 裸 `lockWrite` 持锁 → 裸 RPC/EventBus 回环（hint） | ✅ 立即 | ❌ FORGED_LINEAGE（安全边界，防 hint 伪造偷锁） |
| `withScope` + `scope.call` 回环（hint） | ✅ 立即 | ❌ 同上 |
| `withScope` + `scope.callWithWriteAuthority` 回环（permit 验签） | ✅ 立即 | ✅ 立即（§9.3 规则的放行半边，本轮补通） |

**遗留**：B 进程本地 `lockWrite` 仍在 B 自己的条带表上加锁（§14.3 owner 归属路由未实施），
跨进程互斥暂不成立——回环重入（本节）先行打通，路由归 §14.3 后续实施。

---

## 10. 公平性与饥饿

### 10.1 基线：FIFO

单队列尾插头出。写者独占放行，读者批量放行。**不允许**任何非重入请求越过队首。

### 10.2 读批量窗口（`read-batch-max` / `read-batch-window-ms`）

纯 FIFO 在「读多写少」下吞吐差：`[R1,R2,R3,W,R4,R5]` 会把 R4/R5 卡在 W 后。
折中方案：

- `grantNext` 一次最多放行 `read-batch-max`（默认 64）个**连续**读者；
- 放行后开启 `read-batch-window-ms`（默认 0 = 关闭）窗口，窗口内新到读者可越过等待写者直接获得。
  **默认关闭**，因为它牺牲写者延迟；仅对确认读远多于写的 namespace 开启。

### 10.3 写饥饿防护

- `pendingWriters > 0` 时新读者默认排队（§6.2 步骤 3），这是防饥饿主机制；
- **重入永远优先于公平闸门**（矩阵 #18）：否则「持读者 → 再取读 → 被写者闸门挡住 → 自我死锁」。
  这是必须写进注释的关键点。

### 10.4 `CoroutineLockLane`（结构预留，P1 不启用）

`LockEntry` 队列实现为**双链表对**（`normalHead/Tail` + `highHead/Tail`），`grantNext` 先看 HIGH。
P1 全部走 NORMAL，HIGH 分支代码存在但无调用方（有单测覆盖，防腐烂）。

---

## 11. 死锁检测

### 11.1 wait-for 图

owner 维护 `Map<CoroutineLineage, LockEntry> waitingOn`（一个 lineage 同时只能等一个 entry）。
`enqueue` 前做检测：

```
void deadlockPathCheck(requester, targetEntry):
    if !deadlockDetectEnabled(ns): return
    depth = 0
    entry = targetEntry
    while entry != null && depth++ < maxDeadlockProbeDepth:      // 默认 64
        for each holder H in entry.allHolders():                 // writeOwner + 读者槽
            if requester.isSelfOrDescendantOf(H): continue       // 可重入，不是死锁
            if H.root.equals(requester.root): continue           // 同根不同分支：由 §11.3 处理
            next = waitingOn.get(H)
            if next == null: continue
            if next == /* 任意 requester 已持有的 entry */:
                metric(DEADLOCK_DETECTED, ns)
                throw DEADLOCK(cyclePath)                        // 打印完整环路
            entry = next
    // 未成环 → 正常排队
```

实现上用「从 requester 已持有的 entry 集合（hold 栈）作为目标集，从 target 出发做有界 DFS」。
hold 栈通常 ≤ 3，探测深度 ≤ 64 → **最坏几十次数组访问，且只在慢路径发生**。

### 11.2 报错信息必须含完整环路

```
CoroutineLockRejectedException: DEADLOCK
  环路：
    L1 7f3a91-12-4837[] 持有 PLAYER_ASSET/3f8a1c2d(W)，等待 GUILD_BANK/9c2b(W)
    L2 7f3a91-12-4901[] 持有 GUILD_BANK/9c2b(W)，等待 PLAYER_ASSET/3f8a1c2d(W)
  修复建议：统一加锁顺序（建议按 namespace.index() 升序），或使用 multiLock（§22.2）
```

### 11.3 同根不同分支的自死锁

`scope.call(...)` 派生的两个兄弟分支互等 → 同根、非祖先关系 → 真死锁，且必然是业务写错了。
单独识别并抛 `SIBLING_DEADLOCK`，报错文案直接指出「同一 scope 的两个并发分支争同一把锁」。

### 11.4 跨进程环路

本地图无法覆盖。三层兜底：
1. `queueTimeout`（默认 2000 ms）保证不永久卡；
2. 超时错误里带 lineage + 本地 wait-for 快照，便于跨进程日志关联（同 lineage 可 grep 全链路）；
3. `CoroutineLockDiagnostics` 暴露 top-N 长等待，配合 §17 告警。

---

## 12. 泄漏防护（忘记 `close()`）

三道防线：

| 防线 | 机制 | 代价 |
|---|---|---|
| **D-1 编译期** | ErrorProne/IDE 的 `MustBeClosed` 风格检查：`CoroutineLockHold` 返回值未用于 try-with-resources 时告警。P1 用 `SuspensionCheckProcessor` 扩展做**编译期 ERROR**（§18.1 规则 6） | 0 运行期 |
| **D-2 任务边界强制释放** | 每次 Actor 消息 / RPC handler 结束时检查 hold 栈：非空 → 逆序强制释放 + `LOCK_LEAK` 指标 + ERROR 日志（含获取点） | 1 次 int 比较（栈空的常见情况） |
| **D-3 hold 时长告警** | `holdWarnMillis`（已有）超时记 `HOLD_SLOW`；`hold-hard-limit-ms`（新增，默认 0=关）超限强制释放 | 仅慢路径武装 timer |

**D-2 的植入点（必须精确）**：

1. `api/.../verticle/BaseVerticle` 的 `@Subscribe` dispatcher 调用包装（`{Class}$$SubscribeDispatcher` 由 `SubscribeCodegenProcessor` 生成 → 在生成模板里加 `finally` 钩子，或在 dispatcher 基类统一包装）；
2. `api/.../handler/BaseRpcHandler` 的 handler 调用包装；
3. `api/.../rpc/dispatch/VirtualCmdHandlerTarget` 的虚拟执行域调用包装；
4. `LockCoordinatorActor#executeRoot` 的 `RpcCmdExecutor.execute` 包装。

统一封装为 `CoroutineLockTaskBoundary.run(Runnable)` / `.call(Supplier)`，避免四处重复。

---

## 13. 关闭、背压、限额

| 项 | 配置键 | 默认 | 行为 |
|---|---|---|---|
| 队列上限 | `max-pending-per-key` | 256 | 超限新请求抛 `OVERFLOW` |
| entry 上限 | `max-entries-per-namespace` | 200_000 | 先强制清理，仍超限抛 `OVERFLOW` |
| 读者上限 | `max-read-holders` | 65535 | 超限抛 `OVERFLOW`（对齐 JDK 16-bit 语义） |
| hold 栈深 | `max-hold-depth` | 32 | 超限抛 `HOLD_DEPTH_EXCEEDED` |
| 分支深度 | `max-branch-depth` | 16 | 超限抛 `BRANCH_DEPTH_EXCEEDED` |
| 排队超时 | `queue-timeout-ms` | 2000 | 抛 `QUEUE_TIMEOUT` |
| hold 告警 | `hold-warn-ms` | 2000 | 记指标+日志，不中断 |
| hold 硬限 | `hold-hard-limit-ms` | 0（关） | 强制释放 + ERROR |
| 关闭等待 | `close-drain-ms` | 5000 | `closeAsync` 拒新 + 等排空，超时强制失败所有 waiter |

`closeAsync()` 语义（沿用现状并扩展）：
1. 置 `closed`，新请求抛 `CLOSED`；
2. 现有持有者不打断（让它们正常 `close()`）；
3. 队列中 waiter 全部以 `CLOSED` 失败；
4. 等所有 hold 释放或超 `close-drain-ms` → 完成 future。

---

## 14. 跨进程：permit 带 mode

### 14.1 `transport/src/main/proto/lock.proto` 变更

```protobuf
// 新增：锁模式
enum PbLockMode {
  LOCK_MODE_UNSPECIFIED = 0;
  LOCK_MODE_SHARED      = 1;
  LOCK_MODE_EXCLUSIVE   = 2;
}

message PbLockPermit {
  // ... doc/52 已有字段保持编号不变 ...
  PbLockMode mode        = <next_free_no>;   // 新增：该 permit 授予的模式
  bytes      branch_path = <next_free_no>;   // 新增：签名覆盖的分支路径
}
```

> ⚠️ **字段号只能追加**，不得复用/重排既有编号（灰度期新旧进程共存）。
> `mode` 缺省（UNSPECIFIED）按 `EXCLUSIVE` 解释，保证老进程签发的 permit 语义不变。

### 14.2 permit 活跃度规则

| permit mode | 同一 scope 内可同时活跃数 | 理由 |
|---|---|---|
| `EXCLUSIVE` | **1** | 写权独占，必须单活（doc/52 现状） |
| `SHARED` | **N**（`max-shared-permits` 默认 16） | 读共享，多个远端分支可并发读 |

`PermitInbox` 需从「单 active permit」扩展为「1 个写 slot + N 个读 slot」。
`FencingToken` 只对 `EXCLUSIVE` 签发（读不写数据，无需 fence）。

### 14.3 远端 key 的处理（2026-09-03 架构修正：锁获取决策本地化）

> **修正记录**：本节原设计（v1）为「B 进程经 RPC `LockAcquire` 到 owner 远端取锁」，
> 已实现后被开发者否决并回退——**进入锁的逻辑必须由自己的进程决定，不由 RPC 控制**。
> 依据：① `playmore.rpc` 中 LockCoordinator 服务注释「热路径不经过本服务：业务根命令
> 用各自契约 + route_meta 定点到 Owner」；② §28.3 退役 `LockCoordinatorActor` 的替代
> 即「操作路由到 owner，本地取锁」；③ Actor 模型正统——计算移动到锁所在处，不是锁
> 移动到请求方。v1 的 permit 表/过期清扫/释放校验是在造分布式锁服务，与既有命令路由
> 基建重复且方向相反。

**修正后的裁决规则**（`StripedCoroutineLock.remoteGuardOrNull`，唯一实现点）：

| B 进程状态 | 行为 |
|---|---|
| 持**匹配**的活跃 permit（授权传播，§9.5） | **本地重入放行**（`PermitReentryHold`）——锁的跨进程移动唯一合法形态：由持有方 `callWithWriteAuthority` 主动签发，凭 HMAC 验签 |
| key 归属远端进程（`LockOwnerDiscipline.isRemoteOwner == true`） | **fail-fast `NOT_OWNER`**（同步 API throw / async API failed Future），错误信息指引两条正途；**绝不静默本地锁**（两进程各自持锁 = 互斥失效，per-Actor 漏洞的进程级放大） |
| 本进程即 owner | 本地状态机（快路径，无 RPC） |
| 纪律未装配（单进程拓扑 / coordinator 未启动） | 回落本地（兼容单进程用法） |
| `LOCAL_ONLY` 域 | 永不做归属判定（短路在纪律之前） |

**远端 key 的两条正途**：

```
① 命令路由（正统，热路径）：
   B 进程业务 → 既有 RPC 契约 + route_meta.target_server_id 定点 → owner 进程
   → owner 内部 lockWrite(ns, key) → 执行 → 回结果
   （锁的获取/释放 100% owner 本地；项目已有全部基建，锁子系统零新增组件）

② 授权传播（§9.5，锁移动的唯一合法形态）：
   owner 持锁 scope.callWithWriteAuthority(...) → header 携带验签 permit → B 进程
   → B 侧 lockWrite 命中 permit → PermitReentryHold 本地重入（零 RPC）
```

**组件**（修正后极简，全部围绕判定而非传输）：

| 层 | 组件 | 职责 | 状态 |
|---|---|---|---|
| common | `LockOwnerDiscipline` SPI | 只做归属判定（`isRemoteOwner`）；路由不可用抛 `OWNER_UNAVAILABLE`，不装作本进程是 owner | 已落地 |
| common | `PermitReentryHold` | permit 命中的本地重入层（权威持有由签发方 scope 管理，close 幂等空操作） | 已落地 |
| api | `RouterOwnerDiscipline` | router → shard → ownerServerId 判定实现 | 已落地（未装配） |
| api | `LockSubsystem.installOwnerDiscipline` | 装配收口（A9） | 已落地 |
| transport | `RpcLockCoordinatorService` | **仅控制面**（QueryScope / DrainShard 运维）；**无数据面方法** | 已落地 |

> **2026-09-04 `LockCoordinatorComponent` 退役**（摘除 game components.conf 装配，代码保留）：
> 远端取锁数据面删除后该组件零消费者——COORDINATOR 域（`GUILD`/`COORDINATOR_SHARD`）
> 生产代码无调用点，epoch claim（Mongo `lockshard` 集合）退化为无人读的纯写，
> 归属纪律单服恒 no-op。未装配时 `remoteGuardOrNull` 走设计好的本地回落，锁行为不变。
> **多服部署恢复路径**：components.conf 恢复一行装配 + `lock.conf owner-directory.static-shards`
> 写分片表（`{range, owner-server-id}` 多段），即重启分片骨架（epoch/fence/归属纪律）。

**测试**：`CoroutineLockOwnerDisciplineTest`（T-DIST-01d..05d）：远端 key 全 API 入口
NOT_OWNER fail-fast（含错误信息指引）/ permit 授权本地重入 / owner 本地快路径 /
LOCAL_ONLY 短路 / 未装配回落。

**由此废弃的复杂度**（v1 回退删除）：permit 登记表、过期惰性清扫、释放身份校验、
`LockAcquire`/`LockRelease` RPC、远端排队超时映射——分布式锁服务整体不需要存在。
跨进程互斥由「命令路由保证锁操作只在 owner 进程发生 + fail-fast 拦截越界」达成，
语义上**更强**（单点状态机 + 无租约竞态）。

### 14.4 owner 故障

沿用 doc/52：`ownerEpoch` 递增使旧 lineage/permit 全部失效；`FencePolicy.ACTOR_EPOCH`
拒绝迟到写入。新增：epoch 变更时 owner 侧清空全部 `LockEntry`（所有 waiter 以
`OWNER_EPOCH_CHANGED` 失败），B 侧代理句柄 `close()` 变 no-op 并记指标。

---

## 15. `OwnerLockScope` 层改造

`OwnerLockScope` 在 doc/52 里承担了「重入语义」，现在核心锁自己会重入了 → Scope 层瘦身：

| 现有职责 | 改造后 |
|---|---|
| `withScope(key, fn)` 建根 + 取锁 + 传播 | **保留**，内部改为 `lockWrite(key)` + 句柄 |
| `localSection(...)` 本地临界区 | **保留**，成为 `lock()` 的语法糖 |
| `call(...)` 派生并发分支 | **保留**（lineage 派生的唯一入口） |
| `callWithWriteAuthority(...)` 带写权外发 | **保留**，permit mode = EXCLUSIVE |
| 新增 `callWithReadAuthority(...)` | **新增**，permit mode = SHARED |
| 自己维护的「同 key 重入计数」 | **删除**，下沉到 `LockEntry` |
| `AsyncLockReentryException` 抛出点 | **删除**（语义翻转，见 §17.3） |
| `OwnerLockScopeManager` 的 per-Actor 实例 + 构造期 `ownerEpoch` | **删除**（D5）。epoch 改由 §9.4 `FencingEpochResolver` 解析；scope 建根下沉到全局 `LockScopeStorage` |
| `OwnerLockScopeManager` 的 pin/unpin（`ActorRegistry` 保活） | **保留能力，换归属** → 移到 `CoroutineLockTaskBoundary`，见 §28.4 |
| `OwnerLockScopeManager` 的 `drainLockScopes` | **删除**（D5）→ 进程级一次性 drain，见 §28.4 |

---

## 16. 配置

### 16.1 `lock.conf` 新增键（per namespace）

```hocon
lock {
  # 全局默认
  defaults {
    mode-default              = exclusive      # exclusive | shared
    upgrade-policy            = forbid         # forbid | instant-only （reserve 未实现，声明即启动失败）
    fair                      = true
    read-batch-max            = 64
    read-batch-window-ms      = 0              # 0 = 关闭读者插队窗口
    queue-timeout-ms          = 2000
    max-pending-per-key       = 256
    max-read-holders          = 65535
    max-entries-per-namespace = 200000
    max-hold-depth            = 32
    max-branch-depth          = 16
    hold-warn-ms              = 2000
    hold-hard-limit-ms        = 0              # 0 = 关闭强制释放
    deadlock-detect           = true
    max-deadlock-probe-depth  = 64
    capture-stack             = false          # 生产关闭；预发/联调开启
    entry-sweep-interval-ms   = 30000
    entry-idle-ttl-ms         = 60000
    max-shared-permits        = 16
    stripe-count              = 0              # 0 = 自动 ceilPow2(cores * 4)；显式值须为 2 的幂（§5.2）
    thread-confined           = false          # 延后优化位（§6.6）：仅在 JMH 证明必要时开启
  }

  # per-namespace 覆盖（namespace 必须在 allowlist 中，否则注册即 fail-fast）
  namespaces {
    PLAYER_ASSET {
      fence-policy   = actor-epoch
      owner-kind     = entity-actor
      upgrade-policy = instant-only            # 该域「读校验→写」是主流程
      hold-warn-ms   = 500
    }
    GUILD_MEMBER {
      mode-default         = shared
      read-batch-window-ms = 20                # 读远多于写，允许读者插队 20ms
      queue-timeout-ms     = 3000
    }
    HOT_PATH {
      # EVENT_LOOP Actor：该域禁止 blocking lock()，只允许 lockAsync()
      blocking-allowed = false
    }
  }
}
```

### 16.2 `LockConfig` 变更

`api/.../lock/config/LockConfig` 增加对应字段 + 校验：

- `upgrade-policy = reserve` → 抛「未实现，见 docs/refactor/53 §8.2」；
- `read-batch-window-ms > 0 && fair == false` → 警告（双重放宽写者饥饿风险）；
- `blocking-allowed = false` 的 namespace，运行期 `lock()` 直接抛 `BLOCKING_NOT_ALLOWED`（早于线程模型检查，错误信息更明确）；
- 未在 allowlist 的 namespace 注册 → fail-fast（现状已有，保持）。

---

## 17. 适配层与迁移

### 17.1 `AsyncKeyedLock` 降级为适配层

```java
@Deprecated(since = "doc/53", forRemoval = true)
public interface AsyncKeyedLock<K> {
    // 签名完全不变，实现委托给 CoroutineLock
}
```

实现映射（新增 `AsyncKeyedLockAdapter<K> implements AsyncKeyedLock<K>`）：

| 旧 API | 新实现 |
|---|---|
| `execute(k, opts, action)` | `lockWriteAsync(k, opts).compose(h -> action.get().eventually(h::close))` |
| `executeSync(k, opts, action)` | 同上，`action` 包成 `Future.succeededFuture` |
| `tryExecute(k, opts, action)` | `tryLockWrite(k)` → null 则 `failedFuture(BUSY)` |
| `isHeld(k)` | `isWriteLocked(k) \|\| readHoldCount(k) > 0` |
| `activeKeyCount/pendingCount/armedTimerCount/diagnostics/closeAsync` | 直接转发 |

`AsyncKeyedLocks` 工厂的 `actorLocal(context)` / `concurrent()` 标 `@Deprecated`，
**返回同一个进程级全局管理器的适配器**（忽略 `context` 参数并记 WARN 一次）——
这样过渡期旧调用点仍能编译运行，且**立刻获得跨 Actor 正确的互斥**（D5 的正确性修复即时生效）。
`BaseVerticle#actorLocks()` 同样降级为「返回全局适配器」的 `@Deprecated` 方法，R5 删除（§28.4）。

### 17.2 分阶段迁移调用方

现有生产调用点（审计结果）：

| 调用点 | 现用 API | 迁移阶段 |
|---|---|---|
| `api/.../lock/coordinator/LockCoordinatorActor#executeRoot` | `scopes.withScope(...)` | **R5 整体退役**（§28.3），不迁移 |
| `api/.../verticle/BaseVerticle#actorLocks/closeActorLocks` | 工厂 | R5 **删除**（改 Guice 注入，§28.4） |
| `game/.../rpc/GameRpcDispatcherComponent#routes()` | `GameHandlerRoutes.lockCoordinator()` | R5 删除该路由项（§28.3） |

测试调用点（`OwnerLockScopeTest` / `LockCoordinatorRouterTest` / `AsyncKeyedLockActorIntegrationTest` /
`AsyncKeyedLockTest`）在 R6 统一处理。

### 17.3 唯一的行为破坏性变更

`AsyncKeyedLockTest#reentryFailFast` 断言「同 key 嵌套 `execute` 失败」。
新语义下**同一 lineage 嵌套必成功**。处置：

1. 该用例改名 `reentrySucceedsForSameLineage`，断言翻转为成功 + `holdCount == 2`；
2. **新增** `reentryFailsForUnrelatedLineage`：不同 lineage 嵌套仍排队/超时（保住互斥保证）；
3. `AsyncLockReentryException` 标 `@Deprecated(forRemoval)`，R7 删除。

> 这是 C6 的唯一例外，必须在 PR 描述里显式标注，并在 `REFACTOR_LOG.md` 记录。

---

## 18. 编译期与架构上锁

### 18.1 `SuspensionCheckProcessor` 扩展（`processor` 模块）

现状：该处理器已有 `CoroutineLock` 黑名单（`CoroutineLock` 临界区内禁止 EventBus 阻塞 API）。新增 6 条：

| 规则 | 检查 | 违反 |
|---|---|---|
| R1 | `CoroutineLockView#lock()` / `tryLock(long,TimeUnit)` 出现在 **`CoroutineLock` 临界区内** | ERROR：`CoroutineLock` 禁止挂起，请改用 `lockAsync()` 或移出临界区 |
| R2 | `lock()` / `tryLock(timeout)` 出现在已知 `EVENT_LOOP` Actor 的方法体内（`@Subscribe` 方法 + 其可达调用图，复用现有可达性分析） | ERROR：EVENT_LOOP 不可挂起，请用 `lockAsync()` |
| R3 | `lock()` 出现在 `static` 初始化 / 构造器 | ERROR：无 lineage 上下文 |
| R4 | `CoroutineLockHold` 类型的返回值**未**用于 try-with-resources 或未在同方法内 `close()` | ERROR：句柄泄漏（D-1 防线） |
| R5 | `CoroutineLockHold` 被赋值给字段 / 传出方法（逃逸） | ERROR：句柄不得跨任务边界 |
| R6 | `Future.await` 出现在 `StripedCoroutineLock` 的条带 `guard` 临界区内（框架内部代码） | ERROR：条带锁内禁止挂起（§5.2 临界区纪律） |

R4/R5 是防泄漏的关键，实现方式：AST 上追踪 `MethodInvocation` 返回类型为 `CoroutineLockHold` 的表达式，
要求其父节点是 `TryStatement.resources` 或该局部变量在同方法内有 `close()` 调用。
**逃逸口**：`@SuppressWarnings("CoroutineLockHoldEscape")` + 必须写 reason（同 `@ManualEntityFactory` 风格）。

### 18.2 ArchUnit 新增规则

`game/src/test/.../LockSubsystemArchTest`（扩展）：

| 规则 | 内容 |
|---|---|
| A1 | 业务代码禁止 import `LockEntry` / `LockWaiter` / `LongOpenTable` / `NamespaceSlot`（package-private 实现细节，若被提为 public 则用 ArchUnit 兜住） |
| A2 | 业务代码禁止直接 `new` 任何 `CoroutineLockHold` 实现 |
| A3 | `LockNamespace` 实现必须是 enum，且必须在 `lock.conf` allowlist 中（读 conf 做交叉校验） |
| A4 | `@Deprecated` 的 `AsyncKeyedLock` 在 R6 后禁止新增调用点（白名单式冻结：允许列表为 R5 审计出的现存调用点） |
| A5 | 指标名必须来自 `LockMetric`（AGENTS.md §2 交叉校验，禁止 `MetricsManager.*("lock...")` 裸字符串） |
| A11 | `org.playmore.common.concurrent.lock` / `org.playmore.api.lock` 包内禁止定义 simple name 为 `CoroutineLock` 的类型 —— 裸名专属 `org.playmore.common.concurrent.CoroutineLock`，防止「双协程锁」歧义（§29.3） |

`api/src/test/.../ActorBlockingLockArchTest`（扩展）：

| 规则 | 内容 |
|---|---|
| A6 | `EVENT_LOOP` 线程模型的 `BaseVerticle` 子类字节码中不得出现 `CoroutineLockView.lock()` / `tryLock(JLjava/util/concurrent/TimeUnit;)` 调用 |
| A7 | 所有 `BaseVerticle` 子类的 `@Subscribe` 方法若持锁，必须经 `CoroutineLockTaskBoundary` 包装（检查生成的 dispatcher） |

> ⚠️ ArchUnit 版本不可降到 1.4 以下（AGENTS.md §3），且每条规则必须带「扫到 0 个类即失败」的非空断言。

---

## 19. 与既有并发设施的关系

### 19.1 三种锁的选择决策树

```
需要互斥吗？
├─ 临界区内需要 await（RPC / DB / timer）？
│   ├─ 是 → 本方案 CoroutineLock
│   │        ├─ 虚拟线程 Actor → lock() / tryLock()
│   │        └─ EVENT_LOOP Actor → lockAsync()
│   └─ 否 → 临界区极短（纯内存计算 < 1µs）？
│            ├─ 是 → CoroutineLock（更轻，无 entry / 无队列对象）
│            └─ 否 → 本方案（哪怕不 await，也该用可重入 RW 拿到诊断能力）
└─ 否 → 不加锁（Actor 单线程本身就是互斥）
```

### 19.2 Actor 单线程 ≠ 不需要锁

必须在文档里讲清楚（这是最常见的认知错误）：**Actor 保证「消息处理不并发」，
但一旦临界区内 `await`，该 Actor 就会处理其它消息** —— 这正是 G4 的能力，也正是需要锁的原因。
「await 会让出」与「需要业务锁」是同一枚硬币的两面。

### 19.3 `CoroutineLock` 保留原因

`CoroutineLock` 的价值是**编译期保证临界区内不挂起** → 无需队列、无需 lineage、成本极低。
两者并存，由 R1 规则保证不混用（`CoroutineLock` 内不得调 `lock()`）。

---

## 20. 可观测性

### 20.1 `LockMetric` 新增项（AGENTS.md §2 强制走枚举）

```java
public enum LockMetric implements Metric {
    // ── 已有项保持 ──
    // ── 新增 ──
    ACQUIRE_WAIT      { public String toString() { return "lock.acquire.wait"; } },        // Timer
    HOLD_DURATION     { public String toString() { return "lock.hold.duration"; } },       // Timer（慢持有直方图：默认仅 ≥ hold-warn-ms；-Dplaymore.lock.holdMetricsAll=true 全量，§21.1 预算取舍）
    ACQUIRE_RESULT    { public String toString() { return "lock.acquire.result"; } },       // Counter
    REENTRANT_TOTAL   { public String toString() { return "lock.reentrant.total"; } },
    FASTPATH_TOTAL    { public String toString() { return "lock.fastpath.total"; } },
    UPGRADE_REJECTED  { public String toString() { return "lock.upgrade.rejected"; } },
    UPGRADE_INSTANT   { public String toString() { return "lock.upgrade.instant"; } },
    DOWNGRADE_TOTAL   { public String toString() { return "lock.downgrade.total"; } },
    DEADLOCK_DETECTED { public String toString() { return "lock.deadlock.detected"; } },
    LEAK_FORCED       { public String toString() { return "lock.leak.forced"; } },
    DUPLICATE_CLOSE   { public String toString() { return "lock.duplicate.close"; } },
    READERS_ACTIVE    { public String toString() { return "lock.readers.active"; } },      // Gauge
    QUEUE_LENGTH      { public String toString() { return "lock.queue.length"; } },        // Gauge
    ENTRIES_ACTIVE    { public String toString() { return "lock.entries.active"; } },      // Gauge
    PERMITS_ACTIVE    { public String toString() { return "lock.permits.active"; } },      // Gauge
    ;
}
```

**Tag 规范（严格控制基数）**：

| tag | 取值 | 说明 |
|---|---|---|
| `namespace` | `LockNamespace#id()` | 低基数，安全 |
| `mode` | `read` / `write` | |
| `result` | `fastpath` / `reentrant` / `queued` / `busy` / `timeout` / `overflow` / `deadlock` / `upgrade_forbidden` / `closed` | |
| `scope` | `local` / `remote` | 跨进程区分 |

**禁止**把 `identity` / `keyDigest` 作为 tag（基数爆炸）—— 只进日志与 `CoroutineLockDiagnostics`。

### 20.2 `CoroutineLockDiagnostics` 扩展

```
CoroutineLockDiagnostics(int topN) 返回：
├── topN 最长等待中的 waiter（namespace, keyDigest, mode, waitMillis, lineage）
├── topN 最长持有中的 hold（含获取点，capture-stack=true 时）
├── topN 队列最长的 entry
├── 每 namespace：entries / readers / writers / pending / fastpathRatio / reentrantRatio
└── 当前 wait-for 图的文本快照（成环则高亮）
```

暴露为 GM 命令 `gm lock diag [topN]` 与 HTTP `/debug/lock`（走现有 ops 虚拟执行域，
即 `VirtualHandlerRoute` + `VirtualCmdHandlerTarget`，不需要 EventBus Actor 壳）。

### 20.3 告警建议（Prometheus 规则，写进 `docs/`）

| 告警 | 表达式要点 | 级别 |
|---|---|---|
| 死锁 | `increase(lock_deadlock_detected_total[5m]) > 0` | P1 |
| 泄漏 | `increase(lock_leak_forced_total[5m]) > 0` | P1 |
| 升级违规 | `increase(lock_upgrade_rejected_total[10m]) > 0` | P2（代码缺陷） |
| 等待 p99 | `histogram_quantile(0.99, lock_acquire_wait) > 500ms` | P2 |
| 快路径率下降 | `lock_fastpath_total / lock_acquire_result_total < 0.9` | P3（热点信号） |

---

## 21. 性能预算与基准

### 21.1 预算（JMH，`benchmark` 模块）

**预算分层**（§14.3.1 定则的必然结果）：下表全部是**本地状态机路径**
（`OwnerKind.LOCAL_ONLY`，或远端 key 但 B 侧持匹配 permit 的 §9.5 快路径）。
跨进程远端 acquire 是网络路径，量级差 4~5 个数量级，**不得与本地路径混在同一张预算表**
（否则 DoD 无法验收），单列于 §21.1.1。

| 场景 | 目标 | 分配 |
|---|---|---|
| 无竞争写锁 get+close | ≤ 55 ns（含 1 次无竞争条带 CAS，§28.1） | ≤ 1 对象（`FirstHold`，逃逸分析后多数为 0） |
| 写重入 get+close | ≤ 30 ns | ≤ 1 对象（`ReentrantHold`） |
| 无竞争读锁 get+close（内联槽） | ≤ 60 ns | ≤ 1 对象 |
| 8 读者并发（内联槽满，同条带） | ≤ 90 ns/op | ≤ 1 对象 |
| 不同 identity 并发（跨条带，16 线程） | 近线性扩展（≥ 12× 单线程吞吐） | ≤ 1 对象 |
| 竞争排队（1 写持有 + 1 写等待） | ≤ 350 ns（含 Promise + await 挂起恢复） | Promise + Waiter + timer |
| key 查找（条带定位 + LongOpenTable 命中） | ≤ 8 ns | 0 |
| 死锁探测（无环，栈深 2、探深 3） | ≤ 40 ns | 0 |
| **lineage 换装**（`swap` + `restoreState`，§9.5） | ≤ 40 ns | ≤ 1 对象（`LineageState`） |

**对比基线**：现状 `execute` 无竞争路径（必分配 Promise + key 对象 + lambda 捕获）实测应在
120–200 ns 量级 —— 新方案目标是 **快路径提速 ≥ 2.5×**，这是 G6 的量化验收。

> ⚠️ **基线数据必须在 §14.3 实施之前采集并归档**（见 §21.2 归档要求）：
> 一旦引入远端路径，本地快路径的改造前基线就无法再取，G6 的 ≥2.5× 将失去可验证的分母。

#### 21.1.1 跨进程形态预算（§14.3 架构修正后）

修正后**不存在远端取锁路径**——远端 key 的全部成本如下：

| 场景 | 目标 | 说明 |
|---|---|---|
| 远端 key 取锁（无 permit） | **fail-fast `NOT_OWNER`，纳秒级**（同本地快路径量级） | 归属判定一次 router 查表 + 异常构建；同步 throw / async failed Future |
| permit 授权重入（§9.5 授权传播） | **走本地预算表**（≤ 30 ns 重入档） | header 验签在入站已完成，锁获取零额外成本 |
| 跨进程操作（命令路由） | 业务 RPC 预算管辖（与锁子系统无关） | owner 本地取锁走 §21.1 本地表；**锁不增加任何网络往返** |
| owner/目录不可用 → `OWNER_UNAVAILABLE` | 取锁入口同步抛，零等待 | 路由判定不做重试（快失败优于长挂起） |

**验收口径**：`LockFastPathBench` 只跑本地路径并断言 §21.1；归属纪律 fail-fast 路径
由 `CoroutineLockOwnerDisciplineTest` 覆盖语义（无性能预算需求——无网络、无分配热路径）。

### 21.2 必做基准（`benchmark/src/main/java/.../lock/`）

| 类 | 内容 |
|---|---|
| `LockFastPathBench` | 无竞争读/写/重入 + lineage 换装，`-prof gc` 断言分配量 |
| `LockContentionBench` | 1/2/4/8/16 竞争者，读写混合比 0/50/90/99% |
| `LockKeyLookupBench` | `LongOpenTable` vs `HashMap<CoroutineLockKey>` 对比（证明 §5.2 收益） |
| `LockReadBatchBench` | `read-batch-max` 取 1/8/64/256 的吞吐曲线，确定默认值 |
| `ActorThroughputBench` | 端到端：PlayerActor 持锁 await 期间的消息吞吐（证明 G4） |

**归档要求**（DoD 项）：每次基准运行结果落 `docs/lock-benchmark-report.md`，
记录 JDK 版本 / CPU 型号 / `-prof gc` 分配量 / 与 §21.1 预算的达标对照表。
**§14.3 实施前必须存在至少一份本地路径基线报告**。

---

## 22. 扩展位（本期不实现，但结构预留 + 算法已定）

### 22.1 `CoroutineLockLane.HIGH` 公平车道
队列已是双链表对，`grantNext` 先看 HIGH。启用只需放开配置 + 给 GM/系统纠错路径传 `lane(HIGH)`。
需配额（HIGH 连续放行上限）防 NORMAL 饥饿。

### 22.2 `multiLock` 多 key 原子获取
全序 = `(namespace.index(), identityOrder)` 升序，其中 `identityOrder` 对 `LongKey` 用 `Long.compare`，
对 `StringKey` 用 `String.compareTo`，跨类型时 Long 优先。按序获取、逆序释放，返回复合 `CoroutineLockHold`。
中途失败则逆序释放已获得的部分。有序获取本身即消除交叉死锁 → 可跳过 §11 检测。

### 22.3 `AsyncCondition`
`await()`：记录当前 lineage 在该 entry 上的**全部** hold（mode + 层数）→ 全部释放 → 挂 condition 队列 →
被 `signal()` 唤醒后**按原样重取**（写在前、读在后，保证不出现中间态升级）→ 恢复 hold 栈。
难点是重取失败的处理（需 `signalAll` 语义下的重试上限）。

### 22.4 `UpgradePolicy.RESERVE`
每 entry 最多 1 个 upgrader（第二个立即 `UPGRADE_CONFLICT` 失败）。upgrader 置
`upgradeReserved = true` 阻止新读者，等 `totalReadHolds == myReadHolds` 时转写。
需要单独的超时（`upgrade-timeout-ms`）和优先级反转监控。

### 22.5 跨进程全局死锁检测
coordinator 周期聚合各 owner 的 wait-for 边 → 全局图找环 → 选 victim（最年轻 lineage）失败。
需要 lineage 全局唯一（已满足）+ 边上报通道（新增 RPC）。

---

## 23. 实施阶段与逐文件改动清单

> 每阶段独立可编译、可测试、可发布。**禁止跨阶段混合提交。**

### R0 —— 准备（0.5 天）

| 动作 | 文件 |
|---|---|
| 建 JMH 基线（记录现状数据，作为 §21.1 对比基准） | `benchmark/.../lock/LockBaselineBench.java`（新增） |
| 记录现状测试全绿快照 | `REFACTOR_LOG.md`（追加） |
| 更新代码地图 | `codegraph sync` |

### R1 —— lineage 底座（1 天）

| 动作 | 文件 |
|---|---|
| 新增 `CoroutineLineage`（不可变、缓存 hash、`isSelfOrDescendantOf`、`derive`） | `common/.../lock/CoroutineLineage.java`（新增） |
| 新增 `CoroutineLockHoldStack` | `common/.../lock/CoroutineLockHoldStack.java`（新增） |
| `LockScopeStorage` 增加 lineage / holdStack 的 context local 存取 + 惰性根派生 | `api/.../lock/LockScopeStorage.java`（改） |
| 新增 `CoroutineLockTaskBoundary`（任务边界包装，§12 D-2） | `api/.../lock/CoroutineLockTaskBoundary.java`（新增） |
| 单测：lineage 祖先规则真值表、栈深限制、惰性根 | `common/src/test/.../lock/CoroutineLineageTest.java`（新增） |

### R2 —— 核心状态机 + 档 2 改名（3 天，最大块）

| 动作 | 文件 |
|---|---|
| **档 2 改名（§29.2）**：`AsyncLockOptions` / `AsyncLockMode` / `AsyncLockLane` / `AsyncLockLimits` / `AsyncLockKey` / `AsyncLockRejectedException` / `AsyncLockTimeoutException` / `AsyncLockClosedException` / `LockDiagnostics` → `CoroutineLock*`（IDE 机械重构，引用点清单见 §29.2 映射表） | 按映射表（9 个文件改名） |
| 新增 `LockEntry`（§3.2 全字段 + INV assert） | `common/.../concurrent/lock/LockEntry.java`（新增，package-private） |
| 新增 `LockWaiter`（替换 `AsyncLockWaiter`，加 mode/lane/state） | `common/.../concurrent/lock/LockWaiter.java`（新增） |
| 新增 `LongOpenTable` / `Stripe` / `NamespaceSlot` / `CoroutineLockRegistry`（含 `mix64` 条带定位，§5.2） | `common/.../concurrent/lock/`（新增 4 个） |
| 新增 `CoroutineLockHold` + `FirstHold` / `ReentrantHold` / `UpgradedHold` / `NoopHold` | `common/.../concurrent/lock/`（新增 5 个） |
| 新增 `CoroutineLockView` / `CoroutineReadWriteLock` / `CoroutineLock` / `CoroutineLockStateView` | `common/.../concurrent/lock/`（新增 4 个） |
| 新增 `StripedCoroutineLock`（§6 算法主体，**唯一实现**，§6.6） | `common/.../concurrent/lock/`（新增 1 个） |
| 新增 `UpgradePolicy` | `common/.../concurrent/lock/UpgradePolicy.java`（新增） |
| `CoroutineLockMode` 加 `isRead()/isWrite()` + 更新 javadoc（SHARED 已实现） | `common/.../concurrent/lock/CoroutineLockMode.java`（改） |
| `CoroutineLockOptions` 加 `upgradePolicy` / `readBatchMax` / `readBatchWindowMillis` / `maxReadHolders` / `blockingAllowed` / `deadlockDetect` | 同名文件（改） |
| `CoroutineLockRejectedException.Reason` 扩展：`UPGRADE_FORBIDDEN` / `DEADLOCK` / `SIBLING_DEADLOCK` / `BLOCKING_NOT_ALLOWED` / `LINEAGE_MISSING` / `HOLD_DEPTH_EXCEEDED` / `BRANCH_DEPTH_EXCEEDED` / `ILLEGAL_STATE` / `UPGRADE_CONFLICT` / `OWNER_EPOCH_CHANGED`（**无** `WRONG_CONTEXT` —— 全局管理器接受任意线程，§28.1） | 同名文件（改） |
| `CoroutineLockLimits` 加 `maxEntriesPerNamespace` / `maxReadHolders` / `maxHoldDepth` / `maxBranchDepth` / `stripeCount` | 同名文件（改） |
| `AsyncKeyedLocks` 的 `actorLocal` / `concurrent` 降级为「返回全局适配器」并标 `@Deprecated`（§17.1） | 同名文件（改） |
| **不动** `AbstractAsyncKeyedLock` / `ActorLocalKeyedLock` / `ConcurrentKeyedLock` / `AsyncLockCell` / `AsyncLockWaiter`（R7 删） | — |
| 单测：§7 全 24 格 + §21 快路径分配断言 | `common/src/test/.../lock/`（新增 5+ 类） |

### R2.5 —— 全局装配（0.5 天，D5 新增）

| 动作 | 文件 |
|---|---|
| 新增 `LockSubsystem`（§28.2 聚合门面，Guice `@Singleton`） | `api/.../lock/LockSubsystem.java`（新增） |
| 新增 `LockSubsystemComponent`（`ComponentLifecycle`：start 建注册表 / claim 分片代际；stop 进程级 drain） | `api/.../lock/LockSubsystemComponent.java`（新增） |
| 新增 `FencingEpochResolver` + 两个实现（entity-actor 域 / shard 域） | `common/.../concurrent/lock/FencingEpochResolver.java`（新增）、`api/.../lock/`（新增 2） |
| 新增 `ShardEpochRegistry`（`shardId → ownerEpoch` 内存表，用 `ShardEpochStore` 填充） | `api/.../lock/coordinator/ShardEpochRegistry.java`（新增） |
| Guice 绑定 `CoroutineLock` → 全局实例 | 各模块 `*Module`（改） |
| 单测：resolver 缺失 fail-fast / 全局单例唯一性 / 组件生命周期 | `api/src/test/.../lock/`（新增 2 类） |

### R3 —— 死锁检测 + 泄漏防护（1.5 天）

| 动作 | 文件 |
|---|---|
| `CoroutineLockRegistry` 加 `waitingOn` 图 + `deadlockPathCheck` | `CoroutineLockRegistry.java`（改） |
| 新增 `LockDeadlockReporter`（环路文本渲染） | `common/.../concurrent/lock/LockDeadlockReporter.java`（新增） |
| `CoroutineLockTaskBoundary` 接入强制释放 + 指标 | `api/.../lock/CoroutineLockTaskBoundary.java`（改） |
| `CoroutineLockDiagnostics` 扩展（§20.2） | `common/.../concurrent/lock/CoroutineLockDiagnostics.java`（改） |
| 单测 T-DL-*、T-LEAK-* | `common/src/test/.../lock/`（新增 2 类） |

### R4 —— 指标 / 配置（1 天）

| 动作 | 文件 |
|---|---|
| `LockMetric` 新增枚举项（§20.1） | `common/.../metrics/impl/LockMetric.java`（改） |
| `LockConfig` 新增字段 + 校验（§16.2） | `api/.../lock/config/LockConfig.java`（改） |
| `lock.conf` 新增键 | `game/src/main/resources/lock.conf`（改）+ 其它模块同名 conf（若有） |
| 单测：conf 解析、`reserve` 启动失败、`blocking-allowed=false` 行为 | `api/src/test/.../lock/config/`（改/新增） |

### R5 —— Scope 层 + 适配层 + 跨进程（2 天）

| 动作 | 文件 |
|---|---|
| 新增 `AsyncKeyedLockAdapter`（§17.1 映射） | `common/.../concurrent/lock/AsyncKeyedLockAdapter.java`（新增） |
| `AsyncKeyedLock` / `AsyncKeyedLocks.actorLocal/concurrent` 标 `@Deprecated(forRemoval)` | 2 文件（改） |
| `OwnerLockScope` 内部换成 `CoroutineLock`；删自维护重入计数；新增 `callWithReadAuthority` | `api/.../lock/OwnerLockScope.java`（改） |
| `OwnerLockScopeManager` 适配 | 同目录（改） |
| `BaseVerticle` 删除 `actorLocks()` / `closeActorLocks()` / `drainLockScopes()`（§28.4） | `api/.../verticle/BaseVerticle.java`（改） |
| **`LockCoordinatorActor` 退役**：删 Actor + `LockEvent` + `EventBusEntry.LOCK_INTERNAL_EVENT` + `Subscribe.lockEvent` + `GameHandlerRoutes.lockCoordinator/LOCK_COORDINATOR/LOCK_SHARD_TAG/lockShardId` + `GameRpcDispatcherComponent` 路由项 + `GameHandlerRoutesTest` 对应用例（§28.3 删除清单） | 7 文件（删/改） |
| **保留校验**：确认 `LockCoordinatorRouter` / `StaticLockOwnerDirectory` / `ShardEpochStore` 未被连带删除（§28.5 第 1 项） | ArchUnit A10（新增）：这三个类必须存在且被引用 |
| `lock.proto` 加 `PbLockMode` + permit `mode`/`branch_path`（**只追加字段号**） | `transport/src/main/proto/lock.proto`（改） |
| `PermitInbox` 支持 1 写 slot + N 读 slot | `common/.../lock/PermitInbox.java`（改） |
| `LockPermitSnapshot` 加 mode | `common/.../lock/LockPermitSnapshot.java`（改） |
| `LockScopeHintCodec` / `LockCapabilityCodec` 编解码 lineage + mode | `transport/.../lock/`（改 2 文件） |
| `LockContextRuntime` 出入站接线 | `transport/.../lock/LockContextRuntime.java`（改） |
| 单测 T-DIST-01..06（含伪造 lineage 拒绝写重入） | `api/src/test/.../lock/`（新增 2 类） |

### R6 —— 上锁 + 试点迁移（2 天）

| 动作 | 文件 |
|---|---|
| `SuspensionCheckProcessor` 新增 R1–R6 规则（§18.1） | `processor/.../SuspensionCheckProcessor.java`（改） |
| `LockSubsystemArchTest` 新增 A1–A5（+ R6 阶段的 A8/A9、§28.5 的 A10、§29.3 的 A11，共 11 条） | `game/src/test/.../arch/LockSubsystemArchTest.java`（改） |
| `ActorBlockingLockArchTest` 新增 A6–A7 | `api/src/test/.../arch/ActorBlockingLockArchTest.java`（改） |
| `AsyncKeyedLockTest#reentryFailFast` 翻转（§17.3） | `common/src/test/.../lock/AsyncKeyedLockTest.java`（改） |
| 试点迁移 1 个真实业务域到新 API（建议 `PLAYER_ASSET`，读写比明显） | `game/.../`（改，范围以试点为准） |
| GM 诊断命令 `gm lock diag` | `game/.../gm/`（新增 1 类，走虚拟执行域） |
| JMH 跑满 §21.2，出对比报告 | `benchmark/.../lock/`（新增 5 类） |

### R7 —— 清理（1 天，可延后一个版本）

| 动作 | 文件 |
|---|---|
| 删 `AsyncKeyedLock` / `AsyncKeyedLockAdapter` / `AbstractAsyncKeyedLock` / `ActorLocalKeyedLock` / `ConcurrentKeyedLock` / `AsyncLockCell` / `AsyncLockWaiter` / `AsyncLockReentryException` | 8 文件（删） |
| 全量调用点切到 `CoroutineLock` | 按 R5 审计清单 |
| `BaseVerticle` 的锁钩子已在 R5 删除（本阶段无需再动） | — |
| ArchUnit A4 冻结规则改为「禁止存在」 | `LockSubsystemArchTest.java`（改） |
| 更新 `REFACTOR_LOG.md` + `docs/` 使用指南 | 2 文件（改） |

**总工期估算：约 12 人日**（R7 可延后）。

---

## 24. 测试矩阵

### 24.1 单元测试（`common/src/test/.../concurrent/lock/`）

| 组 | 用例 | 断言要点 |
|---|---|---|
| **T-SEM-01..24** | §7 语义矩阵逐格 | 每格结果 + 相关 INV 不变式。**2026-09-03 复审补齐 SEM-19/20**（读批遇写者截断 / 队首写者独占放行）——补齐时实现即已正确，属用例缺失非实现缺陷，矩阵现为 **24/24 全覆盖** |
| **T-RE-01..09** | 写重入 / 读重入 / 写内读 / 后代重入 / 兄弟不重入 / 跨 namespace 独立 / 重入越过公平闸门 / 重入不分配 Promise / 重入不武装 timer | `armedTimerCount()==0`；GC 分配断言 |
| **T-UP-01..08** | FORBID 无条件抛（含锁空闲时）/ 错误信息含修复建议 / INSTANT_ONLY 唯一读者成功 / INSTANT_ONLY 有其它读者失败 / INSTANT_ONLY 有等待写者失败 / `UpgradedHold.close` 还原 n 层读 / 升级后写重入正常 / RESERVE 声明启动失败 | |
| **T-DOWN-01..05** | 降级原子性（降级瞬间写者无法插入）/ 降级后读者批放行 / 写重入层>1 时抛 ILLEGAL_STATE / 降级后 `w.close()` 幂等 / 降级句柄的 fencingToken 归零 | |
| **T-FAIR-01..06** | FIFO 顺序 / 写者不饥饿（读流不断时写者仍在 bounded 时间获得）/ 读批量上限生效 / 读窗口关闭时读者不插队 / 读窗口开启时读者插队 / 队列 `[R,R,W,R]` 放行形态 | |
| **T-DL-01..05** | 二元环 / 三元环 / 同根兄弟环（SIBLING_DEADLOCK）/ 非环不误报 / 探测深度上限内不栈溢出 | 环路文本含全部环节 |
| **T-LEAK-01..04** | 任务边界强制释放 / 强制释放后锁可再获取 / 重复 close 幂等且记指标 / 非 LIFO close 正确记账 | |
| **T-TO-01..05** | queueTimeout 抛 / `tryLock(timeout)` 返回 null / 超时不释放持有者（回归 doc/52 的 `queueTimeoutDoesNotReleaseHolder`）/ 超时后队首读者批补放行 / timer 与 grant 竞态只完成一次 | |
| **T-LIM-01..06** | pending 溢出 / entry 溢出 / 读者数溢出 / hold 栈深 / 分支深度 / 溢出后系统仍健康 | |
| **T-LIFE-01..05** | entry 空闲清理 / 清理后重建 / 摊还扫描不长尾 / `closeAsync` 拒新+排空 / close 超时强制失败 waiter | 回归 `dynamicKeysCleanup` |
| **T-PERF-01..03** | 无竞争零 timer / 快路径分配上界 / key 查找零分配 | 用 JMH `-prof gc` 或 `AllocationRecorder` |

### 24.2 集成测试（`api/src/test/.../lock/`）

| 组 | 用例 | 断言要点 |
|---|---|---|
| **T-SUSP-01..04** | 持锁 await 期间同 Actor 处理后续消息（探针计数 > 0）/ 后续消息取同 key 锁被正确排队 / 后续消息取不同 key 不受影响 / EVENT_LOOP Actor 上 `lock()` 抛 BLOCKING_NOT_ALLOWED | **G4 的核心验收** |
| **T-CTX-01..02** | 无 Context 调用抛 LINEAGE_MISSING / 惰性根 lineage 在任务结束后清理 | |
| **T-GLOBAL-01..04**（D5 新增） | **两个不同 Actor 对同一 identity 取写锁必互斥**（doc/52 per-Actor 方案下会双双成功 —— 本用例即 D5 的正确性回归）/ 不同 identity 跨条带并行（16 线程近线性）/ `FencePolicy != NONE` 但未注册 `FencingEpochResolver` → 注册期 fail-fast / pin-unpin 严格配平（持锁期间 Actor 不被淘汰，释放后可淘汰） | **§28 核心验收** |
| **T-DIST-01..06** | A 持写锁 → RPC B → B 回调 A 取同锁立即获得 / 读 permit 多个并发 / 写 permit 单活 / owner epoch 变更使 permit 失效 / **伪造 lineage 请求写重入被拒**（无 permit 签名）/ 伪造 lineage 请求读重入按普通竞争处理 | **§9.3 安全边界** |
| **T-DIST-07..09**（2026-09-03 新增） | hint 回环读重入立即获得（`hintFromCurrentLineage` → `activateInboundLineage` 全链路）/ hint 回环写重入仍 FORGED_LINEAGE / **验签 permit 回环写重入立即获得**（A→B→A 写回环打通） | **§9.5 回环重入** |
| **T-DIST-10..13**（2026-09-03 复审新增） | 入站 hint 内嵌 withScope：scope 内 hint 标记被换装清除、本地写重入放行、scope 外精确还原 / withScope 循环 100 次存活 hold 栈零增长（空栈终态回收）/ 慢路径挂起时调用方 lineage 已同步还原（无跨异步 Scope）/ **同值重装不回收在用栈**（`recycleIfSuperseded` 值相等即跳过） | **§9.5 换装语义** |
| **T-DIST-01d..05d**（2026-09-03 §14.3 架构修正） | 远端 key 全 API 入口 **NOT_OWNER fail-fast**（同步 throw / async failed Future，错误信息指引命令路由/授权传播）/ **permit 授权本地重入**（§9.5 授权传播）/ owner 本地快路径 / LOCAL_ONLY 短路 / 纪律未装配回落本地 | **§14.3 归属纪律** |
| **T-COMPAT-01..04** | 旧 `execute` 适配层行为不变（sameKeyFifo / differentKeysParallel / predecessorFailureDoesNotPoison / failedFutureDoesNotPoison 全部回归）/ 新旧 API 混用同一 key 时互斥正确 | **C6 验收** |
| **T-ARCH-01..02** | ArchUnit 规则确实扫到 > 0 个类（防「空跑假绿」，AGENTS.md §3 要求）/ `SuspensionCheckProcessor` 新规则的正反例编译测试 | |

### 24.3 混沌 / 长稳测试

| 用例 | 内容 | 通过标准 |
|---|---|---|
| CH-01 | 1000 lineage × 200 key × 读写比 90/10，随机 await 时长，跑 10 分钟 | 无死锁、无泄漏（`lock.leak.forced == 0`）、entry 数收敛、内存不增长 |
| CH-02 | 随机注入超时 / 取消 / owner epoch 变更 | 所有 waiter 最终完成（成功或失败），无悬挂 Promise |
| CH-03 | 跨 3 进程随机 RPC 链路取锁，随机杀进程 | fence 拒绝迟到写；存活进程锁状态自愈 |

---

## 25. 验收标准（Definition of Done）

### 功能

- [ ] §7 语义矩阵 24 格全部有通过用例
- [ ] §24 全部测试组通过，含 CH-01/02/03 长稳
- [ ] 跨进程重入（T-DIST-01）与安全边界（T-DIST-05）通过
- [x] 回环重入（T-DIST-07..09：hint 读 / hint 写拒 / permit 写）通过（2026-09-03，§9.5）
- [x] 换装语义（T-DIST-10..13：hint 清除还原 / 空栈零泄漏 / 无跨异步 Scope / 同值重装保栈）通过（2026-09-03 复审修复，§9.5）
- [ ] 升级 fail-fast 错误信息包含 namespace / lineage / 读锁获取点 / 3 条修复建议

### 性能

- [ ] §21.1 全部预算达成，JMH 报告归档到 `docs/`（报告已归档 `docs/lock-benchmark-report.md`，keyHash 达标、快路径 3× 优化后 187ns；全额达标待专用基准机 + Timer.record 决策，见报告 §4）
- [ ] 无竞争快路径 vs R0 基线提速 ≥ 2.5×
- [ ] 无竞争路径 `armedTimerCount() == 0`
- [ ] 端到端（`ActorThroughputBench`）不低于现状

### 工程

- [ ] `SuspensionCheckProcessor` R1–R6 全部生效，正反例测试齐备
- [ ] ArchUnit A1–A7 全部生效且带非空断言
- [ ] 所有指标经 `LockMetric` 枚举，无裸字符串（A5 校验）
- [ ] `playmore-core` 未引入禁用依赖（enforcer + `CoreModuleArchTest` 通过）
- [ ] `lock.proto` 只追加字段号，新旧进程互通测试通过
- [ ] `REFACTOR_LOG.md` 记录 §17.3 唯一破坏性变更

### 文档

- [ ] `docs/` 新增业务向使用指南（§4.4 示例 + §19.1 决策树 + 常见错误）
- [x] `AGENTS.md` 追加「§7 锁使用规范」小节（指向本文档）（2026-09-03 完成）
- [ ] `docs/rpc-catalog.md` 若因 R5 新增 RPC 则同步（走 `generate.bat`，禁止手改）

---

## 26. 风险与回滚

| 风险 | 等级 | 缓解 |
|---|---|---|
| 重入语义翻转导致隐藏的并发 bug 显形（原本靠 fail-fast 挡住的错误嵌套现在会通过） | **高** | R6 试点单域灰度；`lock.reentrant.total` 按 namespace 观测异常尖峰；对重入深度 > 4 记 WARN 日志便于人工复核 |
| `completeOnOwner` 投递引入一次额外调度 → 竞争路径延迟上升 | 中 | 该模式 doc/52 已在用，非新增成本；`LockContentionBench` 量化，必要时对「同 owner 且栈深为 0」的情况直接同步 complete（需额外 reentrancy guard） |
| `LongOpenTable` 自研哈希表出 bug | 中 | 独立单测 + 与 `HashMap` 的差分模糊测试（10 万次随机 put/get/remove 对比）；`LockKeyLookupBench` 同时校验正确性 |
| 死锁检测误报导致正常业务失败 | 中 | `deadlock-detect` 可 per-namespace 关闭；误报即 P1 bug；T-DL-04 专测不误报 |
| 跨进程 permit mode 灰度期不兼容 | 中 | 字段只追加 + UNSPECIFIED 按 EXCLUSIVE 解释；先全量升级读侧再放开写侧 |
| EVENT_LOOP Actor 误用 `lock()` 逃过编译检查 | 中 | 三重防护：conf `blocking-allowed=false` + 运行期线程检查 + ArchUnit A6 字节码扫描 |
| 工期超预期（R2 是 3 天大块） | 中 | R2 可再切成 R2a（写锁 only，语义矩阵 #1/2/9/10/11/12/24）与 R2b（读锁 + 升级降级），各自独立可测 |

**回滚策略**：R1–R4 期间新实现无生产调用方（旧 `AsyncKeyedLock` 路径未切换）→ 回滚 = 不启用。
R5 起 `AsyncKeyedLocks.actorLocal()` 已改为返回全局适配器，**此后回滚需要代码回退**（无法靠配置切回）。
因此 R5 是回滚成本的分水岭：R5 合并前必须完成 §24 全部测试 + T-GLOBAL-01（跨 Actor 互斥回归）。
`thread-confined` 配置可作为性能回退开关（§6.6），但它不改变正确性语义，不是回滚手段。
R7 执行后不可回滚，故 R7 必须在 R6 试点稳定运行 ≥ 1 个版本后再做。

---

## 27. 实施者检查单（动手前逐条确认）

1. [ ] 已读 §3 概念模型，能口述「为什么重入身份不能用 Thread」
2. [ ] 已读 §7 语义矩阵，理解 #18（重入优先于公平闸门）为何必须
3. [ ] 已读 §8.1，理解升级为何**无条件**抛而非「有竞争才抛」
4. [ ] 已读 §6.4 的 `completeOnOwner` 说明，不会在状态机里同步 complete promise
5. [ ] 已读 §8.3，知道降级必须「先加读、后清写」
6. [ ] 已确认 C4：新代码不会让 `playmore-core` 引入 api/transport/gRPC 依赖
7. [ ] 已确认 C3/§20.1：指标全走 `LockMetric` 枚举
8. [ ] 已跑 `codegraph sync`，并用 `codegraph_explore` 确认改动影响面
9. [ ] 已跑 R0 基线 JMH 并归档数据
10. [ ] 已按阶段拆分提交，不跨阶段混合
11. [ ] 已读 §29 命名规范：新代码不得使用裸名 `CoroutineLock`、不得新增 `Async*` 前缀锁类名；档 2 改名严格按 §29.2 映射表执行

---

## 28. 全局共享锁管理器（决策 D5 详解）

> 本节是 D5 的完整展开。**与 §5.2 / §6.6 / §9.4 / §15 配套阅读**；
> 凡本节与文档早期表述冲突之处，**以本节为准**。

### 28.1 为什么删掉 per-Actor 锁实例

**理由一：per-Actor 实例存在正确性漏洞（这是主因，不是性能权衡）。**

`ActorLocalKeyedLock` 的状态表是该 Actor 私有的。两个 PlayerActor 各持一份实例，
对同一个 `(SHARED_STATE, 结构id)` 取写锁 → **双双成功**，因为它们看的是两张不同的表。
doc/52 靠「namespace 语义约定」回避（只有 `OwnerKind.LOCAL_ONLY` 的域才准用 ActorLocal），
属于**用文档兜代码正确性** —— 一旦有人给某个跨 Actor 的域配错 `owner-kind`，
锁会静默失效，且测试极难发现。

**理由二：key = (namespace, identity) 之后，per-Actor 失去存在理由。**
互斥单元由 identity 分辨，全局注册表按 identity 条带化后跨 Actor 天然正确。
per-Actor 实例提供的「隔离」变成纯粹的重复状态。

**理由三：消除一整类失败模式。** ActorLocal 变体必须做调用线程校验并抛
`WRONG_CONTEXT`。全局管理器接受任意线程调用，这个错误码和它的全部测试一起消失。

**代价（诚实记录）**：失去「零 CAS」。无竞争写锁预算从 §21.1 的 `≤ 45 ns`
放宽到 **`≤ 55 ns`（含 1 次无竞争 CAS）**；分配量不变（≤ 1 对象）。
判断：换来跨 Actor 正确性 + 少一套实现 + 少一个失败模式，值得。
延后优化位见 §6.6（`thread-confined`，必须由实测数据触发）。

### 28.2 全局单例的持有方式

**禁止**静态可变单例（`static CoroutineLockRegistry INSTANCE`）—— 测试无法隔离、生命周期不可控。

```
LockSubsystem（Guice @Singleton，落在 api 模块的锁组件里）
├── CoroutineLockRegistry registry                 // §5.2
├── LockScopeStorage scopes               // lineage / holdStack 的 context local 存取
├── LockCoordinatorRouter router          // §28.5：owner 归属路由，必须保留
├── ShardEpochRegistry shardEpochs        // §28.3
└── Map<nsIndex, FencingEpochResolver>    // §9.4
```

- 由 `LockSubsystemComponent`（`ComponentLifecycle`）管理 start/stop；
- 注入点：业务经 Guice 拿 `CoroutineLock`（`LockSubsystem` 暴露的门面）；
- 测试可 new 独立实例，互不干扰（这是不用 static 单例的直接收益）。

### 28.3 `LockCoordinatorActor` 退役

**Actor 壳的唯一作用是「锁状态表必须单线程改」**，条带化注册表取代该保证后，
三个 `@Subscribe` 方法都不再需要 mailbox：

| 现有 `@Subscribe` | 实质 | 替代 |
|---|---|---|
| `executeRoot`（`LockEvent.EXECUTE_ROOT`） | 「持 shard 锁执行这条根命令」 | 业务 handler 走 `VirtualHandlerRoute` + `VirtualCmdHandlerTarget`，内部直接 `lockWrite(COORDINATOR_SHARD, shardId)` |
| `queryScope`（`QUERY_SCOPE`） | 只读诊断 | 读 `CoroutineLockDiagnostics` 快照（§20.2），经 ops 虚拟执行域暴露 |
| `drainShard`（`DRAIN_SHARD`） | 生命周期动作 | `LockSubsystemComponent` 的 stop 钩子直接调用 |

**项目先例（照抄即可）**：AGENTS.md §1.1 已记录 `OpsActor`（doc/48 P4 迁虚拟执行域）与
`ChatDataActor`（doc/44 无状态化）两次同类退役，原话是
「Actor 无关控制面 handler 走 `VirtualHandlerRoute` + `VirtualCmdHandlerTarget`，不再需要 EventBus Actor 壳」。

**当前零业务消费者（现在删成本最低）**：`GameHandlerRoutes.lockCoordinator()` 已注册进
`GameRpcDispatcherComponent.routes()`，但全仓**没有任何** `@CmdHandler(route = "lock-coordinator")`
的 handler。这是一套「已接线、零消费者」的基础设施。

**删除清单**：

| 文件 | 动作 |
|---|---|
| `api/.../lock/coordinator/LockCoordinatorActor.java` | 删 |
| `api/.../verticle/eventbus/event/impl/LockEvent.java` | 删（EventBus 域枚举随之退役） |
| `api/.../verticle/eventbus/EventBusEntry` 的 `LOCK_INTERNAL_EVENT` 常量 | 删 |
| `api/.../annotation/Subscribe` 的 `lockEvent()` 属性 | 删 |
| `game/.../rpc/route/GameHandlerRoutes`：`lockCoordinator()` / `LOCK_COORDINATOR` / `LOCK_SHARD_TAG` / `lockShardId(...)` | 删 |
| `game/.../rpc/GameRpcDispatcherComponent#routes()` 中的 `lockCoordinator()` 项 | 删 |
| `game/src/test/.../GameHandlerRoutesTest#lockCoordinatorUsesShardTag` | 删 |
| `api/.../lock/coordinator/ShardEpochStore.java` | **保留**，被 `ShardEpochRegistry` 使用（`$inc lockshard.ownerEpoch` 逻辑不变） |
| 新增 `api/.../lock/coordinator/ShardEpochRegistry.java` | `shardId → ownerEpoch` 内存表；组件启动时 claim 并 put，供 §9.4 resolver 读 |

### 28.4 pin/unpin 与 drain 的归属迁移

**pin/unpin（必须保留能力）**：`ActorRegistry.pin` 的作用是「持锁期间禁止该 Actor 被 LRU 淘汰」。
锁全局化后 lineage 不再挂在 Actor 上，但**被保护的业务状态仍在该 Actor 的内存里**，
所以保活语义不能丢。改由 `CoroutineLockTaskBoundary`（运行在 Actor 线程内，§12 D-2 的同一植入点）承担：

```
CoroutineLockTaskBoundary.run(task):
    before: 记录 holdStack 基线（通常为空）
    task()
    after:
        if holdStack 非空 → 强制释放 + LEAK_FORCED（§12 D-2，逻辑不变）
    // pin 时机：holdStack 由空变非空的那一刻 pin 当前 Actor
    // unpin 时机：holdStack 由非空变空的那一刻 unpin
```

pin 目标 = 当前 Actor（从 context 解析），与「锁在哪」无关 → 不需要 per-Actor 锁实例。

**drain（简化为进程级）**：doc/52 的 `drainLockScopes` 是 per-Actor 的，因为 scope 状态 per-Actor。
现在任务边界已保证**锁不跨消息存活**，所以停机时只需一次进程级 drain：
`LockSubsystemComponent.stop()` → `registry.closeAsync()`（§13 语义：拒新 + 等排空 + 超时强制失败）。

**`BaseVerticle` 删除项**：`actorLocks()` / `closeActorLocks()` / `drainLockScopes()`
三个钩子全删（`actorRwLocks()` 这类「新旧并存」的过渡方法**自始不引入**）。业务改为 Guice 注入 `CoroutineLock`。
→ 这同时简化了 §17.1 的适配层：不再需要「`BaseVerticle` 同时提供新旧两种 `actorLocks`」的过渡形态。

### 28.5 ⚠️ 三样**不能**跟着一起删的东西

这是本节最重要的部分 —— 全局化时最容易被连带砍掉、且砍掉即出事的三项：

| # | 必须保留 | 若误删的后果 |
|---|---|---|
| **1** | **`LockCoordinatorRouter`（owner 归属路由）** | 「全局」是**进程内全局**，不是集群全局。跨进程互斥依赖「同一 key 只在唯一 owner 进程上加锁」。删掉定点路由 → 两个进程各自在本地全局管理器里加锁 → **跨进程互斥彻底失效**（和 per-Actor 的漏洞同构，只是放大到进程级）。**删 Actor ≠ 删 owner 归属。** shard → `ownerServerId` → `route_meta.target_server_id` 一行都不能少 |
| **2** | **fencing epoch 的来源（§9.4 `FencingEpochResolver`）** | 原来 epoch 是 per-Actor 管理器的构造常量，全局管理器不知道它 → 若不补 resolver，fence token 里的 epoch 只能填 0 → §14.4 的 owner 故障隔离变成**假保护**（旧 owner 的迟到写入不再被拒） |
| **3** | **pin/unpin 保活语义（§28.4）** | 持锁期间 Actor 被淘汰 → 锁保护的内存状态消失，锁还在 → 释放时操作已失效的状态 |

### 28.6 对既有章节的修订索引

| 章节 | 修订 |
|---|---|
| §5.2 | 已改：全局单例 + identity 条带化（原「namespace 一把段锁」是错的） |
| §6.6 | 已改：单一 `StripedCoroutineLock`，双变体取消 |
| §9.4 | 已增：`FencingEpochResolver` |
| §15 | 已改：`OwnerLockScopeManager` 的 epoch / pin / drain 三项归属 |
| §21.1 | 无竞争写锁预算 `≤ 45 ns` → **`≤ 55 ns`**；`WRONG_CONTEXT` 相关基准删除 |
| §17.1 | 适配层不再需要 `BaseVerticle` 双 `actorLocks` 过渡形态 |
| §18.2 | ArchUnit 新增 A8：业务代码禁止 `new` 任何 `CoroutineLock` 实现（必须 Guice 注入，防第二个全局实例）；A9：禁止 `static` 可变锁单例 |
| §24.2 | T-CTX 由 3 例缩为 2 例（原「跨 Actor 误用抛 `WRONG_CONTEXT`」用例删除，该失败模式已消失）；新增 T-GLOBAL-01..04（跨 Actor 同 identity 互斥 / 条带并行度 / epoch resolver 缺失 fail-fast / pin-unpin 配平） |
| §23 | 阶段调整见 §28.7 |
| §26 | 新增风险：条带数配置不当（过小 → 伪竞争；过大 → 内存浪费）。缓解：默认 `cores*4`，`LockContentionBench` 扫 64/256/1024 定档 |

### 28.7 实施阶段调整

| 阶段 | 相对原计划的变化 |
|---|---|
| **R1** | 不变（lineage 底座）；`CoroutineLockTaskBoundary` 增加 pin/unpin 职责 |
| **R2** | **减负**：只实现 1 个 `StripedCoroutineLock`（原计划 3 个类 → 1 个）；新增 `Stripe` / `mix64`；工期 3 天 → 2.5 天 + D6 档 2 改名 0.5 天 = **3 天（不变）** |
| **R2.5**（新增，0.5 天） | `LockSubsystem` + `LockSubsystemComponent` + Guice 装配 + `FencingEpochResolver` + `ShardEpochRegistry` |
| **R5** | **减负**：删掉「`BaseVerticle` 双 `actorLocks` 过渡」相关工作；改为 `LockCoordinatorActor` 退役 + `LockEvent` 删除 + `GameHandlerRoutes` 清理 |
| **R6** | 新增 ArchUnit A8/A9；新增 T-GLOBAL-01..04 |
| 总工期 | 约 12 人日 → 11.5 人日（D5）→ **约 12 人日**（D6 档 2 改名 0.5 天加回，R2 工期不变） |

---

## 29. 命名规范（决策 D6）

> 新锁家族的类名统一使用「协程锁」的英文词根 `Coroutine`。doc/53 草案（本文件 v1）
> 使用的 `Async*`（Vert.x 风格）与本项目既有的协程话语体系
> （`CoroutineLock` / `CoroutineSync`）不一致，按开发者要求统一。
> **本节映射表是改名的唯一真相源**；正文其余部分已直接使用定名。

### 29.1 三档规则

| 档 | 判据 | 处理 |
|---|---|---|
| 档 1 · 锁本体 | 业务代码会写进 import / 方法签名 / try-with-resources 的类型 | `Coroutine` / `CoroutineLock` 词根 |
| 档 2 · 锁的直接机制 | 跨模块 public 的配套类型（选项 / 模式 / 限额 / 键 / 异常 / 注册表 / 诊断 / 任务边界） | `CoroutineLock*` 词根；doc/52 既有的 `AsyncLock*` 一并改名 |
| 档 3 · 不改名 | 元数据与策略、跨进程协议类型、包私有实现细节、装配与路由、dying 的旧 `Async*` 家族 | 保持现名 |

### 29.2 改名映射表

**档 1 —— doc/53 新增（直接以定名创建，零迁移成本）：**

| 草案名（本文件 v1） | 定名 | 说明 |
|---|---|---|
| `KeyedReadWriteLock<K>` | **`CoroutineLock<K>`** | 主入口门面（§4.1） |
| `AsyncReadWriteLock` | **`CoroutineReadWriteLock`** | 读写双视图（§4.2） |
| `AsyncLock`（单模式视图） | **`CoroutineLockView`** | `readLock()` / `writeLock()` 的返回类型 |
| `LockHold` | **`CoroutineLockHold`** | 持有句柄（§4.3） |
| `LockStateView` | **`CoroutineLockStateView`** | 单 key 诊断快照 |
| `LockLineage` | **`CoroutineLineage`** | 协程链路 = 重入身份。用 `Coroutine` 而非 `CoroutineLock` 词根：它不只服务于锁，也随分支派生与跨进程传播 |

**档 2（doc/52 既有）—— R2 统一改名（本就要在 R2 加字段，改名顺路完成）：**

| 现名（doc/52 已落地） | 新名 | 机械更新点 |
|---|---|---|
| `AsyncLockOptions` | `CoroutineLockOptions` | `LockNamespace#defaultOptions` 签名、`GameLockNamespace` / `ApiLockNamespace`、测试 |
| `AsyncLockMode` | `CoroutineLockMode` | 同上 |
| `AsyncLockLane` | `CoroutineLockLane` | 同上 |
| `AsyncLockLimits` | `CoroutineLockLimits` | 工厂与测试 |
| `AsyncLockKey`（含 `LongKey` / `StringKey`） | `CoroutineLockKey` | `OwnerLockScopeManager` / `LockCoordinatorRouter` / `PlayerActor`（`AsyncKeyedLock<AsyncLockKey>` 泛型实参）及测试 |
| `AsyncLockRejectedException` | `CoroutineLockRejectedException` | 旧实现链（`AbstractAsyncKeyedLock` 等 dying 代码，机械改至 R7 删除） |
| `AsyncLockTimeoutException` | `CoroutineLockTimeoutException` | 同上 |
| `AsyncLockClosedException` | `CoroutineLockClosedException` | 同上 |
| `LockDiagnostics` | `CoroutineLockDiagnostics` | 现有引用点（`AsyncKeyedLock` 接口 / `AbstractAsyncKeyedLock`）全部随 R7 删除 |

**档 2（doc/53 新增）—— 直接以定名创建：**

| 草案名 | 定名 |
|---|---|
| `LockRegistry` | `CoroutineLockRegistry` |
| `LockHoldStack` | `CoroutineLockHoldStack` |
| `LockTaskBoundary` | `CoroutineLockTaskBoundary` |
| `StripedKeyedReadWriteLock` | `StripedCoroutineLock`（唯一实现，§6.6） |

**档 3 —— 明确不改名：**

- **策略与元数据**：`LockNamespace` / `LockNamespaces` / `FencePolicy` / `OwnerKind` / `UpgradePolicy` / `FencingEpochResolver`（配置键与 proto 编码不受类名影响）
- **跨进程协议**（doc/52 资产，同时服务 permit 签发与 header 传播，不独属协程锁本体）：`LockScopeId` / `LockScopeSnapshot` / `LockPropagation` / `LockContexts` / `LockPermitId` / `LockPermitSnapshot` / `FencingToken` / `PermitInbox` / `LockKeyDigest` / `LockFailureCode` / `LockFailureException`
- **指标**：`LockMetric`（指标名前缀 `lock.*` 与 AGENTS.md §2 的 `ActorMetric` / `MongoDbMetric` 家族命名一致，改名反而破坏惯例）
- **Scope 层与装配**：`OwnerLockScope` / `OwnerLockScopeManager` / `LockScopeStorage` / `LockConfig` / `LockSubsystem` / `LockSubsystemComponent` / `ShardEpochStore` / `ShardEpochRegistry` / `LockCoordinatorRouter` / `LockOwnerDirectory` / `LockOwnerRecord` / `StaticLockOwnerDirectory`
- **包私有实现细节**（ArchUnit A1 已禁止业务引用，短名降低伪码噪音）：`LockEntry` / `LockWaiter` / `Stripe` / `NamespaceSlot` / `LongOpenTable` / `FirstHold` / `ReentrantHold` / `UpgradedHold` / `NoopHold` / `LockDeadlockReporter`
- **dying 旧家族**（R7 删除，改名是纯损耗）：`AsyncKeyedLock` / `AsyncKeyedLocks` / `AbstractAsyncKeyedLock` / `ActorLocalKeyedLock` / `ConcurrentKeyedLock` / `AsyncLockCell` / `AsyncLockWaiter` / `AsyncLockReentryException` / `AsyncKeyedLockAdapter`

### 29.3 与现存 `CoroutineLock`（阻塞式）的共存

裸名 `CoroutineLock` **保留给** `org.playmore.common.concurrent.CoroutineLock`（阻塞式、锁内禁挂起、非 Actor 基础设施锁；doc/52 P8 划定的最终边界，`WalWriter` / `MapDbWalStore` 仍在使用）。不改它的名，理由：

1. 改名牵动 `SuspensionCheckProcessor` 的 FQN 黑名单字符串、`ActorBlockingLockArchTest` / `LockSubsystemArchTest` 两个 ArchUnit 测试、AGENTS.md 与多份已实施文档；
2. 它在 R7 之后仍然存活，收益配不上 churn。

因此新家族**永不使用裸名**，全部复合词根。判别口诀：

> **裸名 `CoroutineLock` = 禁挂起的旧基础设施锁；`Coroutine*Lock` 复合名 = 可挂起的协程读写锁。**

上锁：ArchUnit **A11**（§18.2）—— `org.playmore.common.concurrent.lock` 与 `org.playmore.api.lock` 包内禁止定义 simple name 为 `CoroutineLock` 的类型，防止未来有人给新家族加裸名类造成「双协程锁」歧义。

若未来要把裸名让渡给新锁（旧锁改名如 `NonsuspendingLock`），作为独立小任务立项，不并入本方案。

---

## 附录 A：与 doc/52 的差异总表

| 维度 | doc/52（现状） | doc/53（本方案） |
|---|---|---|
| 对业务的 API | `execute(key, Supplier<Future<T>>)` 回调 | `try (var h = lock()) {}` 句柄 |
| 核心重入 | 非重入，同栈再取抛 `AsyncLockReentryException` | 真重入，`holds` 计数，身份 = `CoroutineLineage` |
| 重入语义位置 | `OwnerLockScope` 层 | 下沉到 `LockEntry` 核心 |
| 读写锁 | `CoroutineLockMode.SHARED` 仅枚举占位 | 完整 RRWL（共享/独占/重入/降级/升级策略） |
| 升级/降级 | 无概念 | `UpgradePolicy` 三档 + `downgrade()` |
| 锁状态 | `AsyncLockCell{locked, ownerToken}` | `LockEntry`（写者+读者表+双车道队列+生命周期） |
| 管理器宿主 | per-Actor 实例（`actorLocks()`）+ Concurrent 变体，双实现 | **进程级全局单例**，identity 条带化，单实现（D5 / §28） |
| 跨 Actor 同 identity 互斥 | **不保证**（各 Actor 一张表，靠 `owner-kind` 文档约定兜） | **保证**（同 identity 恒定落同一条带） |
| Coordinator | `LockCoordinatorActor`（EventBus Actor 壳 + `LockEvent` 域枚举） | **退役**（§28.3），控制面走虚拟执行域；`LockCoordinatorRouter` 保留 |
| fencing epoch 来源 | per-Actor 管理器的构造常量 | `FencingEpochResolver` per-namespace 解析（§9.4） |
| key 查找 | `new CoroutineLockKey` + `HashMap` | namespace 数组下标 + 条带 + `LongOpenTable`，零分配 |
| 快路径分配 | 必分配 Promise | 0 Promise / 0 timer / 1 短命 Hold |
| 死锁 | 靠 `queueTimeout` 干等 | 主动 wait-for 图检测，成环即失败 |
| 泄漏 | 结构化 API 天然无泄漏 | 3 道防线（编译期 + 任务边界 + 时长硬限） |
| permit | 单 active，隐含 EXCLUSIVE | 带 mode：1 写 slot + N 读 slot |
| 编译期上锁 | `CoroutineLock` 黑名单 | 新增 6 条（EVENT_LOOP 禁 blocking、句柄禁逃逸等） |
| 保留 | — | Owner 归属 / permit HMAC / fencing / coordinator 分片 / header 传播 **全部保留** |

## 附录 B：常见错误写法速查

| ❌ 错误 | 问题 | ✅ 正确 |
|---|---|---|
| `CoroutineLockHold h = lock(); doWork(); h.close();` | `doWork()` 抛异常则泄漏 | `try (CoroutineLockHold h = lock()) { doWork(); }` |
| 读锁内取写锁 | `UPGRADE_FORBIDDEN` | 一开始取写锁，或释放读锁后重取并**重新校验** |
| `this.hold = lock();`（存字段） | 跨任务边界，被强制释放 | 句柄只在方法内 |
| EVENT_LOOP Actor 里 `lock()` | EVENT_LOOP 不可挂起 | `lockWriteAsync(...).compose(...)` |
| `CoroutineLock` 临界区内 `lock()` | 违背 `CoroutineLock`「不挂起」契约 | 移出临界区，或整体改用本锁 |
| 用枚举做完整 key（`lockWrite(PLAYER_ASSET)`） | 全进程玩家串行 | `lockWrite(PLAYER_ASSET, roleId)` |
| `scope.call()` 两个分支争同一把锁 | `SIBLING_DEADLOCK` | 在派生分支前取锁，或改为顺序执行 |
| 把 `identity` 放进 Metrics tag | 基数爆炸 | 只用 `namespace` tag；identity 进日志/诊断 |
| 手拼指标名字符串 | 违反 AGENTS.md §2 | 加 `LockMetric` 枚举项 |

---

## 30. 实施现状总账（2026-09-03 复审）

> 本节是「文档 vs 代码」逐项核对结果，取代散落在各节的状态描述。
> **原则**：代码更合理时以代码为准并回写文档；文档更合理时保留文档要求并列入剩余任务。

### 30.1 已落地（代码已验证）

| 项 | 证据 |
|---|---|
| R1–R7 主体（状态机 / 读写锁 / 重入 / 升降级 / 死锁 / 泄漏三防线 / 条带化全局管理器） | `StripedCoroutineLock` + `LockEntry` + `LockWaiter` 等 33 文件；旧 `AsyncKeyedLock` 家族已删 |
| §7 语义矩阵 **24/24** | `CoroutineLockSemanticsTest` 27 用例（含复审补齐的 SEM-19/20） |
| §18.1 编译期 R1–R6 | `SuspensionCheckProcessor` + 正反例测试 |
| §18.2 ArchUnit **A1–A11** | `LockSubsystemArchTest`（A1–A11）/ `ActorBlockingLockArchTest`；A1–A7 见 §18.2、A8/A9 见 §28.2、A10 见 §28.5、A11 见 §29.3 —— **文档定义的 11 条全部实装** |
| §9.1/§9.3 header 传播 + HMAC capability | `LockContextRuntime` / `LockScopeHintCodec` / `LockCapabilityCodec` + `lock.proto` |
| **§9.5 回环重入（A→B→A）** | T-DIST-07..13；出站「存在必转发」+ 入站 lineage 激活 + 换装语义（hint 清除 / 空栈回收 / 无跨异步 Scope / 同值保栈） |
| §28 全局共享锁管理器（D5） | T-GLOBAL-01..04；`LockCoordinatorActor` 已退役，`LockCoordinatorRouter` 保留 |
| 骨架就位 | `LockMetric` / `UpgradePolicy` / `CoroutineLockLane` / `FencingEpochResolvers` / `PermitInbox` / `CoroutineLockDiagnostics` / `LockDiag` |
| **§21.2 基准 + 快路径优化（2026-09-03）** | 5 个 bench 全部跑通并归档 `docs/lock-benchmark-report.md`；快路径指标句柄预解析 + 惰性 grants + HolderSnap.EMPTY 短路，无竞争写/读 **566/598 → 187/187 ns（≈3×）**，写重入 1565 → 377 ns；keyHash 1.9ns 达标。残余与 §21.1 预算差距的分析及决策项见报告 §4 |
| **`AGENTS.md` §7 锁使用规范（2026-09-03）** | 已追加（唯一入口 / try-with-resources / 阻塞规则 / withScope / 指标诊断），与 A1–A11、R1–R6 机器规则一一对应 |

### 30.2 剩余任务（按建议顺序）

| # | 任务 | 状态 |
|---|---|---|
| ~~1~~ | JMH 跑满 §21.2 + 归档 | ✅ 2026-09-03（含快路径 3× 优化 + 任务 8 慢持有直方图，见 `docs/lock-benchmark-report.md`） |
| ~~2~~ | `AGENTS.md` 追加锁规范 | ✅ 2026-09-03（§7） |
| ~~3~~ | §14.3 远端 key 处理 | ✅ 2026-09-03 落地后经开发者裁决**重写为归属纪律**（fail-fast NOT_OWNER + 命令路由/§9.5 授权传播；v1 远端取锁数据面回退删除，见 §14.3 修正记录） |
| ~~4~~ | T-DIST 真跨进程版 | ✅ 2026-09-03（T-DIST-01d..05d 归属纪律全绿；跨进程互斥由「命令路由 + fail-fast 拦截越界」达成，语义强于远端取锁） |
| ~~5~~ | §11.4 跨进程环路三层兜底 | ✅ 归属纪律下环路形态收敛：远端 key 取锁在入口即被拦（NOT_OWNER），不存在跨进程排队环路；本地环路三层兜底照旧（queueTimeout/泄漏三防线/诊断） |
| ~~6~~ | CH-01/02/03 混沌长稳 | ✅ 2026-09-03（`CoroutineLockChaosTest` 三用例；CI 默认 15s，全量：`-Dplaymore.chaos.durationMillis=600000`） |
| ~~7~~ | 业务指南 + `REFACTOR_LOG.md` 破坏性变更 | ✅ 2026-09-03（业务指南见 `AGENTS.md` §7 + 本文 §3/§9；REFACTOR_LOG 已记录） |
| 8 | 快路径残余：CAS 无锁化（§28.1 方案 B） | ⏸ Timer.record 已解决（慢持有直方图）；剩余双重 ReentrantLock ~40ns 属结构改动，独立立项 |

### 30.3 复审确认「不是问题」的两点

1. **代码注释引用 `docs/refactor/52`（22 处）是正确的**，非编号错乱：
   `LockScopeId` / `LockPropagation` / `OwnerKind` / `LockCapabilityCodec` / `LockCoordinatorRouter`
   等结构由 doc/52 定义并被 doc/53 §2.1 声明「保留复用」，注释指向定义出处（52）而非改造方案（53）
   符合溯源直觉。**doc/53 新增/改造的部分**（如 §9.5 的换装机制、`PbLockMode`）注释指向 53。
   两者并存是有意的分层引用，不需要统一。
2. **`lock.proto` 当前只有 header 编解码消息（`PbLockScopeHint` / `PbLockCapability` / `PbLockMode`）**，
   无远端 acquire 的请求/响应消息 —— 这与 §14.3 未实施是同一根因，任务 3 一并补齐（§14.1 的字段号追加约束仍然有效）。
