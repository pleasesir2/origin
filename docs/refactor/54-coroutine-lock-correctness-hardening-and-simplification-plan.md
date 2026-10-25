# 54. 协程锁正确性收口、策略瘦身与异步生命周期完结方案

> 前置文档：`docs/refactor/53-jdk-style-reentrant-async-readwrite-lock-plan.md`。
>
> 本文是 doc/53 的**正确性整改与最终收口方案**，不是新增一套锁。本文解决 doc/53 实现复审中发现的
> 注解方法 Future 返回与同步任务边界冲突、Permit 生命周期、Capability 约束、fencing 假闭环、配置未接线、关闭不 drain、测试假绿等问题，
> 并根据 2026-09-04 的最终业务事实删除不必要的 `FencePolicy` / `OwnerKind` 业务分类。
>
> **状态：已实施（2026-09-04，分支 `lock_dev`）。** 核心落地：
> ① R54-1 同步订阅契约（`SubscribeCodegenProcessor` 编译期拒绝 Future 返回 + `BaseVerticle` 运行期兜底 +
> `HotfixServiceReplacer` 注册期校验 + `HotfixActor` 迁虚拟线程 `Future.await`）与 Hold 统一释放状态机
> （`AbstractCoroutineLockHold` OPEN/CLOSED/FORCED/TRANSFERRED/SUSPENDED，`UpgradeBundle` 升级闭包，
> `HoldStack` 存真实 Hold + `mark/forceCloseFrom` 水位清扫）；
> ② R54-2 `LockAcquireDeadline` 显式等待预算（options 删除 queue-timeout/action-deadline/hold-hard-limit，
> waiter 超时收口锁状态机，T54-DL-01/02）+ `SuspensionCheckProcessor` R54-4（锁 Future 禁外挂 timeout）/
> R54-5（等待型 API 必须显式 deadline）编译期规则；
> ③ R54-3 删除 fence/owner 域（`FencePolicy`/`OwnerKind`/`FencingEpochResolver(s)`/`LockOwnerDiscipline`/
> coordinator 全目录/`PlayerEpochRegistry`/`RpcLockCoordinatorService`（含 playmore.rpc 声明与再生成），
> `fencingToken()` 生产恒 0；新增 `LockFenceIssuer`/`LockAdmissionGuard`/`LockNamespaceProfile` SPI）；
> ④ R54-5 `LockConfig` 精简（遗留键递归 fail-fast）+ `LockSubsystemComponent` 完整 limits 装配 +
> stop 期真正 await drain；
> ⑤ `lock.conf` 迁移、`GameLockNamespace` 简化、`PlayerActor.saveNow` 显式 deadline
> （`player-save.lock-wait-ms`）、`LockSubsystemArchTest` a10 改为「fence/owner 域不得回流」。
> 全仓 `mvn test` 通过（common 34 + processor 37 + api 36 + game Arch 15 等全绿）。
> R54-4 permit/capability 细化（PermitLease、transport authority 收口）已**取消**：2026-09-04 决策——
> 玩家数据写操作永远在归属节点执行（§1.3），跨进程写授权（HMAC capability 签发验签）机制整体删除
> （`LockCapabilityCodec`/`CapabilitySigner`/`HmacSha256CapabilitySigner`/`NoopCapabilitySigner`/
> `LockCapabilityException`/`LockOwnerDrain` 及 capability 配置域；`LockContextRuntime` 收敛为
> hint-only 传播 + 入站未签名 WRITE_AUTHORITY 降级 HINT_ONLY + 本地 permit 泄漏防御；
> `PlayerActor.lockScopes` 挂点同步删除）。hint 传播链（回环读重入）保留。R54-6 基准回归留待后续迭代。

---

## 0. 最终决策记录

本节是本文的最高优先级裁决。后续章节与 doc/53 冲突时，以本节为准。

| 编号 | 议题 | 最终裁决 | 原因 |
|---|---|---|---|
| **D54-1** | 玩家是否需要分布式锁 | **不需要。玩家 A 在任一时刻只会路由到一个节点；唯一 owner 由业务路由/激活系统保证，协程锁只保证进程内互斥。** | 不重复建设 Redis/etcd/远端 acquire；锁核心不负责选择玩家节点 |
| **D54-2** | `OwnerKind` | **删除。** 删除 `PLAYER_ACTOR / COORDINATOR / LOCAL_ONLY` 分类以及 `LockNamespace#ownerKind()` | 它只是粗粒度标签，不能解析真实 owner；真正的唯一 owner 已由业务路由保证；新增 owner 类型还会迫使修改公共枚举 |
| **D54-3** | `FencePolicy` | **删除枚举及其生产实现。默认不签发 Fence，`CoroutineLockHold#fencingToken()` 固定为 `0`。框架仅保留可选 `LockFenceIssuer` SPI 扩展口，本期不安装任何生产 issuer。** | 当前业务不存在多节点同时持有玩家 A；现有 token 无生产消费闭环，保留策略枚举只会制造“已受保护”的错觉 |
| **D54-4** | Fence 扩展边界 | **未来只有同时具备“稳定单调签发 + 副作用端强制校验”时才允许启用。** 核心禁止再用可回收 `LockEntry.version` 生成 token | Fence 不是一个数字字段，而是签发端与存储/RPC 接收端的完整协议 |
| **D54-5** | 锁等待超时 | **由业务外部逐次设置。** 从 `lock.conf`、namespace 默认值和 `CoroutineLockOptions` 中删除 `queueTimeoutMillis`；等待型 API 必须显式接收 `LockAcquireDeadline`/`Duration` | 不同命令 SLA 不同；全局 2 秒默认值无法表达业务语义，也会掩盖调用方未做预算设计 |
| **D54-6** | 外挂 Future 超时 | **禁止对锁获取 Future 外挂 `.timeout()` 代替锁内超时。** 超时必须进入锁状态机并摘除 waiter | 只让返回 Future 超时会遗留队列 waiter；其后仍可能获得锁，形成无人关闭的幽灵 Hold |
| **D54-7** | 注解方法返回契约 | **被 `@Subscribe` 或 `@ExternalSubscribe` 标注的方法一律禁止返回 `io.vertx.core.Future`，只能返回同步白名单载荷或 `void`。由 `SubscribeCodegenProcessor` 编译期报错，热更动态注册再做运行期兜底。** | Actor/EventBus 任务边界固定为“注解方法返回即任务结束”，无需为 handler Future 设计跨终态任务状态，也彻底消除异步回包导致的并发重入与提前释放歧义 |
| **D54-8** | 注解方法内等待 | 虚拟线程 Actor 可在方法词法作用域内使用 `Future.await(...)`，最终仍同步返回；EVENT_LOOP/WORKER handler 不得等待锁，只有立即 `tryLock`，需要排队等待的 handler 必须迁移到虚拟线程执行域 | 保持同步任务边界和 `try-with-resources` 生命周期；不允许通过“返回 Future”绕开部署模型约束 |
| **D54-9** | 强制释放 | 任务边界只能关闭**真实 Hold 对象**，不得再按 `(entry, mode)` 直接扣计数；Hold close/forceClose 必须幂等 | 直接扣计数不会把 Hold 标记为已释放；若 Hold 违规逃逸、被字段保存或升级/降级转移，后续 close 仍可能二次释放或恢复幽灵读锁 |
| **D54-10** | 跨进程回环重入 | 保留 header lineage/capability 作为**调用链授权扩展**，但不代表远端节点拥有本地锁。默认业务路径不移动锁；若使用 capability，必须完成 target/audience、lease、replay 全闭环 | A→B→A 回环可能需要显式授权，但不能重新引入远端 acquire/分布式锁服务 |
| **D54-11** | 关闭语义 | `closeAsync(deadline)` 必须等待 pending waiter、活跃 Hold 和 PermitLease 收敛；超时返回结构化失败与诊断，不静默假成功 | 当前实现只失败 waiter，不等待 holder，不能称为 drain |
| **D54-12** | 硬强制释放 | 删除默认 `hold-hard-limit-ms` 强制释放语义；保留慢持有告警。业务执行超时由业务外部取消/失败，锁核心不得擅自破坏仍在运行的临界区 | 强制释放后业务代码可能继续写共享状态，比长持锁更危险 |

### 0.1 一句话后的架构

```text
业务路由保证“玩家 A 只在一个节点”
                  │
                  ▼
          节点内 CoroutineLock
       只负责 (namespace, identity)
          的进程内读写互斥
                  │
         ┌────────┴────────┐
         │                 │
  默认：无 Owner 分类   默认：无 Fence
  无远端 acquire        fencingToken = 0
         │                 │
         └────未来可选 SPI─┘
```

---

## 1. 目标、非目标与业务前提

### 1.1 目标

| ID | 目标 | 验收口径 |
|---|---|---|
| G54-1 | 从类型系统消除异步订阅边界 | `@Subscribe` / `@ExternalSubscribe` 返回 `Future<T>`、`Future<Void>` 或裸 `Future` 均编译失败；热更动态注册同样拒绝 |
| G54-2 | 消除强制释放后二次 close | 正常 close、同步任务兜底、升级/降级转移任意路径下，entry 每层计数只减一次 |
| G54-3 | 锁等待超时由业务设置 | 所有等待型生产调用均显式传 deadline；`lock.conf` 不再含业务等待时间 |
| G54-4 | 超时/取消安全摘队 | `WAITING -> TIMED_OUT/CANCELLED` 与 grant 互斥，waiter 最终只完成一次，队列与计数收敛 |
| G54-5 | 核心策略瘦身 | 生产源码中不存在 `OwnerKind`、`FencePolicy`、`remoteGuardOrNull`、基于 `LockEntry.version` 的 fence |
| G54-6 | 保留低成本 Fence 扩展口 | 默认路径无 provider 查表、无 token 分配，`fencingToken()==0`；测试 provider 可验证 SPI 合约 |
| G54-7 | Permit 生命周期闭环 | active slot 随 RPC/action Future 终态释放，replay tombstone 保留到过期，内存定期收敛 |
| G54-8 | Capability 最小授权 | authority capability 必须严格匹配 target server 与 audience，跨目标重放 fail-closed |
| G54-9 | 真正 graceful close | 有活跃 holder 时 close Future 不得提前完成；排空或外部 deadline 到达后给出可观测结果 |
| G54-10 | 配置真实生效 | 核心容量/条带/清理配置全部构造进 `CoroutineLockLimits`/namespace profile，不再“配置存在但代码固定 DEFAULT” |
| G54-11 | 性能不回退 | 默认无 Fence/Owner 快路径不慢于 doc/53 已归档基线；Hold 不再额外分配 `AtomicBoolean` 对象 |
| G54-12 | 文档和测试诚实 | 测试名、场景、断言与文档一致；本地线程压测不得冒充三进程 kill/fence 混沌测试 |

### 1.2 非目标

1. 不实现 Redis、etcd、Mongo 行锁或远端 LockAcquire RPC。
2. 不允许同一玩家在多个节点同时激活。
3. 不把业务命令路由职责移入协程锁。
4. 本期不落地生产 `LockFenceIssuer`。
5. 不承诺跨进程全局死锁检测。
6. 不用“任务超时后强制 unlock”替代业务取消。
7. 不保留 `FencePolicy`/`OwnerKind` 作为“以后也许有用”的空枚举。

### 1.3 必须显式上锁的业务前提

以下前提不是注释约定，实施时必须形成启动检查或架构测试：

- 同一 `roleId` 只能在一个 game 节点激活；节点迁移必须先完成旧节点去激活/epoch 失效，再让新节点接收命令。
- 非 owner 节点不得直接执行玩家状态写命令，必须先走现有业务路由。
- 协程锁是**进程内互斥工具**，不得被宣传为集群分布式锁。
- 如果未来允许双活，必须另行启用 owner admission 与 Fence SPI，不能在现有默认语义上静默改变。

建议新增一条架构说明到 `AGENTS.md`（实施阶段再改）：

> `CoroutineLock` 只提供进程内互斥；玩家唯一节点由 Actor 激活与命令路由保证。禁止依赖它协调两个进程中的同一 key。

---

## 2. 当前问题基线与根因

### 2.1 P0：处理器允许 Future 返回，破坏同步任务边界

当前 `SubscribeCodegenProcessor` 明确把 `io.vertx.core.Future<白名单类型>` 作为请求-应答方法的合法返回外壳，
`BaseVerticle#replyResult` 也会识别未完成 Future 后异步回包；但生成 dispatcher 同时用同步
`CoroutineLockTaskBoundary.call(() -> handler(...))` 包住调用。

二者的契约互相冲突：

```text
T0  注解 handler 获取锁并返回未完成 Future
T1  Java 方法返回，TaskBoundary 执行 finally
T2  锁/lineage 被任务边界清理
T3  Future continuation 才执行真正业务并异步回包
```

本方案不为该返回形态增加跨 Future 的任务状态机，而是从入口删除歧义：

```text
@Subscribe / @ExternalSubscribe
    -> 只能同步返回白名单载荷或 void
    -> 返回 Future 在编译期 ERROR
    -> 方法返回就是消息任务结束
```

当前代码扫描未发现生产 `@Subscribe` / `@ExternalSubscribe` 方法返回 Future；命中点主要是
`SubscribeCodegenProcessor` 的允许逻辑及其正向 fixture，因此这是低迁移成本的收口。异步 IO 需要在虚拟线程
handler 内 `Future.await(...)` 后同步返回；EVENT_LOOP/WORKER handler 若需要等待，必须迁移执行域，不能改成返回 Future。

### 2.2 P0：生产 dispatcher 没有真实锁参数，泄漏兜底可能失效

无参 `CoroutineLockTaskBoundary.call(task)` 会传 `lock=null`；强制释放分支又要求 `lock != null`。
因此生成 dispatcher 的任务边界在同步泄漏场景下也可能只清 lineage、不释放锁。现有测试显式传入 `locks`，
没有覆盖生产生成代码。

修复后不再把 `StripedCoroutineLock` 参数传给 boundary；`CoroutineLockHoldStack` 直接保存真实 Hold 引用，
boundary 在同步 `finally` 中从进入水位逆序调用 `hold.forceClose(TASK_END)`。这样既消除 nullable lock，
也不需要保存跨 Future 的任务状态。

### 2.3 P0：Permit 只有 accept，没有终态 lease

当前 `PermitInbox` 把以下两个概念混在一起：

- active slot：同一 scope 当前有 1 个写授权或 N 个读授权；
- replay tombstone：同一 permitId 在有效期内不得执行第二次。

Provider 入站只调用 `tryAccept`，没有在 Future 终态释放 active slot；清理只能依赖 sweep。结果是顺序调用也会 `SLOT_FULL`，且异常/取消路径容易永久占槽。

### 2.4 P0：Capability 只验签，不验使用对象

当前 HMAC 覆盖 target/audience，但 verifier 不接收本机 serverId/fullMethod，因此没有比较：

```text
capability.target == currentServerId
capability.audience == currentRpcMethodOrService
```

共享密钥集群中，给 B 的令牌可能被转发到 C 使用。

### 2.5 P1：Fence 没有生产闭环且 token 可倒退

当前锁核心根据 `FencePolicy` 生成：

```java
(epoch << 32) | (entry.version + 1)
```

但：

1. `CoroutineLockHold#fencingToken()` 没有真实业务写链路消费；
2. `LockEntry` 空闲会被回收，同 key 重建后 version 从 0 开始，token 可能倒退；
3. player/shard epoch 通过一个默认 resolver 猜测来源，namespace 语义不清晰；
4. 存储侧不检查就没有 fencing 保护。

因此本期应停止生成 token，而不是修补一个尚未使用的伪闭环。

### 2.6 P1：`OwnerKind` 重复描述业务路由

`PLAYER_ACTOR / COORDINATOR / LOCAL_ONLY` 不能告诉核心“这个 key 的 owner 是谁”，最终仍要 router/directory。
在“玩家唯一节点由路由保证”的业务事实下，核心的 `remoteGuardOrNull` 属于重复防线，且未装配时还会静默回落本地，反而带来误解。

### 2.7 P1：配置与运行时分离

`LockSubsystemComponent` 解析了 `LockConfig`，创建核心锁时却固定传 `CoroutineLockLimits.DEFAULT`；namespace 枚举也持有硬编码 options。
以下配置存在但不一定生效：

- stripe count；
- max entries/pending/read holders；
- sweep interval/TTL/batch；
- close drain；
- per-namespace queue timeout/upgrade/blocking；
- hold hard limit/action deadline/fair。

### 2.8 P1：close 只失败 waiter，不等待 holder

当前 `closeAsync` 在没有 pending waiter 时立即完成，即使还有活跃写锁/读锁。`close-drain-ms` 并未真正等待 holder，组件 stop 随后马上清全局绑定和 registry。

### 2.9 P1：测试名称大于实际场景

现有 `CoroutineLockChaosTest` 的 CH-03 是本地短 queue timeout，不是三进程 RPC + kill + fence；CH-01 的默认规模和 await 形态也与 doc/53 不一致。本文不再延续该完成声明。

---

## 3. 最终领域模型

### 3.1 `LockNamespace` 只保留稳定身份

最终接口：

```java
package org.playmore.common.concurrent.lock;

public interface LockNamespace {
    /** 配置、指标、日志、header 使用的稳定 id。 */
    String id();

    /** 进程内稠密索引，仅用于数组/哈希快路径。 */
    int index();
}
```

删除：

```java
FencePolicy fencePolicy();
OwnerKind ownerKind();
CoroutineLockOptions defaultOptions(); // 迁移到运行期 profile
```

namespace 枚举不再承担 owner/fence/业务 timeout：

```java
public enum GameLockNamespace implements LockNamespace {
    PLAYER_COMMAND,
    PLAYER_ASSET,
    SHARED_STATE,
    GUILD;

    private final int index = LockNamespaces.nextIndex();

    @Override public String id() { return name(); }
    @Override public int index() { return index; }
}
```

### 3.2 namespace 运行期能力与调优分离

新增不可变 profile：

```java
public record LockNamespaceProfile(
        LockNamespace namespace,
        LockNamespaceTuning tuning,
        LockAdmissionGuard admissionGuard,
        LockFenceIssuer fenceIssuer) {

    public static LockNamespaceProfile localDefault(
            LockNamespace namespace,
            LockNamespaceTuning tuning) {
        return new LockNamespaceProfile(
                namespace,
                tuning,
                LockAdmissionGuard.ALLOW_LOCAL,
                LockFenceIssuer.NO_FENCE);
    }
}
```

默认生产 profile：

```text
admissionGuard = ALLOW_LOCAL
fenceIssuer    = NO_FENCE
token          = 0
```

核心只依赖通用能力，不知道 PlayerActor、Coordinator、Mongo、etcd。

### 3.3 Owner 扩展口：通用 admission，而不是类型枚举

本期默认不做 owner 判断；为未来双活场景保留最小 SPI：

```java
@FunctionalInterface
public interface LockAdmissionGuard {
    LockAdmissionDecision check(LockNamespace namespace, long longIdentity, String stringIdentity);

    LockAdmissionGuard ALLOW_LOCAL = (ns, longId, strId) -> LockAdmissionDecision.ALLOW;
}

public enum LockAdmissionDecision {
    ALLOW,
    REMOTE_OWNER,
    OWNER_UNAVAILABLE
}
```

规则：

1. 当前所有 production namespace 使用 `ALLOW_LOCAL`；JIT 可内联，默认快路径无 router 查表。
2. 将来某 namespace 声明 `requires-admission=true` 时，未安装非默认 guard 必须启动失败。
3. `REMOTE_OWNER` 只 fail-fast，仍不实现远端取锁。
4. 不得重新引入 `PLAYER_ACTOR/COORDINATOR` 公共枚举。
5. admission guard 只回答“本机是否允许”，命令如何路由仍属于业务层。

### 3.4 Fence 扩展口：默认无 Fence

保留现有低成本返回形态，明确 `0` 为无 Fence：

```java
public interface CoroutineLockHold extends AutoCloseable {
    long fencingToken(); // 0 = 未启用 fencing
}
```

新增 SPI：

```java
@FunctionalInterface
public interface LockFenceIssuer {
    /**
     * 返回 > 0 的稳定、同 key 单调递增 token；0 表示不启用。
     * 禁止依赖可回收 LockEntry 的 version/address/hash。
     */
    long issue(LockNamespace namespace, long longIdentity, String stringIdentity);

    LockFenceIssuer NO_FENCE = (ns, longId, strId) -> 0L;
}
```

本期生产装配全部使用 `NO_FENCE`，并删除：

- `FencePolicy`；
- `FencingEpochResolver`；
- `FencingEpochResolvers`；
- `PlayerEpochRegistry` 的锁用途；
- `ShardEpochRegistry` 的锁用途；
- `StripedCoroutineLock#nextFence` 中基于 `entry.version` 的算法。

未来启用 issuer 前必须同时满足：

| 合约 | 强制要求 |
|---|---|
| 稳定性 | entry 回收、进程重启、owner 迁移后不得倒退 |
| 唯一性 | 同一 `(namespace, identity)` 的新写授权不能复用旧 token |
| 消费闭环 | Mongo/RPC/文件写入端必须拒绝旧 token |
| 可观测 | token 拒绝有结构化指标和日志 |
| 启动检查 | 配置声明需要 Fence 但 issuer/consumer 任一缺失时启动失败 |

没有消费方时，不允许仅为了“以后可能用”安装 issuer。

### 3.5 orphan/reconcile 不再借用 Fence 枚举

`LockScopeStorage#orphanUnconverged` 当前用 `FencePolicy.NONE` 推断能否 reconcile，这是错误耦合。

本期在单 owner 前提下改为：

```java
public enum LockTaskAbortPolicy {
    /** 默认：任务仍运行时不得让新任务假装已接管。 */
    FAIL_CLOSED,
    /** 仅测试/显式可重放只读任务可丢弃。 */
    DISCARD_SAFE
}
```

该策略属于任务执行/停机语义，不属于锁 namespace，也不与 Fence 是否启用绑定。

---

## 4. 锁等待超时：业务外部设置

### 4.1 区分三类时间

| 时间 | 含义 | 归属 |
|---|---|---|
| acquire wait timeout | 等待获得锁最多多久 | **业务调用方逐次传入** |
| action/business deadline | 整个业务命令最多执行多久 | 业务/RPC/Handler 框架 |
| hold warn duration | 持锁多久开始告警 | 锁框架观测配置，只告警，不强制 unlock |

删除混淆项：

- `CoroutineLockOptions#queueTimeoutMillis`；
- `CoroutineLockOptions#actionDeadlineMillis`；
- `CoroutineLockOptions#holdHardLimitMillis`；
- `lock.conf defaults.queue-timeout-ms`；
- `lock.conf namespaces.*.queue-timeout-*`；
- `lock.conf hold-hard-limit-ms`；
- `PLAYER_ASSET` 中硬编码 `actionDeadlineMillis(10000)`。

保留：

- `hold-warn-ms`，只做日志/指标；
- 外部 server shutdown deadline；
- RPC 自身 deadline。

### 4.2 使用绝对单调 deadline

新增：

```java
public record LockAcquireDeadline(long deadlineNanos) {
    public static final LockAcquireDeadline UNBOUNDED = new LockAcquireDeadline(Long.MAX_VALUE);

    public static LockAcquireDeadline after(Duration duration) {
        Objects.requireNonNull(duration, "duration");
        long nanos = Math.max(0L, duration.toNanos());
        long now = System.nanoTime();
        long deadline = nanos >= Long.MAX_VALUE - now ? Long.MAX_VALUE : now + nanos;
        return new LockAcquireDeadline(deadline);
    }

    public long remainingNanos() {
        if (deadlineNanos == Long.MAX_VALUE) return Long.MAX_VALUE;
        return Math.max(0L, deadlineNanos - System.nanoTime());
    }

    public boolean expired() {
        return remainingNanos() == 0L;
    }
}
```

使用绝对 deadline 的原因：

- 嵌套调用不会每层重新获得完整 timeout；
- 重试可共享同一业务预算；
- 不受系统墙钟回拨影响；
- 本地 waiter timer 可直接计算剩余时间。

### 4.3 最终 API

虚拟线程/JDK 形态：

```java
CoroutineLockHold lockWrite(K key, LockAcquireDeadline deadline);
CoroutineLockHold lockRead(K key, LockAcquireDeadline deadline);

CoroutineLockHold tryLockWrite(K key); // 立即，失败 null
CoroutineLockHold tryLockRead(K key);

CoroutineLockHold tryLockWrite(K key, LockAcquireDeadline deadline); // 超时 null
CoroutineLockHold tryLockRead(K key, LockAcquireDeadline deadline);
```

异步底层 API 继续保留给**非注解框架入口**和锁内部组合，但禁止在 `@Subscribe` / `@ExternalSubscribe`
方法中作为返回值或让 Hold 逃出方法边界：

```java
Future<CoroutineLockHold> lockWriteAsync(K key, LockAcquireDeadline deadline);
Future<CoroutineLockHold> lockReadAsync(K key, LockAcquireDeadline deadline);
```

注解方法的部署模型约束：

| handler 执行域 | 可等待获取锁 | 合法方式 |
|---|---:|---|
| 虚拟线程 | 是 | `try (Hold h = Future.await(lockWriteAsync(...)))`，或同步 `lockWrite(..., deadline)` |
| EVENT_LOOP | 否 | 只允许立即 `tryLock*()`；失败返回同步 BUSY/RETRY |
| WORKER | 否 | 只允许立即 `tryLock*()`；需要等待则迁移为虚拟线程 Actor |

任何执行域的注解方法都不得返回 Future。需要异步 IO 的虚拟线程 handler 在方法内 `Future.await(...)`，
拿到最终结果后同步返回；需要等待的 EVENT_LOOP/WORKER handler 必须迁移执行域，而不是把未完成 Future 返回给 dispatcher。

### 4.4 业务示例

```java
LockAcquireDeadline deadline = LockAcquireDeadline.after(
        playerSaveConfig.lockWaitTimeout());

try (CoroutineLockHold ignored = locks.lockWrite(
        GameLockNamespace.PLAYER_ASSET,
        roleId,
        deadline)) {
    saveNowUnlocked();
}
```

虚拟线程 `@Subscribe`：

```java
@Subscribe(playerEvent = PlayerEvent.SAVE)
public SaveRs save(SaveRq request) {
    LockAcquireDeadline deadline = LockAcquireDeadline.after(
            commandContext.remainingLockBudget());
    try (CoroutineLockHold ignored = locks.lockWrite(
            GameLockNamespace.PLAYER_ASSET,
            request.getRoleId(),
            deadline)) {
        // 异步 IO 也在方法内 await，最终同步返回 SaveRs
        return Future.await(saveStore(request));
    }
}
```

EVENT_LOOP `@Subscribe` 只能立即尝试：

```java
@Subscribe(playerEvent = PlayerEvent.SAVE_AND_ACK)
public Boolean saveAndAck(String empty) {
    try (CoroutineLockHold hold = locks.tryLockWrite(
            GameLockNamespace.PLAYER_ASSET,
            roleId)) {
        if (hold == null) {
            return UpdateRs.newBuilder().setBusy(true).build();
        }
        return updateNow(request);
    }
}
```

禁止：

```java
// 错误一：注解方法返回 Future，编译期必须拒绝
@Subscribe(playerEvent = PlayerEvent.SAVE)
public Future<SaveRs> save(SaveRq request) { ... }

// 错误二：只让外层 Future 超时，内部 waiter 仍在队列中
locks.lockWriteAsync(key, deadline).timeout(500);

// 错误三：EVENT_LOOP handler 等待锁；应立即 tryLock 或迁移虚拟线程
Future.await(locks.lockWriteAsync(key, deadline));
```

### 4.5 超时状态机

`LockWaiter` 状态：

```text
NEW
 └─enqueue under stripe──> WAITING
                             ├─grant──────> GRANTED
                             ├─deadline───> TIMED_OUT
                             ├─cancel─────> CANCELLED
                             └─close──────> CLOSED
```

唯一合法转移：

```java
boolean transitionFromWaiting(TerminalState state) {
    // 必须在所属 stripe guard 内执行
    if (waiter.state != WAITING) return false;
    waiter.state = state;
    entry.dequeue(waiter);       // O(1)
    pendingGlobal--;
    waitingOn.remove(lineage, entry);
    cancelTimer(waiter);
    return true;
}
```

规则：

1. grant、timeout、cancel、close 都先拿同一 stripe guard。
2. 不再需要 `AtomicInteger waiter.state`；状态完全由 stripe guard 保护，减少对象/CAS 开销。
3. timer 回调只负责进入所属 stripe，不直接 complete Promise。
4. Promise 完成继续在 guard 外、提交者 context 上执行。
5. timeout 后绝不能留下 waiter；其 Future 失败后绝不能再得到 Hold。
6. `tryLock` 不创建 Promise、Waiter、timer。
7. `UNBOUNDED` 只有显式传入才允许，不武装 timer。

---

## 5. 同步订阅任务边界与 Hold 唯一释放

### 5.1 不再让 HoldStack 直接修改锁状态

当前 `CoroutineLockHoldStack#forceRelease(lock, lineage)` 删除。

新原则：

> 锁状态的释放权只属于真实 `CoroutineLockHold`；任务边界只能调用 Hold 的 `forceClose()`。

新增内部基类：

```java
abstract class AbstractCoroutineLockHold implements CoroutineLockHold {
    private static final int OPEN = 0;
    private static final int CLOSED = 1;
    private static final int FORCED = 2;
    private static final int TRANSFERRED = 3;

    private volatile int state;
    private static final VarHandle STATE = ...;

    @Override
    public final void close() {
        if (STATE.compareAndSet(this, OPEN, CLOSED)) {
            releaseOnce(CloseCause.NORMAL);
        } else {
            noteDuplicateOrTransferredClose();
        }
    }

    final boolean forceClose(CloseCause cause) {
        if (!STATE.compareAndSet(this, OPEN, FORCED)) return false;
        releaseOnce(cause);
        return true;
    }
}
```

收益：

- 正常 close、任务兜底、取消只会有一个胜者；
- 不再存在 entry 计数被扣了但原 Hold 仍 OPEN；
- 使用 `volatile int + VarHandle`，不再为每个 Hold 额外分配一个 `AtomicBoolean` 对象；
- `fencingToken` 缓存在 Hold 创建时，默认 0。

### 5.2 `CoroutineLockHoldStack` 直接保存真实 Hold

不新增跨 Future 的任务状态对象。现有 per-lineage HoldStack 从 `(LockEntry, mode)` 平行数组改成真实句柄数组：

```java
public final class CoroutineLockHoldStack {
    private AbstractCoroutineLockHold[] holds;
    private StackTraceElement[][] acquireSites;
    private int size;

    int mark();
    void push(AbstractCoroutineLockHold hold, boolean captureStack);
    void remove(AbstractCoroutineLockHold hold);
    void replace(AbstractCoroutineLockHold oldHold, AbstractCoroutineLockHold newHold);
    int forceCloseFrom(int mark, CloseCause cause); // 栈顶逆序
}
```

`CoroutineLockTaskBoundary` 进入时记录水位，退出时只清理本次任务新增且仍 OPEN 的 Hold：

```java
public static <T> T call(Supplier<T> task) {
    CoroutineLineage lineage = CoroutineLineages.ensure();
    CoroutineLockHoldStack stack = CoroutineLineages.holdStackOf(lineage);
    int mark = stack.mark();
    try {
        return task.get();
    } finally {
        stack.forceCloseFrom(mark, CloseCause.TASK_END);
        CoroutineLineages.clear();
    }
}
```

关键规则：

1. `@Subscribe` / `@ExternalSubscribe` 方法只能同步返回，所以方法返回就是唯一任务终点。
2. 首次获得、重入和排队 grant 后，把真实 Hold 压栈；正常 close 按 Hold 身份移除。
3. boundary 从进入水位逆序调用 `forceClose`，不接收 nullable `StripedCoroutineLock`，也不直接修改 entry 计数。
4. 水位防止嵌套 boundary 错误释放外层已经持有的 Hold。
5. `forceCloseFrom` 和普通 `close` 由 Hold 单字段状态机仲裁，最多一个释放者。
6. 不允许 Hold 存字段、返回或交给延迟 callback；编译期/ArchUnit 继续阻止逃逸。
7. RPC Provider 返回 Future 的生命周期仍由 transport 自己管理 PermitLease/ContextSnapshot，不复用订阅 boundary，也不改变“注解方法禁止 Future”规则。

### 5.3 升级/降级句柄转移

#### 降级

```text
写 Hold OPEN
  └─在 stripe guard 内：先建立读持有
       └─HoldStack.replace(writeHold, readHold)
            └─writeHold: OPEN -> TRANSFERRED
                 └─清写状态，返回 readHold
```

旧写 Hold 的后续 `close()` 仅 no-op/duplicate metric，不能释放读 Hold。

#### `INSTANT_ONLY` 升级

外层读 Hold 仍然是资源所有者，升级期间处于 suspended 状态：

```text
readHold1/readHold2 -> SUSPENDED_BY_UPGRADE
upgradedHold        -> OPEN
```

- `upgradedHold.close()`：写转回原 n 层读，恢复 suspended read holds；
- HoldStack 逆序清理时先关闭 upgradedHold，再关闭恢复后的读 holds；
- 若升级句柄强制关闭，后续原读 Hold close 仍只释放各自一层；
- 不允许通过“恢复 n 个匿名读层”与真实读 Hold 脱钩。

建议实现 `UpgradeBundle` 保存被挂起的真实 read Hold 引用，而不是只保存 `int restoredReadLayers`。

### 5.4 编译期禁止注解方法返回 Future

`SubscribeCodegenProcessor` 对 `@Subscribe` 和 `@ExternalSubscribe` 使用同一条硬校验：

```java
private void validateSynchronousReturn(
        ExecutableElement method,
        String annotationName) {
    TypeMirror returnType = method.getReturnType();
    if (isAssignableTo(returnType, "io.vertx.core.Future")) {
        processingEnv.getMessager().printMessage(
                Diagnostic.Kind.ERROR,
                "[SubscribeCodegen] " + annotationName
                        + " 方法禁止返回 io.vertx.core.Future；"
                        + "请在虚拟线程 handler 内 Future.await(...) 后同步返回，"
                        + "或将 EVENT_LOOP/WORKER handler 迁移到虚拟线程执行域",
                method);
    }
}
```

校验实现细节：

1. 必须在 `collectSubscribeMethods/collectExternalMethods` 遍历到注解方法后立即执行，早于
   `if (addresses.isEmpty()) continue`，确保“只写注解但暂未绑定事件”的方法也不能藏 Future 返回值。
2. 使用 `Types#erasure` + `Types#isAssignable` 判断，拒绝 `Future<T>`、裸 Future 和 Future 实现类；
   不能只比较返回类型字符串。
3. 这是不可 suppress 的协议错误，不复用 `@SuppressSuspensionCheck`。
4. `@ExternalSubscribe` 的编译期检查与运行期热更检查共用一致的错误文案和白名单语义。

同时删除当前处理器中的：

- `VERTX_FUTURE_FQN` 允许分支；
- `Future<白名单类型>` 返回值说明；
- `Future<Void>` 特判；
- 仅广播拒绝 Future 的特殊规则——现在归并和广播全部拒绝；
- 把 Future 当正例的 processor fixture。

返回类型仍只允许既有同步载荷白名单：基础类型及包装类、`String`、`JsonObject/JsonArray`、
protobuf `MessageLite`、`RpcCmdEnvelope`、`void`。`CompletionStage`、`CompletableFuture`、Reactor/Mutiny
等其他异步容器本来不在白名单，也必须继续失败，不能作为绕过通道。

### 5.5 热更 `@ExternalSubscribe` 运行期兜底

热更新增方法可能走运行时扫描/MethodHandle 注册，不能只依赖主工程注解处理器。`HotfixServiceReplacer`
在创建 `ExternalEventConsumer.MethodHandleConsumer` 前必须校验：

```java
if (Future.class.isAssignableFrom(method.getReturnType())) {
    throw new IllegalStateException(
            "@ExternalSubscribe method must return synchronously: " + method);
}
```

进一步按既有载荷白名单校验返回类型，避免热更绕过编译期规则。校验必须发生在 consumer 发布/替换之前，
保证失败是原子的，旧热更实例继续服务。

### 5.6 同步 dispatcher 与回包路径

生成代码继续使用普通同步 boundary：

```java
return CoroutineLockTaskBoundary.call(() -> handler(...));
```

`CoroutineLockTaskBoundary.call` 只需在 Java 方法返回的 `finally` 中从进入水位清理真实 Hold；不识别 Future、
不注册 completion handler、不保存跨异步任务状态。

`BaseVerticle#replyResult` 的 `instanceof Future` 分支、`replyOnComplete` 和“异步回包”文档删除，改为直接同步回复：

```java
private void replyResult(Message<?> event, Object result, ...) {
    if (result instanceof Future<?>) {
        throw new IllegalStateException(
                "@Subscribe/@ExternalSubscribe must return synchronously");
    }
    event.reply(result, buildOptions());
    recordMessageCost(...);
}
```

该运行期判断不是正常分支，而是防止旧生成物、未启用处理器的独立编译或热更反射路径绕过约束；
指标通过现有指标枚举新增 `ActorMetric.SUBSCRIBE_INVALID_ASYNC_RETURN`（最终名仍为 `subscribe.invalid_async_return`）后按框架错误回包。

接入点：

1. `SubscribeCodegenProcessor`：编译期拒绝两种注解的 Future 返回值；
2. 生成的 internal/broadcast/external dispatcher：统一同步 `CoroutineLockTaskBoundary.call`；
3. `HotfixServiceReplacer`：动态 `@ExternalSubscribe` 返回类型运行期校验；
4. `BaseVerticle`：删除注解分发的 Future 异步回包兼容；
5. `CoroutineLockHoldStack`：保存真实 Hold，boundary 无需传具体锁实例。

RPC 契约、`ProviderFutureProxyFactory` 和 `GrpcProviderCallRuntime` 仍可返回 Future；它们不受注解返回规则约束，
其 PermitLease/ContextSnapshot 必须由 transport 在 RPC Future 终态独立收口。

---

## 6. PermitLease、防重放与 Capability 最小授权

### 6.1 默认定位

Permit 不是分布式锁，也不把锁移动到 B：

```text
A 持有本地锁
A 明确授权一次远端调用
远端调用或 A→B→A 回环在授权期限内使用 capability
调用终态释放 active lease
```

当前玩家唯一节点默认路径不依赖 permit。若业务没有 `callWithWriteAuthority`，该路径不产生运行成本。

### 6.2 拆分 active lease 与 replay tombstone

新增：

```java
public interface PermitLease extends AutoCloseable {
    LockPermitId permitId();
    LockScopeId scopeId();
    LockPermitMode mode();
    long validUntilMillis();
    @Override void close();
}
```

`PermitInbox` 内部：

```text
replayTombstones: permitId -> validUntil
activeScopes: scopeId -> { writeLease?, readLeaseIds[] }
```

accept：

```java
PermitLease accept(VerifiedCapability cap, ExpectedAuthorityTarget expected) {
    verify target/audience/expiry/mode;
    reject if replayTombstones already contains permitId;
    atomically add tombstone;
    atomically reserve active scope slot;
    return lease whose close only releases active slot;
}
```

语义：

- lease close：释放 active slot；
- tombstone：继续保留到 permit 过期，防止同一 capability 重放；
- sweep：只清过期 tombstone 和异常遗留的过期 active slot；
- 正常正确性不依赖 sweep。

### 6.3 target/audience 严格校验

新增：

```java
public record ExpectedAuthorityTarget(
        String serverId,
        String audience) {
}
```

Provider 入站改为：

```java
InboundLockAuthority verifyInbound(
        MultiMap headers,
        ExpectedAuthorityTarget expected);
```

严格规则：

1. authority capability 的 target 必须非空并等于当前 serverId；
2. audience 必须非空并等于稳定 RPC full method 或约定 service id；
3. hint-only 不授予写权，可不带 target/audience；
4. capability 与 hint 必须同时匹配 scopeId、branchPath、namespace、keyDigest、mode；
5. target/audience 不匹配一律 `CAPABILITY_REJECTED`，不能降级为 hint；
6. 验签前后都不能记录 secret/raw capability。

### 6.4 Provider 生命周期

新增聚合句柄：

```java
public interface InboundLockAuthority extends AutoCloseable {
    LockPropagation propagation();
    CoroutineLineage lineage();
    PermitLease permitLease(); // 可空
}
```

Provider 流程：

```text
verify + accept lease
  -> 激活 inbound RPC context
  -> 调 RPC handler 得到 Future
  -> 立即恢复调用线程 ambient context
  -> RPC Future 终态：
       1. close PermitLease
       2. 清 inbound lineage/LockContext
       3. 回包/结束 span
```

终态清理顺序必须固定，且所有步骤幂等。这里是 RPC transport 自身的异步生命周期，不是
`@Subscribe` / `@ExternalSubscribe` 的任务边界；不得因此恢复注解方法 Future 返回能力。

### 6.5 RPC 异步上下文传播

扩展现有 `ContextSnapshot`，增加显式字段：

```java
LockPropagation lockPropagation;
CoroutineLineage lineage;
```

要求：

- `RpcVirtualExecutionDomain` 提交任务时一起 capture/activate/restore；
- 不把 lineage 长时间写在共享 Vert.x Context local 中；
- 任意 RPC callback 若跨执行域，必须经 snapshot wrapper；
- transport 只传播 RPC authority/lineage，不传播订阅任务边界或 HoldStack；
- RPC handler 若需要本地锁，优先在虚拟执行域内 `Future.await(...)` 并用 try-with-resources 形成清晰词法作用域；不得让 Hold 逃进延迟 callback。

---

## 7. 核心状态机修正

### 7.1 `LockEntry` 最终职责

保留：

- write owner + write holds；
- reader table；
- waiter intrusive queues；
- pending counts；
- idle lifecycle；
- version 仅用于诊断/ABA，不再生成 Fence。

删除/迁移：

- `writeFence`：默认实现可保留 primitive `long` 字段以兼容 SPI，但只能来自 `LockFenceIssuer`；
- entry 级 `holdStartedNanos`：迁移到每个 Hold/holder record，否则多个读者共享一个时间戳会误报；
- `FencePolicy` 分支；
- `OwnerKind` 分支。

### 7.2 Hold duration

每个真实 Hold 保存：

```java
final long acquiredNanos;
```

- 重入层单独记录自身生命周期；
- 读者各自独立；
- diagnostics 的 top-N 从 active hold registry 读取；
- 默认只在超过 warn threshold 时写 histogram；
- entry 不再用一个 `holdStartedNanos` 代表所有 holder。

### 7.3 Deadlock 快照避免快路径分配

当前 `publishHolders()` 在读持有变化时创建 reader 数组。改为：

- entry 无 waiter 时不发布不可变 snapshot；
- 第一个 waiter 入队时创建 holder snapshot；
- entry 存在 waiter 期间，holder 变化才更新 snapshot；
- waiter 清空后释放 snapshot 为 `EMPTY`；
- deadlock 检测只发生在慢路径。

目标：无竞争读写获取/释放不分配 holder snapshot。

### 7.4 waiter 状态与计数不变式

新增断言：

| ID | 不变式 |
|---|---|
| INV54-1 | 每个 OPEN/SUSPENDED Hold 在且仅在所属 lineage 的 HoldStack 中出现一次 |
| INV54-2 | Hold `releaseOnce` 至多调用一次 |
| INV54-3 | `pending == normalQueueSize + highQueueSize` |
| INV54-4 | `pendingWriters` 等于两车道写 waiter 数 |
| INV54-5 | 非 WAITING waiter 不得留在队列 |
| INV54-6 | `pendingGlobal` 等于所有 entry pending 之和 |
| INV54-7 | `activeHolds` 等于所有 OPEN/SUSPENDED Hold 数 |
| INV54-8 | entry idle 时无 holder、无 waiter、无 active hold record |
| INV54-9 | default fence issuer 下所有 Hold token 为 0 |
| INV54-10 | close drain 完成时 pending/activeHolds/activePermitLeases 全为 0 |

---

## 8. 真正的 graceful close

### 8.1 生命周期

```java
enum LockLifecycle {
    RUNNING,
    QUIESCING,
    DRAINING,
    CLOSED
}
```

语义：

| 状态 | 新 root acquire | 已持有 lineage 重入 | 队列 waiter | active hold |
|---|---|---|---|---|
| RUNNING | 允许 | 允许 | 正常 | 正常 |
| QUIESCING | 拒绝 | 允许完成当前临界流程 | 保留或按停机策略失败 | 等待释放 |
| DRAINING | 拒绝 | 仅允许完成必要降级/释放，不允许新增业务层重入 | 统一 CLOSED 失败 | 等待释放 |
| CLOSED | 拒绝 | 拒绝 | 0 | 0 |

### 8.2 drain 计数器

核心维护：

```java
AtomicInteger activeHolds;
AtomicInteger pendingAcquires;
AtomicInteger activePermitLeases;
```

任一计数变 0 后调用 `tryCompleteDrain()`：

```java
if (state >= DRAINING
        && activeHolds == 0
        && pendingAcquires == 0
        && activePermitLeases == 0) {
    state = CLOSED;
    drainPromise.tryComplete();
}
```

### 8.3 API

```java
Future<LockCloseResult> closeAsync(LockAcquireDeadline shutdownDeadline);

public record LockCloseResult(
        boolean drained,
        int activeHolds,
        int pendingAcquires,
        int activePermitLeases,
        CoroutineLockDiagnostics diagnostics) {
}
```

规则：

1. close 失败全部 waiter；
2. 不强制 unlock 正在运行的业务代码；
3. drained 前不清 `CoroutineLocks.PROCESS`；
4. deadline 到达返回 `drained=false` + diagnostics，并记录 ERROR；
5. Server shutdown orchestrator 决定是否继续停机，不允许锁组件伪装成功；
6. `AutoCloseable#close()` 仅用于测试/工具时，应等待明确 deadline 或改为不实现 AutoCloseable，禁止 fire-and-forget。

### 8.4 `LockSubsystemComponent.stop`

当前 void stop 需要与组件框架协调：

- 若组件框架支持 Future stop：改为异步生命周期；
- 若暂不支持：在停机虚拟线程上 `Future.await(closeAsync(shutdownDeadline))`；
- 禁止在 event loop 阻塞；
- drain 完成后再 reset process singleton/清 registry；
- PermitInbox sweep timer 与 lock sweep timer 最后关闭。

---

## 9. 配置最终形态

### 9.1 `lock.conf` 只保留框架调优

建议最终配置：

```hocon
lock {
  enabled = true

  core {
    max-pending-per-key       = 256
    max-pending-global        = 65536
    max-entries-per-namespace = 200000
    max-read-holders          = 65535
    max-hold-depth            = 32
    max-branch-depth          = 16
    max-deadlock-probe-depth  = 64

    stripe-count              = 0
    entry-sweep-interval-ms   = 30000
    entry-idle-ttl-ms         = 60000
    sweep-batch               = 1024

    hold-warn-ms              = 2000
    capture-stack             = false
  }

  namespaces {
    PLAYER_COMMAND {
      fair           = true
      upgrade-policy = forbid
      read-batch-max = 64
    }
    PLAYER_ASSET {
      fair           = true
      upgrade-policy = forbid
      read-batch-max = 64
    }
    SHARED_STATE {
      fair           = true
      upgrade-policy = forbid
      read-batch-max = 64
    }
  }

  # 默认不配置 admission/fence 扩展。
}
```

删除：

```hocon
role
owner
fence
owner-directory
store-anchor
queue-timeout-ms / queue-timeout-millis
hold-hard-limit-ms
mode-default
thread-confined（未实现占位）
```

如果 capability 回环授权仍有生产调用，相关 HMAC 配置移到独立块：

```hocon
lock-authority {
  enabled = false # 当前默认
  capability { ... }
  permit-ttl-ms = 3000
  max-shared-permits = 16
  replay-sweep-interval-ms = 1000
}
```

锁核心配置与跨进程 authority 配置不再混在一个大对象中。

### 9.2 业务 timeout 配置示例

等待时间放业务域：

```hocon
player-save {
  lock-wait-ms = 500
}

guild-command {
  lock-wait-ms = 1500
}
```

更推荐从请求剩余 deadline 派生：

```java
LockAcquireDeadline lockDeadline = requestDeadline.cap(
        playerSaveConfig.maxLockWait());
```

锁框架不得读取 `player-save` 等业务配置。

### 9.3 配置对象拆分

```text
LockCoreConfig
├── limits
├── cleanup
├── diagnostics
└── namespaceTuning

LockAuthorityConfig
├── enabled
├── capability signer
├── permit ttl
├── target/audience rules
└── replay sweep
```

`LockSubsystemComponent` 必须把 `LockCoreConfig` 完整映射为：

```java
CoroutineLockLimits limits;
Map<Integer, LockNamespaceProfile> profiles;
```

禁止再固定传 `CoroutineLockLimits.DEFAULT`。

---

## 10. 逐文件实施清单

### 10.1 common：核心 API 与状态机

| 文件 | 动作 |
|---|---|
| `LockNamespace.java` | 删除 `fencePolicy/ownerKind/defaultOptions`，只保留 id/index |
| `FencePolicy.java` | 删除 |
| `OwnerKind.java` | 删除 |
| `FencingEpochResolver.java` | 删除 |
| `FencingEpochResolvers.java` | 删除 |
| `LockOwnerDiscipline.java` | 删除；如需扩展改为通用 `LockAdmissionGuard` |
| `LockAdmissionGuard.java` | 新增，默认 `ALLOW_LOCAL` |
| `LockAdmissionDecision.java` | 新增 |
| `LockFenceIssuer.java` | 新增，默认 `NO_FENCE` |
| `LockNamespaceProfile.java` | 新增，聚合 tuning/admission/fence |
| `LockNamespaceTuning.java` | 新增，从 acquire options 中拆出公平/升级/读批等静态策略 |
| `LockAcquireDeadline.java` | 新增，业务逐次传入的绝对单调 deadline |
| `LockAcquireOptions.java` | 新增，只放 deadline/lane/cancellation/诊断开关等逐次请求信息 |
| `CoroutineLockOptions.java` | 拆分后删除或降级为迁移适配器；最终不得含业务 timeout/action deadline/hard limit |
| `CoroutineLock.java` | 增加显式 deadline API；保留底层 async acquire，但注解 handler 禁止返回其 Future；旧隐式 timeout API deprecated 后删除 |
| `AbstractCoroutineLockHold.java` | 新增，VarHandle 单字段状态机，统一 normal/forced/transferred close |
| `FirstHold.java` | 继承统一基类，保存 acquiredNanos/lineage/token |
| `ReentrantHold.java` | 同上 |
| `UpgradedHold.java` | 改持 `UpgradeBundle`，不再只保存层数 |
| `UpgradeBundle.java` | 新增，追踪被挂起的真实读 Hold |
| `CoroutineLockHoldStack.java` | 改存真实 Hold；增加 mark/forceCloseFrom；删除按 entry/mode 直接 forceRelease |
| `CoroutineLineages.java` | 为同步 boundary 提供当前 lineage/真实 HoldStack；任务结束清除 ambient |
| `LockWaiter.java` | state 改为 stripe guard 内普通字段；保存 deadline/lineage/submit context |
| `LockEntry.java` | 删除业务策略字段；hold duration 迁出；snapshot 改竞争时惰性发布 |
| `StripedCoroutineLock.java` | 重写 acquire deadline、Hold 注册、close drain；删除 remoteGuard/ownerKind/fencePolicy/version fence |
| `CoroutineLockLimits.java` | 完整对应 core config；加入校验 |
| `CoroutineLocks.java` | `bindProcess` 改 compareAndSet，禁止覆盖未关闭实例；reset 仅测试可见 |
| `PermitInbox.java` | 拆 active lease 与 replay tombstone，accept 返回 PermitLease |
| `PermitLease.java` | 新增 |

### 10.2 api：装配、任务边界与旧策略清理

| 文件 | 动作 |
|---|---|
| `CoroutineLockTaskBoundary.java` | 保持同步 call/run；记录 HoldStack 进入水位并在 finally 关闭真实 Hold；不接收 nullable Striped lock 参数 |
| `LockSubsystem.java` | 只暴露接口与 profile 注册；删除 `striped()` 业务暴露和 owner discipline 安装 |
| `LockSubsystemComponent.java` | 完整构造 limits/profiles；真正 await drain；不装 player/shard epoch resolver |
| `PlayerEpochRegistry.java` | 删除锁用途；若全仓无其它用途则删文件 |
| `coordinator/ShardEpochRegistry.java` | 删除锁用途；若无其它用途则删文件 |
| `LockConfig.java` | 拆 `LockCoreConfig/LockAuthorityConfig`；删除 OwnerKind/FencePolicy/业务 timeout 字段 |
| `LockScopeStorage.java` | orphan 策略与 Fence 解耦 |
| `OwnerLockScopeManager.java` | 使用显式 deadline；默认不承担分布式 owner 选择 |
| `OwnerLockScope.java` | PermitLease/target/audience API 对齐；无 authority 时零成本 |
| `BaseVerticle.java` | 删除注解分发的 Future 异步回包分支，始终同步回复 dispatcher 结果 |
| `HotfixServiceReplacer.java` | 动态 `@ExternalSubscribe` 注册前拒绝 Future 返回类型，并按同步载荷白名单复核 |
| `ActorMetric.java` | 新增 `SUBSCRIBE_INVALID_ASYNC_RETURN` 指标枚举，供运行期防御分支使用 |
| `BaseRpcHandler.java` | 不接入订阅 boundary；RPC Future 由 transport 生命周期独立管理 |
| `RpcCmdExecutor.java` | 不传播订阅 boundary/HoldStack；仅使用自身 RPC 生命周期 |
| `VirtualCmdHandlerTarget.java` | 保持现有 RPC/trace context 传播，不传播订阅 boundary/HoldStack |
| `LockCoordinatorComponent.java` | 当前默认架构删除；若无非锁消费者则连同锁专用 router/directory/store 一起删除 |
| `RouterOwnerDiscipline.java` | 删除 |

对 `LockCoordinatorRouter`、`StaticLockOwnerDirectory`、`ShardEpochStore`：实施者先用 LSP 查非锁消费者。当前若仍仅由已退役锁 coordinator 使用，则本方案删除；不得为了 doc/53 A10 人为保活无人使用的类。

### 10.3 transport：authority 与异步上下文

| 文件 | 动作 |
|---|---|
| `LockCapabilityCodec.java` | verify 接收 expected target/audience，做严格比较；保持签名覆盖全部字段 |
| `LockContextRuntime.java` | `verifyInbound` 返回 `InboundLockAuthority`，而非裸 propagation |
| `InboundLockAuthority.java` | 新增，聚合 propagation/lineage/PermitLease |
| `ContextSnapshot.java` | capture/activate RPC lineage + propagation，不包含订阅 HoldStack |
| `ProviderFutureProxyFactory.java` | inbound authority 保持到 RPC Future 终态；终态释放 lease |
| `GrpcProviderCallRuntime.java` | 同上 |
| `RpcVirtualExecutionDomain.java` | 任务提交时携带 RPC lineage/propagation |
| `RpcVertxClientProxyFactory.java` | 注入稳定 target/audience；authority 未启用时不生成 capability |

### 10.4 processor：编译期规则

| 文件 | 动作 |
|---|---|
| `Subscribe.java` | Javadoc 明确：方法只能同步返回载荷或 void，禁止任何 Future/异步容器 |
| `ExternalSubscribe.java` | 同步返回契约与热更运行期校验说明 |
| `SubscribeCodegenProcessor.java` | 删除 Future 白名单与异步回包分支；两种注解返回 Future 一律 ERROR；dispatcher 继续同步 `call` |
| `SuspensionCheckProcessor.java` / `CoroutineLockCheck.java` | EVENT_LOOP/WORKER 注解 handler 禁止等待锁；禁止锁 Future 外挂 timeout；补齐原 doc/53 缺失 R1 |
| `SuspensionCheckProcessorTest.java` | 增加虚拟线程 await 正例、EVENT_LOOP/WORKER 等待反例 |
| `SubscribeCodegenProcessorTest.java` | `Future<T>`/`Future<Void>`/裸 Future 对 `@Subscribe` 和 `@ExternalSubscribe` 全部为编译失败；同步返回 fixture 编译并运行 |

新增规则：

- R54-1：`@Subscribe` / `@ExternalSubscribe` 返回类型可赋给 `io.vertx.core.Future` 时编译失败。
- R54-2：其他异步容器继续因不在载荷白名单而编译失败，不增加豁免。
- R54-3：EVENT_LOOP/WORKER 注解 handler 禁止等待型 lock API；只允许立即 `tryLock*`。
- R54-4：锁 acquire Future 禁止调用通用 `.timeout/.withTimeout`。
- R54-5：等待型 lock API 未传 deadline 编译失败。
- R54-6：Hold 不得存字段、作为返回值或传给延迟 callback。
- R54-7：`CoroutineLock` 内部 guard 临界区禁止 await/complete callback。

### 10.5 game：业务迁移

| 文件 | 动作 |
|---|---|
| `GameLockNamespace.java` | 删除 FencePolicy/OwnerKind/options，只保留 id/index |
| `GameSvrLocks.java` | API 要求业务传入 deadline；删除无 timeout 的生产 helper |
| `PlayerActor.java` | `saveNow` 从 player-save/request budget 构造 deadline；删除 PlayerEpochRegistry put/remove 的锁用途 |
| `lock.conf` | 迁移成 core tuning；删除 owner/fence/queue timeout 等键 |
| 业务配置 | 新增 `player-save.lock-wait-ms` 或接请求剩余 deadline |

---

## 11. 分阶段实施顺序

每阶段必须独立编译、测试、可回滚。禁止先删旧 API 再让主干长期红。

### R54-0：建立失败复现基线

1. 新增 `@Subscribe` 返回 `Future<T>`、`Future<Void>`、裸 Future 当前会通过编译的红测。
2. 新增 `@ExternalSubscribe` 同组红测及热更动态注册红测。
3. 新增强制释放后原 Hold close 不得二次扣数的红测。
4. 新增 UpgradedHold 同步任务终态不得恢复幽灵读层的红测。
5. 新增 permit 顺序调用 active slot 释放红测。
6. 新增 target/audience 跨目标重放红测。
7. 新增 entry 回收后当前 fence 倒退的证明测试，随后本方案改为默认 0。
8. 新增 active holder 时 close 不得完成红测。
9. 归档当前 JMH 与测试报告，明确 JDK/CPU/命令。

### R54-1：同步订阅契约 + Hold 唯一释放

1. `SubscribeCodegenProcessor` 删除 Future 返回允许逻辑，两种注解统一编译期拒绝。
2. `Subscribe` / `ExternalSubscribe` Javadoc 写明同步返回契约。
3. `HotfixServiceReplacer` 在动态注册前做运行期返回类型兜底。
4. `BaseVerticle` 删除注解 dispatcher 的异步回包分支。
5. 引入 `AbstractCoroutineLockHold` 单字段状态机。
6. HoldStack 改存真实 Hold，并增加进入水位/逆序 `forceCloseFrom`。
7. 修改升级/降级句柄转移。
8. TaskBoundary 保持简单同步 finally，不识别 Future。
9. R54-0 的前四组红测转绿。

这是最高优先级阶段，完成前不得把新锁用于更多业务。

### R54-2：外部 deadline + 执行域约束

1. 引入 `LockAcquireDeadline`。
2. waiter 超时状态全部收口到 stripe guard。
3. 虚拟线程注解 handler 使用同步 lock/`Future.await` 后同步返回。
4. EVENT_LOOP/WORKER 注解 handler 只允许立即 `tryLock*`；等待型调用迁移到虚拟线程。
5. processor 加 R54-1..7。
6. 删除 `lock.conf` 与 namespace 默认 queue timeout。
7. 增加 timeout/grant/cancel 竞态 soak。

### R54-3：删除 OwnerKind 与生产 Fence

1. 简化 `LockNamespace`。
2. 删除 `OwnerKind` 及 remote owner 热路径。
3. 删除 `FencePolicy`、epoch resolver/registry。
4. `fencingToken()` 默认固定 0。
5. 引入但不装配 `LockAdmissionGuard`/`LockFenceIssuer` SPI。
6. 清理 coordinator 锁专用无人消费代码。
7. 配置迁移并拒绝遗留 owner/fence key。

### R54-4：PermitLease + capability 最小授权

1. PermitInbox 拆 active/replay。
2. capability 校验 target/audience。
3. Provider Future 终态关闭 lease。
4. ContextSnapshot 传播 RPC lineage/propagation，不传播订阅 HoldStack。
5. authority 默认关闭；启用环境跑完整回环测试。

### R54-5：配置接线 + graceful close

1. `LockCoreConfig -> CoroutineLockLimits/Profile` 完整映射。
2. close 生命周期/计数器/drain result。
3. Component stop 等待外部 shutdown deadline。
4. sweep timer 与全局绑定按正确顺序关闭。
5. 配置与关闭测试全绿。

### R54-6：性能、混沌、文档收口

1. 跑 JMH + GC profiler。
2. 本地 soak 诚实改名与断言。
3. Permit authority 单独做 replay/lease soak，不冒充分布式锁测试。
4. 更新 doc/53 §30，撤销不准确完成项。
5. 更新 `AGENTS.md` 锁规则。
6. 删除所有 deprecated 适配器与旧配置读取。

---

## 12. 测试矩阵

### 12.1 Hold/TaskBoundary

| ID | 场景 | 必须断言 |
|---|---|---|
| T54-TASK-01 | 同步 handler 正常 close | boundary 结束无强制释放 |
| T54-TASK-02 | 同步 handler 泄漏 Hold | 真实 Hold `forceClose` 一次；同 key 可再次获取 |
| T54-TASK-03 | `@Subscribe` 返回 `Future<String>` | 编译失败，诊断指向方法返回类型和同步替代方式 |
| T54-TASK-04 | `@Subscribe` 返回 `Future<Void>`/裸 Future | 全部编译失败，无特殊豁免 |
| T54-TASK-05 | `@ExternalSubscribe` 返回 Future | 编译失败 |
| T54-TASK-06 | 热更动态 `@ExternalSubscribe` 返回 Future | 发布 consumer 前原子拒绝，旧实例不受影响 |
| T54-TASK-07 | 虚拟线程 handler 内 `Future.await` 后同步返回 | 编译通过；boundary 在方法返回后清理 |
| T54-TASK-08 | EVENT_LOOP/WORKER handler 等待锁 | 编译失败；立即 `tryLock` 正例通过 |
| T54-TASK-09 | 兜底后违规逃逸 Hold 再 close | no-op + duplicate metric，entry 计数不为负 |
| T54-TASK-10 | downgrade/instant upgrade 后 boundary finish | 真实句柄按逆序释放，无幽灵读锁 |

### 12.2 deadline/timeout/cancel

| ID | 场景 | 必须断言 |
|---|---|---|
| T54-DL-01 | deadline 已过期 | 不入队，立即 QUEUE_TIMEOUT/null |
| T54-DL-02 | 等待中到期 | O(1) 摘队，pending/timer/wait graph 归零 |
| T54-DL-03 | grant 与 timeout 同时发生 | 只有一个终态；若超时则永不收到 Hold |
| T54-DL-04 | cancel 与 grant 同时发生 | 只有一个终态 |
| T54-DL-05 | UNBOUNDED | 不创建 timer |
| T54-DL-06 | tryLock | 不创建 waiter/promise/timer |
| T54-DL-07 | 嵌套共享 deadline | 总等待预算不被每层重置 |
| T54-DL-08 | 业务 Future 外挂 timeout fixture | processor 编译失败 |

### 12.3 Fence/Owner 瘦身

| ID | 场景 | 必须断言 |
|---|---|---|
| T54-SLIM-01 | 默认 namespace 写锁 | `fencingToken()==0` |
| T54-SLIM-02 | 默认本地快路径 | 不调用 admission/fence 外部组件 |
| T54-SLIM-03 | 测试 FenceIssuer | token 来自 issuer，不来自 entry.version |
| T54-SLIM-04 | entry 回收重建 | issuer 合约 token 仍单调；默认仍为 0 |
| T54-SLIM-05 | 源码架构 | 不存在 `FencePolicy`/`OwnerKind` 类型和配置键 |
| T54-SLIM-06 | future admission guard REMOTE | fail-fast，不产生本地 entry |

### 12.4 Permit/capability

| ID | 场景 | 必须断言 |
|---|---|---|
| T54-PERMIT-01 | 写 permit 接收 | active write slot=1，返回 lease |
| T54-PERMIT-02 | Future 成功/失败/取消 | lease 均释放 active slot |
| T54-PERMIT-03 | 同 scope 新 permit 顺序调用 | 前一 lease 结束后可接受 |
| T54-PERMIT-04 | 同 permit 重放 | lease 已结束但未过期仍拒绝 |
| T54-PERMIT-05 | tombstone 过期 sweep | seen 内存收敛 |
| T54-PERMIT-06 | target 不同 | CAPABILITY_REJECTED |
| T54-PERMIT-07 | audience 不同 | CAPABILITY_REJECTED |
| T54-PERMIT-08 | hint/cap scope 或 branch 不同 | SCOPE_MISMATCH |
| T54-PERMIT-09 | N 读 permit | 上限内成功，超限 BUSY，终态后恢复名额 |
| T54-PERMIT-10 | 写读冲突 | 单 scope 规则严格生效 |

### 12.5 graceful close

| ID | 场景 | 必须断言 |
|---|---|---|
| T54-CLOSE-01 | 无 holder/waiter | 立即 drained=true |
| T54-CLOSE-02 | 有活跃 holder | close Future 在 holder close 前不完成 |
| T54-CLOSE-03 | 有 waiter | waiter CLOSED，计数/timer 收敛 |
| T54-CLOSE-04 | reentrant holder | 所有层释放后才完成 |
| T54-CLOSE-05 | 同步注解 handler 尚未返回且持有多把锁 | boundary/业务释放全部 Hold 后才完成 |
| T54-CLOSE-06 | active PermitLease | lease close 后才完成 |
| T54-CLOSE-07 | shutdown deadline 到达 | drained=false + top holder/waiter/lease diagnostics |
| T54-CLOSE-08 | close 后新 acquire | CLOSED，无 entry 创建 |

### 12.6 配置

1. 每个 `LockCoreConfig` 字段都必须有“非默认值构造后可观测生效”测试。
2. 遗留 `owner/fence/queue-timeout/hold-hard-limit` key 在完结阶段启动失败并给迁移提示。
3. namespace 未注册 profile 启动失败或使用明确 local default，二选一并全局一致；推荐生产 fail-fast、测试允许 local default。
4. `stripe-count` 非 2 的幂启动失败，不再静默改成自动值。
5. 容量必须大于 0，TTL/sweep 组合必须合法。

### 12.7 soak/混沌测试重新命名

将当前 `CoroutineLockChaosTest` 拆为：

- `CoroutineLockLocalContentionSoakTest`：本地 N lineage/K key 读写竞争；
- `CoroutineLockDeadlineRaceSoakTest`：grant/timeout/cancel 竞态；
- `CoroutineLockTaskBoundarySoakTest`：同步正常返回、同步异常、嵌套水位与泄漏兜底；
- `PermitLeaseReplaySoakTest`：authority 启用时 active/replay 内存收敛。

不再保留“3 进程 kill/fence 已完成”的命名和文档声明，因为本方案明确不实现分布式锁。

---

## 13. 性能方案与预算

### 13.1 默认路径优化

本方案默认路径比 doc/53 更轻：

1. 删除 `OwnerKind` 判断与 remote owner guard；
2. 默认 `NO_FENCE`，无 epoch registry 查找；
3. Hold 用内联 `volatile int + VarHandle`，不再额外分配 `AtomicBoolean`；
4. waiter state 由 stripe guard 保护，不再分配/执行 AtomicInteger CAS；
5. holder snapshot 只在竞争/死锁检测时构造；
6. 只有真正排队且 deadline 有界时创建 timer；
7. primitive namespace + long identity API 保持零 key 对象；
8. dispatcher 不创建异步任务对象或 Completion handler；无锁任务仅记录 HoldStack 水位并在同步 finally 比较。

### 13.2 预算

以 `docs/lock-benchmark-report.md` 当前归档的约 187ns 本地读/写路径为实施前实测基线，不再沿用未达成的 55ns 理论值。

| 场景 | 完结门槛 |
|---|---|
| 无竞争写 get+close | 不高于实施前同机基线 + 10%；目标 ≤ 170ns |
| 无竞争读 get+close | 不高于实施前同机基线 + 10%；目标 ≤ 170ns |
| 写重入 get+close | 相对当前基线提升 ≥ 20% |
| 默认 Hold 分配 | ≤ 1 个 Hold 对象；无独立 AtomicBoolean |
| tryLock busy | 0 Promise / 0 Waiter / 0 timer |
| 有界排队 | 1 Waiter + 1 Promise + 1 timer；终态全部回收 |
| TaskBoundary 无锁 handler | 相比未包装 handler 吞吐下降 < 2% |
| Permit disabled | 出站/入站无 capability 编解码与 PermitInbox 操作 |

所有对比必须同一 JDK、同一 CPU、同一 JVM 参数运行，并使用 `-prof gc`。

### 13.3 必须补的 benchmark

- `LockTaskBoundaryBench`：无锁同步结果、正常 close、同步泄漏兜底、嵌套 boundary 水位；
- `LockDeadlineBench`：try、unbounded、bounded uncontended、timeout race；
- `PermitInboxBench`：disabled、accept/close、replay reject、sweep；
- `LockCloseBench`：1/100/10000 active hold drain；
- 保留并修正 `LockFastPathBench`、`LockContentionBench`、`LockReadBatchBench`；
- `ActorThroughputBench` 必须部署真实 Actor/dispatcher，不再只在 JMH 线程调用 `Future.await(timer)` 就称作 Actor 吞吐。

---

## 14. 架构上锁

更新 `LockSubsystemArchTest`：

| 规则 | 内容 |
|---|---|
| A54-1 | 全仓禁止定义/引用 `FencePolicy` |
| A54-2 | 全仓禁止定义/引用 `OwnerKind` |
| A54-3 | 业务禁止引用 `StripedCoroutineLock`、Hold 实现、LockEntry/Waiter |
| A54-4 | 业务等待型 acquire 必须显式传 deadline |
| A54-5 | `@Subscribe` / `@ExternalSubscribe` 返回 Future 编译失败；EVENT_LOOP/WORKER 只允许立即 `tryLock*` |
| A54-6 | `lock.conf` 禁止 owner/fence/queue-timeout/hold-hard-limit 遗留键 |
| A54-7 | `LockFenceIssuer` 生产实现白名单默认为空；新增实现必须同时登记消费端测试 |
| A54-8 | 生成 dispatcher 必须调用同步 `CoroutineLockTaskBoundary.call`，不得生成 Future 异步回包分支 |
| A54-9 | Provider authority 入口必须持有 `InboundLockAuthority` 到 RPC Future 终态 |
| A54-10 | 进程锁只能 bind 一次，未 drain 不得 reset/覆盖 |
| A54-11 | 锁获取 Future 禁止外挂通用 timeout |
| A54-12 | 所有规则带扫描非空断言，禁止假绿 |

删除 doc/53 A10“为了保留而保留 LockCoordinatorRouter/ShardEpochStore”的规则。架构测试应保护真实架构，不应让无人消费代码永久存活。

---

## 15. 兼容、灰度与回滚

### 15.1 API 兼容期

第一阶段可保留 deprecated 适配：

```java
@Deprecated(forRemoval = true)
lockWrite(key)
```

其语义必须是显式 `UNBOUNDED`，并记录一次启动 WARN，不能偷偷继续读 namespace 2 秒 timeout。

```java
@Deprecated(forRemoval = true)
lockWriteAsync(key, CoroutineLockOptions old)
```

只允许框架内部；业务编译期禁止新增。

完结阶段删除适配器，所有生产等待点必须可在代码审查中直接看到 deadline 来源。

### 15.2 配置迁移

分两步：

1. 兼容版本读取旧 key 但打印逐项 WARN，运行时不再让旧 queue timeout 覆盖业务 deadline；
2. 完结版本检测到旧 key 直接启动失败，错误信息给新配置位置。

### 15.3 灰度指标

- `lock.acquire.result{result=timeout}` 按 namespace；
- `lock.hold.duration`；
- `lock.task.force_close`；
- `lock.hold.duplicate_close`；
- `lock.permit.active`；
- `lock.permit.replay_rejected`；
- `lock.capability.reject{reason=target|audience|signature|expiry}`；
- `lock.close.active_holds/tasks/leases`。

禁止 identity、roleId、raw token 作为 metric tag。

### 15.4 回滚边界

- R54-1 完成后不能单独回滚 TaskBoundary 而保留新 Hold 状态机；二者同一原子版本。
- R54-2 可通过业务回退到虚拟线程同步 API，但不能恢复 Future 外挂 timeout。
- R54-3 删除 Owner/Fence 枚举后，回滚需恢复配置与源码，不提供运行期开关。
- R54-4 authority 默认关闭，可独立回滚；但已启用环境必须先 drain PermitLease。
- R54-5 close 生命周期与组件 stop 必须同版本发布。

---

## 16. Definition of Done

### 正确性

- [ ] T54-TASK-01..10 全绿。
- [ ] T54-DL-01..08 全绿。
- [ ] T54-PERMIT-01..10 全绿。
- [ ] T54-CLOSE-01..08 全绿。
- [ ] 语义矩阵原 24 格无回退。
- [ ] 任意强制释放后原 Hold 再 close 不改变 entry 状态。
- [ ] `@Subscribe` / `@ExternalSubscribe` 的所有 Future 返回形态均被编译期拒绝。
- [ ] 热更动态 `@ExternalSubscribe` 返回 Future 在 consumer 发布前被拒绝。

### 策略瘦身

- [ ] 全仓不存在 `FencePolicy`。
- [ ] 全仓不存在 `OwnerKind`。
- [ ] 默认所有 `fencingToken()==0`。
- [ ] 无生产 `LockFenceIssuer` 实现。
- [ ] 无远端 acquire/LockCoordinator 数据面。
- [ ] 文档明确锁只保证进程内互斥。

### 超时

- [ ] `lock.conf` 无业务 acquire timeout。
- [ ] namespace 枚举无 timeout options。
- [ ] 所有等待型生产调用显式传 deadline。
- [ ] 无锁 acquire Future 外挂 timeout。
- [ ] timeout/cancel 后 pending/timer/wait graph 收敛为 0。

### 生命周期

- [ ] Subscribe TaskBoundary 只处理同步方法边界，并从进入水位关闭真实 Hold。
- [ ] Provider authority/PermitLease 持有到 RPC Future 终态，两者不复用订阅 boundary。
- [ ] close 等待 pending acquires、active holds 和 active leases。
- [ ] stop 不在 drain 前 reset process singleton。

### 安全

- [ ] capability 严格校验 target/audience。
- [ ] replay tombstone 在 lease close 后仍有效至过期。
- [ ] 日志不输出 raw capability/secret/identity 高基数信息。

### 性能

- [ ] 默认快路径同机不回退超过 10%。
- [ ] Hold 无独立 AtomicBoolean 分配。
- [ ] tryLock busy 为 0 Promise/Waiter/timer。
- [ ] Permit disabled 路径无 signer/inbox 开销。
- [ ] JMH + `-prof gc` 报告归档。

### 工程与文档

- [ ] Maven Java 25 全量测试通过。
- [ ] ArchUnit A54-1..12 全绿且非空扫描。
- [ ] processor 正反例测试齐全。
- [ ] doc/53 §30 回写真实状态，不再声明假完成的 CH-03/close/fence。
- [ ] `AGENTS.md` 更新为本文最终规则。
- [ ] `REFACTOR_LOG.md` 记录删除 OwnerKind/FencePolicy 与 timeout API 的破坏性变更。

---

## 17. 实施者最终检查单

1. [ ] 能说明“玩家唯一节点由路由保证，CoroutineLock 只做进程内互斥”。
2. [ ] 没有把 `OwnerKind` 换成另一个同义业务枚举。
3. [ ] 没有把 `FencePolicy` 换名后原样保留。
4. [ ] 默认 Fence token 为 0，且没有伪装成已有 fencing 保护。
5. [ ] 业务等待时间来自 request/business config，而非 `lock.conf`。
6. [ ] timeout 进入 waiter 状态机，不是只超时返回 Future。
7. [ ] 两种订阅注解都禁止返回 Future，TaskBoundary 只覆盖同步方法边界。
8. [ ] 强制清理操作真实 Hold，不直接扣 entry 计数。
9. [ ] UpgradedHold 清理不会恢复幽灵读锁。
10. [ ] PermitLease 在 RPC Future 终态释放 active slot，tombstone 仍防重放。
11. [ ] capability 校验 target/audience。
12. [ ] close 等待 pending waiter、holder 和 lease，而非只失败 waiter。
13. [ ] 配置字段全部有非默认生效测试。
14. [ ] 本地 soak 没有冒充三进程分布式混沌。
15. [ ] 使用 Java 25 执行全量测试与 JMH。

---

## 附录 A：旧概念到最终概念映射

| 旧概念 | 最终处理 |
|---|---|
| `OwnerKind.PLAYER_ACTOR` | 删除；玩家唯一 owner 由业务路由保证 |
| `OwnerKind.COORDINATOR` | 删除；若未来需要，用通用 admission guard 插件 |
| `OwnerKind.LOCAL_ONLY` | 删除；默认 profile 本来就是本地允许 |
| `FencePolicy.NONE` | 删除；`LockFenceIssuer.NO_FENCE` / token 0 |
| `FencePolicy.ACTOR_EPOCH` | 本期删除；未来若真正需要，由 Player 领域 issuer 插件实现 |
| `FencePolicy.STORE_ANCHORED` | 本期删除；未来若真正需要，由持久化 issuer + 写端校验共同实现 |
| `FencingEpochResolver` | 删除；职责被可选 `LockFenceIssuer` 替代 |
| `writeFence=(epoch<<32)|version` | 禁止；entry 回收会倒退 |
| namespace queue timeout | 删除；业务显式 `LockAcquireDeadline` |
| `hold-hard-limit-ms` | 删除强制 unlock；保留 warn 指标 |
| `CoroutineLockHoldStack#forceRelease(lock, lineage)` | 删除；改为 HoldStack 从 boundary 水位直接 `forceClose` 真实 Hold |
| 注解方法返回 `Future<T>` | 编译期禁止；虚拟线程内 `Future.await(...)` 后同步返回 |
| `lockWriteAsync().timeout()` | 禁止；使用状态机 deadline |
| `LockCoordinatorComponent` | 默认架构删除，未来扩展另行安装 admission/fence 插件 |

## 附录 B：最终使用速查

```java
// 虚拟线程：业务显式设置等待预算
try (CoroutineLockHold hold = locks.lockWrite(
        GameLockNamespace.PLAYER_ASSET,
        roleId,
        LockAcquireDeadline.after(Duration.ofMillis(500)))) {
    save();
}

// 立即尝试
try (CoroutineLockHold hold = locks.tryLockWrite(ns, id)) {
    if (hold == null) {
        return BUSY;
    }
    mutate();
}

// EVENT_LOOP/WORKER 注解 handler：只能立即尝试并同步返回
try (CoroutineLockHold hold = locks.tryLockWrite(ns, id)) {
    if (hold == null) {
        return BUSY;
    }
    return updateNow();
}
```

禁止：

```java
@Subscribe(...)
public Future<Result> handle(Command cmd) { ... } // 注解方法禁止返回 Future

locks.lockWrite(ns, id);                          // 生产等待点无 deadline
locks.lockWriteAsync(ns, id, deadline).timeout(500); // waiter 可能遗留
this.hold = locks.tryLockWrite(ns, id);            // Hold 跨任务逃逸
new StripedCoroutineLock(...);                     // 绕过进程单例
```

本文完成后的最终心智模型只有四条：

1. **玩家在哪个节点，由业务路由决定。**
2. **节点内是否并发，由 CoroutineLock 决定。**
3. **等待多久，由当前业务命令决定。**
4. **订阅方法何时结束，由 Java 方法同步返回决定；注解方法不返回 Future。**
