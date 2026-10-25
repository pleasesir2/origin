# 并发规范：Timer 与锁

> 适用范围：全项目（common / api / game / chat / gateway / account）。
> 背景：Vert.x Verticle（Actor 模型）中线程挂起会暂停该 Actor 的全部任务调度；
> 持锁/同步块期间挂起（request await、阻塞 IO、sleep）极易形成死锁。

## 一、Timer 规范（枚举化）

### 规则

1. **禁止**直接调用 `vertx.setPeriodic` / `vertx.setTimer`；统一走
   `org.playmore.common.util.TracedTimer`（每次触发一条 root trace，出站调用自动继承链路）。
2. **禁止**散落 spanName 字符串；统一在 `org.playmore.common.util.TimerDefine` 枚举登记。
   新增定时任务 = 先加枚举值 + 再调 `TracedTimer`。枚举名用 PascalCase，
   `toString()` 自动产出 `Timer/枚举名`，无需手写 spanName 字段。
3. `TracedTimer` 的 String 版重载已 `@Deprecated`（仅作底层实现），新代码必须使用枚举重载。

### 用法

```java
// 周期（首次延迟 = 间隔）
timerId = TracedTimer.setPeriodic(intervalMs, TimerDefine.DataBackupTick, id -> doWork());
// 周期（首次延迟 ≠ 间隔：5s 后首次，之后每 60s）
timerId = TracedTimer.setPeriodic(5_000, 60_000, TimerDefine.DataBackupTick, id -> doWork());
// 周期（Verticle 内指定 vertx，spanName 带动态后缀，产出 Timer/PlayerFlushDb/1001）
timerId = TracedTimer.setPeriodic(vertx, intervalMs, TimerDefine.PlayerFlushDb, roleId, id -> onTick());
// 一次性延迟
timerId = TracedTimer.setDelay(delayMs, TimerDefine.RpcFailbackRetry, id -> retry());
// 取消（兼容首次延迟≠间隔的 handoff 切换）
TracedTimer.cancel(timerId);
```

### 命名约定

- 枚举名采用 PascalCase（如 `PlayerFlushDb`），`toString()` 产出 `Timer/PlayerFlushDb`；
- 动态后缀（roleId / shardIndex 等）经 `define.spanName(suffix)` 拼接，产出 `Timer/任务名/后缀`；
- 「首次延迟≠间隔」场景：首次用 `setTimer` 首发 → 回调内 `setPeriodic` 接力，
  `cancel(id)` 自动切换取消真正的周期 id。

## 二、锁规范（`CoroutineLock`）

> 完整方案见 `docs/refactor/53-jdk-style-reentrant-async-readwrite-lock-plan.md`。
> 门面是 `org.playmore.common.concurrent.lock.CoroutineLock`；工厂 `CoroutineLocks.keyed()`。
> 旧阻塞式 `org.playmore.common.concurrent.CoroutineLock` / `CoroutineSync` 已删除。

### 规则

1. **互斥单元是 `(namespace, identity)`**，不是 PlayerActor、也不是枚举本身。
   `OwnerKind.PLAYER_ACTOR` 只描述 fencing/目录怎么解析，不放大锁粒度。
2. **虚拟线程 Actor**（`PlayerActor` 等）用句柄式 API，必须 try-with-resources：

```java
try (CoroutineLockHold h = CoroutineLocks.keyed().lockWrite(GameLockNamespace.PLAYER_ASSET, bagId)) {
    var quote = Future.await(marketClient.quote(itemId));
    apply(quote);
}
```

3. **EVENT_LOOP Actor** 禁止 `lockWrite` / `lockRead` /
   `CoroutineLockView.lock()`，只用 `lockWriteAsync` / `lockReadAsync` + `compose`。
   本发行版没有常驻的 EVENT_LOOP 业务 Actor；新增这类 Actor 时遵守这条。
4. **禁止**裸 `new ReentrantLock()` / 裸 `synchronized` 做业务互斥。JDK 锁等待会占住 Actor 调度。
5. 读多写少用 `lockRead`；默认禁止读升级写（`UPGRADE_FORBIDDEN`）。要改就一开始取写锁，
   或先放读再取写并重新校验。
6. `FencePolicy.STORE_ANCHORED` 是分片 failover 的存储 epoch fencing，不是业务 Mongo 行锁。
   不需要跨进程作废旧 fence 的域用 `ACTOR_EPOCH` 或 `NONE`。

### 决策树（要不要加锁）

| 场景 | 做法 |
|---|---|
| 同一 Actor mailbox 已串行、状态只被该 Actor 碰 | **不加锁** |
| 同进程跨 Actor / 虚拟执行域抢同一资源 | `lockWrite(ns, 更小的业务 identity)` |
| 读多写少快照 | `lockRead(ns, identity)` |
| EVENT_LOOP 持锁 | `lockWriteAsync(...).compose(h -> work.eventually(h::close))` |
| 跨进程重入 / owner 迁移 | Owner scope + permit + fencing（`OwnerLockScope`） |

### 编译期辅助

`SuspensionCheckProcessor` + `CoroutineLockCheck`（R2–R6）+ ArchUnit A1–A11：
EVENT_LOOP 禁止阻塞获取；`CoroutineLockHold` 不得逃逸；条带 `guard` 内禁止 `Future.await`。
句柄工厂用 `@SuppressWarnings("CoroutineLockHoldEscape")`。

`PermitInbox` 周期清扫登记 `TimerDefine.LockPermitInboxSweep`（`TraceMode.NONE`）。
锁子系统 queue-timeout 用 `vertx.setTimer`，不走 `TracedTimer`。

## 三、迁移状态（2026-09-03）

- Timer：入口级调用点已全部枚举化；锁子系统 queue-timeout 明确豁免 `TracedTimer`。
- 锁：R7 已删除 `AsyncKeyedLock*` 适配层与旧阻塞式 `CoroutineLock` / `CoroutineSync`；
  业务只走 `org.playmore.common.concurrent.lock.CoroutineLock`。
- chat 旧数据层（`SimpleCacheVO` / `ChatMsgShardingModel` / `AbsMajorVO` /
  `ChatMsgShardingCacheVO` / `BasePersistCache` 等 11 个类）已整体删除，
  持久化由归档 Actor 写入 `chat_msg`（append-only + TTL 索引），不再有锁内挂起点。
- 存量 `synchronized`（`ServiceDirectory`、`RpcInterceptorChain` 等低频初始化路径）暂未改造。
