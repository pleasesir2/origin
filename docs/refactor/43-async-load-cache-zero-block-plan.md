# 43 异步加载缓存：零额外线程池、零阻塞的 Vert.x 感知挂起方案

> 状态：**方案 v3（已按代码核实修订，功能全量实现，待落地确认）**
> 涉及模块：`api`（通用设施 + 发号器异步化）、`common`（指标枚举）、`game`（登录缓存）
> 关联规则：AGENTS.md §5（方案先行）、§2（Metrics 枚举收口）、§3（ArchUnit 上锁风格）
> 关联文档：`docs/vertx-thread-pool-sizing.md`、`docs/VIRTUAL_THREAD_SUSPENSION_DETECTION_REQUIREMENTS.md`
>
> **v3 修订摘要**：
> 1. `reviver`（`V → L` 复原器）**完整实现**，不再作为"可推迟简化项"：`get()` 内 double-check 命中正缓存即零 IO 短路；
>    修正 v2 骨架里 `sifter instanceof Reviver` 的类型错误写法，改为 Builder 独立配置项（§5.4/§5.5）。
>    并堵住其中的悬挂陷阱：**短路必须 `complete` 占位 promise**，否则已挂上来的等待方永久悬挂。
> 2. 超时对齐**填入实测配置**：begingame 走 `RpcGameService.Call`，接口级 `timeout=5000ms` / `retries=2`，
>    `call` 无方法级覆盖 → `LOAD_TIMEOUT` 定为 **2000ms**；附 `retries=2` 的幂等性分析（§12.6）。
> 3. Metrics API 按源码校对（`increment` / `cachedTimer` / `gauge` 的 `Metric` 重载均已存在），新增 `SHORT_CIRCUIT` 指标（§9）。
> 4. 单测补齐 reviver 4 个用例（含"短路不悬挂等待方"关键并发用例）与 `stats()` 透出（§11.1）。
>
> **v2 修订摘要**（v1 审查发现，均已核实源码）：
> 1. 🔴 **致命**：`PlayerIdGenerator.nextPlayerId` → `SegmentIdAllocator.next()` 是 `synchronized` + `Future.await`，放进 loader 会击穿零阻塞断言 → 新增**阶段一**：`SegmentIdAllocator.nextAsync()` 异步化（§6.1）。
> 2. 指标接口实为 `org.playmore.common.metrics.Metric`（非 `MetricName`），枚举位置在 `common/.../metrics/impl/`（§9）。
> 3. `AsyncLoadCache` 骨架补齐 metrics 埋点 + `name` 维度 + `get()` 内 double-check（§5.5）。
> 4. Guice 绑定表述修正为 JIT 绑定（`AutoBindModule` 只扫 `@AutoBind`，§12.3）。
> 5. 测试桩改手动 `Promise`（`succeededFuture` 无法验证去重，§11.1）。
> 6. 新增 ArchUnit 上锁规则禁止 `Cache.get(key, loader)` 回流（§10）。
> 7. 步骤编号与 `BeginGameHandler` 源码注释对齐（§2.1）。

---

## 1. TL;DR

1. **异步加载不需要任何额外线程池**。Mongo 两条通路（`MongoClient` / `MongoShardRouter.futureQuery`）均原生返回 Vert.x `Future`，IO 由 MongoDB 异步驱动（Netty）线程完成；loader 只做 `Future` 组合，等待方 `Future.await()` 感知挂起让出 TaskQueue 名额。**零新增线程、零阻塞**。
2. **通用设施**：`api` 新建 `AsyncLoadCache<K, V, L>` = 正缓存（Caffeine，LRU 归它，只用 `getIfPresent`/`put`）+ 在途去重（`ConcurrentHashMap`，瞬时标记）+ 沉淀器 `sifter: L → V`。
3. **前置改造**：`SegmentIdAllocator.nextAsync()` —— 现有 `next()` 的 `synchronized` + `await` 会在 loader 中造成真阻塞，必须先异步化。
4. **登录落地**：`AccountIdRoleCache` 把 begingame「查/建角色」迁入异步 loader，**老玩家重连命中零 IO**。

---

## 2. 背景与问题

### 2.1 现状链路（begingame，编号与源码注释一致）

`BeginGameHandler.response()`（`game/.../rpc/handler/login/BeginGameHandler.java`）在 `LoginActor`（`VIRTUAL_THREAD`，可多实例）上执行：

| 源码步骤 | 内容 | IO |
|---|---|---|
| 0 / 0.5 | 过载准入（`CircuitBreaker`）+ 网关可信确认态比对 | 零 IO |
| 1 | 校验 token（Redis `Future.await`） | Redis 1 次 |
| 2 | 校验区服（`zoneId == serverConfig.getServerId()`） | 零 IO |
| **3** | **查 / 建角色**（`findOne(role by accountId)` → 无则 `nextPlayerId` + `insert`，冲突重查） | **Mongo 1~2 次** |
| 4 | 激活 PlayerActor（`activation.activate(playerId, channelId, roleDoc, newRole)`） | 视命中 |
| 5 | 更新 `lastLoginTime`（fire-and-forget）+ 回包 | Mongo 1 次（异步） |

**本方案只改第 3 步**，并把第 4 步的 `roleDoc` 入参改为缓存返回的 `knownDoc`（可能为 null）。

### 2.2 三个层次的问题

| 层次 | 问题 | 影响 |
|---|---|---|
| 性能 | 每次登录都 `findOne(role by accountId)` 一次 DB 往返 | 老玩家重连本可零 IO |
| 正确性 | 若简单用 Caffeine 同步 `get(key, loader)` 缓存 `roleDoc` | ① 缓存旧文档 → 冷加载 `knownDoc` 回退旧档；② loader 锁 park 同 key 并发 |
| 线程安全 | 同步 `cache.get(id, loader)` 且 loader 内 `CF.get` | **双重阻塞**：非感知阻塞占 TaskQueue 名额 + 同 key 并发 park |

### 2.3 关键事实（均已读源码核实）

| 事实 | 出处 | 对方案的影响 |
|---|---|---|
| 重连时 `roleDoc` 完全不用（`ensureActive` 先 `touch` 命中即返回） | `AbstractActorActivator.ensureActive` | 只需缓存 `accountId → playerId` |
| `knownDoc == null` 时 `loadSnapshot` 内部 `findOne(_id)` 查最新档 | `PlayerActivationService.loadSnapshot:215` | 缓存命中传 null 语义不变 |
| `deployIfAbsent` 已是「在途 Future 去重 + double-check」正确范式 | `AbstractActorActivator:88` | 本方案泛化该模式，并**照抄 double-check** |
| `Future.timeout(long, TimeUnit)` 可用 | `RpcFanOut:102`、`HotfixActor:272` | `loadTimeout` 实现可行 |
| `MetricsManager` 已有全套 `Metric` 重载（counter/timer/gauge/increment/summary） | `MetricsManager:93-126` | 指标直接传枚举，无需新增重载 |
| 指标契约接口是 `org.playmore.common.metrics.Metric`（默认方法 `metricName()`） | `common/.../metrics/Metric.java` | 枚举实现 `Metric`，放 `common/.../metrics/impl/` |
| `ServerConfig` 由 `@Provides @Singleton provideServerConfig()` 提供 | `GameModule:79-85` | **构造注入安全**（单例、已 `loadFromConfig`） |
| `AutoBindModule` 只扫描 `@AutoBind` 注解类 | `AutoBindModule:59` | 新类靠 Guice **JIT 绑定**（`@Singleton` + `@Inject`），非 AutoBind |
| **`SegmentIdAllocator.next()` 是 `synchronized` + `Future.await`** | `SegmentIdAllocator:59,74` | 🔴 **不能直接放进 loader**，见 §3.3 / §6.1 |
| Caffeine 已在 `api` classpath | `api/pom.xml` | 零新依赖 |
| 全仓无「删角色」功能 | 全仓搜索 | `accountId → playerId` 不可变，长 TTL 安全 |

---

## 3. 核心结论：零额外线程池 + loader 执行契约

### 3.1 三个疑问的直接回答

**Q1：异步加载是否要用额外线程池？**
不用。loader 只发起并组合 `io.vertx.core.Future`，IO 由 MongoDB 异步驱动的 Netty 线程完成；等待方 `Future.await()` 是 Vert.x 感知挂起（park 虚拟线程、让出 TaskQueue 名额）。线程只来自既有三处，无一新建。

**Q2："用 Mongo 异步链式调用减少线程池线程数"？**
方向对，但可更彻底——根本不引入池。把"阻塞等应答"（`CF.get` / Caffeine loader 锁 / `SegmentIdAllocator` 的 `synchronized+await`）换成"`Future` 链式 + `Future.await` 感知挂起"，池规模恒为 0。

**Q3：Caffeine 的 `get(key, loader)` 会锁/park 吗？**
会，但本方案**不调用它**。对 Caffeine 只保留无锁的 `getIfPresent` / `put`；加载路径由自建 `CHM.putIfAbsent`（CAS，无 park）接管，唯一等待点是 `Future.await`。

### 3.2 与 Caffeine `AsyncCache` 对比（为什么不用它）

| 维度 | Caffeine `AsyncCache` | 本方案 `AsyncLoadCache` |
|---|---|---|
| 执行模型 | loader 提交到 `Executor`（额外线程池），**在池线程上阻塞**等 DB | loader 在**当前调用线程内联执行**（只派发异步请求，立即返回） |
| 值类型 | 绑定 `CompletableFuture<V>` | 全程 `io.vertx.core.Future<L>`，零转换 |
| 在途表达 | 在途 future 混进缓存主体，淘汰在途条目语义别扭 | 在途表独立于缓存，瞬时自清 |
| 命中值语义 | 单一 `V`，表达不了「在途传完整 doc、沉淀只存 playerId」 | 三泛型 `K/V/L` + `sifter` 投影 |
| 感知挂起 | `CompletableFuture` 还得转回 Vert.x `Future` 才能 `await` | 原生 `Future`，直接 `await` |

### 3.3 loader 执行契约（强制，v2 新增）

> **loader 及其 `compose`/`map` 回调链中，禁止出现任何阻塞调用**，包括：
> `Future.await(...)`、`CompletableFuture.get(...)`、`CountDownLatch.await`、`Thread.sleep`、
> **以及内部含上述调用的方法**（如现有 `SegmentIdAllocator.next()` / `PlayerIdGenerator.nextPlayerId()`）。

**为什么是硬契约**：`loader` 返回的 `Future` 的后续回调运行在「Future 完成时的 context」上，而非原调用线程。两个后果：

1. **上下文不保证**：从 LoginActor 调用时回调在 VirtualThreadContext 上（`await` 合法）；但通用设施一旦被非虚拟线程调用方复用，`Future.await` 直接抛异常。设施不能有隐含前提。
2. **`synchronized` 内挂起 = 真阻塞**：`SegmentIdAllocator.next()` 段耗尽时**持 monitor 挂起**，其它虚拟线程在 monitor 上是**非感知阻塞**——与我们要消灭的 Caffeine loader 锁完全同性质。绕开 Caffeine 的锁却在发号器踩回去，方案价值归零。

**落实手段**：① §6.1 先把发号器异步化；② §10 加 ArchUnit 规则拦截回流。

### 3.4 三种等待形态对比

| 形态 | 代码 | 感知挂起 | 占 TaskQueue 名额 |
|---|---|---|---|
| 正确 ✅ | `Future.await(future)`（在虚拟线程 Actor 上） | 是 | **否（让出）** |
| 错误 ❌ | `completableFuture.get(5s)` | 否 | **是（占住）** |
| 错误 ❌ | Caffeine `cache.get(k, loader)` 内部 park | 否 | **是（占住）** |
| 错误 ❌ | `synchronized { Future.await(...) }`（持锁挂起） | 自身是，**但阻塞竞争者** | 竞争者占住 |

> 后果（`MongoDbActor` 既有注释已言明）：`LoginActor` / `ChatDataActor` 是单队列消息模型，一次非感知阻塞会**堵死同队后续所有消息**。

### 3.5 线程全景

- **LoginActor 虚拟线程**：执行 handler，遇 `Future.await` 挂起让位。
- **Mongo 驱动 Netty 线程**：真实执行 socket IO，完成时回调 `Future`。
- **Vert.x 事件循环 / VirtualThreadContext**：调度 `Future` 回调、`onComplete` 沉淀动作。

新增线程：**0**。

---

## 4. 设计目标

| 维度 | 目标 |
|---|---|
| 性能极好 | 命中仅一次 CHM 读；miss 零阻塞、同 key 并发一次 DB 往返；无锁等待、无额外线程；`reviver` 短路兜住竞态窗口避免重查 |
| 扩展性极好 | 三泛型 + 可插拔 `loader`/`sifter`/`reviver`/`Cache` 规格 + `name` 维度；登录与后续查库回填场景复用 |
| 功能齐全 | 命中/miss/回填/在途去重/**reviver 零 IO 短路**/失败重试/同步异常防泄漏/null 不沉淀/超时/过期/容量/淘汰回调/失效/指标（含短路计数）/`stats()`/诊断快照/ArchUnit 上锁 |

---

## 5. 通用设施：`AsyncLoadCache<K, V, L>`（api 模块）

包路径：`org.playmore.api.cache.AsyncLoadCache`

### 5.1 三泛型语义

| 泛型 | 含义 | 登录场景 | 同型文档场景 |
|---|---|---|---|
| `K` | 缓存键 | `Long accountId` | `Object docId` |
| `L` | 加载结果（等待方拿到的东西） | `RoleResolve{playerId, knownDoc, newRole}` | `JsonObject` |
| `V` | 沉淀值（正缓存值） | `Long playerId` | `JsonObject`（同型，sifter=identity） |

**为什么分 `L`/`V`**：登录在途要传完整 doc（给 `activate` 作 `knownDoc` 免二次查询），沉淀只存 playerId（存 doc 会旧档回退）。单类型缓存无法同时表达。

### 5.2 两个结构、两种职责（LRU 归属澄清）

| 结构 | 角色 | 生命周期 | 需要 LRU |
|---|---|---|---|
| Caffeine `Cache<K, V>` | **正缓存**（长期沉淀值） | 长期，受 `maximumSize` + `expireAfterWrite` 约束 | ✅ **有，且没丢** |
| `ConcurrentHashMap<K, Future<L>>` | **在途加载标记表** | **瞬时**：miss 占位 → 完成即移除 | ❌ 不需要 |

`CHM` 不是缓存：任一时刻大小 = **此刻正在查库的 key 数**（受并发在途请求数限制），成功/失败/超时都 `remove`，从不滞留 → 对瞬时表做 LRU 无意义。正缓存 LRU 完整保留。

### 5.3 只用 `getIfPresent` / `put`

| Caffeine API | 锁/park | 本方案 |
|---|---|---|
| `getIfPresent(key)` | 否（并发哈希读） | ✅ 命中快速路径 + `get()` 内 double-check |
| `put(key, v)` | 否（并发哈希写） | ✅ 沉淀 |
| `get(key, loader)` | **是**（同 key 并发 park） | ❌ **禁用**（§10 ArchUnit 上锁） |

### 5.4 API

```java
public V getIfPresent(K key);      // 零锁读正缓存（null=未命中）
public Future<L> get(K key);       // 在途去重加载（内含 reviver 短路 double-check）
public void invalidate(K key);
public void invalidateAll();
public int size();
public int inFlightSize();
public Map<K, V> snapshot();       // 诊断只读副本
public CacheStats stats();         // Caffeine 命中统计透出（需 recordStats()）
```

**`reviver`（可选配置，v3 完整实现）**：`Function<V, L>`，把已沉淀的 `V` 复原成 `L`。
提供后 `get()` 在占位后的 double-check 命中正缓存时可**零 IO 短路**（不发起 loader）；
未提供时 double-check 只能继续加载（无法从投影反推 `L`）。

- 登录场景：`pid -> new RoleResolve(pid, null, false)`（命中即老玩家，knownDoc 交由 `loadSnapshot` 按 `_id` 查最新档）
- 同型场景：`v -> v`（`V == L`，identity）

> ⚠️ **短路必须 `complete` 占位 promise，不能绕过它返回新 Future**：`putIfAbsent` 成功后，
> 其它线程可能已通过 `inFlight.get(key)` 拿到该 promise 的 future 并在 `await`。
> 若短路时只 `remove` 占位、另造一个 `succeededFuture` 返回，那些等待方将**永久悬挂**。
> 实现见 §5.5 `get()` 的 `if (reviver != null)` 分支：`inFlight.remove` → `promise.complete(revived)` → 返回 `placeholder`。

### 5.5 完整实现骨架（v3：reviver 短路 + metrics + name，全部实现无简化）

```java
package org.playmore.api.cache;

import com.github.benmanes.caffeine.cache.Cache;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.CacheMetric;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * 通用异步加载缓存：零额外线程池、零阻塞。
 *
 * <p><b>结构</b>：
 * <ul>
 *   <li><b>正缓存</b> {@code Cache<K,V>}：长期沉淀值，LRU/容量/过期由 Caffeine 承担，
 *       <b>只用 getIfPresent/put</b>（零锁），绝不调用 {@code get(key, loader)}（其加载路径会 park 并发者）。</li>
 *   <li><b>在途去重</b> {@code ConcurrentHashMap<K,Future<L>>}：瞬时标记，同 key 并发只加载一次，完成即移除。</li>
 *   <li><b>沉淀器</b> {@code sifter: L -> V}：加载结果投影为可长期缓存的值，返回 null 表示不沉淀。</li>
 *   <li><b>复原器</b> {@code reviver: V -> L}（可选）：从沉淀值复原加载结果，用于占位后 double-check 零 IO 短路。</li>
 * </ul>
 *
 * <p><b>loader 契约（强制）</b>：loader 及其 compose/map 回调链中禁止任何阻塞调用
 * （{@code Future.await} / {@code CompletableFuture.get} / {@code Thread.sleep} /
 * 内部含上述调用的方法，如未异步化的号段发号器）。原因见 doc §3.3：
 * 回调运行在「Future 完成时的 context」而非原调用线程，阻塞会破坏感知挂起语义。
 *
 * @param <K> 键
 * @param <V> 沉淀值（正缓存值）
 * @param <L> 加载结果（等待方拿到的值）
 */
@Log4j2
public final class AsyncLoadCache<K, V, L> {

    private static final String TAG_CACHE = "cache";

    private final String name;                       // 指标/日志维度，区分多实例
    private final Cache<K, V> cache;
    private final ConcurrentHashMap<K, Future<L>> inFlight = new ConcurrentHashMap<>();
    private final Function<K, Future<L>> loader;
    private final Function<L, V> sifter;
    private final Function<V, L> reviver;            // 可选，null = 不支持短路
    private final Duration loadTimeout;

    private AsyncLoadCache(Builder<K, V, L> b) {
        this.name = b.name;
        this.cache = b.cache;
        this.loader = b.loader;
        this.sifter = b.sifter;
        this.reviver = b.reviver;
        this.loadTimeout = b.loadTimeout;
        // 在途规模 gauge（弱引用持有本实例，随实例生命周期）
        MetricsManager.gauge(CacheMetric.INFLIGHT_SIZE, this,
                c -> c.inFlight.size(), TAG_CACHE, name);
    }

    /** 零锁读正缓存（null = 未命中）；同时记录命中/未命中指标。 */
    public V getIfPresent(K key) {
        V v = cache.getIfPresent(key);
        MetricsManager.increment(v != null ? CacheMetric.HIT_COUNT : CacheMetric.MISS_COUNT,
                TAG_CACHE, name);
        return v;
    }

    /**
     * 在途去重加载：未命中发起 loader，同 key 并发复用同一 Future。
     * <p>全程无锁等待；等待方拿到 Future 后 {@code Future.await()} 感知挂起。
     */
    public Future<L> get(K key) {
        Future<L> prev = inFlight.get(key);
        if (prev != null) {
            return prev;                                    // 已有在途，复用
        }

        Promise<L> promise = Promise.promise();
        Future<L> placeholder = promise.future();
        prev = inFlight.putIfAbsent(key, placeholder);      // CAS 占位，无 park
        if (prev != null) {
            return prev;
        }

        // ---- double-check（照抄 AbstractActorActivator.deployIfAbsent 范式）----
        // 首次读与占位之间，可能已有别的加载完成并沉淀；有 reviver 时可零 IO 短路。
        if (reviver != null) {
            V settled = cache.getIfPresent(key);
            if (settled != null) {
                L revived;
                try {
                    revived = reviver.apply(settled);
                } catch (Throwable t) {                     // 复原失败 → 退化为正常加载
                    log.warn("[{}] reviver 复原失败，退化为加载, key: {}", name, key, t);
                    return startLoad(key, promise);
                }
                inFlight.remove(key);
                // ★ 必须 complete 占位 promise：占位期间可能已有等待方挂到它上面，
                //   若另造 Future 返回，等待方将永久悬挂。
                promise.complete(revived);
                MetricsManager.increment(CacheMetric.SHORT_CIRCUIT, TAG_CACHE, name);
                return placeholder;
            }
        }

        return startLoad(key, promise);
    }

    /** 发起加载并接管占位 promise 的完成/清理。 */
    private Future<L> startLoad(K key, Promise<L> promise) {
        final Future<L> load;
        final long startNanos = System.nanoTime();
        try {
            load = loader.apply(key);                       // 内联执行，立即返回 Future
        } catch (Throwable t) {
            // 同步异常：必须清在途 + fail，否则在途泄漏 + 等待方永久挂起
            inFlight.remove(key);
            MetricsManager.increment(CacheMetric.LOAD_FAILURE, TAG_CACHE, name);
            promise.fail(t);
            return promise.future();
        }

        Future<L> guarded = (loadTimeout != null)
                ? load.timeout(loadTimeout.toMillis(), TimeUnit.MILLISECONDS)
                : load;

        guarded.onComplete(ar -> {
            if (ar.succeeded()) {
                try {
                    V v = sifter.apply(ar.result());
                    if (v != null) {
                        cache.put(key, v);                  // 先沉淀（缩小冗余加载窗口）
                    }
                } catch (Throwable t) {
                    log.warn("[{}] sifter 沉淀失败（不影响本次返回）, key: {}", name, key, t);
                }
            }
            inFlight.remove(key);                            // 成功/失败/超时都移除 → 可重试
            MetricsManager.increment(
                    ar.succeeded() ? CacheMetric.LOAD_SUCCESS : CacheMetric.LOAD_FAILURE,
                    TAG_CACHE, name);
            MetricsManager.cachedTimer(CacheMetric.LOAD_DURATION, TAG_CACHE, name)
                    .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
            if (ar.succeeded()) {
                promise.complete(ar.result());
            } else {
                promise.fail(ar.cause());
            }
        });
        return promise.future();
    }

    public void invalidate(K key)  { cache.invalidate(key); }
    public void invalidateAll()    { cache.invalidateAll(); }
    public int size()              { return (int) cache.estimatedSize(); }
    public int inFlightSize()      { return inFlight.size(); }
    public Map<K, V> snapshot()    { return new HashMap<>(cache.asMap()); }
    /** Caffeine 命中统计透出（需 builder 侧 recordStats()）。 */
    public com.github.benmanes.caffeine.cache.stats.CacheStats stats() { return cache.stats(); }

    public static <K, V, L> Builder<K, V, L> builder() { return new Builder<>(); }

    public static final class Builder<K, V, L> {
        private String name = "unnamed";
        private Cache<K, V> cache;
        private Function<K, Future<L>> loader;
        private Function<L, V> sifter = l -> null;   // 默认不沉淀
        private Function<V, L> reviver;              // 默认不支持短路
        private Duration loadTimeout;

        public Builder<K, V, L> name(String name)                      { this.name = name; return this; }
        public Builder<K, V, L> cache(Cache<K, V> cache)               { this.cache = cache; return this; }
        public Builder<K, V, L> loader(Function<K, Future<L>> loader)  { this.loader = loader; return this; }
        public Builder<K, V, L> sifter(Function<L, V> sifter)          { this.sifter = sifter; return this; }
        public Builder<K, V, L> reviver(Function<V, L> reviver)        { this.reviver = reviver; return this; }
        public Builder<K, V, L> loadTimeout(Duration t)                { this.loadTimeout = t; return this; }

        public AsyncLoadCache<K, V, L> build() {
            if (cache == null || loader == null) {
                throw new IllegalStateException("cache 与 loader 必填");
            }
            return new AsyncLoadCache<>(this);
        }
    }
}
```

> **Metrics API 校对**：`increment(Metric, String...)`（`MetricsManager:121`）与
> `cachedTimer(Metric, String...)`（`MetricsManager:101`）、`gauge(Metric, T, ToDoubleFunction, String...)`
> （`MetricsManager:109`）均已存在，**无需新增重载**。耗时统一用 `cachedTimer(...).record(nanos, NANOSECONDS)`。

### 5.6 时序

**路径 A：命中正缓存（老玩家重连，最高频）**

调用方 `resolve()` 的 `getIfPresent` 直接命中 → `Future.succeededFuture(...)`。
**零 IO、零锁、零挂起、零 Promise 分配。**

**路径 B：同 key 并发 miss（新玩家 / 冷启动首登）**

1. #1 `inFlight.putIfAbsent` 获胜 → double-check 正缓存仍 miss → 内联调 `loader(accountId)`
   （`findOne` → 需要则 `nextAsync` 发号 + `insert` + 冲突重查，**全程 Future 链**）→ 立即拿到 `Future` → `Future.await` 挂起让位。
2. #2 `putIfAbsent` 返回 #1 的占位 `Future` → 立即 `Future.await` 挂起让位。
3. Mongo 完成 → `onComplete`：`sifter` 沉淀 playerId → 移除在途 → `promise.complete`。
4. #1/#2 虚拟线程被唤醒，各自拿到同一 `RoleResolve`。**全程一次 DB 往返，零锁等待。**

**路径 C：reviver 短路（竞态窗口）**

调用方快速路径 miss，但在 `putIfAbsent` 占位**之后**发现正缓存已被别的加载沉淀
→ `reviver` 复原出 `L` → `inFlight.remove` + **`promise.complete(revived)`**（唤醒可能已挂上来的等待方）
→ 返回占位 future。**零 IO，且不悬挂任何等待方。**

### 5.7 关键设计决策

| 决策 | 理由 |
|---|---|
| `get` 返回 `Future<L>` 而非 `Future<V>` | 等待方需要完整 `L`（含 doc）；`V` 是投影，无法反推（故需 `reviver`） |
| 命中快速路径由**调用方**组合（`getIfPresent` 先行） | 命中语义领域相关（登录=knownDoc 传 null；chat=直接返回 doc）；且省掉 Promise 创建与 CHM put/remove |
| `reviver` 作为可选增强，`get()` 内 double-check 短路 | 兜住「快速路径 miss → 占位期间别人刚沉淀完」的竞态，避免多余一次查库 |
| 短路时 `complete` 占位 promise（而非另造 Future） | 占位期间可能已有等待方挂到该 promise，绕过会导致**永久悬挂** |
| 失败清在途、不沉淀 | 天然支持重试；避免缓存错误结果 |
| 先 `cache.put` 后 `inFlight.remove` | 缩小「移除在途但未沉淀」的冗余加载窗口 |
| 同步异常 try/catch 清在途 | 堵住「loader 同步抛异常 → 在途泄漏 + 等待方悬挂」 |
| `reviver` 抛异常时退化为正常加载 | 复原器故障不应导致请求失败 |
| loader 禁止阻塞（硬契约 + ArchUnit） | 见 §3.3；否则设施价值归零 |

---

## 6. 前置改造（阶段一）：`SegmentIdAllocator` 异步化

### 6.1 问题与修法

**现状**（`api/.../db/SegmentIdAllocator.java`）：

```java
public synchronized long next() {                     // ← 持 monitor
    if (currentId > currentMax) fetchNextSegment();
    return currentId++;
}
private void fetchNextSegment() {
    JsonObject doc = Future.await(client.findOneAndUpdateWithOptions(...)); // ← 持锁挂起
}
```

段耗尽时**持 monitor 挂起**：其它并发调用者在 monitor 上非感知阻塞（占 TaskQueue 名额）。放进 loader 更糟——回调 context 不保证是虚拟线程，`await` 可能直接抛异常。

**新增异步 API**（保留原 `next()` 供既有阻塞调用方，标注 `@Deprecated` 引导迁移）：

```java
/** 在途段领取 Future（同一时刻最多一个领取动作在飞，替代 synchronized 的段领取临界区）。 */
private volatile Future<Void> fetching;
private final Object fetchLock = new Object();   // 只保护「本地计数器读写 + 是否发起领取」，不含 await

/**
 * 异步分配下一个 id（零阻塞，可在任意线程/回调链中调用）。
 * <p>本地段未耗尽时直接返回已完成 Future（零 IO）；耗尽时挂到在途领取 Future 上。
 */
public Future<Long> nextAsync() {
    synchronized (fetchLock) {                    // 纯内存临界区（纳秒级，绝不含挂起）
        if (currentId <= currentMax) {
            return Future.succeededFuture(currentId++);
        }
        if (fetching == null) {
            fetching = doFetchSegment().onComplete(ar -> {
                synchronized (fetchLock) { fetching = null; }
            });
        }
        Future<Void> inFlight = fetching;
        // 领取完成后递归取号（此时本地段已刷新；极端并发下可能再次耗尽 → 递归重试）
        return inFlight.compose(v -> nextAsync());
    }
}

private Future<Void> doFetchSegment() {
    JsonObject query = new JsonObject().put("_id", counterKey);
    JsonObject update = new JsonObject().put("$inc", new JsonObject().put("seq", step));
    UpdateOptions options = new UpdateOptions().setUpsert(true).setReturningNewDocument(true);
    return client.findOneAndUpdateWithOptions(collection, query, update, new FindOptions(), options)
            .map(doc -> {
                long newMax = doc == null ? step : doc.getLong("seq", step);
                synchronized (fetchLock) {
                    this.currentMax = newMax;
                    this.currentId = newMax - step + 1;
                }
                log.info("领取号段, counter: {}, range: [{}, {}]", counterKey, currentId, currentMax);
                return null;
            });
}
```

**要点**：
- `synchronized` 块内**只有纯内存操作**（纳秒级），挂起发生在块外的 `Future` 链上 → 无持锁挂起。
- 在途领取 Future 去重：同一时刻只有一次 `findOneAndUpdate`，与原 `synchronized` 的语义等价。
- `compose(v -> nextAsync())` 递归重试兜底「领取完成后又被并发耗尽」的极端情况（步长 500，实际概率极低）。

**`PlayerIdGenerator` 相应新增**：

```java
/** 异步生成 playerId（零阻塞，可在 Future 回调链中调用）。 */
public Future<Long> nextPlayerIdAsync(int zoneId) {
    return allocator.nextAsync().map(seq -> {
        long playerId = zoneId * ZONE_FACTOR + seq;
        log.info("生成 playerId, zoneId: {}, seq: {}, playerId: {}", zoneId, seq, playerId);
        return playerId;
    });
}
```

### 6.2 附带收益
- `chat` 的 `ChatDataActor`（`msgIdAllocator` / `roomIdAllocator`）也可迁到 `nextAsync()`，消除聊天链路的持锁挂起（阶段四一并处理，非必须）。
- 旧 `next()` 保留（不破坏现有调用方），加 Javadoc 指明「含持锁挂起，勿在 Future 回调链中调用」。

---

## 7. 登录缓存（阶段二）：`AccountIdRoleCache`（game 模块）

包路径：`org.playmore.game.server.login.AccountIdRoleCache`（`@Singleton`，Guice 单例 → 多 LoginActor 实例共享）

### 7.1 完整实现

```java
package org.playmore.game.server.login;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.cache.AsyncLoadCache;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.exception.GameError;
import org.playmore.api.exception.GameException;
import org.playmore.game.domain.db.dao.ServerConfig;

import java.time.Duration;

/**
 * 登录「查/建角色」异步缓存。
 * <p>正缓存：accountId → playerId（不可变映射，长 TTL）；在途结果：完整 RoleResolve（含 doc）。
 * <p>命中 → 零 IO 返回（knownDoc=null，冷加载时由 loadSnapshot 按 _id 查最新档）；
 * miss → 在途去重 + 异步 findOne / 创角 / 冲突重查，成功后只沉淀 playerId。
 * <p><b>零阻塞</b>：loader 全程 Future 链，发号走 {@code nextPlayerIdAsync}（见 doc §6.1）。
 */
@Singleton
@Log4j2
public class AccountIdRoleCache {

    private static final String CACHE_NAME = "login.account_role";
    private static final String COLL_ROLE = "role";
    private static final long MAX_SIZE = 100_000L;
    private static final Duration TTL = Duration.ofHours(24);
    /** 加载超时：必须显著小于 begingame 的 RPC 治理超时 5000ms，见 §12.6 实测依据。 */
    private static final Duration LOAD_TIMEOUT = Duration.ofMillis(2000);

    /** 加载结果：playerId + 可选已知档 + 是否新角色。 */
    public record RoleResolve(long playerId, JsonObject knownDoc, boolean newRole) {}

    private final AsyncLoadCache<Long, Long, RoleResolve> cache;

    @Inject
    public AccountIdRoleCache(MongoManagerComponent mongo, PlayerIdGenerator idGen, ServerConfig config) {
        this.cache = AsyncLoadCache.<Long, Long, RoleResolve>builder()
                .name(CACHE_NAME)
                .cache(Caffeine.newBuilder()
                        .maximumSize(MAX_SIZE)
                        .expireAfterWrite(TTL)
                        .recordStats()
                        .build())
                .loader(accountId -> resolveFromDb(mongo, idGen, config, accountId))
                .sifter(RoleResolve::playerId)          // 只沉淀 playerId，绝不缓存 doc
                // 复原器：命中即老玩家 → knownDoc 传 null，由 loadSnapshot 按 _id 查最新档；
                // 供 get() 内 double-check 零 IO 短路（覆盖快速路径与占位之间的竞态窗口）。
                .reviver(pid -> new RoleResolve(pid, null, false))
                .loadTimeout(LOAD_TIMEOUT)
                .build();
    }

    /** 解析角色：命中零 IO；miss 在途去重 + 异步查/建。 */
    public Future<RoleResolve> resolve(long accountId) {
        Long pid = cache.getIfPresent(accountId);        // 快速路径：零 IO
        if (pid != null) {
            return Future.succeededFuture(new RoleResolve(pid, null, false));
        }
        return cache.get(accountId);                     // 慢路径：在途去重 + 异步加载
    }

    /** 预留：未来删角色 / 合服迁移。 */
    public void invalidate(long accountId) { cache.invalidate(accountId); }

    /** loader：全程 Future 链，无任何阻塞调用（遵守 §3.3 契约）。 */
    private static Future<RoleResolve> resolveFromDb(
            MongoManagerComponent mongo, PlayerIdGenerator idGen, ServerConfig config, long accountId) {
        JsonObject q = new JsonObject().put("accountId", accountId);
        var client = mongo.getDefaultClient();
        return client.findOne(COLL_ROLE, q, null).compose(roleDoc -> {
            if (roleDoc != null) {
                return Future.succeededFuture(new RoleResolve(roleDoc.getLong("_id"), roleDoc, false));
            }
            if (config.isForbidCreateRole()) {           // 运行期读取，GM 开关动态生效
                return Future.failedFuture(
                        new GameException(GameError.CREATE_ROLE_FORBIDDEN, "accountId:", accountId));
            }
            // ★ 异步发号（禁止用阻塞的 nextPlayerId，见 §6.1）
            return idGen.nextPlayerIdAsync(config.getServerId()).compose(playerId -> {
                JsonObject newDoc = new JsonObject()
                        .put("_id", playerId)
                        .put("accountId", accountId)
                        .put("zoneId", config.getServerId())
                        .put("createTime", System.currentTimeMillis());
                return client.insert(COLL_ROLE, newDoc)
                        .map(ignored -> new RoleResolve(playerId, newDoc, true))
                        .recover(err -> {               // 并发创角兜底：accountId 唯一冲突 → 重查
                            log.warn("创角插入冲突, 重查, accountId: {}, err: {}", accountId, err.getMessage());
                            return client.findOne(COLL_ROLE, q, null).compose(existing ->
                                    existing == null
                                            ? Future.failedFuture(new GameException(GameError.LOGIN_FAIL, "创角失败"))
                                            : Future.succeededFuture(new RoleResolve(
                                                    existing.getLong("_id"), existing, false)));
                        });
            });
        });
    }
}
```

> **注**：`config.getServerId()` 替代原 handler 的 `zoneId` 参数——第 2 步已校验 `zoneId == serverConfig.getServerId()`，两者等价且更内聚。

### 7.2 `BeginGameHandler` 第 3 步改动

```java
// ===== 删除（原第 3 步）=====
JsonObject roleQuery = new JsonObject().put("accountId", accountId);
JsonObject roleDoc = Future.await(client.findOne(COLL_ROLE, roleQuery, null));
boolean newRole = false;
long playerId;
if (roleDoc != null) { playerId = roleDoc.getLong("_id"); }
else { ...forbidCreateRole 检查 / nextPlayerId / insert / 冲突重查... }

// ===== 替换为 =====
// 3. 查 / 建角色（异步加载缓存：命中零 IO；miss 在途去重 + 异步查库/创角）
AccountIdRoleCache roleCache = AppContext.getBean(AccountIdRoleCache.class);
AccountIdRoleCache.RoleResolve rr = Future.await(roleCache.resolve(accountId));
long playerId = rr.playerId();
boolean newRole = rr.newRole();

// 4. 激活（knownDoc 命中时为 null → loadSnapshot 内部 findOne(_id) 查最新档）
Boolean active = Future.await(activation.activate(playerId, packet.getChannelId(), rr.knownDoc(), newRole));
```

**同步清理**：删 `PlayerIdGenerator idGen = AppContext.getBean(...)` 行与 import（仅第 3 步用）；**保留** `client` / `COLL_ROLE`（第 5 步 `updateCollection` 用）、`serverConfig`（第 2 步用）、`mongo`（取 client 用）。

### 7.3 多实例正确性

- **同 JVM 多 LoginActor**：共享 `@Singleton` 缓存 → 在途去重跨实例生效，同账号并发登录只查/建一次。
- **跨 JVM 集群**：`role.accountId` 唯一索引 + loader 内插入冲突重查，与现状一致。
- **`newRole` 语义微变**：同 JVM 并发双登录同一新账号，由「冲突方 false」变「共享在途结果 true」。无害：`dealAfterCreateRole` 由 `activate` 自身在途去重守卫（第二个 `activate` 走 `touch` 命中不重入），客户端幂等。（§9.3）

---

## 9. Metrics（v2 修正：接口名与位置）

新建 `common/src/main/java/org/playmore/common/metrics/impl/CacheMetric.java`（与 `TracingMetric` 同目录，实现 `org.playmore.common.metrics.Metric`）：

```java
package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/** 异步加载缓存域指标（tag: cache=缓存名）。 */
public enum CacheMetric implements Metric {
    HIT_COUNT("cache.hit.count"),
    MISS_COUNT("cache.miss.count"),
    LOAD_SUCCESS("cache.load.success"),
    LOAD_FAILURE("cache.load.failure"),
    LOAD_DURATION("cache.load.duration"),
    INFLIGHT_SIZE("cache.inflight.size"),
    /** 占位后 double-check 命中正缓存、经 reviver 零 IO 短路的次数（竞态窗口观测）。 */
    SHORT_CIRCUIT("cache.short.circuit"),
    ;

    private final String metricName;

    CacheMetric(String metricName) { this.metricName = metricName; }

    @Override
    public String metricName() { return metricName; }
}
```

- 放 `common`（不是 `api`）：`Metric` 接口在 `common`，现有全部域枚举（`TracingMetric` 等）也在 `common/.../metrics/impl/`，保持一致。`api` 依赖 `common`，引用无碍。
- **统一带 `cache=<name>` tag**，避免多实例指标混淆（`AsyncLoadCache.name` 提供）。
- `MetricsManager` 已有全套 `Metric` 重载（`MetricsManager:93-126`），**无需新增重载**。
- Caffeine `recordStats()` 与自定义指标互补；如需上报 Caffeine 内建统计，可另接 `CaffeineCacheMetrics.monitor(registry, cache, name)`（Micrometer 自带，非必须）。

---

## 10. ArchUnit 上锁（v2 新增，AGENTS.md §3 风格）

新增 `CacheUsageArchTest`（放 `api` 或聚合测试模块），两条规则：

| 规则 | 断言 | 防的回流 |
|---|---|---|
| R1 | 除 `AsyncLoadCache` 自身外，任何类不得调用 `com.github.benmanes.caffeine.cache.Cache.get(Object, Function)` / `LoadingCache.get(Object)` | 同步加载锁 park 回流 |
| R2 | `org.playmore.api.cache` 包内不得出现 `CompletableFuture` / `CountDownLatch` / `Thread.sleep` 引用 | 非感知阻塞回流 |

> R1 用 ArchUnit 的 `callMethodWhere` 目标匹配实现；**必须带「扫到 0 个类即失败」的非空断言兜底**（AGENTS.md §3：ArchUnit 版本不可降到 1.4 以下，否则规则空跑假绿）。
> loader 内禁止阻塞（§3.3）无法被 ArchUnit 完全静态证明（跨方法传递），R2 只守设施包自身；业务 loader 的合规靠 Code Review + §11 单测（在事件循环线程上跑 loader 的负向测试）。

---

## 11. 测试计划

### 11.1 单测 `AsyncLoadCacheTest`（v2 修正：桩用手动 Promise）

> **关键**：验证「同 key 并发去重」**必须用手动 `Promise`**——若 loader 返回 `Future.succeededFuture`，首次调用会同步完成并立即移除在途，第二次请求就不会复用，测试假绿。

| 用例 | 桩 | 断言 |
|---|---|---|
| 命中零加载 | 预 `put` | `getIfPresent` 命中，loader 调用数 0 |
| miss 回填 | 手动 Promise → complete | loader 1 次；`get` 返回 `L`；后续 `getIfPresent` 命中 `V` |
| **同 key 并发去重** | **手动 Promise（先不 complete）** | 并发 N 次 `get` → loader 仅 1 次；complete 后全部拿到同一 `L`；`inFlightSize()==0` |
| 失败重试 | Promise.fail | `get` fail；`inFlightSize()==0`；再次 `get` 重新加载 |
| **同步异常防泄漏** | loader 直接 `throw` | `get` fail；`inFlightSize()==0`；可重试 |
| sifter 返回 null 不沉淀 | sifter → null | `get` 返回 `L`，`getIfPresent` 为 null |
| sifter 抛异常 | sifter → throw | `get` 仍返回 `L`（不沉淀），不悬挂 |
| **reviver 短路命中** | 预 `put` 沉淀值 + reviver 非 null | 直接调 `get`（跳过快速路径）→ **loader 0 次**、返回复原的 `L`、`SHORT_CIRCUIT` +1、`inFlightSize()==0` |
| **reviver 短路不悬挂等待方**（关键） | 预 `put` + 并发：#1 先占位、#2 挂到占位 future | #2 也能拿到复原的 `L`（验证短路时 `complete` 了占位 promise，而非另造 Future） |
| **reviver 为 null 不短路** | 预 `put`，不配 reviver | `get` 仍走 loader（无法从 `V` 反推 `L`），loader 1 次 |
| **reviver 抛异常退化** | reviver → throw | 退化为正常加载，`get` 成功返回 `L` |
| 超时 | Promise 永不 complete + `loadTimeout(50ms)` | 按失败处理；在途清空 |
| 容量淘汰 | `maximumSize(2)` + `cache.cleanUp()` | 旧键被淘汰（LRU 生效） |
| 指标 | — | `HIT/MISS/LOAD_*/SHORT_CIRCUIT` 计数与 `cache` tag 正确 |
| `stats()` 透出 | `recordStats()` | 命中率统计可读 |

### 11.2 单测 `SegmentIdAllocatorAsyncTest`（阶段一）

| 用例 | 断言 |
|---|---|
| 段内连续取号 | 段未耗尽时零 DB 调用，id 连续递增 |
| 段耗尽并发取号 | 并发 N 次 `nextAsync` 仅 1 次 `findOneAndUpdate`，id 全局唯一无重复 |
| 领取失败 | Future fail，在途领取标记已清，可重试 |
| 无持锁挂起 | 在事件循环线程调用 `nextAsync` 不抛异常（对比 `next()` 会抛/阻塞） |

### 11.3 集成测试（登录链路）

| 用例 | 断言 |
|---|---|
| 老玩家重连命中 | 命中后第 3 步零 Mongo 查询 |
| 新玩家创角回填 | 首登查无→异步发号→创角→回填；二次登录命中 |
| 并发创角 | 同账号并发登录只 1 次 insert |
| forbidCreateRole | 创角被拒，缓存不沉淀，后续可重试 |
| **loader 无阻塞（回归）** | 慢查询期间同 LoginActor 队列的其它 begingame 仍能推进（TaskQueue 未被占住） |

### 11.4 回归
- `ChatDataActor` 2 处调用点（阶段四）编译 + 行为一致。
- 既有 `next()` 调用方（chat 两个 allocator）不受影响。
- ArchUnit 非空断言、`ProviderNamingArchTest` 等不回归。

---

## 12. 边界语义与并发正确性

### 12.1 失败重试
loader 失败/超时 → `onComplete` 移除在途 → `promise.fail`。下次请求重新加载，无「失败值粘死缓存」。

### 12.2 同步异常防泄漏
`loader.apply` 同步抛异常 → try/catch 清在途 + fail，等待方不悬挂（§5.5 已实现）。

### 12.3 Guice 装配（v2 修正）
`AccountIdRoleCache` 靠 **Guice JIT 绑定**（类上 `@Singleton` + 构造器 `@Inject`，`AppContext.getBean` 触发即成单例），与 `PlayerActivationService` 同机制。
`AutoBindModule` **只扫描 `@AutoBind` 注解类**（`AutoBindModule:59`），本类无需加 `@AutoBind`，也无需手写 `bind`。
依赖可注入性已核实：`MongoManagerComponent`（组件）、`PlayerIdGenerator`（`@Singleton`+`@Inject`）、`ServerConfig`（`GameModule.provideServerConfig()` `@Provides @Singleton`，已 `loadFromConfig`）。

### 12.4 冗余加载窗口（已收敛）
`onComplete` 顺序为「先 `cache.put` 后 `inFlight.remove`」；仅在极窄的「remove 后、put 前」间隙可能一次冗余加载，可忽略，不引入额外锁。

### 12.5 「查无结果」不沉淀
创角前查无 → loader 闭环为「发号 → 创角 → 成功才返回 playerId」→ sifter 才沉淀；`forbidCreateRole` 直接 `failedFuture`，不沉淀。

### 12.6 超时对齐（v3：已核实实际配置）

**实测链路**：begingame 需要回包（`BeginGameHandler` 是 `BaseReturnHandler`，`LoginActor.execCmd` 返回 `RpcResponse`）
→ 走 `RpcGameService.Call`（`playmore.rpc:196`，`reply = true`），**不是** `Cast`。

| 层级 | 配置项 | 实际值 | 出处 |
|---|---|---|---|
| 接口级默认 | `consumer GatewayToGame.timeout` | **5000 ms** | `playmore.rpc:487` |
| 接口级默认 | `consumer GatewayToGame.retries` | **2** | `playmore.rpc:488` |
| 方法级覆盖 | `consumers.RpcGameService.methods.cast` | 1000 ms（**仅 cast**） | `gateway/.../transport.conf:66` |
| 方法级覆盖 | `consumers.RpcGameService.methods.broadcast` | failsafe（无 timeout） | `gateway/.../transport.conf:68` |
| **方法级覆盖 `call`** | — | **未配置 → 沿用接口级 5000 ms** | 同上（`methods` 内无 `call` 项） |

**结论与取值**：begingame 端到端预算 **5000 ms**，其中还要容纳
① Redis token 校验、② 激活 PlayerActor（冷加载含 `findOne(_id)` + `deployVerticle`）、③ 回包序列化 + 网络。
因此第 3 步的缓存加载**不能占满预算**，取 `LOAD_TIMEOUT = 2000 ms`（占 40%），留 3000 ms 给其余环节。

> 若后续给 `call` 增加方法级覆盖（如收紧到 3000 ms），`LOAD_TIMEOUT` 需同步下调到约其 40%（1200 ms）。
> 建议在 `AccountIdRoleCache` 的 `LOAD_TIMEOUT` 常量处加注释指回本节，避免两处失配。

**`retries = 2` 的幂等性分析**（本方案不引入新风险）：
- Call 超时后 gateway 会重试至多 2 次 → 同一 accountId 的 begingame 可能并发/连续到达多次。
- 重试请求走同一 `@Singleton` 缓存：**在途去重**（同 JVM）合并为一次查/建；正缓存命中则零 IO。
- 跨 JVM 重试（round_robin 可能落到另一 game 节点）由 `role.accountId` 唯一索引 + loader 内冲突重查兜底 —— 与现状同防线。
- 结论：重试**不会**导致重复创角；相比现状（每次重试都查库/尝试插入）反而减少了 DB 压力。

### 12.7 容量与过期
- 登录缓存：`maximumSize(100_000)`（Long/Long ≈ 数 MB）+ `expireAfterWrite(24h)`；值不可变，无需淘汰回调。

---

## 13. 实施顺序与落地清单

### 13.1 顺序（阶段一是阶段二的前置，不可跳过）

| 阶段 | 内容 | 依赖 |
|---|---|---|
| **一** | `SegmentIdAllocator.nextAsync()` + `PlayerIdGenerator.nextPlayerIdAsync()` + 单测 | 无 |
| **二** | `AsyncLoadCache` + `CacheMetric` + `CacheUsageArchTest` + 单测 | 无（可与一并行） |
| **三** | `AccountIdRoleCache` + `BeginGameHandler` 改造 + 集成测试 | 一 + 二 |

### 13.2 新增文件

| 文件 | 模块 |
|---|---|
| `api/.../cache/AsyncLoadCache.java` | api |
| `common/.../metrics/impl/CacheMetric.java` | common |
| `game/.../server/login/AccountIdRoleCache.java` | game |
| `api/src/test/.../CacheUsageArchTest.java`、`AsyncLoadCacheTest.java`、`SegmentIdAllocatorAsyncTest.java` | api（test） |

### 13.3 修改文件

| 文件 | 改动 |
|---|---|
| `api/.../db/SegmentIdAllocator.java` | 新增 `nextAsync()` + `doFetchSegment()`；旧 `next()` 保留并补「勿在回调链调用」警示 |
| `game/.../server/login/PlayerIdGenerator.java` | 新增 `nextPlayerIdAsync(int)` |
| `game/.../rpc/handler/login/BeginGameHandler.java` | 第 3 步改 `roleCache.resolve`，删 `idGen` 获取与 import |

### 13.4 回滚
阶段一/二为纯新增（`nextAsync` 与旧 `next` 并存），可独立回滚；阶段三改动点单一，回滚即还原第 3 步内联逻辑。无数据迁移、无 schema 变更。

---

## 14. 风险与权衡

| 风险 | 缓解 |
|---|---|
| `nextAsync` 递归重试在极端并发下加深调用栈 | 步长 500，段耗尽即刻刷新；`compose` 递归为异步续体（非同步栈），无栈溢出风险 |
| 同 JVM 并发登录 `newRole` 语义微变 | §7.3 分析无害；如需严格保持可给 `RoleResolve` 加「共享在途」位 |
| 缓存命中冷加载多一次 `findOne(_id)` | 仅冷加载且已缓存时发生，与现状持平，非退化 |
| 多节点集群缓存不一致 | 正缓存仅本 JVM 加速；一致性由 `role.accountId` 唯一索引 + 冲突重查保证 |
| 长 TTL 下合服/迁移脏映射 | 映射不可变 + 24h TTL + `invalidate`/`invalidateAll` |
| loader 内阻塞回流（人为疏忽） | §3.3 硬契约 + §10 R2 + Javadoc 警示 + §11.3 负向集成测试 |

---

## 附：与既有设施的复用关系

- **`AbstractActorActivator`**：本方案在途去重 + double-check 范式即照抄其 `deployIfAbsent`；未来可考虑统一抽象，本方案不强行合并（缓存与 Actor 激活职责不同）。
- **`SegmentIdAllocator`**：阶段一异步化后同时服务登录发号，消除持锁挂起。
- **`VertxUtil`**：不引入任何 `CompletableFuture` 转换工具，全程 Vert.x 原生 `Future`。
