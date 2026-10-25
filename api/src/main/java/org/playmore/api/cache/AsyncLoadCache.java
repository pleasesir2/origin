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
 * 通用异步加载缓存：零额外线程池、零阻塞（doc/refactor/43 §5）。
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
 * <p><b>等待方式</b>：等待方拿到 {@code Future<L>} 后在虚拟线程上 {@code PmFuture.await()} 感知挂起
 * （park 虚拟线程、让出 TaskQueue 名额），全程无锁等待。
 *
 * <p><b>超时与代际语义（doc/50 §9）</b>：超时后本缓存<b>逻辑上</b>清理 in-flight 并允许下一次调用
 * 重试（若一直保留永不完成的底层 Future，同 key 将永久不可用）。由此必须明确代价与保证：
 * <ul>
 *   <li>等待方按 {@code loadTimeout} 有界失败；</li>
 *   <li>每一代逻辑 Future 只完成一次（完成回调挂在 {@code load.timeout(...)} 的包装 Future 上，
 *       包装只能完成一次，底层迟到成功不会二次进入回调）；</li>
 *   <li><b>旧代不得沉淀到正缓存</b>（沉淀前校验本代仍持有 key 槽位）、
 *       <b>不得删除新代占位</b>（全部 {@code inFlight.remove(key, placeholder)} 为
 *       compare-and-remove，仅持有槽位的代次才能清理）；</li>
 *   <li>同一「当前代」仍保持单飞；超时后的新一代加载可能与物理上未取消的旧加载重叠；</li>
 *   <li>不保证任意 loader 的外部副作用被取消——副作用必须由调用方做幂等/版本 fencing
 *       （例：ChatBlockStore 回填 Redis 由版本 Lua 防回退，见 doc/50 §9.3 组合测试）。</li>
 * </ul>
 *
 * @param <K> 键
 * @param <V> 沉淀值（正缓存值）
 * @param <L> 加载结果（等待方拿到的值）
 * @author playmore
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
     * <p>全程无锁等待；等待方拿到 Future 后 {@code PmFuture.await()} 感知挂起。
     * <p>内含 reviver 短路 double-check：占位后若发现正缓存已被别的加载沉淀，
     * 经 reviver 零 IO 短路（不发起 loader）。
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

        // ---- double-check ----
        // 首次读与占位之间，可能已有别的加载完成并沉淀；有 reviver 时可零 IO 短路。
        if (reviver != null) {
            V settled = cache.getIfPresent(key);
            if (settled != null) {
                L revived;
                try {
                    revived = reviver.apply(settled);
                } catch (Throwable t) {                     // 复原失败 → 退化为正常加载
                    log.warn("[{}] reviver 复原失败，退化为加载, key: {}", name, key, t);
                    return startLoad(key, promise, placeholder);
                }
                inFlight.remove(key, placeholder);          // compare-and-remove：仅本代可清理（doc/50 §9.2）
                // ★ 必须 complete 占位 promise：占位期间可能已有等待方挂到它上面，
                //   若另造 Future 返回，等待方将永久悬挂。
                promise.complete(revived);
                MetricsManager.increment(CacheMetric.SHORT_CIRCUIT, TAG_CACHE, name);
                return placeholder;
            }
        }

        return startLoad(key, promise, placeholder);
    }

    /** 发起加载并接管占位 promise 的完成/清理。placeholder 即本代占位 Future（代际 fencing 句柄）。 */
    private Future<L> startLoad(K key, Promise<L> promise, Future<L> placeholder) {
        final Future<L> load;
        final long startNanos = System.nanoTime();
        try {
            load = loader.apply(key);                       // 内联执行，立即返回 Future
        } catch (Throwable t) {
            // 同步异常：必须清在途 + fail，否则在途泄漏 + 等待方永久挂起
            inFlight.remove(key, placeholder);              // compare-and-remove（doc/50 §9.2）
            MetricsManager.increment(CacheMetric.LOAD_FAILURE, TAG_CACHE, name);
            promise.fail(t);
            return promise.future();
        }

        Future<L> guarded = (loadTimeout != null)
                ? load.timeout(loadTimeout.toMillis(), TimeUnit.MILLISECONDS)
                : load;

        guarded.onComplete(ar -> {
            // ★ 代际 fencing（doc/50 §9）：guarded 只能完成一次，超时后底层迟到成功
            //   不会二次进入本回调（这是「旧代不沉淀」的第一道保证）；
            //   下面的槽位校验 + compare-and-remove 是第二道防御——即使未来重构让
            //   本回调被旧代迟到触发，也只有仍持有槽位的代次才能沉淀与清理。
            if (ar.succeeded()) {
                try {
                    V v = sifter.apply(ar.result());
                    if (v != null && inFlight.get(key) == placeholder) {
                        cache.put(key, v);                  // 仅本代仍持槽位时沉淀（缩小冗余加载窗口）
                    }
                } catch (Throwable t) {
                    log.warn("[{}] sifter 沉淀失败（不影响本次返回）, key: {}", name, key, t);
                }
            }
            inFlight.remove(key, placeholder);              // compare-and-remove：不误删新代占位
            MetricsManager.increment(
                    ar.succeeded() ? CacheMetric.LOAD_SUCCESS
                            : (ar.cause() instanceof java.util.concurrent.TimeoutException
                                    ? CacheMetric.LOAD_TIMEOUT     // 超时单列观测（doc/50 §9.4）
                                    : CacheMetric.LOAD_FAILURE),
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

    /** 显式失效（删角色 / 合服迁移等，下次 get 重新加载）。 */
    public void invalidate(K key) {
        cache.invalidate(key);
    }

    /** 清空正缓存。 */
    public void invalidateAll() {
        cache.invalidateAll();
    }

    /** 正缓存条数（Caffeine estimatedSize）。 */
    public int size() {
        return (int) cache.estimatedSize();
    }

    /** 在途加载条数（此刻正在查库的 key 数，瞬时值）。 */
    public int inFlightSize() {
        return inFlight.size();
    }

    /** 诊断只读副本（勿用于业务遍历）。 */
    public Map<K, V> snapshot() {
        return new HashMap<>(cache.asMap());
    }

    /** Caffeine 命中统计透出（需 builder 侧 recordStats()）。 */
    public com.github.benmanes.caffeine.cache.stats.CacheStats stats() {
        return cache.stats();
    }

    public static <K, V, L> Builder<K, V, L> builder() {
        return new Builder<>();
    }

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
