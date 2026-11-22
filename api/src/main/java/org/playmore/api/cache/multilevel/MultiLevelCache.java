package org.playmore.api.cache.multilevel;

import io.micrometer.core.instrument.Counter;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.MultiLevelCacheMetric;

import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * 项目自有多级缓存：拓扑声明层结构、前台零锁读、钉住即硬保证、加载全异步。
 *
 * <h2>分层模型</h2>
 * <ul>
 *   <li>层由业务经 {@link Builder#addTier} 按查找/降级顺序追加。框架不绑定「玩家会话」这类拓扑枚举。</li>
 *   <li>所有层共享一个 {@code ConcurrentHashMap} 索引，层归属只是节点上的下标；
 *       策略由 {@link TierPolicy} 决定（内置 pinned / priority / lru）。</li>
 *   <li><b>降级链</b>：每个可淘汰层的牺牲者降到它下面的<b>下一个可淘汰层</b>（驻留层不参与降级链），
 *       最后一个可淘汰层才真淘汰并回调 {@link EvictionListener}。</li>
 *   <li><b>钉住</b>：{@link #pin} 让节点停靠到第一个驻留层，{@link #unpin} 归零后回到它的期望层；
 *       {@link #rank} 把期望层改到按分保留层（无 RANK 层则留在默认可淘汰层）。
 *       钉住计数与真淘汰在节点 {@code state} 上 CAS 互斥，钉住返回 true 之后绝不会被淘汰。</li>
 * </ul>
 *
 * <h2>并发模型</h2>
 * <ul>
 *   <li><b>读</b>：一次 CHM get + 一次条带化读缓冲投递（有损，只影响排序精度）。</li>
 *   <li><b>写</b>：值、期望层、优先级、钉住在调用线程上<b>立即生效</b>（读己之写）；
 *       顺序结构的调整经去重的侵入式写队列交给维护线程，写记录<b>永不丢弃</b>。</li>
 *   <li><b>维护</b>：在共享维护线程池上按需执行（有写入 / 读条带满 / 周期 tick），
 *       同一缓存的维护由维护锁串行化，策略回调因此无需同步。
 *       每轮：归位写入 → 消化读记录 → 空闲过期 → 自上而下容量收缩。</li>
 * </ul>
 *
 * <h2>异步加载（doc/50 §9 语义）</h2>
 * 未命中经 {@link #getAsync} 单飞加载（loader 内禁止阻塞）；超时后逻辑清理在途并允许重试，
 * 旧代迟到成功不沉淀。加载结果按 {@code tierResolver} 落层，且不覆盖加载期间的显式写入。
 *
 * <p>指标全部经 {@link MultiLevelCacheMetric} 枚举（AGENTS.md §2），读路径计数器在构造期解析。
 *
 * @param <K> 键
 * @param <V> 值
 * @author playmore
 */
@Log4j2
public final class MultiLevelCache<K, V> {

    private static final String TAG_CACHE = "cache";
    private static final String TAG_TIER = "tier";
    private static final int MAX_DRAIN_PER_RUN = 1 << 16;
    private static final int MAX_SWEEP_PER_TIER = 1 << 16;
    private static final int MAX_SYNC_ROUNDS = 64;
    /** 卸载失败后的重试次数（不含首次）。耗尽后屏障保持关闭。 */
    private static final int MAX_RETIRE_ATTEMPTS = 3;
    private static final long WARN_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

    private static final int IDLE = 0;
    private static final int REQUIRED = 1;
    private static final int PROCESSING_TO_IDLE = 2;
    private static final int PROCESSING_TO_REQUIRED = 3;

    private final String name;
    private final Tier<K, V>[] tiers;
    private final List<TierSpec<K, V>> specs;
    /** 第一个驻留层（pin 停靠层）；-1 = 无驻留层，pin 不可用 */
    private final int pinTier;
    /** 第一个优先级层（{@link #rank} 的期望层）；-1 = 无 RANK，rank 只改分、落默认可淘汰层 */
    private final int rankTier;
    private final TierSpec<K, V> defaultTier;
    private final BiFunction<K, V, TierSpec<K, V>> tierResolver;
    private final Function<K, Future<V>> loader;
    private final Duration loadTimeout;
    /**
     * 卸载告警时限；0 = 不告警。到点只打点，屏障继续等到卸载成功。
     */
    private final long retireTimeoutMs;
    /** 快重试耗尽后的后台重试间隔。成功才摘掉屏障。 */
    private final long retireBackgroundRetryMs;
    /** 已转入低频重试、屏障仍关着的 key 数。 */
    private final AtomicInteger unresolvedOpen = new AtomicInteger();
    private final EvictionListener<K, V> evictionListener;
    private final BiFunction<K, V, Future<Void>> unloader;
    private final DiscardListener<K, V> discardListener;

    private final ConcurrentHashMap<K, CacheNode<K, V>> store = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<K, Future<V>> inFlight = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<K, Long> inFlightDeadlines = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<K, Future<Void>> retiring = new ConcurrentHashMap<>();
    private final ReadBuffer<CacheNode<K, V>> readBuffer = new ReadBuffer<>();
    private final WriteQueue<K, V> writeQueue = new WriteQueue<>();

    private final ReentrantLock evictionLock = new ReentrantLock();
    private final AtomicInteger drainStatus = new AtomicInteger(IDLE);
    private final Executor executor;
    private final Runnable drainTask = this::performMaintenance;
    private final ScheduledFuture<?> ticker;
    private volatile boolean closed;
    /** 停服后拒绝新的加载；已经在途的加载继续沉淀。 */
    private volatile boolean loadsRejected;
    /** 停服后维护不再淘汰，避免快照存档之前把玩家摘走。 */
    private volatile boolean evictionSuspended;
    private final AtomicInteger activeLoads = new AtomicInteger();
    private final Object loadLock = new Object();

    private final LongAdder misses = new LongAdder();

    // ======================== 维护锁内状态 ========================

    private long now;
    private CacheNode<K, V> evictCandidate;
    private boolean evictWon;
    private Promise<Void> evictRetirePromise;
    private List<Eviction<K, V>> evictions;
    private final BiFunction<K, CacheNode<K, V>, CacheNode<K, V>> retireIfUnpinned = this::retireIfUnpinned;
    private final Consumer<CacheNode<K, V>> readApplier = this::applyRead;

    private CacheNode<K, V> retireIfUnpinned(K k, CacheNode<K, V> cur) {
        if (cur == evictCandidate && cur.tryRetire()) {
            evictWon = true;
            if (unloader != null) {
                Promise<Void> p = Promise.promise();
                evictRetirePromise = p;
                retiring.put(k, p.future());
            }
            return null;
        }
        return cur;
    }

    @SuppressWarnings("unchecked")
    private MultiLevelCache(Builder<K, V> b, List<TierPolicy<K, V>> policies) {
        this.name = b.name;
        this.loader = b.loader;
        this.loadTimeout = b.loadTimeout;
        this.retireTimeoutMs = b.retireTimeout == null ? 0L : Math.max(0L, b.retireTimeout.toMillis());
        this.retireBackgroundRetryMs = b.retireBackgroundRetry == null
                ? 30_000L
                : Math.max(1L, b.retireBackgroundRetry.toMillis());
        this.evictionListener = b.evictionListener;
        this.unloader = b.unloader;
        this.discardListener = b.discardListener;
        this.tierResolver = b.tierResolver;
        this.executor = b.executor != null ? b.executor : Maintainers.POOL;
        this.specs = List.copyOf(b.specs);

        int n = specs.size();
        this.tiers = (Tier<K, V>[]) new Tier<?, ?>[n];
        int firstResident = -1;
        int firstEvictable = -1;
        int firstRank = -1;
        for (int i = 0; i < n; i++) {
            Tier<K, V> t = new Tier<>(specs.get(i), i, policies.get(i));
            tiers[i] = t;
            if (t.evictable) {
                firstEvictable = firstEvictable < 0 ? i : firstEvictable;
            } else {
                firstResident = firstResident < 0 ? i : firstResident;
            }
            if (firstRank < 0 && policies.get(i) instanceof PriorityPolicy) {
                firstRank = i;
            }
        }
        this.pinTier = firstResident;
        this.rankTier = firstRank;
        this.defaultTier = specs.get(Math.max(firstEvictable, 0));

        int nextEvictable = -1;
        for (int i = n - 1; i >= 0; i--) {
            if (tiers[i].evictable) {
                tiers[i].demoteTo = nextEvictable;
                nextEvictable = i;
            }
        }
        for (Tier<K, V> t : tiers) {
            TierSpec<K, V> target = t.spec.promoteTarget();
            if (target == null) {
                continue;
            }
            int ti = specs.indexOf(target);
            if (!t.evictable || ti < 0 || ti == t.index || !tiers[ti].evictable) {
                throw new IllegalArgumentException("层 " + t.name
                        + " 的 promoteOnAccess 目标必须是同一缓存里的另一可淘汰层: " + target);
            }
            t.promoteTo = ti;
        }

        for (int i = 0; i < n; i++) {
            specs.get(i).bind(this, i);
        }

        MetricsManager.functionCounter(MultiLevelCacheMetric.HIT_COUNT, this,
                c -> c.readBuffer.offered(), TAG_CACHE, name);
        MetricsManager.functionCounter(MultiLevelCacheMetric.MISS_COUNT, this,
                c -> c.misses.sum(), TAG_CACHE, name);
        for (Tier<K, V> t : tiers) {
            registerTierMetrics(t);
        }
        MetricsManager.gauge(MultiLevelCacheMetric.INFLIGHT_SIZE, this,
                c -> c.inFlight.size(), TAG_CACHE, name);
        MetricsManager.gauge(MultiLevelCacheMetric.RETIRE_UNRESOLVED_OPEN, this,
                c -> c.unresolvedOpen.get(), TAG_CACHE, name);
        MetricsManager.gauge(MultiLevelCacheMetric.BUFFER_DROPPED, this,
                c -> c.readBuffer.dropped(), TAG_CACHE, name);

        this.ticker = scheduleTicker(this, b.maintenanceInterval);
        log.info("MultiLevelCache({}) 初始化完成, tiers: {}, pinTier: {}", name, specs,
                pinTier >= 0 ? specs.get(pinTier) : "无");
    }

    private void registerTierMetrics(Tier<K, V> t) {
        int idx = t.index;
        MetricsManager.gauge(MultiLevelCacheMetric.TIER_SIZE, this,
                c -> c.tiers[idx].weightedSize, TAG_CACHE, name, TAG_TIER, t.name);
        if (!t.evictable) {
            return;
        }
        t.capacityEvictCounter = MetricsManager.counter(MultiLevelCacheMetric.EVICT_COUNT,
                TAG_CACHE, name, TAG_TIER, t.name, "cause", EvictionCause.CAPACITY.name());
        t.expiredEvictCounter = MetricsManager.counter(MultiLevelCacheMetric.EVICT_COUNT,
                TAG_CACHE, name, TAG_TIER, t.name, "cause", EvictionCause.EXPIRED.name());
        if (t.demoteTo >= 0) {
            t.demoteCounter = MetricsManager.counter(MultiLevelCacheMetric.DEMOTE_COUNT,
                    TAG_CACHE, name, "from", t.name, "to", tiers[t.demoteTo].name);
        }
        if (t.promoteTo >= 0) {
            t.promoteCounter = MetricsManager.counter(MultiLevelCacheMetric.PROMOTE_COUNT,
                    TAG_CACHE, name, "from", t.name, "to", tiers[t.promoteTo].name);
        }
    }

    // ======================== 读路径（零锁） ========================

    /** 命中返回值并记录访问（原子置位读热度阻止并发淘汰 + 参与排序）；未命中或已退役返回 null。 */
    public V getIfPresent(K key) {
        CacheNode<K, V> n = store.get(key);
        if (n == null || !n.tryTouchRead()) {
            misses.increment();
            return null;
        }
        recordRead(n);                                   // 读记录即命中计数（ReadBuffer.offered）
        return n.value;
    }

    /** 读取但<b>不</b>记录访问（诊断/防御性读取，不影响淘汰次序）。 */
    public V peek(K key) {
        CacheNode<K, V> n = store.get(key);
        return n == null || n.isRetired() ? null : n.value;
    }

    private void recordRead(CacheNode<K, V> n) {
        if (readBuffer.offer(n)) {
            scheduleDrain();
        }
    }

    // ======================== 异步加载（在途去重 + 退役屏障 + 代际 fencing） ========================

    /**
     * 异步获取：命中零锁直接返回（同时记录访问）；未命中经构造器配置的默认 {@code loader}
     * 单飞加载（同 key 并发复用同一 Future，完成后自动沉淀入层）。
     * <p>若 {@code loader} 完成值为 {@code null}（表示底层存储无此目标），不沉淀入缓存，Future 以 {@code null} 成功完成。
     * <p>等待方在虚拟线程上 {@code PmFuture.await()} 感知挂起，全程无锁等待。
     */
    public Future<V> get(K key) {
        return get(key, this.loader);
    }

    /**
     * 带本次加载器的异步获取：命中零锁直接返回；未命中且当前无在途加载时，使用 {@code customLoader}
     * 发起单飞加载（若已有同 key 在途加载，则复用在途 Future）。
     *
     * @param key          键
     * @param customLoader 本次未命中时使用的加载器（为 null 时回退到默认 loader）
     */
    public Future<V> get(K key, Function<? super K, ? extends Future<V>> customLoader) {
        return get(key, customLoader, false);
    }

    /**
     * @param pinOnSettle 沉淀前先钉住，避免「进入可淘汰层」到调用方 pin 之间被挤掉
     */
    public Future<V> get(K key, Function<? super K, ? extends Future<V>> customLoader, boolean pinOnSettle) {
        CacheNode<K, V> node = store.get(key);
        if (node != null && node.tryTouchRead()) {
            recordRead(node);
            return Future.succeededFuture(node.value);
        }
        misses.increment();

        Function<? super K, ? extends Future<V>> effectiveLoader = customLoader != null ? customLoader : this.loader;
        if (effectiveLoader == null) {
            return Future.failedFuture(
                    new IllegalStateException("[MultiLevelCache:" + name + "] 未配置 loader"));
        }

        Future<V> prev = inFlight.get(key);
        if (prev != null) {
            return prev;
        }
        if (loadsRejected) {
            return Future.failedFuture(loadRejected());
        }
        Promise<V> promise = Promise.promise();
        Future<V> placeholder = promise.future();
        prev = inFlight.putIfAbsent(key, placeholder);
        if (prev != null) {
            return prev;
        }
        if (!beginLoad()) {
            inFlight.remove(key, placeholder);
            promise.fail(loadRejected());
            return placeholder;
        }

        // double-check：占位窗口内可能已有别的加载沉淀（零 IO 短路）
        CacheNode<K, V> settled = store.get(key);
        if (settled != null && settled.tryTouchRead()) {
            inFlight.remove(key, placeholder);
            endLoad();
            recordRead(settled);
            promise.complete(settled.value);
            MetricsManager.increment(MultiLevelCacheMetric.SHORT_CIRCUIT, TAG_CACHE, name);
            return placeholder;
        }
        return startLoad(key, effectiveLoader, promise, placeholder, pinOnSettle);
    }

    /**
     * 当前在途加载距统一截止时间的剩余纳秒数（从占位时刻起算，含退役屏障等待）。
     * 未配置超时返回 {@link Long#MAX_VALUE}；已过截止时间返回 {@code <= 0}。
     */
    public long remainingLoadNanos(K key) {
        Long deadline = inFlightDeadlines.get(key);
        if (deadline == null) {
            return loadTimeout == null ? Long.MAX_VALUE : Math.max(1L, loadTimeout.toNanos());
        }
        return deadline == 0L ? Long.MAX_VALUE : deadline - System.nanoTime();
    }

    private IllegalStateException loadRejected() {
        return new IllegalStateException("[MultiLevelCache:" + name + "] 已停止接收加载");
    }

    /** 占住在途名额。停服标志已立时撤销占位并返回 false。 */
    private boolean beginLoad() {
        if (loadsRejected) {
            return false;
        }
        activeLoads.incrementAndGet();
        if (loadsRejected) {
            endLoad();
            return false;
        }
        return true;
    }

    private void endLoad() {
        if (activeLoads.decrementAndGet() == 0) {
            signalQuiescent();
        }
    }

    private void signalQuiescent() {
        synchronized (loadLock) {
            loadLock.notifyAll();
        }
    }

    /**
     * {@link #get(Object)} 的别名，保持既有调用兼容。
     */
    public Future<V> getAsync(K key) {
        return get(key, this.loader);
    }

    private Future<V> startLoad(K key, Function<? super K, ? extends Future<V>> effectiveLoader,
                                Promise<V> promise, Future<V> placeholder, boolean pinOnSettle) {
        // 统一 deadline 从占位时刻起算，覆盖：退役屏障等待 + loader（回放/读库/部署） + settle。
        // terminated CAS 保证终态计数（endLoad / inFlight.remove / 指标 / promise 完成）恰好执行一次。
        long timeoutNanos = loadTimeout != null ? Math.max(1L, loadTimeout.toNanos()) : 0L;
        long deadlineNanos = timeoutNanos > 0L ? System.nanoTime() + timeoutNanos : 0L;
        if (deadlineNanos != 0L) {
            inFlightDeadlines.put(key, deadlineNanos);
        }
        AtomicBoolean terminated = new AtomicBoolean(false);
        AtomicReference<Future<V>> loadRef = new AtomicReference<>();
        AtomicBoolean lateLoadArmed = new AtomicBoolean(false);
        AtomicReference<ScheduledFuture<?>> timerRef = new AtomicReference<>();
        if (timeoutNanos > 0L) {
            ScheduledFuture<?> timer = Maintainers.POOL.schedule(
                    () -> timeoutLoad(key, placeholder, promise, deadlineNanos,
                            terminated, loadRef, lateLoadArmed, timerRef),
                    timeoutNanos, TimeUnit.NANOSECONDS);
            timerRef.set(timer);
            if (terminated.get()) {
                timer.cancel(false);
            }
        }

        // 两阶段退役屏障：同 key 旧值还在异步卸载时，新加载必须等它结束。
        // 若在等待旧代屏障期间超时，timeoutLoad 仅取消本次新加载需求，绝不强行打开旧代 retiring 屏障。
        Future<Void> retiringFuture = retiring.get(key);
        if (retiringFuture != null && !retiringFuture.isComplete()) {
            retiringFuture.onComplete(ar ->
                    executeLoad(key, effectiveLoader, promise, placeholder, pinOnSettle,
                            deadlineNanos, terminated, loadRef, lateLoadArmed, timerRef));
            return placeholder;
        }
        executeLoad(key, effectiveLoader, promise, placeholder, pinOnSettle,
                deadlineNanos, terminated, loadRef, lateLoadArmed, timerRef);
        return placeholder;
    }

    private void timeoutLoad(K key, Future<V> placeholder, Promise<V> promise, long deadlineNanos,
                             AtomicBoolean terminated, AtomicReference<Future<V>> loadRef,
                             AtomicBoolean lateLoadArmed, AtomicReference<ScheduledFuture<?>> timerRef) {
        if (!terminated.compareAndSet(false, true)) {
            return;
        }
        ScheduledFuture<?> timer = timerRef.getAndSet(null);
        if (timer != null) {
            timer.cancel(false);
        }
        Future<V> load = loadRef.get();
        if (load != null && lateLoadArmed.compareAndSet(false, true)) {
            // 已经发起过底层 loader：立刻登记迟到屏障，孤儿结果走 discard，新加载必须等卸载完成。
            armLateLoad(key, load);
        }
        if (deadlineNanos != 0L) {
            inFlightDeadlines.remove(key, deadlineNanos);
        }
        inFlight.remove(key, placeholder);
        endLoad();
        MetricsManager.increment(MultiLevelCacheMetric.LOAD_TIMEOUT, TAG_CACHE, name);
        long ms = loadTimeout != null ? loadTimeout.toMillis() : 0L;
        promise.fail(new TimeoutException(
                "[MultiLevelCache:" + name + "] load timed out after " + ms + "ms, key: " + key));
    }

    private void executeLoad(K key, Function<? super K, ? extends Future<V>> effectiveLoader,
                             Promise<V> promise, Future<V> placeholder, boolean pinOnSettle,
                             long deadlineNanos, AtomicBoolean terminated,
                             AtomicReference<Future<V>> loadRef, AtomicBoolean lateLoadArmed,
                             AtomicReference<ScheduledFuture<?>> timerRef) {
        if (terminated.get()) {
            return;
        }
        if (deadlineNanos != 0L && System.nanoTime() - deadlineNanos >= 0L) {
            timeoutLoad(key, placeholder, promise, deadlineNanos, terminated, loadRef, lateLoadArmed, timerRef);
            return;
        }

        // 等待旧值卸载期间若有显式写入，直接短路
        CacheNode<K, V> settled = store.get(key);
        if (settled != null && settled.tryTouchRead()) {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            ScheduledFuture<?> timer = timerRef.getAndSet(null);
            if (timer != null) {
                timer.cancel(false);
            }
            if (deadlineNanos != 0L) {
                inFlightDeadlines.remove(key, deadlineNanos);
            }
            inFlight.remove(key, placeholder);
            endLoad();
            recordRead(settled);
            promise.complete(settled.value);
            MetricsManager.increment(MultiLevelCacheMetric.SHORT_CIRCUIT, TAG_CACHE, name);
            return;
        }

        final Future<V> load;
        try {
            load = effectiveLoader.apply(key);
            if (load == null) {
                throw new IllegalStateException("[MultiLevelCache:" + name + "] loader 返回 null Future, key: " + key);
            }
        } catch (Throwable t) {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            ScheduledFuture<?> timer = timerRef.getAndSet(null);
            if (timer != null) {
                timer.cancel(false);
            }
            if (deadlineNanos != 0L) {
                inFlightDeadlines.remove(key, deadlineNanos);
            }
            inFlight.remove(key, placeholder);
            endLoad();
            MetricsManager.increment(MultiLevelCacheMetric.LOAD_FAILURE, TAG_CACHE, name);
            promise.fail(t);
            return;
        }

        loadRef.set(load);
        if (terminated.get()) {
            if (lateLoadArmed.compareAndSet(false, true)) {
                armLateLoad(key, load);
            }
            return;
        }

        load.onComplete(ar -> {
            if (ar.succeeded() && deadlineNanos != 0L && System.nanoTime() - deadlineNanos >= 0L) {
                // 完成时刻已越过统一截止时间：不得 settle，转入超时并回收迟到结果。
                timeoutLoad(key, placeholder, promise, deadlineNanos, terminated, loadRef, lateLoadArmed, timerRef);
                if (lateLoadArmed.compareAndSet(false, true)) {
                    armLateLoad(key, load);
                }
                return;
            }
            if (!terminated.compareAndSet(false, true)) {
                // 已被统一超时定时器收口：若此处才看到 load 引用则补挂迟到回收屏障。
                if (lateLoadArmed.compareAndSet(false, true)) {
                    armLateLoad(key, load);
                }
                return;
            }
            ScheduledFuture<?> timer = timerRef.getAndSet(null);
            if (timer != null) {
                timer.cancel(false);
            }
            // 代际 fencing：terminated CAS 保证单次进入；槽位校验是第二道防御。
            // loader 完成值为 null 表示目标不存在，不沉淀，原样返回 null。
            if (ar.succeeded() && ar.result() != null) {
                if (inFlight.get(key) == placeholder) {
                    try {
                        settle(key, ar.result(), pinOnSettle);
                    } catch (Throwable t) {
                        log.warn("[MultiLevelCache:{}] 加载结果沉淀失败（不影响本次返回）, key: {}", name, key, t);
                    }
                } else {
                    notifyDiscard(key, ar.result());
                }
            } else if (ar.failed() && ar.cause() instanceof TimeoutException) {
                if (lateLoadArmed.compareAndSet(false, true)) {
                    armLateLoad(key, load);
                }
            }
            if (deadlineNanos != 0L) {
                inFlightDeadlines.remove(key, deadlineNanos);
            }
            inFlight.remove(key, placeholder);
            endLoad();
            MetricsManager.increment(
                    ar.succeeded() ? MultiLevelCacheMetric.LOAD_SUCCESS
                            : (ar.cause() instanceof TimeoutException
                                    ? MultiLevelCacheMetric.LOAD_TIMEOUT
                                    : MultiLevelCacheMetric.LOAD_FAILURE),
                    TAG_CACHE, name);
            if (ar.succeeded()) {
                promise.complete(ar.result());
            } else {
                promise.fail(ar.cause());
            }
        });
    }

    /** 加载结果沉淀：只在缺席时插入；被丢弃的结果与淘汰/移除走同一条退役屏障。 */
    private void settle(K key, V value, boolean pinOnSettle) {
        if (store.containsKey(key)) {
            notifyDiscard(key, value);
            return;
        }
        CacheNode<K, V> created = new CacheNode<>(key, value, resolve(key, value).indexIn(this), 0L);
        if (pinOnSettle && pinTier >= 0) {
            created.tryPin();
        }
        if (store.putIfAbsent(key, created) == null) {
            scheduleRefresh(created);
        } else {
            notifyDiscard(key, value);
        }
    }

    private void notifyDiscard(K key, V value) {
        if (discardListener == null || value == null) {
            return;
        }
        Promise<Void> done = Promise.promise();
        Future<Void> published = publishRetire(key, done.future());
        finishRetire(key, value, this::callDiscard, published, done, callDiscard(key, value), 0, false);
    }

    /**
     * 超时后的旧代加载：立刻占住退役屏障。原加载结束前屏障不打开；
     * 迟到成功走 discard，失败则在原 Future 结束后放行。
     */
    private void armLateLoad(K key, Future<V> load) {
        Promise<Void> done = Promise.promise();
        Future<Void> published = publishRetire(key, done.future());
        watchUnload(key, load);
        load.onComplete(lateAr -> {
            Future<Void> cleanup = Future.succeededFuture();
            V lateValue = null;
            if (lateAr.succeeded() && lateAr.result() != null && discardListener != null) {
                lateValue = lateAr.result();
                cleanup = callDiscard(key, lateValue);
            }
            V value = lateValue;
            finishRetire(key, value, (k, v) -> v == null
                    ? Future.succeededFuture() : callDiscard(k, v), published, done, cleanup, 0, false);
        });
    }

    private Future<Void> callDiscard(K key, V value) {
        try {
            Future<Void> f = discardListener.onDiscard(key, value);
            return f == null ? Future.succeededFuture() : f;
        } catch (Throwable t) {
            log.error("[MultiLevelCache:{}] 丢弃回调异常, key: {}", name, key, t);
            return Future.failedFuture(t);
        }
    }

    // ======================== 写路径（调用线程上立即生效） ========================

    /** 放入（落层由 tierResolver 决定，默认第一个可淘汰层）。已存在则原地更新值并按需挪层。 */
    public void put(K key, V value) {
        put(key, value, resolve(key, value));
    }

    /** 放入指定层（已存在的节点保留原优先级）。 */
    public void put(K key, V value, TierSpec<K, V> tier) {
        write(key, value, tier.indexIn(this), false, 0L);
    }

    /** 放入指定层并设置保留优先级（{@code priority} 层按它排序，越大越晚淘汰）。 */
    public void put(K key, V value, TierSpec<K, V> tier, long priority) {
        write(key, value, tier.indexIn(this), true, priority);
    }

    private void write(K key, V value, int tierIndex, boolean withPriority, long priority) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        // 与真淘汰同在 CHM 桶锁内：写入要么落在存活节点上，要么新建节点，绝不写进已退役节点
        CacheNode<K, V> n = store.compute(key, (k, cur) -> {
            if (cur == null || cur.isRetired()) {
                return new CacheNode<>(k, value, tierIndex, withPriority ? priority : 0L);
            }
            cur.value = value;
            if (cur.homeTier != tierIndex) {
                cur.homeTier = tierIndex;
            }
            if (withPriority && cur.priority != priority) {
                cur.priority = priority;
            }
            return cur;
        });
        scheduleRefresh(n);
    }

    /**
     * 改变期望层（钉住期间只记录，unpin 归零后生效）。层句柄逃生口，业务请用 {@link #rank}。
     *
     * @return false = key 不存在
     */
    boolean move(K key, TierSpec<K, V> tier) {
        return retarget(key, tier.indexIn(this), false, 0L);
    }

    /** 改变期望层并更新保留优先级。层句柄逃生口，业务请用 {@link #rank}。 */
    boolean move(K key, TierSpec<K, V> tier, long priority) {
        return retarget(key, tier.indexIn(this), true, priority);
    }

    /**
     * 写入保留分并落到按分层（无 RANK 层时只改分，期望层保持默认可淘汰层）。
     * 钉住期间只记录，{@link #unpin} 归零后生效。
     *
     * @return false = key 不存在
     */
    public boolean rank(K key, long priority) {
        int home = rankTier >= 0 ? rankTier : defaultTier.indexIn(this);
        return retarget(key, home, true, priority);
    }

    private boolean retarget(K key, int tierIndex, boolean withPriority, long priority) {
        CacheNode<K, V> n = store.get(key);
        if (n == null) {
            return false;
        }
        if (withPriority) {
            n.priority = priority;
        }
        n.homeTier = tierIndex;
        scheduleRefresh(n);
        return true;
    }

    /**
     * 钉住（可重入计数）：立即对淘汰免疫，并停靠到第一个驻留层。
     *
     * @return false = key 不存在
     * @throws IllegalStateException 缓存没有驻留层
     */
    public boolean pin(K key) {
        if (pinTier < 0) {
            throw new IllegalStateException("[MultiLevelCache:" + name + "] 没有驻留层，无法 pin");
        }
        for (;;) {
            CacheNode<K, V> n = store.get(key);
            if (n == null) {
                return false;
            }
            int prev = n.tryPin();
            if (prev >= 0) {
                if (prev == 0) {
                    scheduleRefresh(n);
                }
                return true;
            }
            Thread.onSpinWait();                          // 节点正在桶锁内退役，重读映射
        }
    }

    /**
     * 解除一次钉住；计数归零后节点回到期望层，重新参与淘汰。
     *
     * @return false = key 不存在或未被钉住
     */
    public boolean unpin(K key) {
        CacheNode<K, V> n = store.get(key);
        if (n == null) {
            return false;
        }
        int prev = n.tryUnpin();
        if (prev <= 0) {
            return false;
        }
        if (prev == 1) {
            scheduleRefresh(n);
        }
        return true;
    }

    public boolean isPinned(K key) {
        CacheNode<K, V> n = store.get(key);
        return n != null && n.pinCount() > 0;
    }

    /**
     * 显式移除（优先于钉住；不触发淘汰监听器，若配置了 {@code unloader} 则进入两阶段退役屏障）。
     *
     * @return 被移除的值；不存在返回 null
     */
    public V remove(K key) {
        return remove(key, null);
    }

    /**
     * 显式移除并执行指定异步卸载器（在 CHM 桶锁内登记 {@code retiring}，确保重激活等待卸载完成）。
     *
     * @param key            键
     * @param customUnloader 本次移除使用的卸载器（为 null 时回退到构造器配置的 {@code unloader}）
     * @return 被移除的值；不存在返回 null
     */
    public V remove(K key, BiFunction<K, V, Future<Void>> customUnloader) {
        BiFunction<K, V, Future<Void>> effectiveUnloader = customUnloader != null ? customUnloader : this.unloader;
        @SuppressWarnings("unchecked")
        CacheNode<K, V>[] removed = (CacheNode<K, V>[]) new CacheNode<?, ?>[1];
        @SuppressWarnings("unchecked")
        Promise<Void>[] retirePromise = (Promise<Void>[]) new Promise<?>[1];
        store.computeIfPresent(key, (k, cur) -> {
            cur.forceRetire();
            removed[0] = cur;
            if (effectiveUnloader != null) {
                Promise<Void> p = Promise.promise();
                retirePromise[0] = p;
                retiring.put(k, p.future());
            }
            return null;
        });
        CacheNode<K, V> n = removed[0];
        if (n == null) {
            return null;
        }
        scheduleRefresh(n);
        if (effectiveUnloader != null && retirePromise[0] != null) {
            invokeUnloader(key, n.value, retirePromise[0], effectiveUnloader);
        }
        return n.value;
    }

    public void invalidate(K key) {
        remove(key);
    }

    public void invalidateAll() {
        for (K key : store.keySet()) {
            removeWithoutUnload(key);
        }
        retiring.clear();
    }

    private void removeWithoutUnload(K key) {
        @SuppressWarnings("unchecked")
        CacheNode<K, V>[] removed = (CacheNode<K, V>[]) new CacheNode<?, ?>[1];
        store.computeIfPresent(key, (k, cur) -> {
            cur.forceRetire();
            removed[0] = cur;
            return null;
        });
        CacheNode<K, V> n = removed[0];
        if (n != null) {
            scheduleRefresh(n);
        }
    }

    private TierSpec<K, V> resolve(K key, V value) {
        if (tierResolver == null) {
            return defaultTier;
        }
        TierSpec<K, V> t = tierResolver.apply(key, value);
        return t != null ? t : defaultTier;
    }

    // ======================== 诊断 / 运维 ========================

    /** 全部条目 key 快照（含所有层）。 */
    public Set<K> keys() {
        return new HashSet<>(store.keySet());
    }

    public int size() {
        return store.size();
    }

    public int inFlightSize() {
        return inFlight.size();
    }

    public int retiringSize() {
        return retiring.size();
    }

    /** 停服：维护不再做容量/过期淘汰。显式 {@link #remove} 仍会卸载。 */
    public void suspendEviction() {
        evictionSuspended = true;
    }

    /**
     * 拒绝新的加载，并等到调用前已经占位的加载结束（含沉淀）。
     *
     * @return false = 到点仍有在途加载
     */
    public boolean awaitInFlight(long timeoutMs) {
        loadsRejected = true;
        long deadline = System.currentTimeMillis() + Math.max(0L, timeoutMs);
        synchronized (loadLock) {
            while (activeLoads.get() > 0) {
                long wait = deadline - System.currentTimeMillis();
                if (wait <= 0) {
                    return activeLoads.get() == 0;
                }
                try {
                    loadLock.wait(wait);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return true;
        }
    }

    /**
     * 等到退役屏障全部成功打开。失败的卸载保持未完成，到点返回 false。
     */
    public boolean awaitRetirements(long timeoutMs) {
        long deadline = System.currentTimeMillis() + Math.max(0L, timeoutMs);
        synchronized (loadLock) {
            while (incompleteRetirements() > 0) {
                long wait = deadline - System.currentTimeMillis();
                if (wait <= 0) {
                    return false;
                }
                try {
                    loadLock.wait(wait);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return true;
        }
    }

    private int incompleteRetirements() {
        int pending = 0;
        for (Future<Void> future : retiring.values()) {
            if (future != null && !future.isComplete()) {
                pending++;
            }
        }
        return pending;
    }

    /** 指定层的容量占用（按策略 weigh 记账，维护线程更新）。 */
    public long tierSize(TierSpec<K, V> tier) {
        return tiers[tier.indexIn(this)].weightedSize;
    }

    /** key 当前所在层；不存在或尚未归位返回 null。 */
    public TierSpec<K, V> tierOf(K key) {
        CacheNode<K, V> n = store.get(key);
        if (n == null) {
            return null;
        }
        int t = n.tier;
        return t < 0 ? null : specs.get(t);
    }

    public List<TierSpec<K, V>> tiers() {
        return specs;
    }

    public String name() {
        return name;
    }

    /** 读缓冲丢弃的记录数（有损设计，只影响排序精度）。 */
    public long readDropped() {
        return readBuffer.dropped();
    }

    /**
     * 在调用线程上同步维护到收敛：消化全部积压、空闲过期、容量收缩，且此前做出的淘汰都已回调。
     * 测试 / 运维用；会等待维护锁，勿在 event-loop 调用。
     */
    public void maintainNow() {
        for (int round = 0; round < MAX_SYNC_ROUNDS; round++) {
            if (performMaintenance()) {
                return;
            }
        }
    }

    /** 停止周期维护与按需调度（内容保留；之后只能经 {@link #maintainNow()} 手动维护）。 */
    public void close() {
        closed = true;
        loadsRejected = true;
        if (ticker != null) {
            ticker.cancel(false);
        }
    }

    // ======================== 维护调度（drainStatus 状态机） ========================

    private void scheduleRefresh(CacheNode<K, V> n) {
        if (n.tryMarkQueued()) {
            writeQueue.push(n);
            scheduleDrain();
        }
    }

    private void scheduleDrain() {
        if (closed) {
            return;
        }
        for (;;) {
            int s = drainStatus.get();
            if (s == IDLE) {
                if (drainStatus.compareAndSet(IDLE, REQUIRED)) {
                    submitDrain();
                    return;
                }
            } else if (s == PROCESSING_TO_IDLE) {
                if (drainStatus.compareAndSet(PROCESSING_TO_IDLE, PROCESSING_TO_REQUIRED)) {
                    return;
                }
            } else {
                return;                                   // 已有待执行 / 执行后必重跑的维护
            }
        }
    }

    private void submitDrain() {
        try {
            executor.execute(drainTask);
        } catch (RejectedExecutionException e) {
            performMaintenance();
        }
    }

    /** @return true = 本轮已收敛（没有触达单轮上限、写队列已空） */
    private boolean performMaintenance() {
        if (evictionLock.isHeldByCurrentThread()) {
            return true;
        }
        boolean converged = false;
        boolean again;
        evictionLock.lock();
        try {
            drainStatus.set(PROCESSING_TO_IDLE);
            try {
                converged = maintain();
            } catch (Throwable t) {
                log.error("[MultiLevelCache:{}] 维护异常（下次调度继续）", name, t);
            }
            notifyEvictions();
        } finally {
            again = !drainStatus.compareAndSet(PROCESSING_TO_IDLE, IDLE);
            evictionLock.unlock();
        }
        if (again) {
            if (closed) {
                drainStatus.set(IDLE);
            } else {
                drainStatus.set(REQUIRED);
                submitDrain();
            }
        }
        return converged;
    }

    // ======================== 维护（仅维护锁内） ========================

    private boolean maintain() {
        now = System.nanoTime();
        boolean converged = drainWrites();
        readBuffer.drainTo(readApplier);
        converged &= expire();
        converged &= enforceCapacity();
        converged &= writeQueue.isEmpty();
        if (!converged) {
            drainStatus.compareAndSet(PROCESSING_TO_IDLE, PROCESSING_TO_REQUIRED);
        }
        return converged;
    }

    /** @return false = 触达单轮上限，队列里还有积压 */
    private boolean drainWrites() {
        for (int i = 0; i < MAX_DRAIN_PER_RUN; i++) {
            CacheNode<K, V> n = writeQueue.poll();
            if (n == null) {
                return true;
            }
            n.clearQueued();                              // 先清标记再读状态：之后的写入会重新入队
            realign(n);
        }
        return false;
    }

    /** 按节点当前前台状态归位：退役 → 摘除；目标层变化 → 挪层；同层 → 重算权重并视同写访问。 */
    private void realign(CacheNode<K, V> n) {
        int cur = n.tier;
        if (n.isRetired()) {
            if (cur >= 0) {
                unlink(n, tiers[cur]);
            }
            return;
        }
        int target = targetTier(n);
        if (cur == target) {
            Tier<K, V> t = tiers[cur];
            reweigh(n, t);
            n.accessTime = now;
            t.policy.onUpdate(n);
            if (t.accessOrder != null) {
                t.accessOrder.moveToLast(n);
            }
            return;
        }
        if (cur >= 0) {
            unlink(n, tiers[cur]);
        }
        link(n, tiers[target]);
    }

    private int targetTier(CacheNode<K, V> n) {
        return pinTier >= 0 && n.pinCount() > 0 ? pinTier : n.homeTier;
    }

    private void applyRead(CacheNode<K, V> n) {
        int idx = n.tier;
        if (idx < 0 || n.isRetired()) {
            return;
        }
        n.consumeReadBit();
        Tier<K, V> t = tiers[idx];
        n.accessTime = now;
        t.policy.onAccess(n);
        if (t.accessOrder != null) {
            t.accessOrder.moveToLast(n);
        }
        if (t.promoteTo >= 0 && n.pinCount() == 0 && n.casHome(idx, t.promoteTo)) {
            unlink(n, t);
            link(n, tiers[t.promoteTo]);
            t.promoteCounter.increment();
        }
    }

    /** 空闲过期：按访问序从最久未访问者开始，过期即真淘汰（钉住者被挪去驻留层）。@return false = 触达单轮上限 */
    private boolean expire() {
        if (evictionSuspended) {
            return true;
        }
        boolean converged = true;
        for (Tier<K, V> t : tiers) {
            if (t.idleNanos <= 0) {
                continue;
            }
            int guard = 0;
            for (; guard < MAX_SWEEP_PER_TIER; guard++) {
                CacheNode<K, V> v = t.accessOrder != null ? t.accessOrder.peekFirst() : t.policy.selectVictim();
                if (v == null || now - v.accessTime <= t.idleNanos) {
                    break;
                }
                evictOrRescue(t, v, EvictionCause.EXPIRED);
            }
            converged &= guard < MAX_SWEEP_PER_TIER;
        }
        return converged;
    }

    /**
     * 容量收缩，自上而下：上层牺牲者先降级进下层，最后一个可淘汰层再真淘汰，一轮收敛。
     *
     * @return false = 触达单轮上限，仍有层超出容量
     */
    private boolean enforceCapacity() {
        if (evictionSuspended) {
            return true;
        }
        boolean converged = true;
        for (Tier<K, V> t : tiers) {
            if (!t.evictable) {
                warnIfOverflow(t);
                continue;
            }
            for (int guard = 0; t.weightedSize > t.maxWeight && guard < MAX_SWEEP_PER_TIER; guard++) {
                CacheNode<K, V> v = t.policy.selectVictim();
                if (v == null) {
                    break;
                }
                if (v.isRetired()) {
                    unlink(v, t);
                } else if (v.pinCount() > 0) {
                    rescue(v);
                } else if (t.demoteTo >= 0) {
                    demote(t, v);
                } else {
                    evictOrRescue(t, v, EvictionCause.CAPACITY);
                }
            }
            converged &= t.weightedSize <= t.maxWeight || t.policy.selectVictim() == null;
        }
        return converged;
    }

    private void demote(Tier<K, V> from, CacheNode<K, V> v) {
        Tier<K, V> to = tiers[from.demoteTo];
        if (!v.casHome(from.index, to.index)) {
            realign(v);                                   // 前台刚改了期望层：按新意图归位
            return;
        }
        unlink(v, from);
        slim(v, to);
        link(v, to);
        from.demoteCounter.increment();
    }

    private void slim(CacheNode<K, V> v, Tier<K, V> to) {
        UnaryOperator<V> demoter = to.demoter;
        if (demoter == null) {
            return;
        }
        V old = v.value;
        try {
            V slimmed = demoter.apply(old);
            if (slimmed != null && slimmed != old) {
                v.casValue(old, slimmed);                 // 失败 = 前台刚写入新值，保留新值
            }
        } catch (Throwable e) {
            log.error("[MultiLevelCache:{}] demoter 异常（保留原值）, tier: {}, key: {}", name, to.name, v.key, e);
        }
    }

    /** 真淘汰：在 CHM 桶锁内 CAS 退役（与 pin、读命中 READ_BIT、put 互斥）；钉住则挪去驻留层，刚被读命中则中断淘汰。 */
    private void evictOrRescue(Tier<K, V> t, CacheNode<K, V> v, EvictionCause cause) {
        if (v.consumeReadBit()) {
            // 淘汰中断：在维护扫描期间或有损读缓冲丢弃场景下发生了前台读命中，原地刷新热度并保留
            applyRead(v);
            return;
        }
        evictCandidate = v;
        evictWon = false;
        evictRetirePromise = null;
        Promise<Void> retirePromise;
        try {
            store.computeIfPresent(v.key, retireIfUnpinned);
        } finally {
            retirePromise = evictRetirePromise;
            evictRetirePromise = null;
            evictCandidate = null;
        }
        if (evictWon) {
            unlink(v, t);
            (cause == EvictionCause.CAPACITY ? t.capacityEvictCounter : t.expiredEvictCounter).increment();
            if (evictionListener != null || unloader != null) {
                if (evictions == null) {
                    evictions = new ArrayList<>();
                }
                evictions.add(new Eviction<>(v.key, v.value, cause, retirePromise));
            }
        } else if (v.isRetired() || store.get(v.key) != v) {
            unlink(v, t);                                 // 已被显式移除：只摘链
        } else if (v.pinCount() > 0) {
            // 仍在索引中且被钉住：挪去驻留层
            rescue(v);
        } else {
            // 仍在索引中且未钉住，但 tryRetire 失败 = 进桶锁前瞬间刚发生前台读命中（READ_BIT 置位）或刚 unpin：
            // 中断本次淘汰，按读访问刷新热度与队尾位置（零 IO 原地保留）
            v.consumeReadBit();
            applyRead(v);
        }
    }

    /** 钉住否决：节点在可淘汰层被选中时（pin 刚发生、归位尚未消化），直接挪去驻留层。 */
    private void rescue(CacheNode<K, V> v) {
        unlink(v, tiers[v.tier]);
        link(v, tiers[pinTier]);
    }

    private void link(CacheNode<K, V> n, Tier<K, V> t) {
        n.weight = Math.max(0L, t.policy.weigh(n.key, n.value));
        n.accessTime = now;
        n.tier = t.index;
        t.policy.onEnter(n);
        if (t.accessOrder != null) {
            t.accessOrder.addLast(n);
        }
        t.weightedSize += n.weight;
    }

    private void unlink(CacheNode<K, V> n, Tier<K, V> t) {
        t.policy.onLeave(n);
        if (t.accessOrder != null) {
            t.accessOrder.remove(n);
        }
        t.weightedSize -= n.weight;
        n.policyData = null;
        n.tier = -1;
    }

    private void reweigh(CacheNode<K, V> n, Tier<K, V> t) {
        long w = Math.max(0L, t.policy.weigh(n.key, n.value));
        if (w != n.weight) {
            t.weightedSize += w - n.weight;
            n.weight = w;
        }
    }

    private void warnIfOverflow(Tier<K, V> t) {
        if (t.weightedSize <= t.maxWeight || (t.warned && now - t.lastWarnNanos < WARN_INTERVAL_NANOS)) {
            return;
        }
        t.warned = true;
        t.lastWarnNanos = now;
        log.warn("[MultiLevelCache:{}] 驻留层超过容量（只告警不淘汰）, tier: {}, size: {}, max: {}",
                name, t.name, t.weightedSize, t.maxWeight);
    }

    /** 在维护锁内回调：maintainNow 返回即保证此前做出的淘汰都已通知到。 */
    private void notifyEvictions() {
        List<Eviction<K, V>> evicted = evictions;
        evictions = null;
        if (evicted == null) {
            return;
        }
        for (Eviction<K, V> e : evicted) {
            if (evictionListener != null) {
                try {
                    evictionListener.onEvict(e.key(), e.value(), e.cause());
                } catch (Throwable t) {
                    log.error("[MultiLevelCache:{}] 淘汰回调异常, key: {}", name, e.key(), t);
                }
            }
            if (unloader != null && e.retirePromise() != null) {
                invokeUnloader(e.key(), e.value(), e.retirePromise(), unloader);
            }
        }
    }

    private void invokeUnloader(K key, V value, Promise<Void> retirePromise,
                                BiFunction<K, V, Future<Void>> effectiveUnloader) {
        Future<Void> published = publishRetire(key, retirePromise.future());
        Future<Void> cleanup;
        try {
            Future<Void> f = effectiveUnloader.apply(key, value);
            cleanup = f == null ? Future.succeededFuture() : f;
        } catch (Throwable t) {
            log.error("[MultiLevelCache:{}] 异步卸载异常, key: {}", name, key, t);
            cleanup = Future.failedFuture(t);
        }
        finishRetire(key, value, effectiveUnloader, published, retirePromise, cleanup, 0, false);
    }

    /** 把本次卸载接到同 key 尚未完成的屏障后面。返回值是 map 里的那条 Future，完成时按身份摘除。 */
    private Future<Void> publishRetire(K key, Future<Void> mine) {
        return retiring.compute(key, (k, prev) -> {
            if (prev == null || prev.isComplete() || prev == mine) {
                return mine;
            }
            return prev.compose(ignored -> mine);
        });
    }

    private void finishRetire(K key, V value, BiFunction<K, V, Future<Void>> retry,
                              Future<Void> published, Promise<Void> done, Future<Void> cleanup,
                              int attempt, boolean slow) {
        if (cleanup == null) {
            cleanup = Future.succeededFuture();
        }
        watchUnload(key, cleanup);
        cleanup.onComplete(ar -> {
            if (ar.succeeded()) {
                if (slow) {
                    unresolvedOpen.updateAndGet(open -> Math.max(0, open - 1));
                }
                done.tryComplete();
                retiring.remove(key, published);
                signalQuiescent();
                return;
            }
            if (closed) {
                markUnresolved(slow);
                log.error("[MultiLevelCache:{}] 退役卸载失败，缓存已关闭，屏障保持关闭, key: {}, attempt: {}",
                        name, key, attempt, ar.cause());
                signalQuiescent();
                return;
            }
            if (attempt >= MAX_RETIRE_ATTEMPTS) {
                markUnresolved(slow);
                if (slow) {
                    log.warn("[MultiLevelCache:{}] 退役卸载后台重试仍失败, key: {}, intervalMs: {}",
                            name, key, retireBackgroundRetryMs, ar.cause());
                } else {
                    log.error("[MultiLevelCache:{}] 退役卸载快重试耗尽，转入低频后台重试, key: {}, attempt: {}, intervalMs: {}",
                            name, key, attempt, retireBackgroundRetryMs, ar.cause());
                }
                scheduleRetireRetry(key, value, retry, published, done, attempt, true, retireBackgroundRetryMs);
                return;
            }
            long delayMs = 50L << Math.min(attempt, 4);
            scheduleRetireRetry(key, value, retry, published, done, attempt + 1, false, delayMs);
        });
    }

    /** 第一次进入低频重试时记数。已经在低频里的失败不再累加。 */
    private void markUnresolved(boolean alreadySlow) {
        if (alreadySlow) {
            return;
        }
        unresolvedOpen.incrementAndGet();
        MetricsManager.increment(MultiLevelCacheMetric.RETIRE_UNRESOLVED, TAG_CACHE, name);
    }

    private void scheduleRetireRetry(K key, V value, BiFunction<K, V, Future<Void>> retry,
                                     Future<Void> published, Promise<Void> done,
                                     int nextAttempt, boolean slow, long delayMs) {
        Maintainers.POOL.schedule(() -> {
            if (closed) {
                markUnresolved(slow);
                log.error("[MultiLevelCache:{}] 退役卸载失败，缓存已关闭，屏障保持关闭, key: {}, attempt: {}",
                        name, key, nextAttempt);
                signalQuiescent();
                return;
            }
            Future<Void> next;
            try {
                Future<Void> f = retry == null ? null : retry.apply(key, value);
                next = f == null ? Future.succeededFuture() : f;
            } catch (Throwable t) {
                next = Future.failedFuture(t);
            }
            finishRetire(key, value, retry, published, done, next, nextAttempt, slow);
        }, delayMs, TimeUnit.MILLISECONDS);
    }

    /** 到点只告警。卸载 Future 仍是屏障，不会因为超时被当成成功。 */
    private <T> void watchUnload(K key, Future<T> unload) {
        if (retireTimeoutMs <= 0 || unload == null || unload.isComplete()) {
            return;
        }
        ScheduledFuture<?> watch = Maintainers.POOL.schedule(() -> {
            if (!unload.isComplete()) {
                MetricsManager.increment(MultiLevelCacheMetric.RETIRE_TIMEOUT, TAG_CACHE, name);
                log.warn("[MultiLevelCache:{}] 退役卸载超过告警时限，屏障继续等待, key: {}", name, key);
            }
        }, retireTimeoutMs, TimeUnit.MILLISECONDS);
        unload.onComplete(ar -> watch.cancel(false));
    }

    // ======================== 类型 ========================

    /** 真淘汰原因（显式 remove/invalidate 不回调监听器）。 */
    public enum EvictionCause {
        /** 最后一个可淘汰层容量收缩 */
        CAPACITY,
        /** 空闲过期（expireAfterAccess 到期） */
        EXPIRED
    }

    /** 真淘汰监听器：在维护线程、维护锁内回调，只允许投递异步动作，禁止阻塞、禁止调用 maintainNow。 */
    @FunctionalInterface
    public interface EvictionListener<K, V> {
        void onEvict(K key, V value, EvictionCause cause);
    }

    /**
     * 加载结果被丢弃时的清理监听器（settle 冲突，或超时后旧代加载迟到成功）。
     * 返回的 Future 与淘汰/移除共用退役屏障：完成前同 key 不会开始新加载。
     */
    @FunctionalInterface
    public interface DiscardListener<K, V> {
        Future<Void> onDiscard(K key, V value);
    }

    private record Eviction<K, V>(K key, V value, EvictionCause cause, Promise<Void> retirePromise) {
    }

    /** 层运行时（weightedSize 之外的可变字段只在维护锁内读写）。 */
    private static final class Tier<K, V> {
        final TierSpec<K, V> spec;
        final String name;
        final int index;
        final TierPolicy<K, V> policy;
        final boolean evictable;
        final long maxWeight;
        final long idleNanos;
        final UnaryOperator<V> demoter;
        /** 非空 = 本层需要空闲过期且策略不是访问序，由框架额外维护访问序 */
        final AccessOrder<K, V> accessOrder;
        int demoteTo = -1;
        int promoteTo = -1;
        volatile long weightedSize;
        boolean warned;
        long lastWarnNanos;
        Counter capacityEvictCounter;
        Counter expiredEvictCounter;
        Counter demoteCounter;
        Counter promoteCounter;

        Tier(TierSpec<K, V> spec, int index, TierPolicy<K, V> policy) {
            this.spec = spec;
            this.name = spec.name();
            this.index = index;
            this.policy = policy;
            this.evictable = policy.evictable();
            this.maxWeight = spec.capacity();
            this.idleNanos = evictable ? spec.idleNanos() : 0L;
            this.demoter = spec.demoterFn();
            this.accessOrder = idleNanos > 0 && !policy.accessOrdered() ? new AccessOrder<>() : null;
        }
    }

    /** 框架访问序链（节点的 accessPrev/accessNext，与策略顺序结构互不干扰）。 */
    private static final class AccessOrder<K, V> {
        private CacheNode<K, V> first;
        private CacheNode<K, V> last;

        CacheNode<K, V> peekFirst() {
            return first;
        }

        void addLast(CacheNode<K, V> n) {
            n.accessNext = null;
            n.accessPrev = last;
            if (last != null) {
                last.accessNext = n;
            } else {
                first = n;
            }
            last = n;
        }

        void remove(CacheNode<K, V> n) {
            CacheNode<K, V> p = n.accessPrev;
            CacheNode<K, V> x = n.accessNext;
            if (p != null) {
                p.accessNext = x;
            } else {
                first = x;
            }
            if (x != null) {
                x.accessPrev = p;
            } else {
                last = p;
            }
            n.accessPrev = null;
            n.accessNext = null;
        }

        void moveToLast(CacheNode<K, V> n) {
            if (last != n) {
                remove(n);
                addLast(n);
            }
        }
    }

    // ======================== 共享维护线程池与周期 tick ========================

    private static ScheduledFuture<?> scheduleTicker(MultiLevelCache<?, ?> cache, Duration interval) {
        if (interval == null || interval.isZero() || interval.isNegative()) {
            return null;
        }
        long nanos = interval.toNanos();
        Ticker tick = new Ticker(cache);
        ScheduledFuture<?> f = Maintainers.POOL.scheduleWithFixedDelay(tick, nanos, nanos, TimeUnit.NANOSECONDS);
        tick.self = f;
        return f;
    }

    /** 周期 tick 只弱引用缓存：缓存被丢弃后自动取消，不会因调度器持有而泄漏。 */
    private static final class Ticker implements Runnable {
        private final WeakReference<MultiLevelCache<?, ?>> ref;
        private volatile ScheduledFuture<?> self;

        Ticker(MultiLevelCache<?, ?> cache) {
            this.ref = new WeakReference<>(cache);
        }

        @Override
        public void run() {
            MultiLevelCache<?, ?> cache = ref.get();
            if (cache == null || cache.closed) {
                ScheduledFuture<?> f = self;
                if (f != null) {
                    f.cancel(false);
                }
                return;
            }
            cache.scheduleDrain();
        }
    }

    private static final class Maintainers {
        static final ScheduledThreadPoolExecutor POOL = create();

        private static ScheduledThreadPoolExecutor create() {
            AtomicInteger seq = new AtomicInteger();
            int threads = Math.clamp(Runtime.getRuntime().availableProcessors(), 1, 2);
            ScheduledThreadPoolExecutor pool = new ScheduledThreadPoolExecutor(threads, r -> {
                Thread t = new Thread(r, "mlcache-maintainer-" + seq.incrementAndGet());
                t.setDaemon(true);
                return t;
            });
            pool.setRemoveOnCancelPolicy(true);
            return pool;
        }
    }

    // ======================== 构建器 ========================

    public static <K, V> Builder<K, V> builder() {
        return new Builder<>();
    }

    public static final class Builder<K, V> {
        private final List<TierSpec<K, V>> specs = new ArrayList<>(4);
        private String name = "unnamed";
        private Function<K, Future<V>> loader;
        private Duration loadTimeout;
        private BiFunction<K, V, TierSpec<K, V>> tierResolver;
        private EvictionListener<K, V> evictionListener;
        private BiFunction<K, V, Future<Void>> unloader;
        private DiscardListener<K, V> discardListener;
        private Executor executor;
        private Duration maintenanceInterval = Duration.ofSeconds(1);
        private Duration retireTimeout;
        private Duration retireBackgroundRetry;

        public Builder<K, V> name(String name) {
            this.name = Objects.requireNonNull(name, "name");
            return this;
        }

        /** 按查找/降级顺序追加一层（自上而下）。 */
        public Builder<K, V> addTier(TierSpec<K, V> spec) {
            this.specs.add(Objects.requireNonNull(spec, "spec"));
            return this;
        }

        public Builder<K, V> loader(Function<K, Future<V>> loader) {
            this.loader = loader;
            return this;
        }

        public Builder<K, V> loadTimeout(Duration timeout) {
            this.loadTimeout = timeout;
            return this;
        }

        /**
         * 卸载告警时限。到点只打点，屏障继续等到卸载成功。
         * null / 0 = 不设告警。
         */
        public Builder<K, V> retireTimeout(Duration timeout) {
            this.retireTimeout = timeout;
            return this;
        }

        /**
         * 快重试耗尽后的后台重试间隔。屏障保持关闭，直到卸载成功。
         * null = 30 秒。
         */
        public Builder<K, V> retireBackgroundRetry(Duration interval) {
            this.retireBackgroundRetry = interval;
            return this;
        }

        /** 无显式层的 put / 加载沉淀落哪层；返回 null 或不配置 = 第一个可淘汰层。 */
        public Builder<K, V> tierResolver(BiFunction<K, V, TierSpec<K, V>> resolver) {
            this.tierResolver = resolver;
            return this;
        }

        public Builder<K, V> evictionListener(EvictionListener<K, V> listener) {
            this.evictionListener = listener;
            return this;
        }

        /**
         * 异步卸载器（两阶段退役）：节点在 CHM 桶锁内退役的同时登记卸载 Future，
         * 同 key 的新加载必须等该卸载 Future 完成后才会触发 {@code loader}。
         */
        public Builder<K, V> unloader(BiFunction<K, V, Future<Void>> unloader) {
            this.unloader = unloader;
            return this;
        }

        /**
         * 加载结果被丢弃时的清理回调（如 {@code settle} 时已被显式写入抢占，或 {@code loadTimeout} 后旧代迟到完成）。
         */
        public Builder<K, V> discardListener(DiscardListener<K, V> listener) {
            this.discardListener = listener;
            return this;
        }

        /** 维护执行器（默认共享维护线程池）；测试可传 {@code Runnable::run} 获得同步确定性。 */
        public Builder<K, V> executor(Executor executor) {
            this.executor = executor;
            return this;
        }

        /** 周期维护间隔（空闲过期粒度、低读量时的排序追赶），默认 1s；0 = 关闭周期 tick。 */
        public Builder<K, V> maintenanceInterval(Duration interval) {
            this.maintenanceInterval = interval;
            return this;
        }

        public MultiLevelCache<K, V> build() {
            if (specs.isEmpty()) {
                throw new IllegalStateException("至少需要一层（addTier）");
            }
            Set<String> names = new HashSet<>();
            Set<TierSpec<K, V>> seen = Collections.newSetFromMap(new IdentityHashMap<>());
            List<TierPolicy<K, V>> policies = new ArrayList<>(specs.size());
            for (TierSpec<K, V> spec : specs) {
                if (!seen.add(spec)) {
                    throw new IllegalArgumentException("同一层规格重复添加: " + spec);
                }
                if (spec.isBound()) {
                    throw new IllegalStateException("层规格已绑定到其他缓存: " + spec);
                }
                if (!names.add(spec.name())) {
                    throw new IllegalArgumentException("层名重复: " + spec);
                }
                policies.add(Objects.requireNonNull(spec.policyFactory().get(),
                        "层 " + spec + " 的策略工厂返回 null"));
            }
            return new MultiLevelCache<>(this, policies);
        }
    }
}
