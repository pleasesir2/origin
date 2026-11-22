package org.playmore.api.cache.multilevel;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import org.junit.Test;
import org.playmore.api.cache.multilevel.MultiLevelCache.EvictionCause;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * {@link MultiLevelCache} 行为上锁：任意组装 / 写入不丢 / 读己之写 / 钉住硬保证 /
 * 优先级淘汰 / LRU 兜底 / 降级跳过驻留层 / 瘦身 / 精确空闲过期 / 回升 / 组合校验 / 异步加载 / 并发一致性。
 * <p>
 * 除并发用例外均用「不执行」的维护执行器 + {@link MultiLevelCache#maintainNow()}，
 * 维护时机完全由用例控制。
 *
 * @author playmore
 */
public class MultiLevelCacheTest {

    /** 吞掉按需维护任务：维护只在用例显式 maintainNow 时发生 */
    private static final Executor MANUAL = r -> { };

    private static <K, V> MultiLevelCache.Builder<K, V> manual(String name) {
        return MultiLevelCache.<K, V>builder()
                .name(name)
                .executor(MANUAL)
                .maintenanceInterval(Duration.ZERO);
    }

    // ======================== 基础读写 ========================

    @Test
    public void putGetPeekRemove() {
        TierSpec<Long, String> offline = TierSpec.lru("offline");
        MultiLevelCache<Long, String> cache = MultiLevelCache.<Long, String>builder()
                .name("t-basic").addTier(offline).build();

        cache.put(1L, "v1", offline);
        assertEquals("v1", cache.getIfPresent(1L));
        assertEquals("v1", cache.peek(1L));
        cache.maintainNow();
        assertSame(offline, cache.tierOf(1L));

        assertEquals("v1", cache.remove(1L));
        cache.maintainNow();
        assertNull(cache.peek(1L));
        assertNull(cache.tierOf(1L));
        assertEquals(0L, cache.tierSize(offline));
        cache.close();
    }

    @Test
    public void readYourWritesWithoutMaintenance() {
        TierSpec<Long, String> lru = TierSpec.lru("lru");
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-ryw").addTier(lru).build();

        cache.put(1L, "v1", lru);
        cache.maintainNow();
        cache.put(1L, "v2", lru);
        assertEquals("写入在调用线程上立即可见，不等维护", "v2", cache.getIfPresent(1L));
        cache.close();
    }

    // ======================== 写入永不丢弃 ========================

    @Test
    public void writesAreNeverDroppedEvenWithoutMaintenance() {
        AtomicInteger evicted = new AtomicInteger();
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(1_000);
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-nodrop")
                .addTier(lru)
                .evictionListener((k, v, c) -> evicted.incrementAndGet())
                .build();

        int n = 50_000;
        for (long i = 0; i < n; i++) {
            cache.put(i, "v" + i, lru);
        }
        cache.maintainNow();

        assertEquals("每个写入都必须归位并参与容量收缩", 1_000L, cache.tierSize(lru));
        assertEquals(1_000, cache.size());
        assertEquals(n - 1_000, evicted.get());
        cache.close();
    }

    // ======================== 钉住：绝不淘汰 ========================

    @Test
    public void pinnedEntryNeverEvictedUnderCapacityPressure() {
        TierSpec<Long, String> online = TierSpec.pinned("online");
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(3);
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-pin")
                .addTier(online).addTier(lru).build();

        cache.put(1L, "online", lru);
        assertTrue(cache.pin(1L));
        for (long i = 100; i < 130; i++) {
            cache.put(i, "offline-" + i, lru);
        }
        cache.maintainNow();

        assertEquals("online", cache.peek(1L));
        assertSame(online, cache.tierOf(1L));
        assertEquals(3L, cache.tierSize(lru));
        cache.close();
    }

    /**
     * 钉住恰好发生在维护线程选中牺牲者之后、退役之前：退役 CAS 必须失败并改为挪去驻留层。
     * 走过期扫描路径——它不预检钉住，直接进入退役 CAS。
     */
    @Test
    public void pinRacingWithEvictionVetoesIt() throws Exception {
        AtomicReference<MultiLevelCache<Long, String>> ref = new AtomicReference<>();
        AtomicBoolean armed = new AtomicBoolean();
        CopyOnWriteArrayList<Long> evicted = new CopyOnWriteArrayList<>();
        TierSpec<Long, String> online = TierSpec.pinned("online");
        TierSpec<Long, String> lru = TierSpec.<Long, String>of("lru", () -> new PinOnSelectPolicy(ref, armed, 1L))
                .expireAfterAccess(Duration.ofMillis(20));
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-pin-race")
                .addTier(online).addTier(lru)
                .evictionListener((k, v, c) -> evicted.add(k))
                .build();
        ref.set(cache);

        cache.put(1L, "a", lru);
        cache.maintainNow();
        TimeUnit.MILLISECONDS.sleep(50);
        armed.set(true);
        cache.maintainNow();

        assertTrue("被钉住的 key 不得触发淘汰", evicted.isEmpty());
        assertEquals("a", cache.peek(1L));
        assertSame(online, cache.tierOf(1L));
        cache.close();
    }

    /** 委托 LRU；armed 后在 key 被选为牺牲者的一刻 pin 它（模拟其它线程的 pin 落在选中与退役之间）。 */
    private static final class PinOnSelectPolicy implements TierPolicy<Long, String> {
        private final LruPolicy<Long, String> lru = new LruPolicy<>();
        private final AtomicReference<MultiLevelCache<Long, String>> cache;
        private final AtomicBoolean armed;
        private final long target;

        PinOnSelectPolicy(AtomicReference<MultiLevelCache<Long, String>> cache, AtomicBoolean armed, long target) {
            this.cache = cache;
            this.armed = armed;
            this.target = target;
        }

        @Override
        public boolean accessOrdered() {
            return true;
        }

        @Override
        public void onEnter(CacheNode<Long, String> node) {
            lru.onEnter(node);
        }

        @Override
        public void onAccess(CacheNode<Long, String> node) {
            lru.onAccess(node);
        }

        @Override
        public void onLeave(CacheNode<Long, String> node) {
            lru.onLeave(node);
        }

        @Override
        public CacheNode<Long, String> selectVictim() {
            CacheNode<Long, String> v = lru.selectVictim();
            if (v != null && v.key() == target && armed.get() && !v.pinned()) {
                cache.get().pin(target);
            }
            return v;
        }
    }

    @Test
    public void pinReturningTrueGuaranteesNoEvictionUnderConcurrency() throws Exception {
        Set<Long> evicted = ConcurrentHashMap.newKeySet();
        Set<Long> pinned = ConcurrentHashMap.newKeySet();
        TierSpec<Long, String> online = TierSpec.pinned("online");
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(64);
        MultiLevelCache<Long, String> cache = MultiLevelCache.<Long, String>builder()
                .name("t-pin-concurrent")
                .addTier(online).addTier(lru)
                .evictionListener((k, v, c) -> evicted.add(k))
                .build();

        int flooders = 3;
        CountDownLatch done = new CountDownLatch(flooders + 1);
        ExecutorService pool = Executors.newFixedThreadPool(flooders + 1);
        pool.execute(() -> {
            try {
                for (long i = 0; i < 5_000; i++) {
                    long key = 1_000_000L + i;
                    cache.put(key, "p", lru);
                    if (cache.pin(key)) {
                        pinned.add(key);
                    }
                }
            } finally {
                done.countDown();
            }
        });
        for (int t = 0; t < flooders; t++) {
            pool.execute(() -> {
                try {
                    ThreadLocalRandom r = ThreadLocalRandom.current();
                    for (int i = 0; i < 100_000; i++) {
                        cache.put((long) r.nextInt(100_000), "x", lru);
                    }
                } finally {
                    done.countDown();
                }
            });
        }
        assertTrue(done.await(60, TimeUnit.SECONDS));
        pool.shutdownNow();
        cache.maintainNow();

        assertFalse("应有 pin 成功的 key", pinned.isEmpty());
        for (Long key : pinned) {
            assertFalse("pin 成功后被淘汰: " + key, evicted.contains(key));
            assertSame(online, cache.tierOf(key));
        }
        assertTrue(cache.tierSize(lru) <= 64);
        cache.close();
    }

    @Test
    public void unpinReturnsToHomeTierAndMoveWhilePinnedIsDeferred() {
        TierSpec<Long, String> online = TierSpec.pinned("online");
        TierSpec<Long, String> offline = TierSpec.priority("offline");
        TierSpec<Long, String> lru = TierSpec.lru("lru");
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-unpin")
                .addTier(online).addTier(offline).addTier(lru).build();

        cache.put(1L, "v", offline);
        assertTrue(cache.pin(1L));
        assertTrue(cache.pin(1L));                       // 可重入
        assertTrue(cache.move(1L, lru));                 // 钉住期间只记录期望层
        cache.maintainNow();
        assertSame(online, cache.tierOf(1L));

        assertTrue(cache.unpin(1L));
        cache.maintainNow();
        assertSame("仍有一次钉住", online, cache.tierOf(1L));

        assertTrue(cache.unpin(1L));
        assertFalse("计数已归零", cache.unpin(1L));
        cache.maintainNow();
        assertSame(lru, cache.tierOf(1L));
        cache.close();
    }

    @Test
    public void removeOverridesPin() {
        TierSpec<Long, String> online = TierSpec.pinned("online");
        TierSpec<Long, String> lru = TierSpec.lru("lru");
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-remove-pin")
                .addTier(online).addTier(lru).build();

        cache.put(1L, "v", lru);
        cache.pin(1L);
        cache.maintainNow();
        assertEquals("v", cache.remove(1L));
        cache.maintainNow();
        assertNull(cache.peek(1L));
        assertFalse(cache.isPinned(1L));
        assertEquals(0L, cache.tierSize(online));
        assertFalse("已移除的 key 不能再 pin", cache.pin(1L));
        cache.close();
    }

    @Test
    public void pinRequiresResidentTier() {
        TierSpec<Long, String> lru = TierSpec.lru("lru");
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-no-resident")
                .addTier(lru).build();
        cache.put(1L, "v", lru);
        assertThrows(IllegalStateException.class, () -> cache.pin(1L));
        cache.close();
    }

    // ======================== 保留优先级层 ========================

    @Test
    public void priorityTierDemotesLowestPriorityFirst() {
        TierSpec<Long, String> online = TierSpec.pinned("online");
        TierSpec<Long, String> offline = TierSpec.<Long, String>priority("offline").maxWeight(3);
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(100);
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-priority")
                .addTier(online).addTier(offline).addTier(lru).build();

        cache.put(1L, "a", offline, 100);
        cache.put(2L, "b", offline, 50);
        cache.put(3L, "c", offline, 10);
        cache.put(4L, "d", offline, 70);
        cache.put(5L, "e", offline, 60);
        cache.put(6L, "f", offline, 90);
        cache.maintainNow();

        for (long k : new long[]{1, 6, 4}) {
            assertSame("高优先级留在 offline: " + k, offline, cache.tierOf(k));
        }
        for (long k : new long[]{3, 2, 5}) {
            assertSame("低优先级降级到 lru: " + k, lru, cache.tierOf(k));
        }
        cache.close();
    }

    @Test
    public void reprioritizeRebucketsInPlace() {
        TierSpec<Long, String> offline = TierSpec.<Long, String>priority("offline").maxWeight(3);
        TierSpec<Long, String> lru = TierSpec.lru("lru");
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-reprioritize")
                .addTier(offline).addTier(lru).build();

        cache.put(1L, "a", offline, 10);
        cache.put(2L, "b", offline, 20);
        cache.put(3L, "c", offline, 30);
        cache.maintainNow();
        assertTrue(cache.move(1L, offline, 100));        // 原本最低，改价后最高
        cache.put(4L, "d", offline, 40);
        cache.maintainNow();

        assertSame(lru, cache.tierOf(2L));
        assertSame(offline, cache.tierOf(1L));
        cache.close();
    }

    // ======================== LRU 兜底 / 降级链 ========================

    @Test
    public void lruTierEvictsLeastRecentlyUsedWithListener() {
        CopyOnWriteArrayList<String> evicted = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<EvictionCause> causes = new CopyOnWriteArrayList<>();
        TierSpec<String, String> lru = TierSpec.<String, String>lru("lru").maxWeight(3);
        MultiLevelCache<String, String> cache = MultiLevelCacheTest.<String, String>manual("t-lru")
                .addTier(lru)
                .evictionListener((k, v, c) -> {
                    evicted.add(k + "=" + v);
                    causes.add(c);
                })
                .build();

        cache.put("k1", "v1", lru);
        cache.put("k2", "v2", lru);
        cache.put("k3", "v3", lru);
        cache.maintainNow();
        cache.getIfPresent("k1");                        // k1 变最近访问 → 最久未访问是 k2
        cache.put("k4", "v4", lru);
        cache.put("k5", "v5", lru);
        cache.maintainNow();

        assertEquals(List.of("k2=v2", "k3=v3"), evicted);
        assertEquals(List.of(EvictionCause.CAPACITY, EvictionCause.CAPACITY), causes);
        assertNotNull(cache.peek("k1"));
        cache.close();
    }

    @Test
    public void demotionSkipsResidentTiers() {
        TierSpec<Long, String> hot = TierSpec.<Long, String>lru("hot").maxWeight(1);
        TierSpec<Long, String> resident = TierSpec.pinned("resident");
        TierSpec<Long, String> cold = TierSpec.<Long, String>lru("cold").maxWeight(10);
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-skip-resident")
                .addTier(hot).addTier(resident).addTier(cold).build();

        cache.put(1L, "a", hot);
        cache.put(2L, "b", hot);
        cache.maintainNow();

        assertSame("hot 的牺牲者跳过驻留层直接降到 cold", cold, cache.tierOf(1L));
        assertEquals(0L, cache.tierSize(resident));
        cache.close();
    }

    @Test
    public void demotionAppliesTargetTierDemoter() {
        TierSpec<Long, String> offline = TierSpec.<Long, String>priority("offline").maxWeight(1);
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(10).demoter(v -> "slim:" + v);
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-slim")
                .addTier(offline).addTier(lru).build();

        cache.put(1L, "fat", offline);
        cache.put(2L, "fat2", offline);
        cache.maintainNow();

        assertEquals("slim:fat", cache.peek(1L));
        assertSame(lru, cache.tierOf(1L));
        assertEquals("fat2", cache.peek(2L));
        cache.close();
    }

    /** 瘦身与前台写入竞争：瘦身用 CAS，绝不覆盖并发写入的新值。 */
    @Test
    public void demoterNeverOverwritesConcurrentWrite() {
        AtomicReference<MultiLevelCache<Long, String>> ref = new AtomicReference<>();
        AtomicReference<TierSpec<Long, String>> lruRef = new AtomicReference<>();
        TierSpec<Long, String> offline = TierSpec.<Long, String>priority("offline").maxWeight(1);
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(10).demoter(v -> {
            ref.get().put(1L, "fresh", lruRef.get());   // 瘦身计算期间前台写入了新值
            return "slim:" + v;
        });
        lruRef.set(lru);
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-slim-race")
                .addTier(offline).addTier(lru).build();
        ref.set(cache);

        cache.put(1L, "fat", offline);
        cache.put(2L, "fat2", offline);
        cache.maintainNow();
        cache.maintainNow();

        assertEquals("fresh", cache.peek(1L));
        cache.close();
    }

    @Test
    public void promoteOnAccessMovesBackUp() {
        TierSpec<Long, String> warm = TierSpec.<Long, String>lru("warm").maxWeight(1);
        TierSpec<Long, String> cold = TierSpec.<Long, String>lru("cold").maxWeight(10);
        cold.promoteOnAccess(warm);
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-promote")
                .addTier(warm).addTier(cold).build();

        cache.put(1L, "a", warm);
        cache.put(2L, "b", warm);
        cache.maintainNow();
        assertSame(cold, cache.tierOf(1L));

        cache.getIfPresent(1L);
        cache.maintainNow();
        assertSame("被读取后回升", warm, cache.tierOf(1L));
        assertSame("回升挤出原占位者", cold, cache.tierOf(2L));
        cache.close();
    }

    // ======================== 空闲过期 ========================

    @Test
    public void idleExpiryEvictsAndPinnedSurvives() throws Exception {
        CopyOnWriteArrayList<EvictionCause> causes = new CopyOnWriteArrayList<>();
        TierSpec<Long, String> online = TierSpec.pinned("online");
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").expireAfterAccess(Duration.ofMillis(80));
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-idle")
                .addTier(online).addTier(lru)
                .evictionListener((k, v, c) -> causes.add(c))
                .build();

        cache.put(1L, "cached", lru);
        cache.put(2L, "online", lru);
        cache.pin(2L);
        cache.maintainNow();
        assertNotNull("未到期不应淘汰", cache.peek(1L));

        TimeUnit.MILLISECONDS.sleep(150);
        cache.maintainNow();
        assertNull("空闲过期必须被淘汰", cache.peek(1L));
        assertEquals(List.of(EvictionCause.EXPIRED), causes);
        assertEquals("钉住不受空闲过期影响", "online", cache.peek(2L));
        cache.close();
    }

    /** 优先级层的过期按访问序判定：高优先级桶里闲置的条目同样会过期。 */
    @Test
    public void priorityTierIdleExpiryIsExact() throws Exception {
        TierSpec<Long, String> offline = TierSpec.<Long, String>priority("offline")
                .expireAfterAccess(Duration.ofMillis(100));
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-idle-priority")
                .addTier(offline).build();

        cache.put(1L, "vip-idle", offline, 1_000);
        cache.maintainNow();
        TimeUnit.MILLISECONDS.sleep(150);
        cache.put(2L, "fresh-low", offline, 0);
        cache.maintainNow();

        assertNull("高优先级但闲置超时，必须过期", cache.peek(1L));
        assertNotNull(cache.peek(2L));
        cache.close();
    }

    // ======================== 组合校验 ========================

    @Test
    public void buildRejectsInvalidCompositions() {
        TierSpec<Long, String> a = TierSpec.lru("same");
        TierSpec<Long, String> b = TierSpec.lru("same");
        assertThrows("层名重复", IllegalArgumentException.class,
                () -> MultiLevelCacheTest.<Long, String>manual("t-dup-name").addTier(a).addTier(b).build());

        TierSpec<Long, String> c = TierSpec.lru("c");
        assertThrows("同一规格加两次", IllegalArgumentException.class,
                () -> MultiLevelCacheTest.<Long, String>manual("t-dup-spec").addTier(c).addTier(c).build());

        TierSpec<Long, String> resident = TierSpec.pinned("resident");
        TierSpec<Long, String> d = TierSpec.<Long, String>lru("d").promoteOnAccess(resident);
        assertThrows("不能回升到驻留层", IllegalArgumentException.class,
                () -> MultiLevelCacheTest.<Long, String>manual("t-promote-resident").addTier(resident).addTier(d).build());

        TierSpec<Long, String> owned = TierSpec.lru("owned");
        MultiLevelCache<Long, String> first = MultiLevelCacheTest.<Long, String>manual("t-owner").addTier(owned).build();
        assertThrows("已绑定规格不可复用", IllegalStateException.class,
                () -> MultiLevelCacheTest.<Long, String>manual("t-owner-2").addTier(owned).build());
        assertThrows("已绑定规格不可再修改", IllegalStateException.class, () -> owned.maxWeight(1));

        TierSpec<Long, String> foreign = TierSpec.lru("foreign");
        MultiLevelCacheTest.<Long, String>manual("t-foreign").addTier(foreign).build();
        assertThrows("不属于本缓存的层", IllegalArgumentException.class, () -> first.put(1L, "v", foreign));
        first.close();
    }

    @Test
    public void sameThreadExecutorMaintainsSynchronously() {
        AtomicInteger evicted = new AtomicInteger();
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(2);
        MultiLevelCache<Long, String> cache = MultiLevelCache.<Long, String>builder()
                .name("t-same-thread")
                .executor(Runnable::run)
                .maintenanceInterval(Duration.ZERO)
                .addTier(lru)
                .evictionListener((k, v, c) -> evicted.incrementAndGet())
                .build();

        cache.put(1L, "a", lru);
        cache.put(2L, "b", lru);
        cache.put(3L, "c", lru);

        assertEquals(2, cache.size());
        assertEquals(1, evicted.get());
        cache.close();
    }

    // ======================== 异步加载 ========================

    @Test
    public void asyncLoadDeduplicatesConcurrentGets() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        Promise<String> gate = Promise.promise();
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(10);
        MultiLevelCache<Long, String> cache = MultiLevelCache.<Long, String>builder()
                .name("t-dedup")
                .addTier(lru)
                .loader(k -> {
                    loads.incrementAndGet();
                    return gate.future();
                })
                .build();

        Future<String> f1 = cache.getAsync(1L);
        Future<String> f2 = cache.getAsync(1L);
        Future<String> f3 = cache.getAsync(1L);
        assertEquals("同 key 并发必须单飞", 1, loads.get());
        assertEquals(1, cache.inFlightSize());

        gate.tryComplete("loaded");
        assertEquals("loaded", f1.toCompletionStage().toCompletableFuture().get(1, TimeUnit.SECONDS));
        assertEquals("loaded", f2.toCompletionStage().toCompletableFuture().get(1, TimeUnit.SECONDS));
        assertEquals("loaded", f3.toCompletionStage().toCompletableFuture().get(1, TimeUnit.SECONDS));
        assertEquals("沉淀后可快速命中", "loaded", cache.getIfPresent(1L));
        cache.close();
    }

    @Test
    public void loadTimeoutAllowsNewGenerationAndFencesLateCompletion() throws Exception {
        ConcurrentLinkedQueue<Promise<String>> promises = new ConcurrentLinkedQueue<>();
        AtomicInteger loads = new AtomicInteger();
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(10);
        MultiLevelCache<Long, String> cache = MultiLevelCache.<Long, String>builder()
                .name("t-fence")
                .addTier(lru)
                .loader(k -> {
                    loads.incrementAndGet();
                    Promise<String> p = Promise.promise();
                    promises.add(p);
                    return p.future();
                })
                .loadTimeout(Duration.ofMillis(60))
                .build();

        // 1) 旧代 A：永不按时完成 → 超时失败，在途清空
        Future<String> fA = cache.getAsync(1L);
        Throwable err = awaitFailure(fA);
        assertTrue("失败原因应为 TimeoutException，实际: " + err,
                err instanceof java.util.concurrent.TimeoutException);
        assertEquals(0, cache.inFlightSize());

        // 2) 新代必须等旧代迟到结果离开退役屏障后才加载，迟到值不得覆盖新代
        Future<String> fB = cache.getAsync(1L);
        assertEquals("旧代未结束前不得开始新加载", 1, loads.get());
        assertFalse(fB.isComplete());
        promises.poll().complete("A-late");
        assertEquals(2, loads.get());
        promises.poll().complete("B");
        assertEquals("B", fB.toCompletionStage().toCompletableFuture().get(1, TimeUnit.SECONDS));
        assertEquals("旧代 A 迟到不得覆盖沉淀", "B", cache.peek(1L));
        cache.close();
    }

    @Test
    public void loadNeverOverwritesExplicitPutDuringFlight() throws Exception {
        Promise<String> gate = Promise.promise();
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(10);
        MultiLevelCache<Long, String> cache = MultiLevelCache.<Long, String>builder()
                .name("t-load-vs-put")
                .addTier(lru)
                .loader(k -> gate.future())
                .build();

        Future<String> f = cache.getAsync(1L);
        cache.put(1L, "explicit", lru);
        gate.complete("loaded-stale");
        assertEquals("loaded-stale", f.toCompletionStage().toCompletableFuture().get(1, TimeUnit.SECONDS));
        assertEquals("显式写入更新，优先于加载结果", "explicit", cache.peek(1L));
        cache.close();
    }

    @Test
    public void getWithCustomLoaderAndNullResultDoesNotSettle() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(10);
        MultiLevelCache<Long, String> cache = MultiLevelCache.<Long, String>builder()
                .name("t-get-custom-null")
                .addTier(lru)
                .loader(k -> {
                    loads.incrementAndGet();
                    return Future.succeededFuture(k == 404L ? null : "default-" + k);
                })
                .build();

        // 1) loader 返回 null（目标不存在）：不抛错、不沉淀入缓存
        String absent = cache.get(404L).toCompletionStage().toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertNull("目标不存在应返回 null", absent);
        assertNull("null 结果不得沉淀入缓存", cache.peek(404L));
        assertEquals(0, cache.size());

        // 2) 自定义 loader 沉淀后，后续 get 直接走缓存命中（不再触发 loader）
        String custom = cache.get(1L, k -> {
            loads.incrementAndGet();
            return Future.succeededFuture("custom-" + k);
        }).toCompletionStage().toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertEquals("custom-1", custom);
        int countAfterFirstLoad = loads.get();
        assertEquals("custom-1", cache.get(1L).toCompletionStage().toCompletableFuture().get(1, TimeUnit.SECONDS));
        assertEquals("命中缓存不应再次触发 loader", countAfterFirstLoad, loads.get());
        cache.close();
    }

    @Test
    public void discardListenerInvokedOnSettleConflictAndLateTimeoutLoad() throws Exception {
        CopyOnWriteArrayList<String> discarded = new CopyOnWriteArrayList<>();
        Promise<String> conflictGate = Promise.promise();
        Promise<String> timeoutGate = Promise.promise();
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(10);
        MultiLevelCache<Long, String> cache = MultiLevelCache.<Long, String>builder()
                .name("t-discard")
                .addTier(lru)
                .loadTimeout(Duration.ofMillis(50))
                .loader(k -> k == 1L ? conflictGate.future() : timeoutGate.future())
                .discardListener((k, v) -> {
                    discarded.add(k + ":" + v);
                    return Future.succeededFuture();
                })
                .build();

        // 1) 加载期间发生显式 put，settle 丢弃加载结果时必须回调 discardListener
        Future<String> f1 = cache.get(1L);
        cache.put(1L, "explicit-1", lru);
        conflictGate.complete("orphan-1");
        assertEquals("orphan-1", f1.toCompletionStage().toCompletableFuture().get(1, TimeUnit.SECONDS));
        assertEquals("explicit-1", cache.peek(1L));
        assertEquals(List.of("1:orphan-1"), discarded);

        // 2) 加载超时后底层 Future 迟到完成，必须回调 discardListener 回收孤儿实例
        Future<String> f2 = cache.get(2L);
        assertTrue(awaitFailure(f2) instanceof java.util.concurrent.TimeoutException);
        timeoutGate.complete("orphan-2");
        assertEquals(List.of("1:orphan-1", "2:orphan-2"), discarded);
        cache.close();
    }

    @Test
    public void readRacingWithEvictionInterruptsEvictionAndRetainsEntry() throws Exception {
        AtomicReference<MultiLevelCache<Long, String>> ref = new AtomicReference<>();
        AtomicBoolean armed = new AtomicBoolean();
        CopyOnWriteArrayList<Long> evicted = new CopyOnWriteArrayList<>();
        TierSpec<Long, String> lru = TierSpec.<Long, String>of("lru", () -> new ReadOnSelectPolicy(ref, armed, 1L))
                .expireAfterAccess(Duration.ofMillis(20));
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-read-race")
                .addTier(lru)
                .evictionListener((k, v, c) -> evicted.add(k))
                .build();
        ref.set(cache);

        cache.put(1L, "alive", lru);
        cache.maintainNow();
        TimeUnit.MILLISECONDS.sleep(50);
        armed.set(true);
        cache.maintainNow();

        assertTrue("淘汰扫描瞬间被前台读命中的节点应中断淘汰", evicted.isEmpty());
        assertEquals("alive", cache.peek(1L));
        cache.close();
    }

    private static final class ReadOnSelectPolicy implements TierPolicy<Long, String> {
        private final LruPolicy<Long, String> lru = new LruPolicy<>();
        private final AtomicReference<MultiLevelCache<Long, String>> cache;
        private final AtomicBoolean armed;
        private final long target;

        ReadOnSelectPolicy(AtomicReference<MultiLevelCache<Long, String>> cache, AtomicBoolean armed, long target) {
            this.cache = cache;
            this.armed = armed;
            this.target = target;
        }

        @Override
        public boolean accessOrdered() {
            return true;
        }

        @Override
        public void onEnter(CacheNode<Long, String> node) {
            lru.onEnter(node);
        }

        @Override
        public void onAccess(CacheNode<Long, String> node) {
            lru.onAccess(node);
        }

        @Override
        public void onLeave(CacheNode<Long, String> node) {
            lru.onLeave(node);
        }

        @Override
        public CacheNode<Long, String> selectVictim() {
            CacheNode<Long, String> v = lru.selectVictim();
            if (v != null && v.key() == target && armed.compareAndSet(true, false)) {
                cache.get().getIfPresent(target);
            }
            return v;
        }
    }

    private static Throwable awaitFailure(Future<String> f) throws Exception {
        try {
            f.toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            return e.getCause();
        }
        return null;
    }

    // ======================== 并发一致性 ========================

    @Test
    public void concurrentMixedOpsKeepAccountingConsistent() throws Exception {
        TierSpec<Long, String> online = TierSpec.pinned("online");
        TierSpec<Long, String> offline = TierSpec.<Long, String>priority("offline").maxWeight(500);
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(300);
        MultiLevelCache<Long, String> cache = MultiLevelCache.<Long, String>builder()
                .name("t-concurrent")
                .addTier(online).addTier(offline).addTier(lru)
                .build();

        int threads = 8;
        CountDownLatch done = new CountDownLatch(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        for (int t = 0; t < threads; t++) {
            pool.execute(() -> {
                try {
                    ThreadLocalRandom r = ThreadLocalRandom.current();
                    for (int i = 0; i < 20_000; i++) {
                        long key = r.nextInt(2_000);
                        switch (r.nextInt(7)) {
                            case 0 -> cache.put(key, "v" + i, offline, r.nextInt(10));
                            case 1 -> cache.put(key, "v" + i, lru);
                            case 2 -> cache.getIfPresent(key);
                            case 3 -> cache.pin(key);
                            case 4 -> cache.unpin(key);
                            case 5 -> cache.move(key, r.nextBoolean() ? offline : lru, r.nextInt(10));
                            default -> cache.remove(key);
                        }
                    }
                } finally {
                    done.countDown();
                }
            });
        }
        assertTrue("并发压测超时", done.await(60, TimeUnit.SECONDS));
        pool.shutdownNow();
        cache.maintainNow();

        long linked = cache.tierSize(online) + cache.tierSize(offline) + cache.tierSize(lru);
        assertEquals("每个存活条目恰好挂在一层上", cache.size(), linked);
        for (Long key : cache.keys()) {
            TierSpec<Long, String> tier = cache.tierOf(key);
            assertNotNull("存活条目必须已归位: " + key, tier);
            assertEquals("钉住与所在层一致: " + key, cache.isPinned(key), tier == online);
        }
        assertTrue(cache.tierSize(offline) <= 500);
        assertTrue(cache.tierSize(lru) <= 300);
        cache.close();
    }

    @Test
    public void retireTimeoutDoesNotOpenBarrier() throws Exception {
        TierSpec<Long, String> lru = TierSpec.lru("lru");
        Promise<Void> gate = Promise.promise();
        AtomicInteger loads = new AtomicInteger();
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-retire-hold")
                .addTier(lru)
                .loader(key -> {
                    loads.incrementAndGet();
                    return Future.succeededFuture("v" + key);
                })
                .unloader((key, value) -> gate.future())
                .retireTimeout(Duration.ofMillis(30))
                .build();
        cache.put(1L, "old", lru);
        assertEquals("old", cache.remove(1L));

        Future<String> again = cache.get(1L);
        Thread.sleep(80);
        assertFalse(again.isComplete());
        assertEquals(0, loads.get());

        gate.complete();
        assertEquals("v1", again.toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS));
        assertEquals(1, loads.get());
        cache.close();
    }

    @Test
    public void retireExhaustionKeepsBarrierUntilBackgroundRetrySucceeds() throws Exception {
        TierSpec<Long, String> lru = TierSpec.lru("lru");
        AtomicInteger unloads = new AtomicInteger();
        AtomicInteger loads = new AtomicInteger();
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-retire-bg")
                .addTier(lru)
                .loader(key -> {
                    loads.incrementAndGet();
                    return Future.succeededFuture("v" + key);
                })
                .unloader((key, value) -> unloads.getAndIncrement() < 4
                        ? Future.failedFuture("unload-failed")
                        : Future.succeededFuture())
                .retireBackgroundRetry(Duration.ofMillis(40))
                .build();
        cache.put(1L, "old", lru);
        assertEquals("old", cache.remove(1L));

        Future<String> again = cache.get(1L);
        Thread.sleep(120);
        assertFalse(again.isComplete());
        assertEquals(0, loads.get());

        assertEquals("v1", again.toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(1, loads.get());
        assertTrue(unloads.get() >= 5);
        assertEquals(0, cache.retiringSize());
        cache.close();
    }

    @Test
    public void shutdownWaitsForInFlightThenRejectsNewLoads() throws Exception {
        TierSpec<Long, String> lru = TierSpec.lru("lru");
        Promise<String> load = Promise.promise();
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-drain")
                .addTier(lru)
                .loader(key -> load.future())
                .build();
        Future<String> first = cache.get(1L);
        assertFalse(first.isComplete());
        assertFalse(cache.awaitInFlight(0));

        Future<String> rejected = cache.get(2L);
        assertTrue(rejected.failed());

        load.complete("v");
        assertTrue(cache.awaitInFlight(2_000));
        assertEquals("v", cache.peek(1L));
        assertEquals("v", first.toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS));
        cache.close();
    }

    @Test
    public void loadTimeoutIncludesRetireBarrierWaitAndNeverOpensOldBarrier() throws Exception {
        TierSpec<Long, String> lru = TierSpec.lru("lru");
        Promise<Void> retireGate = Promise.promise();
        AtomicInteger loads = new AtomicInteger();
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-barrier-deadline")
                .addTier(lru)
                .loadTimeout(Duration.ofMillis(60))
                .loader(key -> {
                    loads.incrementAndGet();
                    return Future.succeededFuture("v" + key);
                })
                .unloader((key, value) -> retireGate.future())
                .build();

        cache.put(1L, "old", lru);
        assertEquals("old", cache.remove(1L));
        assertEquals("旧代正在退役，屏障应处于占用态", 1, cache.retiringSize());

        // 新加载在等待旧代退役屏障期间直接命中统一 loadTimeout
        Future<String> timedOut = cache.get(1L);
        Throwable err = awaitFailure(timedOut);
        assertTrue("等待退役屏障超时应返回 TimeoutException，实际: " + err,
                err instanceof java.util.concurrent.TimeoutException);
        assertEquals("超时后在途占位应立即释放", 0, cache.inFlightSize());
        assertEquals("超时只能取消新需求，绝不能强行打开旧代退役屏障", 1, cache.retiringSize());
        assertEquals("屏障未打开前不得触发 loader", 0, loads.get());

        // 随后旧代卸载完成：已超时取消的新需求不得再拉起 loader，且终态计数恰好归零
        retireGate.complete();
        assertEquals(0, loads.get());
        assertEquals(0, cache.retiringSize());

        // 再次发起新加载：屏障已正常打开，本次加载正常成功
        String loaded = cache.get(1L).toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
        assertEquals("v1", loaded);
        assertEquals(1, loads.get());
        assertTrue("终态计数必须恰好归零", cache.awaitInFlight(500));
        cache.close();
    }

    @Test
    public void unifiedLoadDeadlineSpansBarrierAndLoaderAndDiscardsLateLoad() throws Exception {
        TierSpec<Long, String> lru = TierSpec.lru("lru");
        Promise<Void> retireGate = Promise.promise();
        Promise<String> loadGate = Promise.promise();
        CopyOnWriteArrayList<String> discarded = new CopyOnWriteArrayList<>();
        MultiLevelCache<Long, String> cache = MultiLevelCacheTest.<Long, String>manual("t-unified-deadline")
                .addTier(lru)
                .loadTimeout(Duration.ofMillis(90))
                .loader(key -> loadGate.future())
                .unloader((key, value) -> retireGate.future())
                .discardListener((k, v) -> {
                    discarded.add(k + ":" + v);
                    return Future.succeededFuture();
                })
                .build();

        cache.put(1L, "old", lru);
        cache.remove(1L);

        // 占位时刻起算 90ms 统一截止：屏障等待耗去 50ms，loader 再耗 70ms（单独看 70ms < 90ms，但总耗时 120ms > 90ms）
        Future<String> req = cache.get(1L);
        Thread.sleep(50);
        retireGate.complete();

        Throwable err = awaitFailure(req);
        assertTrue("屏障+加载总耗时超过统一 deadline 应超时失败，实际: " + err,
                err instanceof java.util.concurrent.TimeoutException);

        // loader 迟到完成：不得沉淀，必须走 discardListener 回收孤儿
        loadGate.complete("late-orphan");
        assertNull("迟到结果不得沉淀进缓存", cache.peek(1L));
        assertEquals(List.of("1:late-orphan"), discarded);
        assertTrue("终态计数必须恰好释放一次并归零", cache.awaitInFlight(500));
        cache.close();
    }
}
