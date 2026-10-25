package org.playmore.api.cache.multilevel;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import org.junit.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * 玩家布局（驻留 / 按分保留 / LRU）由业务自己 addTier，pin / rank / 两阶段退役语义。
 */
public class CacheTopologyTest {

    private static final java.util.concurrent.Executor MANUAL = r -> { };

    private static MultiLevelCache.Builder<Long, String> playerLike(String name, long maxWeight) {
        return playerLike(name, maxWeight, null);
    }

    private static MultiLevelCache.Builder<Long, String> playerLike(String name, long maxWeight, Duration idle) {
        long lruWeight = Math.max(1L, maxWeight / 4);
        long rankWeight = Math.max(1L, maxWeight - lruWeight);
        TierSpec<Long, String> rank = TierSpec.<Long, String>priority("rank").maxWeight(rankWeight);
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(lruWeight);
        if (idle != null) {
            rank.expireAfterAccess(idle);
            lru.expireAfterAccess(idle);
        }
        return MultiLevelCache.<Long, String>builder()
                .name(name)
                .addTier(TierSpec.pinned("retain"))
                .addTier(rank)
                .addTier(lru)
                .executor(MANUAL)
                .maintenanceInterval(Duration.ZERO);
    }

    @Test
    public void playerLayoutHasRetainRankLru() {
        MultiLevelCache<Long, String> cache = playerLike("t-topo", 4).build();
        List<TierSpec<Long, String>> tiers = cache.tiers();
        assertEquals(3, tiers.size());
        assertEquals("retain", tiers.get(0).name());
        assertEquals("rank", tiers.get(1).name());
        assertEquals("lru", tiers.get(2).name());
        cache.close();
    }

    @Test
    public void emptyBuilderRejected() {
        assertThrows(IllegalStateException.class, () ->
                MultiLevelCache.<Long, String>builder().name("empty").build());
    }

    @Test
    public void lruOnlyRejectsPin() {
        MultiLevelCache<Long, String> cache = MultiLevelCache.<Long, String>builder()
                .name("t-lru")
                .addTier(TierSpec.<Long, String>lru("lru").maxWeight(8))
                .executor(MANUAL)
                .maintenanceInterval(Duration.ZERO)
                .build();
        cache.put(1L, "v");
        assertThrows(IllegalStateException.class, () -> cache.pin(1L));
        cache.close();
    }

    @Test
    public void pinPreventsExpireEviction() throws Exception {
        CopyOnWriteArrayList<Long> evicted = new CopyOnWriteArrayList<>();
        MultiLevelCache<Long, String> cache = playerLike("t-expire", 100, Duration.ofSeconds(1))
                .evictionListener((k, v, c) -> evicted.add(k))
                .build();
        cache.put(1L, "d1");
        assertTrue(cache.pin(1L));
        TimeUnit.MILLISECONDS.sleep(1600);
        cache.maintainNow();
        assertEquals("d1", cache.peek(1L));
        assertTrue(evicted.isEmpty());

        cache.unpin(1L);
        cache.maintainNow();
        TimeUnit.MILLISECONDS.sleep(1600);
        cache.maintainNow();
        assertEquals(List.of(1L), evicted);
        cache.close();
    }

    @Test
    public void pinNeverEvictedAndRankKeepsHighPriority() {
        CopyOnWriteArrayList<Long> evicted = new CopyOnWriteArrayList<>();
        MultiLevelCache<Long, String> cache = playerLike("t-rank", 4)
                .evictionListener((k, v, c) -> evicted.add(k))
                .build();

        for (long k = 1; k <= 4; k++) {
            cache.put(k, "d" + k);
        }
        assertTrue(cache.pin(1L));
        assertTrue(cache.pin(2L));
        cache.rank(2L, 100);
        cache.unpin(2L);
        cache.put(5L, "d5");
        cache.put(6L, "d6");
        cache.maintainNow();

        assertEquals(List.of(3L), evicted);
        assertEquals("d1", cache.peek(1L));
        assertEquals("d2", cache.peek(2L));
        assertEquals("d4", cache.peek(4L));

        for (long k = 10; k < 30; k++) {
            cache.put(k, "d" + k);
        }
        cache.maintainNow();
        assertEquals("持续压力下 pin 的 key 仍不淘汰", "d1", cache.peek(1L));
        assertFalse(evicted.contains(1L));
        cache.close();
    }

    @Test
    public void rankWithoutPinSetsHomeToRankLayer() {
        MultiLevelCache<Long, String> cache = playerLike("t-rank-home", 100).build();
        cache.put(1L, "d1");
        cache.maintainNow();
        assertTrue(cache.rank(1L, 7));
        cache.maintainNow();
        assertEquals("rank", cache.tierOf(1L).name());
        cache.close();
    }

    @Test
    public void getDeduplicatesLoader() {
        AtomicInteger loads = new AtomicInteger();
        Promise<String> gate = Promise.promise();
        MultiLevelCache<Long, String> cache = playerLike("t-get", 100)
                .loader(id -> {
                    loads.incrementAndGet();
                    return id == 404L ? Future.succeededFuture(null) : gate.future();
                })
                .build();

        Future<String> f1 = cache.get(10L);
        Future<String> f2 = cache.get(10L);
        assertEquals(1, loads.get());

        gate.complete("dep-10");
        assertEquals("dep-10", f1.result());
        assertEquals("dep-10", f2.result());
        assertEquals("dep-10", cache.peek(10L));

        Future<String> fHit = cache.get(10L, id -> {
            loads.incrementAndGet();
            return Future.succeededFuture("should-not-run");
        });
        assertEquals("dep-10", fHit.result());
        assertEquals(1, loads.get());

        Future<String> fAbsent = cache.get(404L);
        assertNull(fAbsent.result());
        assertNull(cache.peek(404L));
        cache.close();
    }

    @Test
    public void twoPhaseEvictionWaitsForUndeployBeforeRedeploy() {
        Promise<Void> undeployGate = Promise.promise();
        CopyOnWriteArrayList<String> events = new CopyOnWriteArrayList<>();
        AtomicInteger deploySeq = new AtomicInteger();

        MultiLevelCache<Long, String> cache = playerLike("t-two-phase", 4)
                .loader(key -> {
                    String id = "dep-" + deploySeq.incrementAndGet();
                    events.add("deploy:" + id);
                    return Future.succeededFuture(id);
                })
                .unloader((k, id) -> {
                    events.add("undeploy-start:" + id);
                    if ("dep-1".equals(id)) {
                        return undeployGate.future().onSuccess(v -> events.add("undeploy-done:" + id));
                    }
                    events.add("undeploy-done:" + id);
                    return Future.succeededFuture();
                })
                .build();

        Future<String> init = cache.get(1L);
        assertEquals("dep-1", init.result());
        cache.put(2L, "d2");
        cache.put(3L, "d3");
        cache.put(4L, "d4");
        cache.put(5L, "d5");
        cache.maintainNow();

        assertEquals(List.of("deploy:dep-1", "undeploy-start:dep-1"), events);

        Future<String> reactivate = cache.get(1L);
        assertFalse("旧值卸载未完成前，新加载不得提前完成", reactivate.isComplete());
        assertEquals(1, deploySeq.get());

        undeployGate.complete();
        assertTrue(reactivate.isComplete());
        assertEquals("dep-2", reactivate.result());
        assertEquals("dep-2", cache.peek(1L));
        int idxDone = events.indexOf("undeploy-done:dep-1");
        int idxDeploy2 = events.indexOf("deploy:dep-2");
        assertTrue(idxDone >= 0);
        assertTrue(idxDeploy2 > idxDone);
        cache.close();
    }
}
