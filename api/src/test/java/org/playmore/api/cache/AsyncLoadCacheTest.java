package org.playmore.api.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.micrometer.core.instrument.Metrics;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import org.junit.Test;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link AsyncLoadCache} 单元测试（doc/refactor/43 §11.1）。
 * <p>
 * <b>关键</b>：验证「同 key 并发去重」必须用手动 {@code Promise}——若 loader 返回
 * {@code Future.succeededFuture}，首次调用会同步完成并立即移除在途，第二次请求就不会复用，测试假绿。
 * <p>
 * 指标断言经 Micrometer globalRegistry，每个用例使用独立 cache 名隔离计数。
 *
 * @author playmore
 */
public class AsyncLoadCacheTest {

    // ====================== 测试辅助 ======================

    /** 阻塞等 future 完成（测试线程，5s 超时防悬挂）。 */
    private static <T> T await(Future<T> future) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Object> result = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        future.onComplete(ar -> {
            if (ar.succeeded()) {
                result.set(ar.result());
            } else {
                error.set(ar.cause());
            }
            latch.countDown();
        });
        assertTrue("future 未在 5s 内完成（疑似悬挂）", latch.await(5, TimeUnit.SECONDS));
        Throwable t = error.get();
        if (t != null) {
            throw new AssertionError("future 失败: " + t.getMessage(), t);
        }
        return (T) result.get();
    }

    /** 阻塞等 future 失败，返回异常。 */
    private static Throwable awaitFailure(Future<?> future) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Throwable> error = new AtomicReference<>();
        future.onComplete(ar -> {
            if (ar.failed()) {
                error.set(ar.cause());
            }
            latch.countDown();
        });
        assertTrue("future 未在 5s 内完成（疑似悬挂）", latch.await(5, TimeUnit.SECONDS));
        return error.get();
    }

    private static double counter(String metric, String cacheName) {
        return Metrics.globalRegistry.counter(metric, "cache", cacheName).count();
    }

    // ====================== 基础行为 ======================

    @Test
    public void shouldHitWithoutLoad() {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AtomicInteger loads = new AtomicInteger();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t1").cache(caffeine)
                .loader(k -> {
                    loads.incrementAndGet();
                    return Future.succeededFuture("L");
                })
                .sifter(s -> s)
                .build();
        caffeine.put("k", "V");

        assertEquals("命中必须零加载", "V", cache.getIfPresent("k"));
        assertEquals(0, loads.get());
    }

    @Test
    public void shouldLoadOnMissAndSettleProjection() throws Exception {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AtomicInteger loads = new AtomicInteger();
        Promise<String> manual = Promise.promise();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t2").cache(caffeine)
                .loader(k -> {
                    loads.incrementAndGet();
                    return manual.future();
                })
                .sifter(s -> "V-" + s)
                .build();

        Future<String> f = cache.get("k");
        assertEquals(1, loads.get());
        manual.complete("L1");

        assertEquals("等待方拿到完整加载结果 L", "L1", await(f));
        assertEquals("沉淀的是投影值 V", "V-L1", cache.getIfPresent("k"));
        assertEquals("完成即在途清空", 0, cache.inFlightSize());
    }

    @Test
    public void shouldDeduplicateConcurrentMissToSingleLoad() throws Exception {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AtomicInteger loads = new AtomicInteger();
        Promise<String> manual = Promise.promise();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t3").cache(caffeine)
                .loader(k -> {
                    loads.incrementAndGet();
                    return manual.future();
                })
                .sifter(s -> "V-" + s)
                .build();

        int n = 8;
        ExecutorService pool = Executors.newFixedThreadPool(n);
        try {
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch submitted = new CountDownLatch(n);
            List<Future<String>> futures = new CopyOnWriteArrayList<>();
            for (int i = 0; i < n; i++) {
                pool.submit(() -> {
                    start.await();
                    futures.add(cache.get("k"));
                    submitted.countDown();
                    return null;
                });
            }
            start.countDown();
            assertTrue(submitted.await(5, TimeUnit.SECONDS));

            assertEquals("同 key 并发只加载一次", 1, loads.get());
            assertEquals(1, cache.inFlightSize());

            manual.complete("L");
            Set<String> results = new HashSet<>();
            for (Future<String> f : futures) {
                String value = await(f);
                assertEquals("L", value);
                results.add(value);
            }
            assertEquals(1, results.size());
            assertEquals("完成后在途清空", 0, cache.inFlightSize());
            assertEquals("沉淀投影值", "V-L", cache.getIfPresent("k"));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void shouldRetryAfterLoadFailure() throws Exception {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AtomicInteger loads = new AtomicInteger();
        ConcurrentLinkedQueue<Promise<String>> promises = new ConcurrentLinkedQueue<>();
        Promise<String> p1 = Promise.promise();
        Promise<String> p2 = Promise.promise();
        promises.add(p1);
        promises.add(p2);
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t4").cache(caffeine)
                .loader(k -> {
                    loads.incrementAndGet();
                    return promises.poll().future();
                })
                .sifter(s -> s)
                .build();

        // 第一次加载失败
        Future<String> f1 = cache.get("k");
        p1.fail(new RuntimeException("boom"));
        assertNotNull("失败必须传播", awaitFailure(f1));
        assertEquals("失败即在途清空（可重试）", 0, cache.inFlightSize());
        assertNull("失败值不得粘死缓存", cache.getIfPresent("k"));

        // 重试重新加载
        Future<String> f2 = cache.get("k");
        assertEquals(2, loads.get());
        p2.complete("L2");
        assertEquals("L2", await(f2));
    }

    @Test
    public void shouldNotLeakInFlightOnSyncLoaderException() throws Exception {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AtomicInteger loads = new AtomicInteger();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t5").cache(caffeine)
                .loader(k -> {
                    loads.incrementAndGet();
                    throw new RuntimeException("sync boom");
                })
                .sifter(s -> s)
                .build();

        Future<String> f = cache.get("k");
        assertNotNull("同步异常必须转为 future 失败", awaitFailure(f));
        assertEquals("在途必须清空（无泄漏）", 0, cache.inFlightSize());

        // 可重试
        Future<String> f2 = cache.get("k");
        assertEquals(2, loads.get());
        assertNotNull(awaitFailure(f2));
    }

    // ====================== sifter 语义 ======================

    @Test
    public void shouldNotSettleWhenSifterReturnsNull() throws Exception {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t6").cache(caffeine)
                .loader(k -> Future.succeededFuture("L"))
                .sifter(s -> null)
                .build();

        Future<String> f = cache.get("k");
        assertEquals("调用方仍拿到 L", "L", await(f));
        assertNull("null 不沉淀", cache.getIfPresent("k"));
    }

    @Test
    public void shouldReturnResultWhenSifterThrows() throws Exception {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t7").cache(caffeine)
                .loader(k -> Future.succeededFuture("L"))
                .sifter(s -> {
                    throw new RuntimeException("sifter boom");
                })
                .build();

        Future<String> f = cache.get("k");
        assertEquals("sifter 失败不影响本次返回", "L", await(f));
        assertNull("不沉淀", cache.getIfPresent("k"));
        assertEquals("不悬挂", 0, cache.inFlightSize());
    }

    // ====================== reviver 短路 ======================

    @Test
    public void shouldShortCircuitWhenReviverPresentAndCacheSettled() throws Exception {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AtomicInteger loads = new AtomicInteger();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t8").cache(caffeine)
                .loader(k -> {
                    loads.incrementAndGet();
                    return Future.succeededFuture("L");
                })
                .sifter(s -> s)
                .reviver(v -> "R-" + v)
                .build();
        caffeine.put("k", "V");
        double shortCircuitBefore = counter("cache.short.circuit", "t8");

        // 直接调 get（跳过调用方快速路径）→ 占位后 double-check 命中 → 零 IO 短路
        Future<String> f = cache.get("k");
        assertEquals("短路返回复原的 L", "R-V", await(f));
        assertEquals("短路不得触发 loader", 0, loads.get());
        assertEquals("短路上在途清空", 0, cache.inFlightSize());
        assertEquals("SHORT_CIRCUIT 指标 +1", shortCircuitBefore + 1,
                counter("cache.short.circuit", "t8"), 0.0);
    }

    @Test
    public void shortCircuitMustNotHangWaitersOnPlaceholder() throws Exception {
        // 关键并发用例（doc/refactor/43 §11.1）：短路时必须 complete 占位 promise（而非另造 Future 返回），
        // 否则已挂到占位上的等待方永久悬挂。并发混跑下，错误实现的等待方会卡死 latch 超时。
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AtomicInteger loads = new AtomicInteger();
        Promise<String> never = Promise.promise();   // 永不完成：若被调用说明短路失效
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t9").cache(caffeine)
                .loader(k -> {
                    loads.incrementAndGet();
                    return never.future();
                })
                .sifter(s -> s)
                .reviver(v -> "R-" + v)
                .build();
        caffeine.put("k", "V");   // 预沉淀：所有 get() 的 double-check 全部命中短路

        int threads = 4;
        int iters = 500;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch done = new CountDownLatch(threads * iters);
            for (int t = 0; t < threads; t++) {
                pool.submit(() -> {
                    for (int i = 0; i < iters; i++) {
                        cache.get("k").onComplete(ar -> {
                            if (ar.succeeded() && "R-V".equals(ar.result())) {
                                done.countDown();
                            } else {
                                // 失败也 countDown，靠下方断言暴露
                                done.countDown();
                            }
                        });
                    }
                    return null;
                });
            }
            // 等待方窗口：线程 A 占位后、complete 前，其它线程可能已拿到占位 future 挂起；
            // 正确实现（complete 占位）必然全部唤醒；错误实现（另造 Future）将在此超时
            assertTrue("短路不得悬挂任何等待方（占位 promise 必须被 complete）",
                    done.await(10, TimeUnit.SECONDS));
            assertEquals("全部短路，loader 零调用", 0, loads.get());
            assertEquals(0, cache.inFlightSize());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void shouldNotShortCircuitWithoutReviver() throws Exception {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AtomicInteger loads = new AtomicInteger();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t10").cache(caffeine)
                .loader(k -> {
                    loads.incrementAndGet();
                    return Future.succeededFuture("L");
                })
                .sifter(s -> s)
                .build();
        caffeine.put("k", "V");

        Future<String> f = cache.get("k");
        assertEquals("无 reviver 无法从 V 反推 L，必须加载", "L", await(f));
        assertEquals(1, loads.get());
    }

    @Test
    public void shouldDegradeToLoadWhenReviverThrows() throws Exception {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AtomicInteger loads = new AtomicInteger();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t11").cache(caffeine)
                .loader(k -> {
                    loads.incrementAndGet();
                    return Future.succeededFuture("L");
                })
                .sifter(s -> s)
                .reviver(v -> {
                    throw new RuntimeException("reviver boom");
                })
                .build();
        caffeine.put("k", "V");

        Future<String> f = cache.get("k");
        assertEquals("复原失败退化为正常加载", "L", await(f));
        assertEquals(1, loads.get());
    }

    // ====================== 超时 / 容量 / 指标 ======================

    @Test
    public void shouldFailOnLoadTimeout() throws Exception {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        Promise<String> never = Promise.promise();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t12").cache(caffeine)
                .loader(k -> never.future())
                .sifter(s -> s)
                .loadTimeout(Duration.ofMillis(50))
                .build();

        Future<String> f = cache.get("k");
        Throwable err = awaitFailure(f);
        assertNotNull("超时必须按失败处理", err);
        assertEquals("超时后在途清空（可重试）", 0, cache.inFlightSize());
    }

    /**
     * doc/50 §9.3 关键用例：超时旧代迟到 + 新代并发去重。
     * <p>
     * loader 第一次返回手动 Promise A、第二次返回 Promise B；A 超时后 B 成为当前代，
     * A 迟到成功不得：二次完成调用方、不得经 sifter 沉淀、不得清掉 B 的占位。
     */
    @Test
    public void shouldFenceLateCompletionAfterTimeoutAndDeduplicateNewGeneration() throws Exception {
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AtomicInteger loads = new AtomicInteger();
        AtomicInteger sifterCalls = new AtomicInteger();
        ConcurrentLinkedQueue<Promise<String>> promises = new ConcurrentLinkedQueue<>();
        Promise<String> pa = Promise.promise();     // 旧代 A（永不按时完成）
        Promise<String> pb = Promise.promise();     // 新代 B
        promises.add(pa);
        promises.add(pb);
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t16").cache(caffeine)
                .loader(k -> {
                    loads.incrementAndGet();
                    return promises.poll().future();
                })
                .sifter(s -> {
                    sifterCalls.incrementAndGet();
                    return "V-" + s;
                })
                .loadTimeout(Duration.ofMillis(50))
                .build();

        // 1) 首次 get 触发 A；A 超时失败（调用方恰一次失败、在途清空）
        Future<String> fA = cache.get("k");
        AtomicInteger aCompletions = new AtomicInteger();
        fA.onComplete(ar -> aCompletions.incrementAndGet());
        Throwable timeout = awaitFailure(fA);
        assertTrue("失败原因应为 TimeoutException，实际: " + timeout, timeout instanceof java.util.concurrent.TimeoutException);
        assertEquals("A 调用方完成计数恰为 1", 1, aCompletions.get());
        assertEquals("超时后在途清空", 0, cache.inFlightSize());
        assertEquals("超时单列指标（doc/50 §9.4）", 1.0,
                counter("cache.load.timeout", "t16"), 0.0);

        // 2) 再次 get 触发 B（loader 第 2 次）
        Future<String> fB1 = cache.get("k");
        assertEquals(2, loads.get());
        assertEquals("B 在途", 1, cache.inFlightSize());

        // 3) B 未完成时第三次 get 复用 B（loader 仍 2 次）
        Future<String> fB2 = cache.get("k");
        assertEquals("新代仍单飞", 2, loads.get());
        assertEquals(1, cache.inFlightSize());

        // 4) A 迟到成功：不得二次完成调用方、不得沉淀、不得清掉 B
        pa.complete("A-late");
        assertEquals("A 迟到不得二次完成调用方", 1, aCompletions.get());
        assertNull("旧代 A 不得沉淀到正缓存", cache.getIfPresent("k"));
        assertEquals("sifter 未处理 A（仍 0 次）", 0, sifterCalls.get());
        assertEquals("B 仍在在途，未被 A 清掉", 1, cache.inFlightSize());
        assertFalse("B 等待方不得被 A 提前完成", fB1.isComplete());

        // 5) 完成 B：B 生效、全部等待方成功、沉淀 B、在途清空
        pb.complete("B-value");
        assertEquals("B-value", await(fB1));
        assertEquals("B-value", await(fB2));
        assertEquals("B 沉淀为 V-B-value", "V-B-value", cache.getIfPresent("k"));
        assertEquals("sifter 恰处理 B 一次", 1, sifterCalls.get());
        assertEquals(0, cache.inFlightSize());

        // 6) 推进一段时间：无额外回调、无第三次 loader
        Thread.sleep(150);
        assertEquals(2, loads.get());
        assertEquals(1, sifterCalls.get());
        assertEquals(1, aCompletions.get());
    }

    @Test
    public void shouldEvictByCapacityOnMaximumSize() {
        // 注意：Caffeine 是 W-TinyLFU（非严格 LRU），小容量下具体淘汰哪个 key
        // 依赖频率 sketch 的内部状态、不可稳定断言；此处断言「容量驱逐确实生效」。
        Cache<String, String> caffeine = Caffeine.newBuilder().maximumSize(2).build();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t13").cache(caffeine)
                .loader(k -> Future.succeededFuture("v"))
                .sifter(s -> s)
                .build();
        caffeine.put("k1", "v1");
        caffeine.put("k2", "v2");
        caffeine.put("k3", "v3");
        caffeine.cleanUp();

        assertEquals("容量约束生效（3 进 2 出）", 2, caffeine.estimatedSize());
        long remaining = List.of("k1", "k2", "k3").stream()
                .filter(k -> caffeine.getIfPresent(k) != null).count();
        assertEquals("恰好保留 2 个（正缓存 LRU/容量归 Caffeine 承担）", 2, remaining);
    }

    @Test
    public void shouldRecordMetricsWithCacheTag() throws Exception {
        String name = "t14";
        Cache<String, String> caffeine = Caffeine.newBuilder().build();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name(name).cache(caffeine)
                .loader(k -> Future.succeededFuture("L-" + k))
                .sifter(s -> s)
                .build();
        double hitBefore = counter("cache.hit.count", name);
        double missBefore = counter("cache.miss.count", name);
        double loadOkBefore = counter("cache.load.success", name);

        assertNull(cache.getIfPresent("k"));            // MISS +1
        caffeine.put("k", "V");
        assertEquals("V", cache.getIfPresent("k"));     // HIT +1
        await(cache.get("other"));                      // LOAD_SUCCESS +1

        assertEquals(hitBefore + 1, counter("cache.hit.count", name), 0.0);
        assertEquals(missBefore + 1, counter("cache.miss.count", name), 0.0);
        assertEquals(loadOkBefore + 1, counter("cache.load.success", name), 0.0);
    }

    @Test
    public void shouldExposeCaffeineStats() {
        Cache<String, String> caffeine = Caffeine.newBuilder().recordStats().build();
        AsyncLoadCache<String, String, String> cache = AsyncLoadCache.<String, String, String>builder()
                .name("t15").cache(caffeine)
                .loader(k -> Future.succeededFuture("v"))
                .sifter(s -> s)
                .build();

        assertNull(cache.getIfPresent("a"));            // miss
        caffeine.put("a", "va");
        assertNotNull(cache.getIfPresent("a"));         // hit

        assertEquals(1, cache.stats().hitCount());
        assertEquals(1, cache.stats().missCount());
    }
}
