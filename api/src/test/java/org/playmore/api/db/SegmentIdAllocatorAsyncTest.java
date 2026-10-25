package org.playmore.api.db;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link SegmentIdAllocator#nextAsync()} 单元测试（doc/refactor/43 §11.2）：
 * <ul>
 *   <li>段内连续取号：零 DB 调用，id 连续递增</li>
 *   <li>段耗尽并发取号：在途领取去重，仅 1 次 {@code findOneAndUpdate}，id 全局唯一</li>
 *   <li>领取失败：future fail、在途标记已清、可重试</li>
 *   <li>无持锁挂起：事件循环线程调用 {@code nextAsync} 立即返回，不抛异常</li>
 * </ul>
 * 桩用手动 {@code Promise}（动态代理 MongoClient）——若直接返回已完成 future，
 * 无法观测「在途去重」窗口，测试会假绿。
 *
 * @author playmore
 */
public class SegmentIdAllocatorAsyncTest {

    /**
     * 造 MongoClient 桩：拦截 {@code findOneAndUpdateWithOptions} 返回手动 Promise 的 future，
     * 由测试决定何时完成（模拟 DB 往返延迟）。
     */
    private static MongoClient stub(AtomicInteger dbCalls, ConcurrentLinkedQueue<Promise<JsonObject>> pending) {
        return (MongoClient) Proxy.newProxyInstance(
                SegmentIdAllocatorAsyncTest.class.getClassLoader(),
                new Class<?>[]{MongoClient.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "findOneAndUpdateWithOptions" -> {
                        dbCalls.incrementAndGet();
                        Promise<JsonObject> promise = Promise.promise();
                        pending.add(promise);
                        yield promise.future();
                    }
                    case "toString" -> "MongoClientStub";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> null;
                });
    }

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

    @Test
    public void shouldAllocateConsecutivelyWithinSegmentWithoutDbCall() throws Exception {
        AtomicInteger dbCalls = new AtomicInteger();
        ConcurrentLinkedQueue<Promise<JsonObject>> pending = new ConcurrentLinkedQueue<>();
        SegmentIdAllocator allocator = new SegmentIdAllocator(stub(dbCalls, pending), "id_counter", "role", 10);

        // 首次取号触发段领取：seq=10 → 段 [1, 10]
        Future<Long> first = allocator.nextAsync();
        assertEquals(1, dbCalls.get());
        pending.poll().complete(new JsonObject().put("seq", 10));
        assertEquals(Long.valueOf(1L), await(first));

        // 段内剩余 9 个：零 DB 调用，连续递增
        for (long expect = 2; expect <= 10; expect++) {
            assertEquals(Long.valueOf(expect), await(allocator.nextAsync()));
        }
        assertEquals("段内取号不得再触发 DB", 1, dbCalls.get());
    }

    @Test
    public void shouldDeduplicateConcurrentFetchToSingleDbCall() throws Exception {
        AtomicInteger dbCalls = new AtomicInteger();
        ConcurrentLinkedQueue<Promise<JsonObject>> pending = new ConcurrentLinkedQueue<>();
        // step=2：每个段只有 2 个号，快速触达「耗尽 → 在途去重」路径
        SegmentIdAllocator allocator = new SegmentIdAllocator(stub(dbCalls, pending), "id_counter", "role", 2);

        // 预热第一段：seq=2 → [1, 2]，取尽
        Future<Long> warm1 = allocator.nextAsync();
        pending.poll().complete(new JsonObject().put("seq", 2));
        assertEquals(Long.valueOf(1L), await(warm1));
        assertEquals(Long.valueOf(2L), await(allocator.nextAsync()));

        // 段耗尽，4 线程并发取号
        int n = 4;
        ExecutorService pool = Executors.newFixedThreadPool(n);
        try {
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch submitted = new CountDownLatch(n);
            List<Future<Long>> futures = new CopyOnWriteArrayList<>();
            for (int i = 0; i < n; i++) {
                pool.submit(() -> {
                    start.await();
                    futures.add(allocator.nextAsync());
                    submitted.countDown();
                    return null;
                });
            }
            start.countDown();
            assertTrue(submitted.await(5, TimeUnit.SECONDS));

            // ★ 在途去重：4 个并发取号只发起 1 次段领取
            assertEquals("段耗尽并发取号应只触发一次 findOneAndUpdate", 2, dbCalls.get());

            // 完成第二段：seq=4 → [3, 4]；前 2 个号到手，后 2 个触发第三段（同步链内发起）
            pending.poll().complete(new JsonObject().put("seq", 4));
            assertEquals("段再次耗尽应已发起第三段领取", 3, dbCalls.get());

            // 完成第三段：seq=6 → [5, 6]
            pending.poll().complete(new JsonObject().put("seq", 6));

            Set<Long> ids = new HashSet<>();
            for (Future<Long> f : futures) {
                ids.add(await(f));
            }
            assertEquals("id 必须全局唯一无重复", n, ids.size());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void shouldFailAndRetryAfterFetchFailure() throws Exception {
        AtomicInteger dbCalls = new AtomicInteger();
        ConcurrentLinkedQueue<Promise<JsonObject>> pending = new ConcurrentLinkedQueue<>();
        SegmentIdAllocator allocator = new SegmentIdAllocator(stub(dbCalls, pending), "id_counter", "role", 10);

        // 领取失败
        Future<Long> f1 = allocator.nextAsync();
        assertEquals(1, dbCalls.get());
        pending.poll().fail(new RuntimeException("db down"));
        Throwable err = awaitFailure(f1);
        assertNotNull("领取失败必须传播为 future 失败", err);

        // 可重试：在途领取标记已清，再次取号发起全新领取
        Future<Long> f2 = allocator.nextAsync();
        assertEquals("失败后必须可重试（新领取）", 2, dbCalls.get());
        pending.poll().complete(new JsonObject().put("seq", 10));
        assertEquals(Long.valueOf(1L), await(f2));
    }

    @Test
    public void shouldReturnImmediatelyOnEventLoopThread() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            AtomicInteger dbCalls = new AtomicInteger();
            ConcurrentLinkedQueue<Promise<JsonObject>> pending = new ConcurrentLinkedQueue<>();
            SegmentIdAllocator allocator = new SegmentIdAllocator(stub(dbCalls, pending), "id_counter", "role", 10);

            CountDownLatch called = new CountDownLatch(1);
            AtomicReference<Future<Long>> issued = new AtomicReference<>();
            AtomicBoolean returnedImmediately = new AtomicBoolean(false);
            vertx.runOnContext(v -> {
                try {
                    // 段耗尽：nextAsync 必须立即返回未完成 future（零阻塞，不挂事件循环）
                    issued.set(allocator.nextAsync());
                    returnedImmediately.set(true);
                } finally {
                    called.countDown();
                }
            });
            assertTrue(called.await(5, TimeUnit.SECONDS));
            assertTrue("事件循环线程上调用 nextAsync 不得抛异常且必须立即返回", returnedImmediately.get());
            assertEquals(1, dbCalls.get());

            pending.poll().complete(new JsonObject().put("seq", 10));
            assertEquals(Long.valueOf(1L), await(issued.get()));
        } finally {
            vertx.close();
        }
    }
}
