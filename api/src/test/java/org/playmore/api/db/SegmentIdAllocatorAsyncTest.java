package org.playmore.api.db;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Context;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.ThreadingModel;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import org.junit.Test;
import org.playmore.common.util.PmFuture;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link SegmentIdAllocator} 单元测试（统一 {@code nextAsync()} 状态机，锁内无 IO/await，锁外完成）：
 * <ul>
 *   <li>段内连续取号：零 DB 调用，id 连续递增</li>
 *   <li>段耗尽并发取号：在途领取去重，仅 1 次 {@code findOneAndUpdate}，id 全局唯一</li>
 *   <li>立即完成（同步已完成 Future）：跨多段耗尽不会残留 {@code fetching} 导致死循环或悬挂</li>
 *   <li>同 Vert.x 虚拟线程 Context 并发调用同步 {@link SegmentIdAllocator#next()}：不持 monitor 挂起，无死锁</li>
 *   <li>段边界（step=1 / 跨段级联）：精确切段，无重号无漏号</li>
 *   <li>失败（同步抛异常 / 异步失败 / 非法回退号段）：全部可恢复重试</li>
 *   <li>迟到（调用方超时离开后 DB 迟到应答）：状态机不损坏，后续取号正常</li>
 *   <li>多节点并发：多实例共享同一原子计数器，跨节点全局唯一无重叠</li>
 * </ul>
 *
 * @author playmore
 */
public class SegmentIdAllocatorAsyncTest {

    /**
     * 造 MongoClient 桩：拦截 {@code findOneAndUpdateWithOptions} 返回手动 Promise 的 future，
     * 由测试决定何时完成（模拟 DB 往返延迟）。
     */
    private static MongoClient stub(AtomicInteger dbCalls, ConcurrentLinkedQueue<Promise<JsonObject>> pending) {
        return customStub(() -> {
            dbCalls.incrementAndGet();
            Promise<JsonObject> promise = Promise.promise();
            pending.add(promise);
            return promise.future();
        });
    }

    private static MongoClient customStub(Supplier<Future<JsonObject>> handler) {
        return (MongoClient) Proxy.newProxyInstance(
                SegmentIdAllocatorAsyncTest.class.getClassLoader(),
                new Class<?>[]{MongoClient.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "findOneAndUpdateWithOptions" -> handler.get();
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

        Future<Long> first = allocator.nextAsync();
        assertEquals(1, dbCalls.get());
        pending.poll().complete(new JsonObject().put("seq", 10));
        assertEquals(Long.valueOf(1L), await(first));

        for (long expect = 2; expect <= 10; expect++) {
            assertEquals(Long.valueOf(expect), await(allocator.nextAsync()));
        }
        assertEquals("段内取号不得再触发 DB", 1, dbCalls.get());
    }

    @Test
    public void shouldDeduplicateConcurrentFetchToSingleDbCall() throws Exception {
        AtomicInteger dbCalls = new AtomicInteger();
        ConcurrentLinkedQueue<Promise<JsonObject>> pending = new ConcurrentLinkedQueue<>();
        SegmentIdAllocator allocator = new SegmentIdAllocator(stub(dbCalls, pending), "id_counter", "role", 2);

        Future<Long> warm1 = allocator.nextAsync();
        pending.poll().complete(new JsonObject().put("seq", 2));
        assertEquals(Long.valueOf(1L), await(warm1));
        assertEquals(Long.valueOf(2L), await(allocator.nextAsync()));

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

            assertEquals("段耗尽并发取号应只触发一次 findOneAndUpdate", 2, dbCalls.get());

            pending.poll().complete(new JsonObject().put("seq", 4));
            assertEquals("段再次耗尽应已发起第三段领取", 3, dbCalls.get());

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
    public void shouldHandleImmediateSynchronousCompletionAcrossMultipleSegments() throws Exception {
        AtomicLong counter = new AtomicLong(0);
        AtomicInteger dbCalls = new AtomicInteger();
        long step = 2L;
        MongoClient immediateClient = customStub(() -> {
            dbCalls.incrementAndGet();
            long seq = counter.addAndGet(step);
            return Future.succeededFuture(new JsonObject().put("seq", seq));
        });
        SegmentIdAllocator allocator = new SegmentIdAllocator(immediateClient, "id_counter", "account", step);

        for (long expected = 1L; expected <= 8L; expected++) {
            assertEquals(Long.valueOf(expected), await(allocator.nextAsync()));
        }
        assertEquals("8 个 id（step=2）应精确触发 4 次段领取", 4, dbCalls.get());
    }

    @Test
    public void shouldNotDeadlockWhenConcurrentSyncNextCalledOnSameVirtualThreadContext() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            AtomicInteger dbCalls = new AtomicInteger();
            ConcurrentLinkedQueue<Promise<JsonObject>> pending = new ConcurrentLinkedQueue<>();
            SegmentIdAllocator allocator = new SegmentIdAllocator(stub(dbCalls, pending), "id_counter", "account", 2);

            AtomicReference<Context> vtContext = new AtomicReference<>();
            CountDownLatch deployed = new CountDownLatch(1);
            vertx.deployVerticle(new AbstractVerticle() {
                @Override
                public void start() {
                    vtContext.set(vertx.getOrCreateContext());
                    deployed.countDown();
                }
            }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD));
            assertTrue(deployed.await(5, TimeUnit.SECONDS));

            CountDownLatch bothFinished = new CountDownLatch(2);
            Set<Long> allocated = ConcurrentHashMap.newKeySet();

            // 同一个虚拟线程 Context 上连续投递两个同步 next()：
            // 旧实现因第一个请求持 this-monitor 进入 PmFuture.await，第二个请求阻塞在 monitor 上占死 TaskQueue 导致死锁。
            vtContext.get().runOnContext(v -> {
                allocated.add(allocator.next());
                bothFinished.countDown();
            });
            vtContext.get().runOnContext(v -> {
                allocated.add(allocator.next());
                bothFinished.countDown();
            });

            long deadline = System.currentTimeMillis() + 3000L;
            while (pending.isEmpty() && System.currentTimeMillis() < deadline) {
                Thread.sleep(10);
            }
            assertEquals("同 Context 两次并发 next() 应合并为单飞 DB 请求", 1, dbCalls.get());
            // 在 Vert.x 线程完成 DB 回调，触发第一个 await 的 continuation
            vertx.runOnContext(v -> pending.poll().complete(new JsonObject().put("seq", 2L)));

            assertTrue("同 Context 并发同步 next() 不得发生 monitor/TaskQueue 死锁",
                    bothFinished.await(5, TimeUnit.SECONDS));
            assertEquals(Set.of(1L, 2L), allocated);
        } finally {
            vertx.close();
        }
    }

    @Test
    public void shouldRespectSegmentBoundariesStepOneAndMultiSegmentCascade() throws Exception {
        AtomicLong seq = new AtomicLong(0L);
        AtomicInteger dbCalls = new AtomicInteger();
        ConcurrentLinkedQueue<Promise<JsonObject>> pending = new ConcurrentLinkedQueue<>();
        SegmentIdAllocator stepOne = new SegmentIdAllocator(stub(dbCalls, pending), "id_counter", "role", 1);

        for (int i = 1; i <= 3; i++) {
            Future<Long> f = stepOne.nextAsync();
            assertEquals(i, dbCalls.get());
            pending.poll().complete(new JsonObject().put("seq", seq.incrementAndGet()));
            assertEquals(Long.valueOf(i), await(f));
        }
    }

    @Test
    public void shouldFailAndRetryAfterSyncThrowAsyncFailureAndInvalidSeq() throws Exception {
        AtomicInteger mode = new AtomicInteger(0);
        AtomicInteger dbCalls = new AtomicInteger();
        MongoClient client = customStub(() -> {
            dbCalls.incrementAndGet();
            return switch (mode.get()) {
                case 0 -> throw new RuntimeException("sync boom");
                case 1 -> Future.failedFuture(new RuntimeException("async db down"));
                case 2 -> Future.succeededFuture(new JsonObject().put("seq", 0L)); // 非法回退号段
                default -> Future.succeededFuture(new JsonObject().put("seq", 5L));
            };
        });
        SegmentIdAllocator allocator = new SegmentIdAllocator(client, "id_counter", "role", 5);

        // 1. 同步抛错
        assertNotNull(awaitFailure(allocator.nextAsync()));
        assertEquals(1, dbCalls.get());

        // 2. 异步失败
        mode.set(1);
        assertNotNull(awaitFailure(allocator.nextAsync()));
        assertEquals(2, dbCalls.get());

        // 3. 非法号段响应
        mode.set(2);
        assertNotNull(awaitFailure(allocator.nextAsync()));
        assertEquals(3, dbCalls.get());

        // 4. 恢复正常
        mode.set(3);
        assertEquals(Long.valueOf(1L), await(allocator.nextAsync()));
        assertEquals(Long.valueOf(2L), await(allocator.nextAsync()));
        assertEquals(4, dbCalls.get());
    }

    @Test
    public void shouldRecoverCleanlyWhenCallerTimesOutAndDbRespondsLate() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            AtomicInteger dbCalls = new AtomicInteger();
            ConcurrentLinkedQueue<Promise<JsonObject>> pending = new ConcurrentLinkedQueue<>();
            SegmentIdAllocator allocator = new SegmentIdAllocator(stub(dbCalls, pending), "id_counter", "role", 3);

            // 第一个调用者在衍生 timeout future 上超时退出
            Future<Long> f1 = allocator.nextAsync();
            Throwable timeoutErr = awaitFailure(f1.timeout(40, TimeUnit.MILLISECONDS));
            assertTrue(timeoutErr instanceof TimeoutException);
            assertEquals(1, dbCalls.get());

            // 随后 DB 迟到返回 seq=3：状态机完成段安装，第一个原始 future 拿到 1，后续调用拿到 2、3
            pending.poll().complete(new JsonObject().put("seq", 3L));
            assertEquals(Long.valueOf(1L), await(f1));
            assertEquals(Long.valueOf(2L), await(allocator.nextAsync()));
            assertEquals(Long.valueOf(3L), await(allocator.nextAsync()));
            assertEquals(1, dbCalls.get());
        } finally {
            vertx.close();
        }
    }

    @Test
    public void shouldAllocateUniqueIdsAcrossMultipleNodesSharingAtomicCounter() throws Exception {
        AtomicLong sharedMongoSeq = new AtomicLong(0L);
        long step = 5L;
        int nodeCount = 4;
        int threadsPerNode = 3;
        int allocsPerThread = 20;

        List<SegmentIdAllocator> nodes = new ArrayList<>(nodeCount);
        for (int i = 0; i < nodeCount; i++) {
            MongoClient nodeClient = customStub(() -> {
                long newMax = sharedMongoSeq.addAndGet(step);
                return Future.succeededFuture(new JsonObject().put("seq", newMax));
            });
            nodes.add(new SegmentIdAllocator(nodeClient, "id_counter", "account", step));
        }

        int totalThreads = nodeCount * threadsPerNode;
        ExecutorService pool = Executors.newFixedThreadPool(totalThreads);
        try {
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(totalThreads);
            Set<Long> allIds = ConcurrentHashMap.newKeySet();

            for (int n = 0; n < nodeCount; n++) {
                SegmentIdAllocator nodeAllocator = nodes.get(n);
                for (int t = 0; t < threadsPerNode; t++) {
                    pool.submit(() -> {
                        start.await();
                        try {
                            for (int k = 0; k < allocsPerThread; k++) {
                                Long id = await(nodeAllocator.nextAsync());
                                assertTrue("多节点并发不得出现重复 ID: " + id, allIds.add(id));
                            }
                        } finally {
                            done.countDown();
                        }
                        return null;
                    });
                }
            }
            start.countDown();
            assertTrue(done.await(10, TimeUnit.SECONDS));
            int expectedTotal = nodeCount * threadsPerNode * allocsPerThread;
            assertEquals(expectedTotal, allIds.size());
        } finally {
            pool.shutdownNow();
        }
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
