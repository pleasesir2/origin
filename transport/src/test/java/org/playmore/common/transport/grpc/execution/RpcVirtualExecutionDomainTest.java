package org.playmore.common.transport.grpc.execution;

import io.vertx.core.Context;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * {@link RpcVirtualExecutionDomain} 单元测试（doc/refactor/47）。
 * <p>
 * 执行域形态（裁决版）：thread-per-task 虚拟线程池（无 Verticle 载体），
 * 跳转决策在业务 Provider（chat Sink 入口提交），代理层不承接。
 * 锁定执行域核心语义：
 * <ol>
 *   <li>任务体运行于虚拟线程（thread-per-task，每任务一条新虚拟线程）；</li>
 *   <li>await 挂起让出调度名额，I/O 完成即唤醒（不自饿死）；</li>
 *   <li>max-active / max-queued 有界准入无 off-by-one；</li>
 *   <li>未拿 active permit 的任务不进入 executor 内部队列（不形成第三层隐藏队列）；</li>
 *   <li>排队超 max-queue-wait 在开始执行前拒绝且计数不泄漏；</li>
 *   <li>execute(Callable, busy)：成功/异常传播/拒绝回 busy 响应/上下文（OTel ThreadLocal）恢复；</li>
 *   <li>停机后 active / queued 归零。</li>
 * </ol>
 *
 * @author zhangpeng
 */
public class RpcVirtualExecutionDomainTest {

    private Vertx vertx;

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
    }

    @After
    public void tearDown() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private RpcVirtualExecutionDomain startDomain(RpcExecutionSettings settings) {
        RpcVirtualExecutionDomain domain = new RpcVirtualExecutionDomain(settings);
        domain.start(vertx);
        return domain;
    }

    // ======================== 1. 线程模型 ========================

    /** 任务体运行于虚拟线程（thread-per-task；每任务一条新虚拟线程） */
    @Test
    public void bodyRunsOnVirtualThreadPerTask() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(4, 8, 100, 1000));
        AtomicReference<Thread> t1 = new AtomicReference<>();
        AtomicReference<Thread> t2 = new AtomicReference<>();
        CompletableFuture<Void> first = new CompletableFuture<>();
        CompletableFuture<Void> second = new CompletableFuture<>();
        domain.submit("svc", "first", () -> {
            t1.set(Thread.currentThread());
            first.complete(null);
        }, () -> first.completeExceptionally(new AssertionError("不应拒绝")));
        domain.submit("svc", "second", () -> {
            t2.set(Thread.currentThread());
            second.complete(null);
        }, () -> second.completeExceptionally(new AssertionError("不应拒绝")));
        first.get(5, TimeUnit.SECONDS);
        second.get(5, TimeUnit.SECONDS);
        assertTrue("任务体必须运行在虚拟线程", t1.get().isVirtual());
        assertTrue(t2.get().isVirtual());
        // thread-per-task：两个并发任务各占一条虚拟线程
        assertTrue("并发任务必须各占一条虚拟线程（thread-per-task）", t1.get() != t2.get());
        domain.shutdown();
    }

    /** await 挂起期间其他任务照常推进（park 挂起不占调度名额，不自饿死） */
    @Test
    public void awaitYieldsAndAllowsOtherTasksToProgress() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(4, 8, 500, 1000));
        CompletableFuture<String> aDone = new CompletableFuture<>();
        CompletableFuture<Void> bDone = new CompletableFuture<>();
        domain.submit("svc", "awaitTask", () -> {
            try {
                Promise<String> p = Promise.promise();
                vertx.setTimer(80, id -> p.complete("ok"));
                aDone.complete(PmFuture.await(p.future()));
            } catch (Throwable t) {
                aDone.completeExceptionally(t);
            }
        }, () -> aDone.completeExceptionally(new AssertionError("不应拒绝")));
        domain.submit("svc", "otherTask", () -> bDone.complete(null),
                () -> bDone.completeExceptionally(new AssertionError("不应拒绝")));
        assertEquals("ok", aDone.get(5, TimeUnit.SECONDS));
        bDone.get(5, TimeUnit.SECONDS);
        domain.shutdown();
    }

    // ======================== 2. execute(Callable, busy) 高层 API ========================

    /** execute：任务结果经 Future 同步返回；异常传播为 failed future；拒绝回 busy 响应 */
    @Test
    public void executeResolvesResultAndPropagatesFailure() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(4, 8, 100, 1000));
        // 成功
        assertEquals("ok", domain.execute("svc", "m", () -> {
            RpcExecutionContext.requireVirtual();
            Promise<String> p = Promise.promise();
            vertx.setTimer(20, id -> p.complete("ok"));
            return PmFuture.await(p.future());
        }, () -> "busy").toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS));
        // 异常传播（cause 语义等价旧版 failed future）
        CompletableFuture<Throwable> failure = new CompletableFuture<>();
        domain.execute("svc", "m", () -> {
            throw new IllegalStateException("boom");
        }, () -> "busy").onFailure(failure::complete);
        assertEquals("boom", failure.get(5, TimeUnit.SECONDS).getMessage());
        domain.shutdown();
    }

    /** execute：超载拒绝时回 busy 响应（成功完成，非 failed future） */
    @Test
    public void executeOverloadReturnsBusyResponse() throws Exception {
        // max-active=1, max-queued=0：第一个占住，第二个立即拒绝
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(1, 0, 10_000, 1000));
        Promise<Void> release = Promise.promise();
        CountDownLatch firstStarted = new CountDownLatch(1);
        domain.execute("svc", "first", () -> {
            firstStarted.countDown();
            return PmFuture.await(release.future());
        }, () -> {
            throw new AssertionError("first 不应被拒绝");
        });
        assertTrue(firstStarted.await(5, TimeUnit.SECONDS));

        String result = domain.execute("svc", "second", () -> "real",
                () -> "busy").toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals("超载必须回 busy 响应", "busy", result);
        release.complete();
        domain.shutdown();
    }

    /** execute：虚拟线程内 OTel ThreadLocal 与 RpcExecutionContext 可读（上下文恢复） */
    @Test
    public void executeRestoresContextInVirtualThread() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(4, 8, 100, 1000));
        AtomicBoolean contextVisible = new AtomicBoolean();
        String result = domain.execute("svc", "m", () -> {
            // 虚拟线程上：执行上下文已就绪（requireVirtual 通过 + current() 非空）
            RpcExecutionContext.requireVirtual();
            contextVisible.set(RpcExecutionContext.current() != null
                    && "svc/m".equals(RpcExecutionContext.current().fullMethodName()));
            return "ok";
        }, () -> "busy").toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals("ok", result);
        assertTrue("虚拟线程内必须可见 RpcExecutionContext", contextVisible.get());
        domain.shutdown();
    }

    /** execute：返回的 Future 完成回调在调用线程的 Vert.x Context（EventLoop）上执行 */
    @Test
    public void executeCompletesOnCallerVertxContext() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(4, 8, 100, 1000));
        // 在 EventLoop 上发起 execute（模拟 Provider Sink 入口）
        Promise<String> onEventLoop = Promise.promise();
        vertx.runOnContext(v -> {
            Future<String> future = domain.execute("svc", "m", () -> {
                Promise<String> p = Promise.promise();
                vertx.setTimer(20, id -> p.complete("ok"));
                return PmFuture.await(p.future());
            }, () -> "busy");
            future.onComplete(ar -> {
                Context callbackContext = Vertx.currentContext();
                onEventLoop.complete(ar.result() + "|" + (callbackContext != null));
            });
        });
        // 完成回调必须回到创建 Future 的 EventLoop Context（代理层回包路径前提）
        assertEquals("ok|true", onEventLoop.future()
                .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS));
        domain.shutdown();
    }

    // ======================== 3. await 语义（同步 / 异步 / 失败） ========================

    /** 同步完成 Future 立即返回；异步 Future await 到最终结果 */
    @Test
    public void awaitResolvesSyncAndAsyncFutures() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(4, 8, 100, 1000));
        CompletableFuture<Object> result = new CompletableFuture<>();
        domain.submit("svc", "m", () -> {
            try {
                Object sync = PmFuture.await(Future.succeededFuture(42));
                Promise<String> p = Promise.promise();
                vertx.setTimer(30, id -> p.complete("async"));
                Object async = PmFuture.await(p.future());
                result.complete(List.of(sync, async));
            } catch (Throwable t) {
                result.completeExceptionally(t);
            }
        }, () -> result.completeExceptionally(new AssertionError("不应拒绝")));
        assertEquals(List.of(42, "async"), result.get(5, TimeUnit.SECONDS));
        domain.shutdown();
    }

    /** 失败 Future：await 抛出（cause 语义传播） */
    @Test
    public void awaitFailedFutureThrows() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(4, 8, 100, 1000));
        CompletableFuture<Throwable> failure = new CompletableFuture<>();
        domain.submit("svc", "m", () -> {
            try {
                Promise<String> p = Promise.promise();
                vertx.setTimer(20, id -> p.fail(new IllegalStateException("boom")));
                PmFuture.await(p.future());
                failure.complete(null);
            } catch (Throwable t) {
                failure.complete(t);
            }
        }, () -> failure.complete(new AssertionError("不应拒绝")));
        Throwable t = failure.get(5, TimeUnit.SECONDS);
        assertNotNull(t);
        assertEquals("boom", t.getMessage());
        domain.shutdown();
    }

    // ======================== 4. 有界准入 ========================

    /**
     * max-active 边界无 off-by-one；未拿 active permit 的任务不进入 executor
     * 内部队列 —— max-active=1 时第 2 个任务必须等第 1 个完成后才开始执行。
     */
    @Test
    public void maxActiveBoundary_noOffByOne_noHiddenQueue() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(1, 8, 10_000, 1000));
        Promise<Void> release = Promise.promise();

        CompletableFuture<Void> first = new CompletableFuture<>();
        domain.submit("svc", "first", () -> {
            first.complete(null);
            PmFuture.await(release.future());   // 占住唯一 active permit
        }, () -> first.completeExceptionally(new AssertionError("不应拒绝")));
        first.get(5, TimeUnit.SECONDS);

        // 第 2 个任务：在 release 之前不得开始（active=1 已满，排队等待）
        CompletableFuture<Void> second = new CompletableFuture<>();
        domain.submit("svc", "second", () -> second.complete(null),
                () -> second.completeExceptionally(new AssertionError("不应拒绝")));
        Thread.sleep(150);
        assertFalse("max-active=1 时第二个任务不得在第一个完成前开始（不得进入 executor 内部队列抢跑）",
                second.isDone());
        assertEquals(1, domain.activeCount());
        assertEquals(1, domain.queuedCount());

        // 释放后第 2 个任务被唤醒执行
        release.complete();
        second.get(5, TimeUnit.SECONDS);
        long deadline = System.currentTimeMillis() + 2000;
        while (domain.activeCount() > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertEquals("permit 必须全部归还", 0, domain.activeCount());
        assertEquals(0, domain.queuedCount());
        domain.shutdown();
    }

    /** max-queued 边界；队列满立即拒绝（overload） */
    @Test
    public void maxQueuedBoundary_overloadRejectedImmediately() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(1, 1, 10_000, 1000));
        Promise<Void> release = Promise.promise();
        CountDownLatch firstStarted = new CountDownLatch(1);
        domain.submit("svc", "first", () -> {
            firstStarted.countDown();
            PmFuture.await(release.future());
        }, () -> fail("first 不应拒绝"));
        assertTrue(firstStarted.await(5, TimeUnit.SECONDS));

        // 第 2 个占满唯一队列位
        CompletableFuture<Void> queued = new CompletableFuture<>();
        domain.submit("svc", "queued", () -> queued.complete(null),
                () -> queued.completeExceptionally(new AssertionError("不应拒绝")));
        Thread.sleep(100);
        assertEquals(1, domain.queuedCount());

        // 第 3 个：queued 已满 → 立即拒绝
        AtomicBoolean rejected = new AtomicBoolean();
        CompletableFuture<Void> third = new CompletableFuture<>();
        domain.submit("svc", "third", () -> third.complete(null), () -> {
            rejected.set(true);
            third.complete(null);
        });
        third.get(5, TimeUnit.SECONDS);
        assertTrue("queued 满时第 3 个任务必须立即拒绝", rejected.get());
        assertEquals("拒绝不占用队列计数", 1, domain.queuedCount());

        release.complete();
        queued.get(5, TimeUnit.SECONDS);
        domain.shutdown();
    }

    /** 排队超过 max-queue-wait 在开始执行前拒绝，计数不泄漏 */
    @Test
    public void queueWaitTimeoutRejectsBeforeExecution() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(1, 8, 120, 1000));
        Promise<Void> release = Promise.promise();
        CountDownLatch firstStarted = new CountDownLatch(1);
        domain.submit("svc", "first", () -> {
            firstStarted.countDown();
            PmFuture.await(release.future());
        }, () -> fail("first 不应拒绝"));
        assertTrue(firstStarted.await(5, TimeUnit.SECONDS));

        AtomicBoolean executed = new AtomicBoolean();
        AtomicBoolean rejected = new AtomicBoolean();
        CompletableFuture<Void> second = new CompletableFuture<>();
        domain.submit("svc", "second", () -> {
            executed.set(true);
            second.complete(null);
        }, () -> {
            rejected.set(true);
            second.complete(null);
        });
        second.get(5, TimeUnit.SECONDS);
        assertTrue("排队超时任务必须被拒绝", rejected.get());
        assertFalse("被拒绝的任务不得再开始执行", executed.get());

        release.complete();
        long deadline = System.currentTimeMillis() + 2000;
        while ((domain.activeCount() > 0 || domain.queuedCount() > 0)
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertEquals("超时拒绝后 queued 计数必须归零（不泄漏）", 0, domain.queuedCount());
        assertEquals(0, domain.activeCount());
        domain.shutdown();
    }

    /** 并发任务全部完成、permit 归还（thread-per-task 收敛的行为级验证） */
    @Test
    public void concurrentSubmissionsAllComplete() throws Exception {
        // 容量必须覆盖总任务数（max-active + max-queued ≥ total），否则 overload 拒绝属预期行为
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(64, 256, 10_000, 1000));
        int total = 200;
        CountDownLatch all = new CountDownLatch(total);
        AtomicInteger rejections = new AtomicInteger();
        for (int i = 0; i < total; i++) {
            domain.submit("svc", "m", () -> {
                try {
                    Promise<Void> p = Promise.promise();
                    vertx.setTimer(5, id -> p.complete());
                    PmFuture.await(p.future());
                } finally {
                    all.countDown();
                }
            }, () -> {
                rejections.incrementAndGet();
                all.countDown();
            });
        }
        assertTrue("全部任务应在限时内完成", all.await(10, TimeUnit.SECONDS));
        assertEquals("容量充足时不得拒绝", 0, rejections.get());
        long deadline = System.currentTimeMillis() + 2000;
        while (domain.activeCount() > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(0, domain.activeCount());
        assertEquals(0, domain.queuedCount());
        domain.shutdown();
    }

    // ======================== 5. 停机 ========================

    /** 停机后 active / queued 归零；draining 后新请求立即拒绝 */
    @Test
    public void shutdownRejectsPendingAndDrainsActive() throws Exception {
        // max-active=1：第一个占住，第二个必须排队（停机时被拒绝）
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(1, 8, 10_000, 1000));
        Promise<Void> release = Promise.promise();
        CountDownLatch activeStarted = new CountDownLatch(1);
        domain.submit("svc", "active", () -> {
            activeStarted.countDown();
            PmFuture.await(release.future());
        }, () -> fail("不应拒绝"));
        assertTrue(activeStarted.await(5, TimeUnit.SECONDS));

        AtomicBoolean queuedRejected = new AtomicBoolean();
        CompletableFuture<Void> queued = new CompletableFuture<>();
        domain.submit("svc", "queued", () -> queued.complete(null), () -> {
            queuedRejected.set(true);
            queued.complete(null);
        });
        Thread.sleep(100);

        // 异步停机：先释放 active，让 shutdown 的宽限等待能收敛
        vertx.setTimer(100, id -> release.complete());
        domain.shutdown();

        assertEquals("停机后 active 必须归零", 0, domain.activeCount());
        assertEquals("停机后 queued 必须归零（排队任务被拒绝回包）", 0, domain.queuedCount());
        assertTrue("停机前排队的任务应被拒绝", queuedRejected.get());

        // draining 后新请求立即拒绝
        AtomicBoolean afterShutdownRejected = new AtomicBoolean();
        CompletableFuture<Void> late = new CompletableFuture<>();
        domain.submit("svc", "late", () -> late.complete(null), () -> {
            afterShutdownRejected.set(true);
            late.complete(null);
        });
        late.get(5, TimeUnit.SECONDS);
        assertTrue("draining 后新请求必须立即拒绝", afterShutdownRejected.get());
    }

    /** 提交侧 rejectCallback 抛异常不影响执行域（拒绝回包健壮性兜底） */
    @Test
    public void rejectCallbackFailureDoesNotBreakDomain() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(1, 0, 10_000, 1000));
        Promise<Void> release = Promise.promise();
        CountDownLatch firstStarted = new CountDownLatch(1);
        domain.submit("svc", "first", () -> {
            firstStarted.countDown();
            PmFuture.await(release.future());
        }, () -> fail("不应拒绝"));
        assertTrue(firstStarted.await(5, TimeUnit.SECONDS));

        // max-queued=0：第二个任务立即拒绝；拒绝回调自身抛异常
        domain.submit("svc", "second", () -> fail("不得执行"), () -> {
            throw new RuntimeException("reject callback failure");
        });
        release.complete();
        // 等 first 的 permit 归还（release 唤醒是异步的，避免与第三个提交竞态）
        long deadline = System.currentTimeMillis() + 2000;
        while (domain.activeCount() > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        // 执行域依然可用
        CompletableFuture<Void> third = new CompletableFuture<>();
        domain.submit("svc", "third", () -> third.complete(null),
                () -> third.completeExceptionally(new AssertionError("不应拒绝")));
        third.get(5, TimeUnit.SECONDS);
        domain.shutdown();
    }

    // ======================== 6. 并发 ThreadLocal 隔离（行为级） ========================

    /** 并发任务各自的 ThreadLocal 互不串线、任务后无残留（RpcExecutionContext） */
    @Test
    public void concurrentTasksIsolateThreadLocalContext() throws Exception {
        RpcVirtualExecutionDomain domain = startDomain(new RpcExecutionSettings(16, 32, 10_000, 1000));
        int total = 50;
        List<String> violations = new CopyOnWriteArrayList<>();
        CountDownLatch all = new CountDownLatch(total);
        for (int i = 0; i < total; i++) {
            final String tag = "ctx-" + i;
            domain.submit("svc", "m", () -> {
                try {
                    RpcExecutionContext.enter(new RpcRequestContextSnapshot(null, tag, null), "svc/m");
                    Promise<Void> p = Promise.promise();
                    vertx.setTimer(5, id -> p.complete());
                    PmFuture.await(p.future());
                    if (!tag.equals(RpcExecutionContext.current().snapshot().traceId())) {
                        violations.add("串线: expected=" + tag);
                    }
                } finally {
                    RpcExecutionContext.exit();
                    if (RpcExecutionContext.current() != null) {
                        violations.add("残留: " + tag);
                    }
                    all.countDown();
                }
            }, all::countDown);
        }
        assertTrue(all.await(10, TimeUnit.SECONDS));
        assertTrue("ThreadLocal 隔离/清理违例: " + violations, violations.isEmpty());
        domain.shutdown();
    }
}
