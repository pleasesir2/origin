package org.playmore.suspension;

import org.junit.After;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.suspension.agent.SuspensionAgentBootstrap;
import org.playmore.suspension.api.SuspendType;
import org.playmore.suspension.api.SuspensionScope;
import org.playmore.suspension.bootstrap.ScopeRegistry;
import org.playmore.suspension.bootstrap.SuspendPoint;
import org.playmore.suspension.bootstrap.SuspendTypes;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.Assert.*;

/**
 * 挂起检测正确性集成测试（需求文档 §13.1 / §13.2）。
 * <p>
 * 通过 Attach API 自引导加载 Agent（需 -Djdk.attach.allowAttachSelf=true，
 * 已在 surefire argLine 配置），对真实 Temurin 25.0.3+9 执行插桩验证。
 * 若 Agent 与当前 JDK 不兼容，整组测试按 fail-open 语义跳过。
 *
 * @author playmore
 */
public class SuspensionScopeAgentTest {

    @BeforeClass
    public static void loadAgent() {
        boolean loaded = SuspensionAgentBootstrap.ensureAgentLoaded();
        Assume.assumeTrue("Agent 自引导加载失败，跳过集成测试", loaded);
        String status = System.getProperty("suspension.agent.status", "not-loaded");
        Assume.assumeTrue("Agent 与当前 JDK 不兼容（fail-open），跳过集成测试: " + status,
                "compatible".equals(status));
    }

    @After
    public void cleanThreadLocal() {
        // 保证测试间无线程本地状态串扰（§13.2）
        ScopeRegistry.set(null);
    }

    // ==================== §13.1 正确性测试 ====================

    @Test
    public void unfinishedFutureGet_marksSuspended() throws Exception {
        runOnVirtualThread(() -> {
            CompletableFuture<String> future = new CompletableFuture<>();
            try (SuspensionScope scope = SuspensionScope.openForTest("future-get")) {
                scheduleLater(() -> future.complete("ok"), 150);

                String value = future.get();

                assertEquals("ok", value);
                assertTrue("未完成 Future.get 必须标记挂起", scope.hasSuspended());
                assertTrue(scope.suspendCount() >= 1);
                assertTrue((scope.suspendTypeBits() & SuspendTypes.PARK) != 0);
            }
            return null;
        });
    }

    @Test
    public void completedFutureGet_mustNotMarkSuspended() throws Exception {
        runOnVirtualThread(() -> {
            CompletableFuture<String> future = CompletableFuture.completedFuture("ok");
            try (SuspensionScope scope = SuspensionScope.openForTest("completed-future")) {
                String value = future.get();

                assertEquals("ok", value);
                assertFalse("已完成 Future.get 不得误报", scope.hasSuspended());
                assertEquals(0, scope.suspendCount());
            }
            return null;
        });
    }

    @Test
    public void unfinishedCompletableFutureJoin_marksSuspended() throws Exception {
        runOnVirtualThread(() -> {
            CompletableFuture<String> future = new CompletableFuture<>();
            try (SuspensionScope scope = SuspensionScope.openForTest("future-join")) {
                scheduleLater(() -> future.complete("ok"), 150);

                assertEquals("ok", future.join());
                assertTrue("未完成 CompletableFuture.join 必须标记挂起", scope.hasSuspended());
            }
            return null;
        });
    }

    @Test
    public void lockSupportPark_marksParkType() throws Exception {
        runOnVirtualThread(() -> {
            Thread self = Thread.currentThread();
            try (SuspensionScope scope = SuspensionScope.openForTest("locksupport-park")) {
                scheduleLater(() -> LockSupport.unpark(self), 150);

                LockSupport.park();

                assertTrue(scope.hasSuspended());
                assertTrue((scope.suspendTypeBits() & SuspendTypes.PARK) != 0);
            }
            return null;
        });
    }

    @Test
    public void lockSupportParkNanos_marksTimedParkType() throws Exception {
        runOnVirtualThread(() -> {
            try (SuspensionScope scope = SuspensionScope.openForTest("locksupport-parknanos")) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(120));

                assertTrue(scope.hasSuspended());
                assertTrue("parkNanos 应分类为 TIMED_PARK",
                        (scope.suspendTypeBits() & SuspendTypes.TIMED_PARK) != 0);
            }
            return null;
        });
    }

    @Test
    public void parkPermitImmediateReturn_mustNotMarkSuspended() throws Exception {
        runOnVirtualThread(() -> {
            Thread self = Thread.currentThread();
            try (SuspensionScope scope = SuspensionScope.openForTest("park-permit")) {
                LockSupport.unpark(self);      // 预置许可
                LockSupport.park();            // 立即返回，不发生卸载

                assertFalse("park 许可立即返回不得误报（等同已完成 Future 语义）", scope.hasSuspended());
            }
            return null;
        });
    }

    @Test
    public void reentrantLockContention_marksSuspended() throws Exception {
        ReentrantLock lock = new ReentrantLock();
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread competitor = Thread.startVirtualThread(() -> {
            lock.lock();
            held.countDown();
            try {
                awaitQuietly(release);
            } finally {
                lock.unlock();
            }
        });
        try {
            assertTrue(held.await(5, TimeUnit.SECONDS));
            runOnVirtualThread(() -> {
                try (SuspensionScope scope = SuspensionScope.openForTest("reentrant-lock")) {
                    scheduleLater(release::countDown, 150);

                    lock.lock();
                    try {
                        assertTrue("ReentrantLock 竞争必须标记挂起", scope.hasSuspended());
                    } finally {
                        lock.unlock();
                    }
                }
                return null;
            });
        } finally {
            release.countDown();
            competitor.join(5000);
        }
    }

    @Test
    public void synchronizedContention_marksSuspended() throws Exception {
        Object monitor = new Object();
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread competitor = Thread.startVirtualThread(() -> {
            synchronized (monitor) {
                held.countDown();
                awaitQuietly(release);
            }
        });
        try {
            assertTrue(held.await(5, TimeUnit.SECONDS));
            runOnVirtualThread(() -> {
                try (SuspensionScope scope = SuspensionScope.openForTest("synchronized")) {
                    scheduleLater(release::countDown, 150);

                    synchronized (monitor) {
                        assertTrue("Java 25 synchronized 竞争必须标记挂起", scope.hasSuspended());
                    }
                }
                return null;
            });
        } finally {
            release.countDown();
            competitor.join(5000);
        }
    }

    @Test
    public void objectWait_marksSuspended() throws Exception {
        Object monitor = new Object();
        runOnVirtualThread(() -> {
            try (SuspensionScope scope = SuspensionScope.openForTest("object-wait")) {
                scheduleLater(() -> {
                    synchronized (monitor) {
                        monitor.notify();
                    }
                }, 150);

                synchronized (monitor) {
                    monitor.wait(5000);
                }

                assertTrue("Object.wait 必须标记挂起", scope.hasSuspended());
            }
            return null;
        });
    }

    @Test
    public void semaphoreAcquire_marksSuspended() throws Exception {
        Semaphore semaphore = new Semaphore(0);
        runOnVirtualThread(() -> {
            try (SuspensionScope scope = SuspensionScope.openForTest("semaphore")) {
                scheduleLater(semaphore::release, 150);

                semaphore.acquire();

                assertTrue("Semaphore.acquire 许可证不足时必须标记挂起", scope.hasSuspended());
            }
            return null;
        });
    }

    @Test
    public void countDownLatchAwait_marksSuspended() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        runOnVirtualThread(() -> {
            try (SuspensionScope scope = SuspensionScope.openForTest("latch")) {
                scheduleLater(latch::countDown, 150);

                latch.await();

                assertTrue("CountDownLatch.await 计数未归零时必须标记挂起", scope.hasSuspended());
            }
            return null;
        });
    }

    @Test
    public void threadSleep_marksSleepType() throws Exception {
        runOnVirtualThread(() -> {
            try (SuspensionScope scope = SuspensionScope.openForTest("sleep")) {
                Thread.sleep(80);

                assertTrue("Thread.sleep 必须标记挂起", scope.hasSuspended());
                assertTrue("Thread.sleep 应分类为 SLEEP（外层优先，不得被内部 parkNanos 覆盖）",
                        (scope.suspendTypeBits() & SuspendTypes.SLEEP) != 0);
                assertFalse("sleep 不应误分类为 TIMED_PARK",
                        scope.suspendTypes().contains(SuspendType.TIMED_PARK));
            }
            return null;
        });
    }

    @Test
    public void pureCalculation_mustNotMarkSuspended() throws Exception {
        runOnVirtualThread(() -> {
            try (SuspensionScope scope = SuspensionScope.openForTest("calculation")) {
                long sum = 0;
                for (int i = 0; i < 100_000; i++) {
                    sum += fibonacci(15);
                }

                assertTrue(sum > 0);
                assertFalse("纯计算逻辑不得误报", scope.hasSuspended());
            }
            return null;
        });
    }

    @Test
    public void thirdPartyStyleFutureWait_marksSuspended() throws Exception {
        // 模拟第三方库内部隐藏 Future 等待：最终进入挂起路径即可识别（§13.1）
        runOnVirtualThread(() -> {
            CompletableFuture<String> inner = new CompletableFuture<>();
            try (SuspensionScope scope = SuspensionScope.openForTest("third-party")) {
                scheduleLater(() -> inner.complete("ok"), 150);

                String value = new ThirdPartyStyleClient(inner).loadBlocking();

                assertEquals("ok", value);
                assertTrue("第三方库内部 Future 等待必须标记挂起", scope.hasSuspended());
            }
            return null;
        });
    }

    // ==================== §13.2 作用域测试 ====================

    @Test
    public void nestedScope_propagatesToParent() throws Exception {
        runOnVirtualThread(() -> {
            CompletableFuture<String> future = new CompletableFuture<>();
            AtomicReference<Boolean> innerResult = new AtomicReference<>();
            try (SuspensionScope outer = SuspensionScope.openForTest("outer")) {
                scheduleLater(() -> future.complete("ok"), 150);

                try (SuspensionScope inner = SuspensionScope.openForTest("inner")) {
                    future.get();
                    innerResult.set(inner.hasSuspended());
                }

                assertEquals("内层作用域必须标记挂起", Boolean.TRUE, innerResult.get());
                assertTrue("内层挂起必须向外层传播", outer.hasSuspended());
                assertTrue(outer.suspendCount() >= 1);
            }
            return null;
        });
    }

    @Test
    public void innerCleanOuterSuspended_resultsAreIndependent() throws Exception {
        runOnVirtualThread(() -> {
            CompletableFuture<String> future = new CompletableFuture<>();
            AtomicReference<Boolean> innerResult = new AtomicReference<>();
            try (SuspensionScope outer = SuspensionScope.openForTest("outer")) {
                try (SuspensionScope inner = SuspensionScope.openForTest("inner")) {
                    long sum = 0;
                    for (int i = 0; i < 10_000; i++) {
                        sum += i;
                    }
                    assertTrue(sum > 0);
                    innerResult.set(inner.hasSuspended());
                }

                scheduleLater(() -> future.complete("ok"), 120);
                future.get();

                assertEquals("内层未挂起", Boolean.FALSE, innerResult.get());
                assertTrue("外层自身挂起必须标记", outer.hasSuspended());
            }
            return null;
        });
    }

    @Test
    public void exceptionExit_cleansThreadLocalState() throws Exception {
        Thread vt = Thread.startVirtualThread(() -> {
            try {
                try (SuspensionScope scope = SuspensionScope.openForTest("exceptional")) {
                    throw new IllegalStateException("boom");
                }
            } catch (IllegalStateException expected) {
                // 业务异常必须原样抛出，Agent 不得吞掉（§10）
            }
            assertNull("异常退出后线程本地状态必须被清理（FR-005）", ScopeRegistry.current());
        });
        vt.join(5000);
    }

    @Test
    public void closedScope_threadLocalFullyCleared() throws Exception {
        Thread vt = Thread.startVirtualThread(() -> {
            try (SuspensionScope outer = SuspensionScope.openForTest("outer")) {
                try (SuspensionScope inner = SuspensionScope.openForTest("inner")) {
                    // 空作用域
                }
                assertNotNull("外层关闭前最内层应存在", ScopeRegistry.current());
            }
            assertNull("最外层作用域关闭后必须清理全部线程本地状态（FR-005）", ScopeRegistry.current());
        });
        vt.join(5000);
    }

    @Test
    public void agentStatusIsExposed() {
        assertEquals("compatible", System.getProperty("suspension.agent.status"));
        assertNotNull(System.getProperty("suspension.agent.version"));
    }

    @Test
    public void throwIfSuspended_abortsBusinessAfterResume() throws Exception {
        runOnVirtualThread(() -> {
            CompletableFuture<String> future = new CompletableFuture<>();
            AtomicReference<org.playmore.suspension.api.SuspensionViolationException> caught =
                    new AtomicReference<>();
            try (SuspensionScope scope = SuspensionScope.openForTest("fail-fast")) {
                scheduleLater(() -> future.complete("ok"), 120);

                assertEquals("ok", future.get());   // 挂起已完成并恢复
                try {
                    scope.throwIfSuspended();
                } catch (org.playmore.suspension.api.SuspensionViolationException e) {
                    caught.set(e);
                }

                assertNotNull("挂起后 throwIfSuspended 必须抛出中止异常", caught.get());
                assertTrue(caught.get().summary().hasSuspended());
                assertEquals("fail-fast", caught.get().summary().logicName());
            }
            return null;
        });
    }

    @Test
    public void throwIfSuspended_cleanExecutionDoesNotThrow() throws Exception {
        runOnVirtualThread(() -> {
            try (SuspensionScope scope = SuspensionScope.openForTest("fail-fast-clean")) {
                long sum = 0;
                for (int i = 0; i < 10_000; i++) {
                    sum += i;
                }
                assertTrue(sum > 0);
                scope.throwIfSuspended();   // 未挂起：不抛出，业务正常继续
            }
            return null;
        });
    }

    @Test
    public void strictScope_closeThrowsAfterSuspension() throws Exception {
        runOnVirtualThread(() -> {
            AtomicReference<org.playmore.suspension.api.SuspensionViolationException> caught =
                    new AtomicReference<>();
            try {
                try (SuspensionScope scope = SuspensionScope.openStrictForTest("strict-close")) {
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
                }
            } catch (org.playmore.suspension.api.SuspensionViolationException e) {
                caught.set(e);
            }

            assertNotNull("严格作用域 close() 必须自动抛出违规异常", caught.get());
            assertTrue(caught.get().summary().hasSuspended());
            assertEquals("strict-close", caught.get().summary().logicName());
            assertNull("抛出后线程本地状态必须已清理", ScopeRegistry.current());
            return null;
        });
    }

    @Test
    public void strictScope_cleanCloseDoesNotThrow() throws Exception {
        runOnVirtualThread(() -> {
            try (SuspensionScope scope = SuspensionScope.openStrictForTest("strict-clean")) {
                long sum = 0;
                for (int i = 0; i < 10_000; i++) {
                    sum += i;
                }
                assertTrue(sum > 0);
            }
            return null;
        });
    }

    @Test
    public void strictScope_businessExceptionTakesPriority() throws Exception {
        runOnVirtualThread(() -> {
            AtomicReference<IllegalStateException> caught = new AtomicReference<>();
            try {
                try (SuspensionScope scope = SuspensionScope.openStrictForTest("strict-priority")) {
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
                    throw new IllegalStateException("biz-failure");
                }
            } catch (IllegalStateException e) {
                caught.set(e);
            }

            assertNotNull("业务异常必须优先抛出", caught.get());
            assertEquals("biz-failure", caught.get().getMessage());
            assertEquals("违规异常应作为 suppressed 附加而非掩盖业务异常",
                    1, caught.get().getSuppressed().length);
            assertTrue(caught.get().getSuppressed()[0]
                    instanceof org.playmore.suspension.api.SuspensionViolationException);
            return null;
        });
    }

    // ==================== 挂起点堆栈采集 ====================

    @Test
    public void strictScope_violationCarriesSuspendPointStack() throws Exception {
        runOnVirtualThread(() -> {
            AtomicReference<org.playmore.suspension.api.SuspensionViolationException> caught =
                    new AtomicReference<>();
            try (SuspensionScope scope = SuspensionScope.openStrictForTest("strict-stack")) {
                blockingPointForStackTest();
            } catch (org.playmore.suspension.api.SuspensionViolationException e) {
                caught.set(e);
            }

            assertNotNull(caught.get());
            Throwable cause = caught.get().getCause();
            assertTrue("cause 必须是挂起点堆栈载体", cause instanceof SuspendPoint);
            assertSame("summary 与 cause 必须是同一份堆栈", caught.get().summary().suspendStack(), cause);
            assertTrue("挂起点堆栈必须包含业务挂起点帧（定位用）",
                    containsFrame(cause, "blockingPointForStackTest"));
            assertTrue("message 应标出挂起类型", cause.getMessage().contains("TIMED_PARK"));
            return null;
        });
    }

    @Test
    public void nestedPlainScopeUnderStrict_inheritsCaptureAndPropagatesStack() throws Exception {
        runOnVirtualThread(() -> {
            AtomicReference<org.playmore.suspension.api.SuspensionViolationException> caught =
                    new AtomicReference<>();
            try (SuspensionScope outer = SuspensionScope.openStrictForTest("strict-outer")) {
                try (SuspensionScope inner = SuspensionScope.openForTest("plain-inner")) {
                    blockingPointForStackTest();
                    assertNotNull("内层普通作用域应继承外层的采集开关", inner.result().suspendStack());
                }
            } catch (org.playmore.suspension.api.SuspensionViolationException e) {
                caught.set(e);
            }

            assertNotNull(caught.get());
            assertTrue("内层挂起点堆栈必须向外层传播",
                    containsFrame(caught.get().getCause(), "blockingPointForStackTest"));
            return null;
        });
    }

    @Test
    public void plainScope_doesNotCaptureStack() throws Exception {
        runOnVirtualThread(() -> {
            try (SuspensionScope scope = SuspensionScope.openForTest("plain-default-stack")) {
                blockingPointForStackTest();
                assertTrue(scope.hasSuspended());
                assertNull("普通检测作用域不采集挂起点堆栈", scope.result().suspendStack());
            }
            return null;
        });
    }

    @Test
    public void strictScope_captureStackAtMostOncePerScope() throws Exception {
        runOnVirtualThread(() -> {
            try (SuspensionScope scope = SuspensionScope.openStrictForTest("strict-once")) {
                blockingPointForStackTest();
                Throwable first = scope.result().suspendStack();
                assertNotNull(first);
                blockingPointForStackTest();
                assertTrue(scope.suspendCount() >= 2);
                assertSame("同一作用域只保留首个挂起点堆栈", first, scope.result().suspendStack());
            } catch (org.playmore.suspension.api.SuspensionViolationException expected) {
                // 严格作用域 close() 按语义抛出
            }
            return null;
        });
    }

    // ==================== 工具 ====================

    /** 带可识别方法名的挂起点：用于断言挂起点堆栈确实指到业务调用位置 */
    private static void blockingPointForStackTest() {
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
    }

    private static boolean containsFrame(Throwable t, String methodName) {
        if (t == null) {
            return false;
        }
        for (StackTraceElement e : t.getStackTrace()) {
            if (methodName.equals(e.getMethodName())) {
                return true;
            }
        }
        return false;
    }

    @FunctionalInterface
    private interface VirtualTask<T> {
        T run() throws Exception;
    }

    /**
     * 在虚拟线程中执行任务并等待结束（最长 10s 防挂死）。
     */
    private static <T> T runOnVirtualThread(VirtualTask<T> task) throws Exception {
        AtomicReference<T> result = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread vt = Thread.startVirtualThread(() -> {
            try {
                result.set(task.run());
            } catch (Throwable t) {
                error.set(t);
            }
        });
        vt.join(10_000);
        if (vt.isAlive()) {
            vt.interrupt();
            throw new AssertionError("虚拟线程执行超时（10s）");
        }
        if (error.get() != null) {
            Throwable t = error.get();
            if (t instanceof Exception e) {
                throw e;
            }
            throw new AssertionError(t);
        }
        return result.get();
    }

    /**
     * 延迟执行动作（守护平台线程，避免占用虚拟线程调度器之外的资源）。
     */
    private static void scheduleLater(Runnable action, long delayMillis) {
        Thread t = new Thread(() -> {
            try {
                Thread.sleep(delayMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            action.run();
        });
        t.setDaemon(true);
        t.start();
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static long fibonacci(int n) {
        if (n < 2) {
            return n;
        }
        return fibonacci(n - 1) + fibonacci(n - 2);
    }

    /**
     * 模拟第三方客户端：内部隐藏 Future 等待
     */
    private static final class ThirdPartyStyleClient {
        private final CompletableFuture<String> inner;

        ThirdPartyStyleClient(CompletableFuture<String> inner) {
            this.inner = inner;
        }

        String loadBlocking() {
            return inner.join();
        }
    }
}
