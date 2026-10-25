package org.playmore.api.concurrent;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Context;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.ThreadingModel;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.suspension.api.annotation.SuppressSuspensionCheck;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Vert.x 4.5 {@code Future.await(future, timeout, unit)} 在虚拟线程上下文上的实测。
 * <p>
 * 本类故意直接调用 Vert.x {@code Future.await}，用来钉住缺陷本身。业务代码必须走 {@code PmFuture.await}。
 */
@SuppressSuspensionCheck(reason = "演示 Vert.x 4.5 Future.await 吞 TimeoutException，不能改成 PmFuture")
public class FutureAwaitTimeoutDemoTest {

    private static final long AWAIT_MS = 200;

    private Vertx vertx;
    private final List<String> trace = new CopyOnWriteArrayList<>();

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        trace.clear();
    }

    @After
    public void tearDown() {
        System.out.println("--- trace ---");
        trace.forEach(line -> System.out.println("  " + line));
        try {
            vertx.close().toCompletionStage().toCompletableFuture().get(3, TimeUnit.SECONDS);
        } catch (Exception closeError) {
            System.out.println("vertx.close 未在 3s 内结束: " + closeError);
        }
    }

    /**
     * 超时后 handler 尾巴与另一个已在跑的任务重叠。
     * 另一个任务在 await 挂起期间启动（这是让出队列的正常行为），并一直转到超时之后。
     */
    @Test
    public void timedAwaitTailRunsConcurrentlyWithNextTask() throws Exception {
        Context context = virtualContext();
        Promise<String> pending = Promise.promise();
        AtomicBoolean tailActive = new AtomicBoolean();
        AtomicBoolean overlap = new AtomicBoolean();
        CountDownLatch tailDone = new CountDownLatch(1);
        CountDownLatch otherDone = new CountDownLatch(1);

        context.runOnContext(v -> {
            mark("A 进入");
            try {
                Future.await(pending.future(), AWAIT_MS, TimeUnit.MILLISECONDS);
                mark("A 正常返回");
            } catch (TimeoutException expected) {
                tailActive.set(true);
                mark("A 超时，开始尾巴");
                long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500);
                while (System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                tailActive.set(false);
                mark("A 尾巴结束");
            } finally {
                tailDone.countDown();
            }
        });

        Thread.sleep(30);
        context.runOnContext(v -> {
            mark("B 进入");
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(700);
            while (System.nanoTime() < deadline) {
                if (tailActive.get()) {
                    overlap.set(true);
                    mark("B 观察到 A 的尾巴正在跑");
                    break;
                }
                Thread.onSpinWait();
            }
            mark("B 结束 overlap=" + overlap.get());
            otherDone.countDown();
        });

        assertTrue("A 的尾巴应结束", tailDone.await(3, TimeUnit.SECONDS));
        assertTrue("B 应结束", otherDone.await(3, TimeUnit.SECONDS));
        assertTrue("超时后的 handler 尾巴与 B 同时在跑", overlap.get());
    }

    /**
     * 超时本身不拆队列：迟到响应到来之前，后续任务能跑。
     * 队列空闲时迟到的 complete 走 resume()，把 currentExecutor 设上后直接返回，不再拉起 runner。
     */
    @Test
    public void lateSuccessWhileIdleStopsLaterTasks() throws Exception {
        Context context = virtualContext();
        Promise<String> pending = Promise.promise();
        CountDownLatch handlerDone = new CountDownLatch(1);

        context.runOnContext(v -> {
            mark("A 进入");
            try {
                Future.await(pending.future(), AWAIT_MS, TimeUnit.MILLISECONDS);
                mark("A 正常返回");
            } catch (TimeoutException expected) {
                mark("A 超时返回，handler 结束");
            } finally {
                handlerDone.countDown();
            }
        });
        assertTrue(handlerDone.await(3, TimeUnit.SECONDS));

        CountDownLatch beforeLate = new CountDownLatch(1);
        context.runOnContext(v -> {
            mark("C 在迟到响应之前跑完");
            beforeLate.countDown();
        });
        assertTrue("超时后、迟到响应前，后续任务应该还能跑", beforeLate.await(2, TimeUnit.SECONDS));

        mark("测试线程 complete 迟到响应");
        pending.complete("late");
        Thread.sleep(100);

        CountDownLatch afterLate = new CountDownLatch(1);
        context.runOnContext(v -> {
            mark("D 在迟到响应之后跑完");
            afterLate.countDown();
        });
        boolean ran = afterLate.await(1, TimeUnit.SECONDS);
        mark("D 是否跑到=" + ran);
        assertFalse("队列空闲时迟到的成功返回会把后续任务全部卡住", ran);
    }

    /**
     * 迟到响应时已有任务占着队列：resume 把 continuation 插到队头。
     * runner 处理到它时只 countDown（已经没人等）然后 return，排在它后面的任务留在队列里。
     */
    @Test
    public void lateSuccessWhileBusyDropsQueuedTasks() throws Exception {
        Context context = virtualContext();
        Promise<String> pending = Promise.promise();
        CountDownLatch handlerDone = new CountDownLatch(1);
        context.runOnContext(v -> {
            try {
                Future.await(pending.future(), AWAIT_MS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException expected) {
                mark("A 超时返回");
            } finally {
                handlerDone.countDown();
            }
        });
        assertTrue(handlerDone.await(3, TimeUnit.SECONDS));

        CountDownLatch busyEntered = new CountDownLatch(1);
        CountDownLatch busyDone = new CountDownLatch(1);
        context.runOnContext(v -> {
            mark("B 占住队列");
            busyEntered.countDown();
            try {
                Thread.sleep(600);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            mark("B 结束");
            busyDone.countDown();
        });
        assertTrue(busyEntered.await(2, TimeUnit.SECONDS));

        mark("B 仍在跑时 complete 迟到响应");
        pending.complete("late");

        CountDownLatch after = new CountDownLatch(1);
        context.runOnContext(v -> {
            mark("C 在 B 之后跑完");
            after.countDown();
        });

        assertTrue("B 自己应能跑完", busyDone.await(2, TimeUnit.SECONDS));
        boolean ran = after.await(1, TimeUnit.SECONDS);
        mark("C 是否跑到=" + ran);
        assertFalse("runner 处理迟到 continuation 时直接 return，排在后面的任务不再执行", ran);
    }

    /**
     * 对照：超时放在 Future 上，无超时 await 由失败唤醒。
     * 4.5.32 的无超时 await 会把 TimeoutException 吃掉并返回 null，但队列所有权是还回去的。
     */
    @Test
    public void futureTimeoutThenUntimedAwaitKeepsTheQueueMoving() throws Exception {
        Context context = virtualContext();
        Promise<String> pending = Promise.promise();
        AtomicReference<Object> result = new AtomicReference<>("unset");
        CountDownLatch handlerDone = new CountDownLatch(1);

        context.runOnContext(v -> {
            try {
                String value = Future.await(pending.future().timeout(AWAIT_MS, TimeUnit.MILLISECONDS));
                result.set(value);
                mark("await(future.timeout) 返回 " + value);
            } catch (Throwable error) {
                result.set(error);
                mark("await(future.timeout) 抛出 " + error.getClass().getSimpleName());
            } finally {
                handlerDone.countDown();
            }
        });
        assertTrue(handlerDone.await(3, TimeUnit.SECONDS));
        assertNull("4.5.32 无超时 await 会吞掉 TimeoutException 并返回 null", result.get());

        mark("原 Promise 在超时后 complete");
        pending.complete("late");
        Thread.sleep(100);

        CountDownLatch next = new CountDownLatch(1);
        context.runOnContext(v -> {
            mark("后续任务跑完");
            next.countDown();
        });
        assertTrue("Future.timeout 唤醒不会把上下文卡住", next.await(2, TimeUnit.SECONDS));
    }

    private Context virtualContext() throws Exception {
        CompletableFuture<Context> started = new CompletableFuture<>();
        vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start() {
                started.complete(context);
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD))
                .onFailure(started::completeExceptionally);
        Context context = started.get(5, TimeUnit.SECONDS);
        assertNotNull(context);
        return context;
    }

    private void mark(String event) {
        Thread thread = Thread.currentThread();
        trace.add(System.currentTimeMillis() % 100_000
                + " " + event
                + " virtual=" + thread.isVirtual()
                + " thread=" + thread.getName());
    }
}
