package org.playmore.api.concurrent.lock;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.ThreadingModel;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.concurrent.lock.CoroutineLock;
import org.playmore.common.concurrent.lock.CoroutineLockHold;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.LockNamespace;
import org.playmore.common.concurrent.lock.LockNamespaces;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 复现：JDK {@link ReentrantLock} 竞争等待占住 Actor 调度，后续非冲突任务停止不前。
 * 对照：{@link CoroutineLock} 排队时 ping 仍能完成。
 */
public class ActorBlockingLockReproducerTest {

    private Vertx vertx;

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
    }

    @After
    public void tearDown() throws Exception {
        CoroutineLocks.resetForTest();
        CountDownLatch latch = new CountDownLatch(1);
        vertx.close().onComplete(ar -> latch.countDown());
        latch.await(5, TimeUnit.SECONDS);
    }

    @Test
    public void reentrantLockWaiterBlocksLaterPing() throws Exception {
        String deployment = await(vertx.deployVerticle(new AbstractVerticle() {
            final ReentrantLock lock = new ReentrantLock();

            @Override
            public void start() {
                vertx.eventBus().consumer("hold", msg -> {
                    lock.lock();
                    try {
                        PmFuture.await(vertx.timer(3_000));
                    } finally {
                        lock.unlock();
                    }
                    msg.reply("held");
                });
                vertx.eventBus().consumer("compete", msg -> {
                    lock.lock();
                    try {
                        msg.reply("got");
                    } finally {
                        lock.unlock();
                    }
                });
                vertx.eventBus().consumer("ping", msg -> msg.reply("pong"));
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD)));

        vertx.eventBus().send("hold", "x");
        await(vertx.timer(80));
        vertx.eventBus().send("compete", "x");
        await(vertx.timer(80));

        boolean pingCompleted = awaitOptional(vertx.eventBus().request("ping", "x"), 400);
        assertFalse("ReentrantLock 等待方应占住调度，ping 在 400ms 内完不成", pingCompleted);
        awaitOptional(vertx.undeploy(deployment).recover(t -> Future.succeededFuture()), 500);
    }

    @Test
    public void coroutineLockWaiterDoesNotBlockPing() throws Exception {
        String deployment = await(vertx.deployVerticle(new AbstractVerticle() {
            CoroutineLock<?> locks;

            @Override
            public void start() {
                locks = CoroutineLocks.create(vertx);
                vertx.eventBus().consumer("hold", msg -> {
                    try (CoroutineLockHold ignored = locks.lockWrite(Ns.T, 1L)) {
                        PmFuture.await(vertx.timer(3_000));
                    }
                    msg.reply("held");
                });
                vertx.eventBus().consumer("compete", msg -> {
                    try (CoroutineLockHold ignored = locks.lockWrite(Ns.T, 1L)) {
                        msg.reply("got");
                    }
                });
                vertx.eventBus().consumer("ping", msg -> msg.reply("pong"));
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD)));

        vertx.eventBus().send("hold", "x");
        await(vertx.timer(80));
        vertx.eventBus().send("compete", "x");
        await(vertx.timer(80));

        Object pong = await(vertx.eventBus().request("ping", "x").map(m -> m.body()));
        assertEquals("pong", pong);
        await(vertx.undeploy(deployment));
    }

    private static <T> T await(Future<T> future) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<T> result = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        future.onComplete(ar -> {
            if (ar.succeeded()) {
                result.set(ar.result());
            } else {
                error.set(ar.cause());
            }
            latch.countDown();
        });
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
        return result.get();
    }

    private static boolean awaitOptional(Future<?> future, long timeoutMs) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        future.onComplete(ar -> latch.countDown());
        return latch.await(timeoutMs, TimeUnit.MILLISECONDS);
    }

    enum Ns implements LockNamespace {
        T;
        private final int index = LockNamespaces.nextIndex();

        @Override
        public String id() {
            return "TEST";
        }

        @Override
        public int index() {
            return index;
        }
    }
}
