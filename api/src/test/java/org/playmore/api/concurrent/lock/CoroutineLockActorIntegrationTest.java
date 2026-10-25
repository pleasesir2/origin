package org.playmore.api.concurrent.lock;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.ThreadingModel;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Test;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.common.concurrent.lock.CoroutineLock;
import org.playmore.common.concurrent.lock.CoroutineLockHold;
import org.playmore.common.concurrent.lock.CoroutineLockRejectedException;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.LockNamespace;
import org.playmore.common.concurrent.lock.LockNamespaces;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * VIRTUAL_THREAD 可用 {@code lockWrite}；EVENT_LOOP 必须 {@code lockWriteAsync}（docs/53 A6）。
 */
public class CoroutineLockActorIntegrationTest {

    private Vertx vertx;

    @After
    public void tearDown() throws Exception {
        CoroutineLocks.resetForTest();
        if (vertx != null) {
            CountDownLatch latch = new CountDownLatch(1);
            vertx.close().onComplete(ar -> latch.countDown());
            latch.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void virtualThreadCanAwaitLockWrite() throws Exception {
        vertx = Vertx.vertx();
        String id = await(vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start() {
                CoroutineLock<?> locks = CoroutineLocks.create(vertx);
                vertx.eventBus().consumer("run", msg -> {
                    try (CoroutineLockHold ignored = locks.lockWrite(Ns.T, 1L)) {
                        msg.reply("ok");
                    }
                });
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD)));
        Object body = await(vertx.eventBus().<String>request("run", "").map(m -> m.body()));
        assertEquals("ok", body);
        await(vertx.undeploy(id));
    }

    @Test
    public void eventLoopMustComposeNotLockWrite() throws Exception {
        vertx = Vertx.vertx();
        AtomicBoolean lockWriteThrew = new AtomicBoolean();
        String id = await(vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start() {
                CoroutineLock<?> locks = CoroutineLocks.create(vertx);
                vertx.eventBus().consumer("run", msg -> {
                    try {
                        locks.lockWrite(Ns.T, 1L);
                        msg.fail(500, "lockWrite should throw on event loop");
                    } catch (CoroutineLockRejectedException e) {
                        lockWriteThrew.set(e.reason()
                                == CoroutineLockRejectedException.Reason.BLOCKING_NOT_ALLOWED);
                        locks.lockWriteAsync(Ns.T, 1L)
                                .compose(hold -> {
                                    hold.close();
                                    return Future.succeededFuture("composed");
                                })
                                .onComplete(ar -> {
                                    if (ar.succeeded()) {
                                        msg.reply(ar.result());
                                    } else {
                                        msg.fail(500, ar.cause().getMessage());
                                    }
                                });
                    }
                });
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.EVENT_LOOP)));
        Object body = await(vertx.eventBus().<String>request("run", "").map(m -> m.body()));
        assertTrue(lockWriteThrew.get());
        assertEquals("composed", body);
        await(vertx.undeploy(id));
    }

    @Test
    public void baseVerticleCanUseProcessLock() throws Exception {
        vertx = Vertx.vertx();
        class ProbeActor extends BaseVerticle {
            @Override
            public void start() {
                CoroutineLock<?> locks = CoroutineLocks.create(vertx);
                vertx.eventBus().consumer("run", msg -> {
                    try (CoroutineLockHold ignored = locks.lockWrite(Ns.T, 1L)) {
                        msg.reply("ok");
                    }
                });
            }
        }
        String id = await(vertx.deployVerticle(new ProbeActor(),
                new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD)));
        Object body = await(vertx.eventBus().<String>request("run", "").map(m -> m.body()));
        assertEquals("ok", body);
        await(vertx.undeploy(id));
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
