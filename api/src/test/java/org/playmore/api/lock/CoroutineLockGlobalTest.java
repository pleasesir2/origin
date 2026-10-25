package org.playmore.api.lock;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.ThreadingModel;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Test;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.CoroutineLockHold;
import org.playmore.common.concurrent.lock.LockNamespace;
import org.playmore.common.concurrent.lock.LockNamespaces;
import org.playmore.common.concurrent.lock.StripedCoroutineLock;
import org.playmore.common.lock.CoroutineLineage;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.common.lock.LockScopeId;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * T-GLOBAL-01..02/04（docs/refactor/53 §24.2 / §28；doc/54 删除 fence 域后保留线程语义）。
 */
public class CoroutineLockGlobalTest {

    private Vertx vertx;
    private StripedCoroutineLock locks;

    enum Ns implements LockNamespace {
        T;

        private final int index = LockNamespaces.nextIndex();

        @Override
        public String id() {
            return name();
        }

        @Override
        public int index() {
            return index;
        }
    }

    @After
    public void tearDown() throws Exception {
        CoroutineLineages.clearTaskLocal();
        CoroutineLocks.resetForTest();
        if (locks != null) {
            locks.closeAsync();
            locks = null;
        }
        if (vertx != null) {
            CountDownLatch latch = new CountDownLatch(1);
            vertx.close().onComplete(ar -> latch.countDown());
            latch.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void tGlobal01_twoActorsSameIdentityMutex() throws Exception {
        vertx = Vertx.vertx();
        locks = CoroutineLocks.create(vertx);
        CoroutineLocks.bindProcess(locks);
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<CoroutineLockHold> other = new AtomicReference<>();

        String a = await(vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start() {
                vertx.eventBus().consumer("hold", msg -> {
                    try (CoroutineLineages.Scope ignored = CoroutineLineages.activate(
                            CoroutineLineage.root(new LockScopeId(1, 1, 1)))) {
                        CoroutineLockHold h = locks.lockWrite(Ns.T, 42L);
                        held.countDown();
                        PmFuture.await(vertx.timer(50));
                        release.await(5, TimeUnit.SECONDS);
                        h.close();
                        msg.reply("ok");
                    } catch (Exception e) {
                        msg.fail(500, e.getMessage());
                    }
                });
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD)));

        String b = await(vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start() {
                vertx.eventBus().consumer("try", msg -> {
                    try (CoroutineLineages.Scope ignored = CoroutineLineages.activate(
                            CoroutineLineage.root(new LockScopeId(2, 1, 2)))) {
                        assertTrue(held.await(5, TimeUnit.SECONDS));
                        other.set(locks.tryLockWrite(Ns.T, 42L));
                        release.countDown();
                        msg.reply(other.get() == null ? "busy" : "stole");
                    } catch (Exception e) {
                        msg.fail(500, e.getMessage());
                    }
                });
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD)));

        Future<Void> holdReq = vertx.eventBus().<String>request("hold", "").mapEmpty();
        Object tryBody = await(vertx.eventBus().<String>request("try", "").map(m -> m.body()));
        await(holdReq);
        assertEquals("busy", tryBody);
        assertNull(other.get());
        await(vertx.undeploy(a));
        await(vertx.undeploy(b));
    }

    @Test
    public void tGlobal02_differentIdentitiesParallel() throws Exception {
        vertx = Vertx.vertx();
        locks = CoroutineLocks.create(vertx);
        int n = 16;
        CyclicBarrier barrier = new CyclicBarrier(n);
        AtomicInteger ok = new AtomicInteger();
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            long id = i + 1;
            threads.add(Thread.ofVirtual().start(() -> {
                try (CoroutineLineages.Scope ignored = CoroutineLineages.activate(
                        CoroutineLineage.root(new LockScopeId(id, 1, id)))) {
                    barrier.await(5, TimeUnit.SECONDS);
                    try (CoroutineLockHold h = locks.lockWrite(Ns.T, id)) {
                        assertTrue(h.isHeld());
                        ok.incrementAndGet();
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }));
        }
        for (Thread t : threads) {
            t.join(5_000);
        }
        assertEquals(n, ok.get());
    }

    @Test
    public void tGlobal04_pinUnpinBalanced() {
        AtomicInteger pins = new AtomicInteger();
        AtomicInteger unpins = new AtomicInteger();
        CoroutineLockTaskBoundary.PinSession session = new CoroutineLockTaskBoundary.PinSession() {
            @Override
            public boolean pin() {
                pins.incrementAndGet();
                return true;
            }

            @Override
            public void unpin() {
                unpins.incrementAndGet();
            }
        };
        String v = CoroutineLockTaskBoundary.call(() -> "ok", session);
        assertEquals("ok", v);
        assertEquals(1, pins.get());
        assertEquals(1, unpins.get());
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
}
