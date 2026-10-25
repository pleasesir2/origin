package org.playmore.api.lock;

import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.CoroutineLockHold;
import org.playmore.common.concurrent.lock.LockNamespace;
import org.playmore.common.concurrent.lock.StripedCoroutineLock;
import org.playmore.common.lock.CoroutineLineage;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.common.lock.LockScopeId;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class CoroutineLockTaskBoundaryTest {

    private Vertx vertx;
    private StripedCoroutineLock locks;
    private AutoCloseable lineageScope;

    enum Ns implements LockNamespace {
        T;

        private final int index = org.playmore.common.concurrent.lock.LockNamespaces.nextIndex();

        @Override
        public String id() {
            return name();
        }

        @Override
        public int index() {
            return index;
        }
    }

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        locks = CoroutineLocks.create(vertx);
        lineageScope = CoroutineLineages.activate(CoroutineLineage.root(new LockScopeId(2, 1, 1)));
    }

    @After
    public void tearDown() throws Exception {
        if (lineageScope != null) {
            lineageScope.close();
        }
        CoroutineLineages.clearTaskLocal();
        if (locks != null) {
            locks.closeAsync();
        }
        if (vertx != null) {
            CountDownLatch latch = new CountDownLatch(1);
            vertx.close().onComplete(ar -> latch.countDown());
            latch.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void leakedHoldIsForceReleased() {
        CoroutineLockTaskBoundary.call(() -> {
            locks.lockWrite(Ns.T, 1L);
            return null;
        });
        try (CoroutineLockHold h = locks.lockWrite(Ns.T, 1L)) {
            assertTrue(h.isHeld());
            assertFalse(h.reentrant());
        }
    }

    @Test
    public void pinSessionBalanced() {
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
        CoroutineLockTaskBoundary.call(() -> "ok", session);
        assertEquals(1, pins.get());
        assertEquals(1, unpins.get());
    }
}
