package org.playmore.common.concurrent.lock;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import org.playmore.common.lock.CoroutineLineages;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * doc/54 §8.2/§8.3 graceful close 语义：closeAsync 必须等待活跃 Hold 归零
 * （或预算耗尽返回 {@code drained=false} 与残留计数/现场），而非只失败 waiter
 * 的黑盒 {@code Future<Void>}——后者无法观测「close 返回了但锁没释放干净」。
 */
public class LockCloseResultTest {

    private Vertx vertx;
    private StripedCoroutineLock locks;

    enum Ns implements LockNamespace {
        L;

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

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        locks = CoroutineLocks.create(vertx);
    }

    @After
    public void tearDown() {
        locks.closeAsync();
        vertx.close();
    }

    @Test
    public void cleanCloseDrainsImmediately() {
        try (CoroutineLockHold h = locks.lockWrite(Ns.L, 1L)) {
            assertNotNull(h);
        }
        LockCloseResult r = await(locks.closeAsync(
                LockAcquireDeadline.after(Duration.ofMillis(500))));
        assertTrue("干净锁应立即 drain 干净", r.drained());
        assertTrue(r.isIdle());
        assertEquals(0, r.activeHolds());
        assertEquals(0, r.pendingAcquires());
    }

    @Test
    public void closeWaitsForActiveHoldsThenReportsResidue() {
        CoroutineLockHold hold = locks.lockWrite(Ns.L, 7L); // 故意不 close
        LockCloseResult r = await(locks.closeAsync(
                LockAcquireDeadline.after(Duration.ofMillis(200))));
        assertFalse("持有未释放时不得宣称 drained", r.drained());
        assertEquals("残留层数必须可观测（非黑盒）", 1, r.activeHolds());
        assertNotNull("超时残留必须携带现场快照", r.diagnostics());
        hold.close();
    }

    @Test
    public void pendingWaiterFailedAndNotCountedOnClose() throws Exception {
        CoroutineLockKey key = CoroutineLockKey.of(Ns.L, 9L);
        CoroutineLockHold hold = locks.lockWrite(key);
        AtomicReference<Throwable> waiterError = new AtomicReference<>();
        // waiter 必须来自独立线程：同 lineage 的 lockWriteAsync 会判定嵌套重入成功而非排队
        Thread waiterThread = new Thread(() -> {
            try {
                locks.lockWriteAsync(key, LockAcquireDeadline.UNBOUNDED)
                        .onFailure(waiterError::set);
            } finally {
                CoroutineLineages.clearTaskLocal();
            }
        }, "close-drain-waiter");
        waiterThread.start();
        long until = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (locks.pendingCount() == 0 && System.nanoTime() < until) {
            Thread.sleep(10);
        }
        assertEquals("waiter 应已入队", 1, locks.pendingCount());

        LockCloseResult r = await(locks.closeAsync(
                LockAcquireDeadline.after(Duration.ofMillis(200))));
        assertFalse(r.drained());
        assertEquals("持锁 1 层", 1, r.activeHolds());
        assertEquals("waiter 必须已被失败、不计入排队", 0, r.pendingAcquires());
        assertTrue("waiter 应收到 closed 异常: " + waiterError.get(),
                waiterError.get() instanceof CoroutineLockRejectedException);
        hold.close();
        waiterThread.join(5_000);
    }

    private static LockCloseResult await(Future<LockCloseResult> f) {
        return f.toCompletionStage().toCompletableFuture().join();
    }
}
