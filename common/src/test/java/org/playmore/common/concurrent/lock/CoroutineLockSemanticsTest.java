package org.playmore.common.concurrent.lock;

import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.lock.CoroutineLineage;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.common.lock.LockScopeId;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * §7 语义矩阵 + 升级/降级/重入（docs/refactor/53）。
 */
public class CoroutineLockSemanticsTest {

    private Vertx vertx;
    private StripedCoroutineLock locks;
    private AutoCloseable lineageScope;

    enum Ns implements LockNamespace {
        A, B;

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
        lineageScope = CoroutineLineages.activate(root(1));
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
    public void sem01IdleRead() {
        try (CoroutineLockHold h = locks.lockRead(Ns.A, 1L)) {
            assertTrue(h.isHeld());
            assertEquals(1, locks.readHoldCount(Ns.A, 1L));
        }
        assertEquals(0, locks.readHoldCount(Ns.A, 1L));
        assertEquals(0, locks.armedTimerCount());
    }

    @Test
    public void sem02IdleWrite() {
        try (CoroutineLockHold h = locks.lockWrite(Ns.A, 1L)) {
            assertTrue(locks.isWriteLocked(Ns.A, 1L));
            assertFalse(h.reentrant());
        }
        assertFalse(locks.isWriteLocked(Ns.A, 1L));
        assertEquals(0, locks.activeKeyCount());
    }

    @Test
    public void sem03ReadReentry() {
        try (CoroutineLockHold a = locks.lockRead(Ns.A, 1L);
             CoroutineLockHold b = locks.lockRead(Ns.A, 1L)) {
            assertTrue(b.reentrant());
            assertEquals(2, locks.readHoldCount(Ns.A, 1L));
        }
        assertEquals(0, locks.readHoldCount(Ns.A, 1L));
    }

    @Test
    public void sem04DescendantRead() throws Exception {
        try (CoroutineLockHold parent = locks.lockRead(Ns.A, 1L)) {
            CoroutineLineage child = CoroutineLineages.current().derive((byte) 1, 16);
            withLineage(child, () -> {
                try (CoroutineLockHold h = locks.lockRead(Ns.A, 1L)) {
                    assertTrue(h.isHeld());
                }
            });
            assertTrue(parent.isHeld());
        }
    }

    @Test
    public void sem05UnrelatedReadShared() throws Exception {
        try (CoroutineLockHold a = locks.lockRead(Ns.A, 1L)) {
            withLineage(root(99), () -> {
                try (CoroutineLockHold b = locks.lockRead(Ns.A, 1L)) {
                    assertEquals(2, locks.readHoldCount(Ns.A, 1L));
                }
            });
            assertTrue(a.isHeld());
        }
    }

    @Test
    public void sem06UpgradeForbidden() {
        try (CoroutineLockHold r = locks.lockRead(Ns.A, 1L)) {
            try {
                locks.lockWrite(Ns.A, 1L);
                fail();
            } catch (CoroutineLockRejectedException e) {
                assertEquals(CoroutineLockRejectedException.Reason.UPGRADE_FORBIDDEN, e.reason());
                assertTrue(e.getMessage().contains("修复建议"));
            }
        }
    }

    @Test
    public void sem07DescendantUpgradeForbidden() {
        try (CoroutineLockHold r = locks.lockRead(Ns.A, 1L)) {
            withLineage(CoroutineLineages.current().derive((byte) 1, 16), () -> {
                try {
                    locks.lockWrite(Ns.A, 1L);
                    fail();
                } catch (CoroutineLockRejectedException e) {
                    assertEquals(CoroutineLockRejectedException.Reason.UPGRADE_FORBIDDEN, e.reason());
                }
            });
        }
    }

    @Test
    public void sem08UnrelatedWriteQueuesBehindReader() throws Exception {
        try (CoroutineLockHold r = locks.lockRead(Ns.A, 1L)) {
            assertNull(withLineageResult(root(77), () -> locks.tryLockWrite(Ns.A, 1L)));
        }
    }

    @Test
    public void sem12UnrelatedWriteQueuesBehindWriter() {
        try (CoroutineLockHold w = locks.lockWrite(Ns.A, 1L)) {
            withLineage(root(12), () -> assertNull(locks.tryLockWrite(Ns.A, 1L)));
        }
    }

    @Test
    public void sem14DescendantReadWhileWriteHeld() {
        try (CoroutineLockHold w = locks.lockWrite(Ns.A, 1L)) {
            withLineage(CoroutineLineages.current().derive((byte) 4, 16), () -> {
                try (CoroutineLockHold r = locks.lockRead(Ns.A, 1L)) {
                    assertTrue(r.isHeld());
                }
            });
        }
    }

    @Test
    public void sem15UnrelatedReadQueuesBehindWriter() {
        try (CoroutineLockHold w = locks.lockWrite(Ns.A, 1L)) {
            withLineage(root(15), () -> assertNull(locks.tryLockRead(Ns.A, 1L)));
        }
    }

    @Test
    public void sem16ReleaseWriteKeepsOwnRead() {
        CoroutineLockHold w = locks.lockWrite(Ns.A, 1L);
        CoroutineLockHold r = locks.lockRead(Ns.A, 1L);
        w.close();
        assertTrue(r.isHeld());
        assertFalse(locks.isWriteLocked(Ns.A, 1L));
        assertEquals(1, locks.readHoldCount(Ns.A, 1L));
        r.close();
    }

    @Test
    public void sem23ReentrantReadStillForbidsUpgrade() {
        try (CoroutineLockHold a = locks.lockRead(Ns.A, 1L);
             CoroutineLockHold b = locks.lockRead(Ns.A, 1L)) {
            assertEquals(2, locks.readHoldCount(Ns.A, 1L));
            try {
                locks.lockWrite(Ns.A, 1L);
                fail();
            } catch (CoroutineLockRejectedException e) {
                assertEquals(CoroutineLockRejectedException.Reason.UPGRADE_FORBIDDEN, e.reason());
            }
        }
    }

    @Test
    public void sem09WriteReentry() {
        try (CoroutineLockHold a = locks.lockWrite(Ns.A, 1L);
             CoroutineLockHold b = locks.lockWrite(Ns.A, 1L)) {
            assertTrue(b.reentrant());
            assertEquals(2, locks.holdCount(Ns.A, 1L));
        }
    }

    @Test
    public void sem10DescendantWriteReentry() throws Exception {
        try (CoroutineLockHold parent = locks.lockWrite(Ns.A, 1L)) {
            withLineage(CoroutineLineages.current().derive((byte) 3, 16), () -> {
                try (CoroutineLockHold h = locks.lockWrite(Ns.A, 1L)) {
                    assertTrue(h.reentrant());
                }
            });
            assertTrue(parent.isHeld());
        }
    }

    @Test
    public void sem11SiblingWriteQueues() throws Exception {
        CoroutineLineage base = CoroutineLineages.current();
        CoroutineLineage holderLin = base.derive((byte) 1, 16);
        CoroutineLineage sibling = base.derive((byte) 2, 16);
        try (var ignored = CoroutineLineages.activate(holderLin);
             CoroutineLockHold parent = locks.lockWrite(Ns.A, 1L)) {
            AtomicReference<CoroutineLockHold> got = new AtomicReference<>();
            CountDownLatch queued = new CountDownLatch(1);
            Thread t = new Thread(() -> {
                try (var siblingScope = CoroutineLineages.activate(sibling)) {
                    queued.countDown();
                    got.set(locks.lockWrite(Ns.A, 1L,
                            LockAcquireDeadline.after(java.time.Duration.ofMillis(200))));
                } catch (CoroutineLockRejectedException e) {
                    got.set(null);
                }
            });
            t.start();
            assertTrue(queued.await(2, TimeUnit.SECONDS));
            Thread.sleep(30);
            assertNull(got.get());
            parent.close();
            t.join(2000);
        }
    }

    @Test
    public void sem13WriteThenRead() {
        try (CoroutineLockHold w = locks.lockWrite(Ns.A, 1L);
             CoroutineLockHold r = locks.lockRead(Ns.A, 1L)) {
            assertTrue(r.isHeld());
            assertTrue(locks.isWriteLocked(Ns.A, 1L));
        }
    }

    @Test
    public void sem17NewReaderQueuesBehindWriter() throws Exception {
        try (CoroutineLockHold r1 = locks.lockRead(Ns.A, 1L)) {
            CountDownLatch writerWaiting = new CountDownLatch(1);
            AtomicBoolean writerGot = new AtomicBoolean();
            Thread writer = new Thread(() -> {
                try (var ignored = CoroutineLineages.activate(root(2))) {
                    writerWaiting.countDown();
                    try (CoroutineLockHold w = locks.lockWrite(Ns.A, 1L,
                            LockAcquireDeadline.after(java.time.Duration.ofMillis(2000)))) {
                        writerGot.set(true);
                    }
                }
            });
            writer.start();
            assertTrue(writerWaiting.await(2, TimeUnit.SECONDS));
            Thread.sleep(40);
            CoroutineLockHold late = null;
            try (var ignored = CoroutineLineages.activate(root(3))) {
                late = locks.tryLockRead(Ns.A, 1L);
                assertNull("新读者不得越过等待写者", late);
            }
            r1.close();
            writer.join(2000);
            assertTrue(writerGot.get());
        }
    }

    @Test
    public void sem18ReadReentryBeatsFairnessGate() throws Exception {
        try (CoroutineLockHold r1 = locks.lockRead(Ns.A, 1L)) {
            Thread writer = new Thread(() -> {
                try (var ignored = CoroutineLineages.activate(root(4))) {
                    try (CoroutineLockHold w = locks.lockWrite(Ns.A, 1L,
                            LockAcquireDeadline.after(java.time.Duration.ofMillis(2000)))) {
                    }
                }
            });
            writer.start();
            Thread.sleep(40);
            try (CoroutineLockHold r2 = locks.lockRead(Ns.A, 1L)) {
                assertTrue(r2.reentrant());
            }
            r1.close();
            writer.join(2000);
        }
    }

    /**
     * T-SEM-19：队列 = [R1,R2,W,R3] → 放行 {R1,R2}，W 与 R3 继续等。
     * 读批放行必须在遇到写者时截断（grantReadersOnly 遇 isWrite 即 break），
     * 不得越过 W 把 R3 一起放行——否则 W 饥饿。
     */
    @Test
    public void sem19ReaderBatchStopsAtWriter() throws Exception {
        AtomicBoolean r1 = new AtomicBoolean();
        AtomicBoolean r2 = new AtomicBoolean();
        AtomicBoolean w = new AtomicBoolean();
        AtomicBoolean r3 = new AtomicBoolean();
        CountDownLatch readersDone = new CountDownLatch(2);
        Thread t1;
        Thread t2;
        Thread tw;
        Thread t3;
        try (CoroutineLockHold blocker = locks.lockWrite(Ns.A, 1L)) {
            // 严格按 R1,R2,W,R3 顺序入队（每步 sleep 保证 FIFO 次序确定）
            t1 = queueReader(2, r1, readersDone);
            t2 = queueReader(3, r2, readersDone);
            tw = queueWriter(4, w);
            t3 = queueReader(5, r3, null);
            Thread.sleep(120);
            // 释放写锁 → 触发 grantNext：队首是读者，放行读批直到遇上 W
            assertFalse("R3 在 W 之后，不得被放行", r3.get());
        }
        assertTrue("R1/R2 应成批放行", readersDone.await(2, TimeUnit.SECONDS));
        assertTrue(r1.get());
        assertTrue(r2.get());
        assertFalse("W 必须仍在等待（R1/R2 尚未释放）", w.get());
        assertFalse("R3 排在 W 之后，不得越过 W", r3.get());
        t1.join(2000);
        t2.join(2000);
        tw.join(3000);
        t3.join(3000);
        assertTrue("R1/R2 释放后 W 应获得", w.get());
        assertTrue("W 释放后 R3 应获得", r3.get());
    }

    /**
     * T-SEM-20：队列 = [W,R1,R2] → 只放行 W。
     * 队首是写者时 grantNext 走 grantWriter，独占放行，后续读者必须继续等。
     */
    @Test
    public void sem20WriterHeadGrantsAloneAtWriter() throws Exception {
        AtomicBoolean w = new AtomicBoolean();
        AtomicBoolean r1 = new AtomicBoolean();
        AtomicBoolean r2 = new AtomicBoolean();
        CountDownLatch writerGot = new CountDownLatch(1);
        Thread tw;
        Thread t1;
        Thread t2;
        try (CoroutineLockHold blocker = locks.lockWrite(Ns.A, 1L)) {
            tw = queueWriterLatched(6, w, writerGot);
            t1 = queueReader(7, r1, null);
            t2 = queueReader(8, r2, null);
            Thread.sleep(120);
        }
        assertTrue("队首写者应被放行", writerGot.await(2, TimeUnit.SECONDS));
        assertTrue(w.get());
        assertFalse("W 持锁期间 R1 不得放行", r1.get());
        assertFalse("W 持锁期间 R2 不得放行", r2.get());
        tw.join(2000);
        t1.join(2000);
        t2.join(2000);
        assertTrue(r1.get());
        assertTrue(r2.get());
    }

    private Thread queueReader(int lineageSeq, AtomicBoolean got, CountDownLatch done)
            throws InterruptedException {
        Thread t = new Thread(() -> {
            try (var ignored = CoroutineLineages.activate(root(lineageSeq))) {
                try (CoroutineLockHold h = locks.lockRead(Ns.A, 1L,
                        LockAcquireDeadline.after(java.time.Duration.ofMillis(3000)))) {
                    got.set(h.isHeld());
                    if (done != null) {
                        done.countDown();
                        // 保持读持有，验证 W 在读批释放前不得获得
                        Thread.sleep(150);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        t.start();
        Thread.sleep(30);
        return t;
    }

    private Thread queueWriter(int lineageSeq, AtomicBoolean got) throws InterruptedException {
        return queueWriterLatched(lineageSeq, got, null);
    }

    private Thread queueWriterLatched(int lineageSeq, AtomicBoolean got, CountDownLatch latch)
            throws InterruptedException {
        Thread t = new Thread(() -> {
            try (var ignored = CoroutineLineages.activate(root(lineageSeq))) {
                try (CoroutineLockHold h = locks.lockWrite(Ns.A, 1L,
                        LockAcquireDeadline.after(java.time.Duration.ofMillis(3000)))) {
                    got.set(h.isHeld());
                    if (latch != null) {
                        latch.countDown();
                        // 保持写持有，验证后续读者不得与写者并存
                        Thread.sleep(150);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        t.start();
        Thread.sleep(30);
        return t;
    }

    @Test
    public void sem21Downgrade() throws Exception {
        CoroutineLockHold w = locks.lockWrite(Ns.A, 1L);
        try (CoroutineLockHold r = w.downgrade()) {
            assertFalse(w.isHeld());
            assertTrue(r.isHeld());
            assertEquals(CoroutineLockMode.SHARED, r.mode());
            withLineage(root(5), () -> {
                try (CoroutineLockHold other = locks.lockRead(Ns.A, 1L)) {
                    assertTrue(other.isHeld());
                }
            });
        }
        w.close();
    }

    @Test
    public void sem22DowngradeWhileReentrantFails() {
        try (CoroutineLockHold a = locks.lockWrite(Ns.A, 1L);
             CoroutineLockHold b = locks.lockWrite(Ns.A, 1L)) {
            try {
                a.downgrade();
                fail();
            } catch (CoroutineLockRejectedException e) {
                assertEquals(CoroutineLockRejectedException.Reason.ILLEGAL_STATE, e.reason());
            }
        }
    }

    @Test
    public void sem24Closed() {
        locks.close();
        try {
            locks.lockWrite(Ns.A, 1L);
            fail();
        } catch (CoroutineLockRejectedException e) {
            assertEquals(CoroutineLockRejectedException.Reason.CLOSED, e.reason());
        }
    }

    @Test
    public void instantOnlyUpgrade() {
        CoroutineLockOptions opts = CoroutineLockOptions.builder()
                .upgradePolicy(UpgradePolicy.INSTANT_ONLY).build();
        try (CoroutineLockHold r = locks.lockRead(Ns.A, 1L, opts)) {
            try (CoroutineLockHold w = locks.lockWrite(Ns.A, 1L, opts)) {
                assertTrue(locks.isWriteLocked(Ns.A, 1L));
                assertTrue(w instanceof UpgradedHold);
            }
            assertEquals(1, locks.readHoldCount(Ns.A, 1L));
        }
    }

    @Test
    public void deadlockDetected() throws Exception {
        CountDownLatch aHeld = new CountDownLatch(1);
        CountDownLatch bHeld = new CountDownLatch(1);
        AtomicReference<Throwable> err = new AtomicReference<>();
        Thread t1 = new Thread(() -> {
            try (var ignored = CoroutineLineages.activate(root(10))) {
                try (CoroutineLockHold h = locks.lockWrite(Ns.A, 1L)) {
                    aHeld.countDown();
                    assertTrue(bHeld.await(2, TimeUnit.SECONDS));
                    locks.lockWrite(Ns.B, 1L, LockAcquireDeadline.after(java.time.Duration.ofMillis(2000)));
                }
            } catch (Throwable t) {
                err.compareAndSet(null, t);
            }
        });
        Thread t2 = new Thread(() -> {
            try (var ignored = CoroutineLineages.activate(root(11))) {
                try (CoroutineLockHold h = locks.lockWrite(Ns.B, 1L)) {
                    bHeld.countDown();
                    assertTrue(aHeld.await(2, TimeUnit.SECONDS));
                    locks.lockWrite(Ns.A, 1L, LockAcquireDeadline.after(java.time.Duration.ofMillis(2000)));
                }
            } catch (Throwable t) {
                err.compareAndSet(null, t);
            }
        });
        t1.start();
        t2.start();
        t1.join(3000);
        t2.join(3000);
        assertNotNull(err.get());
        assertTrue(err.get() instanceof CoroutineLockRejectedException);
        CoroutineLockRejectedException cre = (CoroutineLockRejectedException) err.get();
        assertTrue(cre.reason() == CoroutineLockRejectedException.Reason.DEADLOCK
                || cre.reason() == CoroutineLockRejectedException.Reason.QUEUE_TIMEOUT);
    }

    @Test
    public void tryLockBusyReturnsNull() {
        try (CoroutineLockHold h = locks.lockWrite(Ns.A, 1L)) {
            withLineage(root(8), () -> assertNull(locks.tryLockWrite(Ns.A, 1L)));
        }
    }

    private static CoroutineLineage root(long seq) {
        return CoroutineLineage.root(new LockScopeId(100, 1, seq));
    }

    private static void withLineage(CoroutineLineage lin, Runnable body) {
        try (var ignored = CoroutineLineages.activate(lin)) {
            body.run();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static <T> T withLineageResult(CoroutineLineage lin, java.util.function.Supplier<T> body) {
        try (var ignored = CoroutineLineages.activate(lin)) {
            return body.get();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
