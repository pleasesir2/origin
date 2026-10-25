package org.playmore.api.lock;

import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.CoroutineLockHold;
import org.playmore.common.concurrent.lock.CoroutineLockRejectedException;
import org.playmore.common.concurrent.lock.LockNamespace;
import org.playmore.common.concurrent.lock.StripedCoroutineLock;
import org.playmore.common.lock.CoroutineLineage;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.common.lock.LockContexts;
import org.playmore.common.lock.LockPermitId;
import org.playmore.common.lock.LockPermitMode;
import org.playmore.common.lock.LockPermitSnapshot;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.lock.LockScopeId;
import org.playmore.common.lock.LockScopeSnapshot;
import org.playmore.common.lock.PermitInbox;
import org.playmore.common.transport.lock.LockContextRuntime;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * T-DIST-01..13（docs/refactor/53 §24.2 / §9.3；doc/54 删除 fence/epoch 域后保留 permit/lineage 域）。
 */
public class CoroutineLockDistributionTest {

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
        lineageScope = CoroutineLineages.activate(CoroutineLineage.root(new LockScopeId(9, 1, 1)));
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
    public void tDist01_descendantWriteReentersImmediately() {
        CoroutineLineage root = CoroutineLineages.current();
        try (CoroutineLockHold hold = locks.lockWrite(Ns.T, 1L)) {
            assertTrue(hold.isHeld());
            CoroutineLineage child = root.derive((byte) 1, 8);
            try (CoroutineLineages.Scope ignored = CoroutineLineages.activate(child);
                 CoroutineLockHold re = locks.lockWrite(Ns.T, 1L)) {
                assertTrue(re.isHeld());
                assertTrue(re.reentrant());
            }
        }
    }

    @Test
    public void tDist02_multipleSharedPermits() {
        PermitInbox inbox = new PermitInbox(4);
        LockScopeId scope = new LockScopeId(3, 1, 7);
        for (int i = 1; i <= 4; i++) {
            assertEquals(PermitInbox.AcceptResult.ACCEPTED, inbox.tryAccept(
                    new LockPermitId(3, 1, i), 9_000L, LockPermitMode.SHARED, scope));
        }
        assertEquals(PermitInbox.AcceptResult.SLOT_FULL, inbox.tryAccept(
                new LockPermitId(3, 1, 99), 9_000L, LockPermitMode.SHARED, scope));
    }

    @Test
    public void tDist03_exclusivePermitSingleActive() {
        PermitInbox inbox = new PermitInbox();
        LockScopeId scope = new LockScopeId(4, 1, 8);
        assertEquals(PermitInbox.AcceptResult.ACCEPTED, inbox.tryAccept(
                new LockPermitId(4, 1, 1), 9_000L, LockPermitMode.EXCLUSIVE, scope));
        assertEquals(PermitInbox.AcceptResult.SLOT_FULL, inbox.tryAccept(
                new LockPermitId(4, 1, 2), 9_000L, LockPermitMode.EXCLUSIVE, scope));
    }

    @Test
    public void tDist05_forgedLineageWriteRejected() {
        CoroutineLineage root = CoroutineLineages.current();
        try (CoroutineLockHold hold = locks.lockWrite(Ns.T, 2L)) {
            assertTrue(hold.isHeld());
            CoroutineLineage forged = new CoroutineLineage(root.root(), root.branchPathCopy());
            try (CoroutineLineages.Scope ignored = CoroutineLineages.activateInboundHint(forged)) {
                locks.lockWrite(Ns.T, 2L);
                fail("forged write reentry must be rejected");
            } catch (CoroutineLockRejectedException e) {
                assertEquals(CoroutineLockRejectedException.Reason.FORGED_LINEAGE, e.reason());
            }
        }
    }

    @Test
    public void tDist06_forgedReadCompetes() {
        try (CoroutineLockHold hold = locks.lockWrite(Ns.T, 3L)) {
            assertTrue(hold.isHeld());
            CoroutineLineage stranger = CoroutineLineage.root(new LockScopeId(99, 1, 99));
            try (CoroutineLineages.Scope ignored = CoroutineLineages.activate(stranger)) {
                assertNull(locks.tryLockRead(Ns.T, 3L));
            }
        }
    }

    /**
     * T-DIST-07（docs/53 §9.5 回环重入）：裸 lockWrite 持锁 → 出站合成 HINT_ONLY hint
     * （LockContexts.hintFromCurrentLineage）→ 回环入站凭 hint 激活 lineage → 读重入放行。
     */
    @Test
    public void tDist07_hintRoundTripReadReenters() throws Exception {
        try (CoroutineLockHold hold = locks.lockWrite(Ns.T, 4L)) {
            assertTrue(hold.isHeld());
            LockPropagation hint = LockContexts.hintFromCurrentLineage();
            assertNotNull("持锁 lineage 在场时必须合成 hint", hint);
            assertEquals(CoroutineLineages.current().root(), hint.scopeId());
            assertEquals(LockScopeSnapshot.Mode.HINT_ONLY, hint.scope().mode());
            try (AutoCloseable ignored = LockContextRuntime.current().activateInboundLineage(hint)) {
                assertTrue(CoroutineLineages.isInboundHint());
                try (CoroutineLockHold re = locks.lockRead(Ns.T, 4L)) {
                    assertTrue(re.isHeld());
                    assertTrue(re.reentrant());
                }
            }
            assertFalse(CoroutineLineages.isInboundHint());
        }
    }

    /**
     * T-DIST-08（docs/53 §9.3/§9.5）：hint 回环只放读重入——写重入仍 FORGED_LINEAGE 拒绝，
     * 写权必须凭 capability 验签 permit（T-DIST-05 的链路级闭环版）。
     */
    @Test
    public void tDist08_hintRoundTripWriteStillRejected() throws Exception {
        try (CoroutineLockHold hold = locks.lockWrite(Ns.T, 5L)) {
            assertTrue(hold.isHeld());
            LockPropagation hint = LockContexts.hintFromCurrentLineage();
            try (AutoCloseable ignored = LockContextRuntime.current().activateInboundLineage(hint)) {
                locks.lockWrite(Ns.T, 5L);
                fail("hint 写重入必须拒绝");
            } catch (CoroutineLockRejectedException e) {
                assertEquals(CoroutineLockRejectedException.Reason.FORGED_LINEAGE, e.reason());
            }
        }
    }

    /**
     * T-DIST-09（docs/53 §9.5 回环重入）：验签 permit（callWithWriteAuthority 传播形态）
     * 回环入站完整激活 lineage（无 hint 标记）→ 写重入放行，A→B→A 写回环打通。
     */
    @Test
    public void tDist09_permitRoundTripWriteReenters() throws Exception {
        try (CoroutineLockHold hold = locks.lockWrite(Ns.T, 6L)) {
            assertTrue(hold.isHeld());
            LockScopeId scopeId = CoroutineLineages.current().root();
            long now = System.currentTimeMillis();
            LockPermitSnapshot permit = new LockPermitSnapshot(
                    new LockPermitId(scopeId.ownerInstanceId(), scopeId.ownerEpoch(), 1L),
                    scopeId, 1L, now, now + 60_000L, null, null, LockPermitMode.EXCLUSIVE);
            LockPropagation write = new LockPropagation(new LockScopeSnapshot(
                    scopeId, new byte[0], "", null, LockScopeSnapshot.Mode.WRITE_AUTHORITY),
                    scopeId.ownerEpoch(), 0, permit);
            try (AutoCloseable ignored = LockContextRuntime.current().activateInboundLineage(write)) {
                assertFalse("permit 激活不得带 hint 标记", CoroutineLineages.isInboundHint());
                try (CoroutineLockHold re = locks.lockWrite(Ns.T, 6L)) {
                    assertTrue(re.isHeld());
                    assertTrue(re.reentrant());
                }
            }
        }
    }

    /**
     * T-DIST-13（终审补强）：同值重装（{@code scope.call} 的阶段性重装）不得回收在用栈——
     * 持锁中 swap→restore 到等值不同实例的 lineage 后，hold 栈与重入判定必须仍然有效。
     */
    @Test
    public void tDist13_sameValueReinstallKeepsStack() {
        try (CoroutineLockHold hold = locks.lockWrite(Ns.T, 7L)) {
            assertTrue(hold.isHeld());
            assertEquals(1, CoroutineLineages.holdStack().size());
            CoroutineLineage same = new CoroutineLineage(
                    CoroutineLineages.current().root(), CoroutineLineages.current().branchPathCopy());
            CoroutineLineages.restoreState(CoroutineLineages.swap(same));
            assertEquals("同值重装不得回收在用栈", 1, CoroutineLineages.holdStack().size());
            try (CoroutineLockHold re = locks.lockWrite(Ns.T, 7L)) {
                assertTrue(re.isHeld());
                assertTrue(re.reentrant());
            }
        }
        assertEquals(0, CoroutineLineages.holdStack().size());
    }
}
