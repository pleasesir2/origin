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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * T-LEAK：任务边界强制释放 / 重复 close（docs/refactor/53 §24.1）
 * + key 摘要单一真相源一致性（§9.1/§14.3：permit 匹配与诊断输出必须同源）。
 */
public class CoroutineLockLeakTest {

    private Vertx vertx;
    private StripedCoroutineLock locks;
    private AutoCloseable lineageScope;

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
        lineageScope = CoroutineLineages.activate(CoroutineLineage.root(new LockScopeId(1, 1, 1)));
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
    public void forceReleaseAllowsRelock() {
        CoroutineLockHold leaked = locks.lockWrite(Ns.L, 1L);
        CoroutineLockHoldStack stack = CoroutineLineages.holdStack();
        assertEquals(1, stack.size());
        // doc/54 §5.4：任务边界水位语义，mark 之上逆序强制关闭
        int forced = stack.forceCloseFrom(0);
        assertEquals(1, forced);
        assertEquals(0, stack.size());
        leaked.close();
        try (CoroutineLockHold h = locks.lockWrite(Ns.L, 1L)) {
            assertTrue(h.isHeld());
            assertFalse(h.reentrant());
        }
    }

    @Test
    public void duplicateCloseIsIdempotent() {
        CoroutineLockHold h = locks.lockWrite(Ns.L, 2L);
        h.close();
        assertFalse(h.isHeld());
        h.close();
        try (CoroutineLockHold next = locks.lockWrite(Ns.L, 2L)) {
            assertTrue(next.isHeld());
        }
    }

    @Test
    public void nonLifoCloseStillReleases() {
        CoroutineLockHold a = locks.lockWrite(Ns.L, 3L);
        CoroutineLockHold b = locks.lockWrite(Ns.L, 4L);
        a.close();
        assertFalse(a.isHeld());
        assertTrue(b.isHeld());
        assertTrue(locks.isWriteLocked(Ns.L, 4L));
        assertFalse(locks.isWriteLocked(Ns.L, 3L));
        b.close();
        assertTrue(CoroutineLineages.holdStack().nonLifoCloseCount() >= 1);
    }

    /**
     * T-DIGEST-01（§9.1/§14.3 单一真相源）：`LockEntry.digest()`（诊断/日志）与
     * `CoroutineLockKey.digest()`（permit 匹配基准）必须逐位一致——不一致会导致
     * permit 静默不匹配（授权传播退化为 NOT_OWNER 拒绝）且诊断摘要对不上。
     * 长/字符串两种 key 形态都覆盖。
     */
    @Test
    public void entryDigestMatchesKeyDigestSingleSourceOfTruth() {
        for (long id : new long[]{0L, 1L, 42L, -7L, Long.MAX_VALUE, Long.MIN_VALUE}) {
            assertEquals("long key 摘要须与 key.digest() 一致",
                    CoroutineLockKey.of(Ns.L, id).digest(),
                    new LockEntry(Ns.L, id, null).digest());
        }
        for (String id : new String[]{"", "a", "player:42", "很长的中文键"}) {
            assertEquals("string key 摘要须与 key.digest() 一致",
                    CoroutineLockKey.of(Ns.L, id).digest(),
                    new LockEntry(Ns.L, 0L, id).digest());
        }
    }
}
