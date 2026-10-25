package org.playmore.common.lock;

import org.junit.Test;
import org.playmore.common.concurrent.lock.CoroutineLockRejectedException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class CoroutineLineageTest {

    @Test
    public void ancestorTruthTable() {
        LockScopeId root = new LockScopeId(1, 2, 3);
        CoroutineLineage a = CoroutineLineage.root(root);
        CoroutineLineage a1 = a.derive((byte) 1, 16);
        CoroutineLineage a12 = a1.derive((byte) 2, 16);
        CoroutineLineage a2 = a.derive((byte) 2, 16);
        CoroutineLineage other = CoroutineLineage.root(new LockScopeId(9, 2, 3));

        assertTrue(a.isSelfOrDescendantOf(a));
        assertTrue(a1.isSelfOrDescendantOf(a));
        assertTrue(a12.isSelfOrDescendantOf(a));
        assertTrue(a12.isSelfOrDescendantOf(a1));
        assertFalse(a.isSelfOrDescendantOf(a1));
        assertFalse(a1.isSelfOrDescendantOf(a2));
        assertFalse(a2.isSelfOrDescendantOf(a1));
        assertTrue(a1.isSiblingOf(a2));
        assertFalse(a12.isSelfOrDescendantOf(other));
        assertFalse(other.isSelfOrDescendantOf(a));
    }

    @Test
    public void deriveExceedsMaxThrows() {
        CoroutineLineage lin = CoroutineLineage.root(new LockScopeId(1, 1, 1));
        try {
            lin.derive((byte) 1, 0);
            fail();
        } catch (CoroutineLockRejectedException e) {
            assertEquals(CoroutineLockRejectedException.Reason.BRANCH_DEPTH_EXCEEDED, e.reason());
        }
    }

    @Test
    public void hashAndEqualsCached() {
        LockScopeId id = new LockScopeId(7, 8, 9);
        CoroutineLineage a = new CoroutineLineage(id, new byte[]{1, 2});
        CoroutineLineage b = new CoroutineLineage(id, new byte[]{1, 2});
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertTrue(a.toLogString().contains("[1,2]"));
    }
}
