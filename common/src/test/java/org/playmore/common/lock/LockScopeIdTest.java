package org.playmore.common.lock;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class LockScopeIdTest {

    @Test
    public void equalityAndLogString() {
        LockScopeId a = new LockScopeId(0xABCDEF123456L, 7L, 3L);
        LockScopeId b = new LockScopeId(0xABCDEF123456L, 7L, 3L);
        LockScopeId c = new LockScopeId(0xABCDEF123456L, 8L, 3L);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertNotEquals(a, c);
        String log = a.toLogString();
        assertTrue(log.contains("-7-3"));
        assertTrue(log.length() < 32);
    }

    @Test
    public void permitIdDistinctFromScope() {
        LockPermitId p = new LockPermitId(1L, 2L, 9L);
        assertEquals("p9", p.toLogString().substring(p.toLogString().lastIndexOf('p')));
        assertEquals(new LockPermitId(1L, 2L, 9L), p);
    }

    @Test
    public void descendantBranch() {
        LockScopeSnapshot root = new LockScopeSnapshot(
                new LockScopeId(1, 1, 1), new byte[0], "T", LockKeyDigest.of("ab"),
                LockScopeSnapshot.Mode.HINT_ONLY);
        assertTrue(root.isDescendantOf(new byte[0]));
        LockScopeSnapshot child = new LockScopeSnapshot(
                new LockScopeId(1, 1, 1), new byte[]{1}, "T", LockKeyDigest.of("ab"),
                LockScopeSnapshot.Mode.HINT_ONLY);
        assertTrue(child.isDescendantOf(new byte[0]));
        assertTrue(child.isDescendantOf(new byte[]{1}));
    }
}
