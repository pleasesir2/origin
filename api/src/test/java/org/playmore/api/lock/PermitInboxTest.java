package org.playmore.api.lock;

import org.junit.Test;
import org.playmore.common.lock.LockPermitId;
import org.playmore.common.lock.LockPermitMode;
import org.playmore.common.lock.LockScopeId;
import org.playmore.common.lock.PermitInbox;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class PermitInboxTest {

    @Test
    public void duplicateRejectedThenSweep() {
        PermitInbox inbox = new PermitInbox();
        LockPermitId id = new LockPermitId(1L, 2L, 3L);
        assertTrue(inbox.tryAccept(id, 100L));
        assertFalse(inbox.tryAccept(id, 100L));
        assertEquals(1, inbox.size());
        inbox.sweep(99L);
        assertEquals(1, inbox.size());
        inbox.sweep(100L);
        assertEquals(0, inbox.size());
    }

    @Test
    public void sharedPermitsConcurrentUntilCap() {
        PermitInbox inbox = new PermitInbox(2);
        LockScopeId scope = new LockScopeId(1L, 1L, 1L);
        assertEquals(PermitInbox.AcceptResult.ACCEPTED, inbox.tryAccept(
                new LockPermitId(1L, 1L, 1L), 1000L, LockPermitMode.SHARED, scope));
        assertEquals(PermitInbox.AcceptResult.ACCEPTED, inbox.tryAccept(
                new LockPermitId(1L, 1L, 2L), 1000L, LockPermitMode.SHARED, scope));
        assertEquals(PermitInbox.AcceptResult.SLOT_FULL, inbox.tryAccept(
                new LockPermitId(1L, 1L, 3L), 1000L, LockPermitMode.SHARED, scope));
    }

    @Test
    public void exclusiveIsSingleActivePerScope() {
        PermitInbox inbox = new PermitInbox();
        LockScopeId scope = new LockScopeId(2L, 2L, 2L);
        assertEquals(PermitInbox.AcceptResult.ACCEPTED, inbox.tryAccept(
                new LockPermitId(2L, 2L, 1L), 1000L, LockPermitMode.EXCLUSIVE, scope));
        assertEquals(PermitInbox.AcceptResult.SLOT_FULL, inbox.tryAccept(
                new LockPermitId(2L, 2L, 2L), 1000L, LockPermitMode.EXCLUSIVE, scope));
        assertEquals(PermitInbox.AcceptResult.SLOT_FULL, inbox.tryAccept(
                new LockPermitId(2L, 2L, 3L), 1000L, LockPermitMode.SHARED, scope));
    }
}
