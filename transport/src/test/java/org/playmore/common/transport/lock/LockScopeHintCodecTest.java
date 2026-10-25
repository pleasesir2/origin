package org.playmore.common.transport.lock;

import org.junit.After;
import org.junit.Test;
import org.playmore.common.lock.LockKeyDigest;
import org.playmore.common.lock.LockScopeId;
import org.playmore.common.lock.LockScopeSnapshot;

import java.util.Optional;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class LockScopeHintCodecTest {

    @After
    public void tearDown() {
        LockContextRuntime.resetForTest();
    }

    @Test
    public void roundTrip() {
        LockScopeSnapshot scope = new LockScopeSnapshot(
                new LockScopeId(11L, 2L, 3L), new byte[]{1, 2}, "ns",
                LockKeyDigest.of("ab"), LockScopeSnapshot.Mode.HINT_ONLY);
        String header = LockScopeHintCodec.encode(scope);
        Optional<LockScopeHintCodec.DecodedHint> decoded = LockScopeHintCodec.decode(header, 8);
        assertTrue(decoded.isPresent());
        assertEquals(scope.scopeId(), decoded.get().scopeId());
        assertArrayEquals(new byte[]{1, 2}, decoded.get().branchPath());
        assertEquals(LockScopeSnapshot.Mode.HINT_ONLY, decoded.get().mode());
    }

    @Test
    public void malformedReturnsEmpty() {
        assertTrue(LockScopeHintCodec.decode("%%%not-base64", 8).isEmpty());
        assertTrue(LockScopeHintCodec.decode("", 8).isEmpty());
        assertTrue(LockScopeHintCodec.decode(null, 8).isEmpty());
    }

    @Test
    public void depthOverflowReturnsEmpty() {
        LockScopeSnapshot scope = new LockScopeSnapshot(
                new LockScopeId(1L, 1L, 1L), new byte[]{1, 2, 3, 4, 5}, "ns",
                null, LockScopeSnapshot.Mode.HINT_ONLY);
        String header = LockScopeHintCodec.encode(scope);
        assertTrue(LockScopeHintCodec.decode(header, 2).isEmpty());
    }
}
