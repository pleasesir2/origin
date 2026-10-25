package org.playmore.common.transport.lock;

import io.vertx.core.MultiMap;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.lock.LockKeyDigest;
import org.playmore.common.lock.LockPermitId;
import org.playmore.common.lock.LockPermitSnapshot;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.lock.LockRole;
import org.playmore.common.lock.LockScopeId;
import org.playmore.common.lock.LockScopeSnapshot;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Provider 入站 / Consumer 出站对同一 header 得到相同 scopeId（hint 传播）。
 * doc/54 收口后仅 hint 路径：capability 签发验签机制已删除（写永远在归属节点），
 * 入站声称 WRITE_AUTHORITY 的未签名 hint 一律降级 HINT_ONLY。
 */
public class LockContextGrpcPropagationTest {

    @Before
    public void setUp() {
        LockContextRuntime.initializeForTest(LockRole.FULL, 8);
    }

    @After
    public void tearDown() {
        LockContextRuntime.resetForTest();
    }

    @Test
    public void hintRoundTripKeepsScopeId() {
        LockPropagation hint = hintProp();
        MultiMap headers = MultiMap.caseInsensitiveMultiMap();
        LockContextRuntime.current().injectOutbound(headers, hint);
        assertNotNull(headers.get(LockContextHeaders.SCOPE));
        LockPropagation inbound = LockContextRuntime.current().verifyInbound(headers);
        assertEquals(hint.scopeId(), inbound.scopeId());
        assertEquals(LockScopeSnapshot.Mode.HINT_ONLY, inbound.scope().mode());
    }

    @Test
    public void noScopeMeansNoHeaders() {
        MultiMap headers = MultiMap.caseInsensitiveMultiMap();
        LockContextRuntime.current().injectOutbound(headers, null);
        assertNull(headers.get(LockContextHeaders.SCOPE));
        assertNull(LockContextRuntime.current().verifyInbound(headers));
    }

    /** 入站声称 WRITE_AUTHORITY 的未签名 hint 必须降级 HINT_ONLY（docs/53 §9.3） */
    @Test
    public void unsignedWriteAuthorityClaimDowngradedToHint() {
        LockPropagation write = writeProp();
        MultiMap headers = MultiMap.caseInsensitiveMultiMap();
        LockContextRuntime.current().injectOutbound(headers, write);
        LockPropagation inbound = LockContextRuntime.current().verifyInbound(headers);
        assertEquals(write.scopeId(), inbound.scopeId());
        assertEquals("未签名写权声明降级为 hint", LockScopeSnapshot.Mode.HINT_ONLY, inbound.scope().mode());
        assertNull("降级后不带 permit", inbound.permit());
    }

    /** 历史残留的 capability header 被无视：hint 路径照常工作 */
    @Test
    public void legacyCapabilityHeaderIgnored() {
        LockPropagation hint = hintProp();
        MultiMap headers = MultiMap.caseInsensitiveMultiMap();
        LockContextRuntime.current().injectOutbound(headers, hint);
        headers.set("x-lock-capability", "v1:stale-node-residue");
        LockPropagation inbound = LockContextRuntime.current().verifyInbound(headers);
        assertEquals(hint.scopeId(), inbound.scopeId());
        assertEquals(LockScopeSnapshot.Mode.HINT_ONLY, inbound.scope().mode());
    }

    @Test
    public void broadcastWithPermitStillThrowsLocalDefense() {
        assertThrows(LockAuthorityLeakException.class,
                () -> LockContextRuntime.current().rejectBroadcastIfPermitActive(writeProp()));
        LockContextRuntime.current().rejectBroadcastIfPermitActive(hintProp());
        LockContextRuntime.current().rejectBroadcastIfPermitActive(null);
    }

    private static LockPropagation hintProp() {
        LockScopeId id = new LockScopeId(3L, 4L, 5L);
        return new LockPropagation(new LockScopeSnapshot(
                id, new byte[]{2}, "player.command", LockKeyDigest.of("aa"),
                LockScopeSnapshot.Mode.HINT_ONLY), 4L, 0);
    }

    private static LockPropagation writeProp() {
        LockScopeId id = new LockScopeId(3L, 4L, 5L);
        long now = System.currentTimeMillis();
        LockPermitSnapshot permit = new LockPermitSnapshot(
                new LockPermitId(3L, 4L, 8L), id, 8L, now, now + 5_000L, null, null);
        return new LockPropagation(new LockScopeSnapshot(
                id, new byte[]{2}, "player.asset", LockKeyDigest.of("aa"),
                LockScopeSnapshot.Mode.WRITE_AUTHORITY), 4L, 1, permit);
    }
}
