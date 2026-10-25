package org.playmore.game.domain.logic.playerservice.chat;

import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * D3 网关离线事件幂等窗口单测（docs/refactor/49 §4.3 验收 ①）。
 * <p>同 gatewayServerId 窗口内重复事件全部拒绝；不同 gateway 互不影响；窗口过期后放行。
 */
public class GatewayOfflineDedupTest {

    @Before
    public void setUp() {
        GatewayOfflineDedup.reset();
    }

    @Test
    public void duplicateWithinWindow_rejected() {
        assertTrue(GatewayOfflineDedup.tryBegin(7, 30_000L));
        for (int i = 0; i < 4; i++) {
            assertFalse("窗口内重复事件拒绝（第 " + (i + 1) + " 次）", GatewayOfflineDedup.tryBegin(7, 30_000L));
        }
    }

    @Test
    public void differentGateways_independent() {
        assertTrue(GatewayOfflineDedup.tryBegin(1, 30_000L));
        assertTrue("不同 gateway 互不影响", GatewayOfflineDedup.tryBegin(2, 30_000L));
        assertFalse(GatewayOfflineDedup.tryBegin(1, 30_000L));
        assertFalse(GatewayOfflineDedup.tryBegin(2, 30_000L));
    }

    @Test
    public void windowExpired_acceptedAgain() {
        assertTrue(GatewayOfflineDedup.tryBegin(9, 1L));   // 1ms 窗口
        try {
            Thread.sleep(20);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        assertTrue("窗口过期后放行", GatewayOfflineDedup.tryBegin(9, 1L));
    }
}
