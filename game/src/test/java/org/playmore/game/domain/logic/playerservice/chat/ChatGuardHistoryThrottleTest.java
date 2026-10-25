package org.playmore.game.domain.logic.playerservice.chat;

import org.junit.Test;

import static org.junit.Assert.assertTrue;

/**
 * B3 历史拉取节流单测（docs/refactor/49 §4.17-B3）。
 * <p>同 roleId 在 chat.history.rate-ms 窗口内只放行一次；不同 roleId 互不影响。
 * chat.history.rate-ms 默认 1000ms（本测试环境无配置覆盖，依赖默认值）。
 */
public class ChatGuardHistoryThrottleTest {

    @Test
    public void sameRole_throttledWithinInterval() {
        ChatGuard guard = new ChatGuard(null, null);   // historyAllowed 不触 Redis/Mongo，null 安全
        long role = 42L;
        assertTrue("首次放行", guard.historyAllowed(role));
        // 默认 1000ms 窗口：立即再拉必被节流（方法返回 false 即拒绝）
        boolean second = guard.historyAllowed(role);
        assertTrue("窗口内第二次被节流", !second);
        // 不同 roleId 不受影响
        assertTrue(guard.historyAllowed(43L));
    }
}
