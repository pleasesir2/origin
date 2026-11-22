package org.playmore.game.domain.logic.playerservice.chat;

import org.playmore.common.config.AppConfig;

/**
 * 世界频道每秒下发预算。未配置 {@code chat.world.max-rate} 时不限额。
 * 只在持有该频道的 lane 线程上调用。
 */
final class WorldPushBudget {

    private long windowStart;
    private int count;

    boolean admit(int messages, long nowNanos) {
        return admit(messages, nowNanos, AppConfig.getInt("chat.world.max-rate", 0));
    }

    boolean admit(int messages, long nowNanos, int ratePerSecond) {
        if (ratePerSecond <= 0 || messages <= 0) {
            return true;
        }
        if (windowStart == 0L || nowNanos - windowStart >= 1_000_000_000L) {
            windowStart = nowNanos;
            count = 0;
        }
        if (count >= ratePerSecond) {
            return false;
        }
        int room = ratePerSecond - count;
        if (messages > room) {
            return false;
        }
        count += messages;
        return true;
    }
}
