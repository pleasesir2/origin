package org.playmore.api.circuit;

/**
 * 服务过载等级。
 * <p>
 * 由 {@link CircuitBreaker} 维护，各降级点按等级决定丢弃/降频策略。
 * 等级单调递增，数值越大越严重。
 *
 * @author playmore
 */
public enum OverloadLevel {

    /**
     * 正常：不做任何降级。
     */
    NORMAL(0),

    /**
     * 降级：牺牲体验保住核心链路。
     * <p>典型动作：调用方跳过可丢弃操作，保住登录、存档和已在线玩家。</p>
     */
    DEGRADED(1),

    /**
     * 严重过载：额外拒绝新玩家进入，保护已在线玩家。
     * <p>触发场景：Watchdog 确认线程卡死、或多项水位同时超阈。</p>
     */
    CRITICAL(2);

    private final int level;

    OverloadLevel(int level) {
        this.level = level;
    }

    public int level() {
        return level;
    }

    /**
     * 是否达到或超过指定等级。
     */
    public boolean atLeast(OverloadLevel other) {
        return this.level >= other.level;
    }

    /**
     * 是否处于任意降级状态。
     */
    public boolean isDegraded() {
        return this.level >= DEGRADED.level;
    }
}
