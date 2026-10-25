package org.playmore.common.concurrent.lock;

/**
 * 读锁 → 写锁升级策略（docs/refactor/53 §8.2）。
 * {@link #RESERVE} 未实现：namespace 声明即启动失败。
 */
public enum UpgradePolicy {
    /** 默认：无条件 fail-fast。 */
    FORBID,
    /**
     * 当前 lineage 是唯一读者且无写者、无等待写者 → 原子转写；否则 fail-fast。
     */
    INSTANT_ONLY,
    /**
     * P1 不实现。注册期拒绝。
     */
    RESERVE;

    public static UpgradePolicy parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return FORBID;
        }
        String n = raw.trim().toUpperCase().replace('-', '_');
        return UpgradePolicy.valueOf(n);
    }
}
