package org.playmore.common.concurrent.lock;

/**
 * namespace 级静态调优参数（doc/54 §3.2）：从 acquire options 拆出的
 * 公平性 / 升级策略 / 读批等与业务调用无关的静态策略。
 * <p>
 * 与 {@link LockAcquireDeadline}（业务逐次传入的等待预算）相对。
 */
public final class LockNamespaceTuning {

    public static final LockNamespaceTuning DEFAULT = new LockNamespaceTuning(
            UpgradePolicy.FORBID, 64, 0L, 65_535, true, true);

    private final UpgradePolicy upgradePolicy;
    private final int readBatchMax;
    private final long readBatchWindowMillis;
    private final int maxReadHolders;
    private final boolean deadlockDetect;
    private final boolean fair;

    public LockNamespaceTuning(UpgradePolicy upgradePolicy, int readBatchMax, long readBatchWindowMillis,
                               int maxReadHolders, boolean deadlockDetect, boolean fair) {
        this.upgradePolicy = upgradePolicy == null ? UpgradePolicy.FORBID : upgradePolicy;
        this.readBatchMax = Math.max(1, readBatchMax);
        this.readBatchWindowMillis = Math.max(0L, readBatchWindowMillis);
        this.maxReadHolders = Math.max(1, maxReadHolders);
        this.deadlockDetect = deadlockDetect;
        this.fair = fair;
    }

    public UpgradePolicy upgradePolicy() {
        return upgradePolicy;
    }

    public int readBatchMax() {
        return readBatchMax;
    }

    public long readBatchWindowMillis() {
        return readBatchWindowMillis;
    }

    public int maxReadHolders() {
        return maxReadHolders;
    }

    public boolean deadlockDetect() {
        return deadlockDetect;
    }

    public boolean fair() {
        return fair;
    }
}
