package org.playmore.common.concurrent.lock;

/**
 * 每次 acquire 的不可变选项（docs/refactor/53 §16，doc/54 §4.1 精简）。
 * 建议每个 {@link LockNamespace} 预构造一份常量复用。
 * <p>
 * <b>已删除</b>（doc/54 D54-5/D54-12）：{@code queueTimeoutMillis} /
 * {@code actionDeadlineMillis} / {@code holdHardLimitMillis}——
 * 等待预算由调用方经 {@link LockAcquireDeadline} 显式传入；
 * 慢持有只保留 {@code holdWarnMillis} 告警，不再强制释放临界区。
 */
public final class CoroutineLockOptions {

    public static final CoroutineLockOptions DEFAULT = builder().build();

    private final int maxPendingPerKey;
    private final CoroutineLockMode mode;
    private final CoroutineLockLane lane;
    private final long holdWarnMillis;
    private final UpgradePolicy upgradePolicy;
    private final int readBatchMax;
    private final long readBatchWindowMillis;
    private final int maxReadHolders;
    private final boolean blockingAllowed;
    private final boolean deadlockDetect;
    private final boolean captureStack;
    private final int maxHoldDepth;
    private final int maxBranchDepth;
    private final int maxDeadlockProbeDepth;
    private final boolean fair;

    private CoroutineLockOptions(Builder builder) {
        this.maxPendingPerKey = builder.maxPendingPerKey;
        this.mode = builder.mode;
        this.lane = builder.lane;
        this.holdWarnMillis = builder.holdWarnMillis;
        this.upgradePolicy = builder.upgradePolicy;
        this.readBatchMax = builder.readBatchMax;
        this.readBatchWindowMillis = builder.readBatchWindowMillis;
        this.maxReadHolders = builder.maxReadHolders;
        this.blockingAllowed = builder.blockingAllowed;
        this.deadlockDetect = builder.deadlockDetect;
        this.captureStack = builder.captureStack;
        this.maxHoldDepth = builder.maxHoldDepth;
        this.maxBranchDepth = builder.maxBranchDepth;
        this.maxDeadlockProbeDepth = builder.maxDeadlockProbeDepth;
        this.fair = builder.fair;
    }

    public static Builder builder() {
        return new Builder();
    }

    public int maxPendingPerKey() {
        return maxPendingPerKey;
    }

    public CoroutineLockMode mode() {
        return mode;
    }

    public CoroutineLockLane lane() {
        return lane;
    }

    public long holdWarnMillis() {
        return holdWarnMillis;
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

    public boolean blockingAllowed() {
        return blockingAllowed;
    }

    public boolean deadlockDetect() {
        return deadlockDetect;
    }

    public boolean captureStack() {
        return captureStack;
    }

    public int maxHoldDepth() {
        return maxHoldDepth;
    }

    public int maxBranchDepth() {
        return maxBranchDepth;
    }

    public int maxDeadlockProbeDepth() {
        return maxDeadlockProbeDepth;
    }

    public boolean fair() {
        return fair;
    }

    public CoroutineLockOptions withUpgradePolicy(UpgradePolicy policy) {
        return builder()
                .maxPendingPerKey(maxPendingPerKey)
                .mode(mode)
                .lane(lane)
                .holdWarnMillis(holdWarnMillis)
                .upgradePolicy(policy == null ? UpgradePolicy.FORBID : policy)
                .readBatchMax(readBatchMax)
                .readBatchWindowMillis(readBatchWindowMillis)
                .maxReadHolders(maxReadHolders)
                .blockingAllowed(blockingAllowed)
                .deadlockDetect(deadlockDetect)
                .captureStack(captureStack)
                .maxHoldDepth(maxHoldDepth)
                .maxBranchDepth(maxBranchDepth)
                .maxDeadlockProbeDepth(maxDeadlockProbeDepth)
                .fair(fair)
                .build();
    }

    public static final class Builder {
        private int maxPendingPerKey = 256;
        private CoroutineLockMode mode = CoroutineLockMode.EXCLUSIVE;
        private CoroutineLockLane lane = CoroutineLockLane.NORMAL;
        private long holdWarnMillis = 2000L;
        private UpgradePolicy upgradePolicy = UpgradePolicy.FORBID;
        private int readBatchMax = 64;
        private long readBatchWindowMillis = 0L;
        private int maxReadHolders = 65_535;
        private boolean blockingAllowed = true;
        private boolean deadlockDetect = true;
        private boolean captureStack = false;
        private int maxHoldDepth = 32;
        private int maxBranchDepth = 16;
        private int maxDeadlockProbeDepth = 64;
        private boolean fair = true;

        public Builder maxPendingPerKey(int v) {
            this.maxPendingPerKey = Math.max(0, v);
            return this;
        }

        public Builder mode(CoroutineLockMode v) {
            this.mode = v == null ? CoroutineLockMode.EXCLUSIVE : v;
            return this;
        }

        public Builder lane(CoroutineLockLane v) {
            this.lane = v == null ? CoroutineLockLane.NORMAL : v;
            return this;
        }

        public Builder holdWarnMillis(long v) {
            this.holdWarnMillis = Math.max(0L, v);
            return this;
        }

        public Builder upgradePolicy(UpgradePolicy v) {
            this.upgradePolicy = v == null ? UpgradePolicy.FORBID : v;
            return this;
        }

        public Builder readBatchMax(int v) {
            this.readBatchMax = Math.max(1, v);
            return this;
        }

        public Builder readBatchWindowMillis(long v) {
            this.readBatchWindowMillis = Math.max(0L, v);
            return this;
        }

        public Builder maxReadHolders(int v) {
            this.maxReadHolders = Math.max(1, v);
            return this;
        }

        public Builder blockingAllowed(boolean v) {
            this.blockingAllowed = v;
            return this;
        }

        public Builder deadlockDetect(boolean v) {
            this.deadlockDetect = v;
            return this;
        }

        public Builder captureStack(boolean v) {
            this.captureStack = v;
            return this;
        }

        public Builder maxHoldDepth(int v) {
            this.maxHoldDepth = Math.max(1, v);
            return this;
        }

        public Builder maxBranchDepth(int v) {
            this.maxBranchDepth = Math.max(1, v);
            return this;
        }

        public Builder maxDeadlockProbeDepth(int v) {
            this.maxDeadlockProbeDepth = Math.max(1, v);
            return this;
        }

        public Builder fair(boolean v) {
            this.fair = v;
            return this;
        }

        public CoroutineLockOptions build() {
            if (upgradePolicy == UpgradePolicy.RESERVE) {
                throw new IllegalStateException(
                        "upgrade-policy=reserve 未实现，见 docs/refactor/53 §8.2");
            }
            return new CoroutineLockOptions(this);
        }
    }
}
