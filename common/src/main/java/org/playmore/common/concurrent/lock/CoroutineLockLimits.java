package org.playmore.common.concurrent.lock;

/**
 * 进程级上限（docs/refactor/53 §13）。
 */
public record CoroutineLockLimits(
        int maxPendingPerKey,
        int maxPendingGlobal,
        int maxEntriesPerNamespace,
        long holdWarnMillis,
        int maxReadHolders,
        int maxHoldDepth,
        int maxBranchDepth,
        int stripeCount,
        int maxDeadlockProbeDepth,
        long entrySweepIntervalMs,
        long entryIdleTtlMs,
        int sweepBatch,
        long closeDrainMs) {

    public static final CoroutineLockLimits DEFAULT = new CoroutineLockLimits(
            256, 65_536, 200_000, 2000L, 65_535, 32, 16, 0, 64,
            30_000L, 60_000L, 1024, 5_000L);

    public int resolvedStripeCount() {
        if (stripeCount > 1 && (stripeCount & (stripeCount - 1)) == 0) {
            return stripeCount;
        }
        int cores = Math.max(1, Runtime.getRuntime().availableProcessors());
        int n = cores * 4;
        int pow2 = 1;
        while (pow2 < n) {
            pow2 <<= 1;
        }
        return Math.max(2, pow2);
    }
}
