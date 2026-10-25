package org.playmore.common.concurrent.lock;

/**
 * 单 key 诊断快照（无副作用）。
 */
public record CoroutineLockStateView(
        boolean writeLocked,
        int readHoldCount,
        int pending,
        int pendingWriters,
        int holdCountCurrentLineage,
        int version) {
}
