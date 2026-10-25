package org.playmore.common.concurrent.lock;

import org.playmore.common.lock.CoroutineLineage;

/**
 * 重入层 Hold（doc/54 §5.1）：同一 lineage 对已持有 key 的第 2..n 层获取。
 * 释放路径唯一：{@code close()/forceClose()} 经 {@link AbstractCoroutineLockHold}
 * 状态机仲裁后至多触发一次 {@code releaseOnce}。
 */
final class ReentrantHold extends AbstractCoroutineLockHold {

    final StripedCoroutineLock lock;
    final LockEntry entry;
    final CoroutineLockMode mode;
    final CoroutineLineage lineage;
    final CoroutineLockHoldStack stack;

    ReentrantHold(StripedCoroutineLock lock, LockEntry entry, CoroutineLockMode mode,
                  CoroutineLineage lineage, CoroutineLockHoldStack stack) {
        super(mode.isWrite() ? entry.writeFence : 0L);
        this.lock = lock;
        this.entry = entry;
        this.mode = mode;
        this.lineage = lineage;
        this.stack = stack;
    }

    @Override
    void releaseOnce(CloseCause cause) {
        lock.releaseReentrant(this);
    }

    @Override
    void noteDuplicateOrTransferredClose() {
        lock.noteDuplicateClose();
    }

    @Override
    LockEntry boundEntry() {
        return entry;
    }

    @Override
    public CoroutineLockMode mode() {
        return mode;
    }

    @Override
    public boolean reentrant() {
        return true;
    }

    @Override
    public CoroutineLockHold downgrade() {
        throw CoroutineLockRejectedException.illegalState("重入写句柄不可 downgrade，须先退到最外层");
    }
}
