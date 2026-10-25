package org.playmore.common.concurrent.lock;

import org.playmore.common.lock.CoroutineLineage;

/**
 * 首次获取（fast path / grant）产生的 Hold（doc/54 §5.1）。
 * 释放路径唯一：{@code close()/forceClose()} 经 {@link AbstractCoroutineLockHold}
 * 状态机仲裁后至多触发一次 {@code releaseOnce}。
 */
final class FirstHold extends AbstractCoroutineLockHold {

    final StripedCoroutineLock lock;
    final LockEntry entry;
    final CoroutineLockMode mode;
    final CoroutineLineage lineage;
    final CoroutineLockHoldStack stack;

    FirstHold(StripedCoroutineLock lock, LockEntry entry, CoroutineLockMode mode,
              CoroutineLineage lineage, CoroutineLockHoldStack stack, long fence) {
        super(fence);
        this.lock = lock;
        this.entry = entry;
        this.mode = mode;
        this.lineage = lineage;
        this.stack = stack;
    }

    @Override
    void releaseOnce(CloseCause cause) {
        lock.releaseFirst(this);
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
        return false;
    }

    @Override
    public CoroutineLockHold downgrade() {
        return lock.downgrade(this);
    }
}
