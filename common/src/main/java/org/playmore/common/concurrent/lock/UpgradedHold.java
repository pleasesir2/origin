package org.playmore.common.concurrent.lock;

import org.playmore.common.lock.CoroutineLineage;

/**
 * INSTANT_ONLY 升级句柄（doc/54 §5.2/§5.3）：合并代表升级前的 n 层真实读 Hold
 * （{@link UpgradeBundle}）。close（无论正常或任务边界强制）恢复 entry 的 n 层读持有、
 * 把挂起读 Hold 恢复 {@code OPEN} 压回 {@code HoldStack}；
 * 后续各读 Hold 的 close 仍只释放各自一层。
 */
final class UpgradedHold extends AbstractCoroutineLockHold {

    final StripedCoroutineLock lock;
    final LockEntry entry;
    final CoroutineLineage lineage;
    final CoroutineLockHoldStack stack;
    final UpgradeBundle bundle;

    UpgradedHold(StripedCoroutineLock lock, LockEntry entry, CoroutineLineage lineage,
                 CoroutineLockHoldStack stack, UpgradeBundle bundle) {
        super(entry.writeFence);
        this.lock = lock;
        this.entry = entry;
        this.lineage = lineage;
        this.stack = stack;
        this.bundle = bundle;
    }

    @Override
    void releaseOnce(CloseCause cause) {
        lock.releaseUpgrade(this);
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
        return CoroutineLockMode.EXCLUSIVE;
    }

    @Override
    public boolean reentrant() {
        return false;
    }

    @Override
    public CoroutineLockHold downgrade() {
        throw CoroutineLockRejectedException.illegalState("UpgradedHold 请 close() 还原读层，或在还原后再降级");
    }
}
