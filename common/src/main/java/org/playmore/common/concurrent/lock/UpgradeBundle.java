package org.playmore.common.concurrent.lock;

/**
 * 升级闭包（doc/54 §5.2）：{@code UpgradedHold} 持有被合并代表的 n 个真实读 Hold。
 * 升级句柄释放时恢复 {@code entry} 的读层计数并把这些读 Hold 压回 {@code HoldStack}；
 * 升级句柄被任务边界强制关闭时，挂起读层同样恢复后由边界逆序继续处理
 * （外层任务资产不被本次边界误伤）。
 */
final class UpgradeBundle {

    /** 被挂起的真实读 Hold（保持挂起前的相对顺序）。 */
    final AbstractCoroutineLockHold[] suspendedReads;

    UpgradeBundle(AbstractCoroutineLockHold[] suspendedReads) {
        this.suspendedReads = suspendedReads;
    }

    int readLayers() {
        return suspendedReads.length;
    }
}
