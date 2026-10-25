package org.playmore.common.concurrent.lock;

/**
 * 停机 drain 结果（doc/54 §8.2/§8.3）：让调用方区分「真 drain 干净」与「超时放弃」，
 * 并拿到残留计数与现场快照——停机排障的核心信息（替代只返回 {@code Future<Void>} 的黑盒，
 * 后者无法观测「closeAsync 返回了但锁没释放干净」）。
 *
 * @param drained        是否在预算内等到全部释放
 * @param activeHolds    残留活跃层数（Σ writeHolds + totalReadHolds）
 * @param pendingAcquires 残留排队请求数
 * @param diagnostics    drained=false 时携带现场快照（top 持有/等待），否则 null
 */
public record LockCloseResult(boolean drained, int activeHolds, int pendingAcquires,
                              CoroutineLockDiagnostics diagnostics) {

    /** 活跃持有与排队请求全部归零。 */
    public boolean isIdle() {
        return activeHolds == 0 && pendingAcquires == 0;
    }

    @Override
    public String toString() {
        return "LockCloseResult{drained=" + drained + ", activeHolds=" + activeHolds
                + ", pendingAcquires=" + pendingAcquires
                + (drained ? "" : "（超时残留）") + "}";
    }
}
