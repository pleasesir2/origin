package org.playmore.common.concurrent.lock;

import org.playmore.common.lock.CoroutineLineage;

/**
 * 协程锁立即拒绝 / 确定性失败（docs/refactor/53）。
 */
public final class CoroutineLockRejectedException extends RuntimeException {

    public enum Reason {
        BUSY,
        OVERFLOW,
        CLOSED,
        UPGRADE_FORBIDDEN,
        DEADLOCK,
        SIBLING_DEADLOCK,
        BLOCKING_NOT_ALLOWED,
        LINEAGE_MISSING,
        HOLD_DEPTH_EXCEEDED,
        BRANCH_DEPTH_EXCEEDED,
        ILLEGAL_STATE,
        UPGRADE_CONFLICT,
        OWNER_EPOCH_CHANGED,
        QUEUE_TIMEOUT,
        FORGED_LINEAGE
    }

    private final Reason reason;

    public CoroutineLockRejectedException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }

    public static CoroutineLockRejectedException closed() {
        return new CoroutineLockRejectedException(Reason.CLOSED, "CoroutineLock 已关闭");
    }

    public static CoroutineLockRejectedException overflow(String detail) {
        return new CoroutineLockRejectedException(Reason.OVERFLOW, detail);
    }

    public static CoroutineLockRejectedException blockingNotAllowed(String detail) {
        return new CoroutineLockRejectedException(Reason.BLOCKING_NOT_ALLOWED, detail);
    }

    public static CoroutineLockRejectedException lineageMissing(String detail) {
        return new CoroutineLockRejectedException(Reason.LINEAGE_MISSING, detail);
    }

    public static CoroutineLockRejectedException holdDepth(int max) {
        return new CoroutineLockRejectedException(Reason.HOLD_DEPTH_EXCEEDED,
                "hold 栈深超过 max-hold-depth=" + max);
    }

    public static CoroutineLockRejectedException branchDepth(int max) {
        return new CoroutineLockRejectedException(Reason.BRANCH_DEPTH_EXCEEDED,
                "branchPath 超过 max-branch-depth=" + max);
    }

    public static CoroutineLockRejectedException illegalState(String detail) {
        return new CoroutineLockRejectedException(Reason.ILLEGAL_STATE, detail);
    }

    public static CoroutineLockRejectedException queueTimeout(String detail) {
        return new CoroutineLockRejectedException(Reason.QUEUE_TIMEOUT, detail);
    }

    public static CoroutineLockRejectedException forgedLineage() {
        return new CoroutineLockRejectedException(Reason.FORGED_LINEAGE,
                "伪造 lineage 请求写重入被拒（无 permit 签名），见 docs/refactor/53 §9.3");
    }

    public static CoroutineLockRejectedException upgradeForbidden(LockNamespace ns,
                                                                 String keyDigest,
                                                                 CoroutineLineage lineage,
                                                                 int readHolds) {
        String nsId = ns == null ? "?" : ns.id();
        String lin = lineage == null ? "?" : lineage.toLogString();
        return new CoroutineLockRejectedException(Reason.UPGRADE_FORBIDDEN,
                """
                UPGRADE_FORBIDDEN
                  namespace = %s
                  keyDigest = %s
                  lineage   = %s
                  readHolds = %d
                  修复建议:
                    A) 一开始就取写锁（推荐）：lockWrite(namespace, identity)
                    B) 先释放读锁再取写锁，并在写锁内重新校验条件
                    C) 若该域确认「读后立即写」是主流程，可在 lock.conf 中为该 namespace 声明
                       upgrade-policy = instant-only（仅当独占读者时原子转写；有其它读者仍 fail-fast）
                """.formatted(nsId, keyDigest, lin, readHolds));
    }
}
