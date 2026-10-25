package org.playmore.api.db.fence;

import org.playmore.common.lock.LockFailureCode;

/**
 * 存储层 fence 拒绝（docs/refactor/52 §10.5）。
 */
public final class FencedWriteRejectedException extends RuntimeException {

    public enum Reason {
        LEASE_EXPIRED,
        EPOCH_STALE,
        PERMIT_STALE,
        VERSION_CONFLICT,
        IDEMPOTENT_DUPLICATE,
        DOCUMENT_MISSING,
        UNKNOWN
    }

    private final Reason reason;

    public FencedWriteRejectedException(Reason reason, String message) {
        super(message);
        this.reason = reason == null ? Reason.UNKNOWN : reason;
    }

    public Reason reason() {
        return reason;
    }

    public LockFailureCode failureCode() {
        return switch (reason) {
            case EPOCH_STALE -> LockFailureCode.EPOCH_STALE;
            case PERMIT_STALE -> LockFailureCode.PERMIT_EXPIRED;
            default -> LockFailureCode.STORE_FENCE_REJECTED;
        };
    }
}
