package org.playmore.common.lock;

/**
 * 锁子系统结构化失败码（docs/refactor/52）。
 */
public enum LockFailureCode {
    QUEUE_TIMEOUT,
    BUSY,
    CLOSED,
    REENTRY,
    NOT_OWNER,
    OWNER_UNAVAILABLE,
    MOVED,
    EPOCH_STALE,
    PERMIT_EXPIRED,
    CONCURRENT_BRANCH,
    NESTED_TRANSFER_DISABLED,
    ORPHANED,
    HINT_MALFORMED,
    STORE_FENCE_REJECTED
}
