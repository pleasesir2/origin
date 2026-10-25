package org.playmore.api.lock;

import org.playmore.common.lock.LockFailureCode;
import org.playmore.common.lock.LockFailureException;

/**
 * 嵌套远端 baton transfer 未开启（docs/refactor/52 §8.6 / P6）。
 */
public final class NestedLockDelegationException extends LockFailureException {

    public NestedLockDelegationException(String message) {
        super(LockFailureCode.NESTED_TRANSFER_DISABLED, message);
    }
}
