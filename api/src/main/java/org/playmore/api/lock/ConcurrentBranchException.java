package org.playmore.api.lock;

import org.playmore.common.lock.LockFailureCode;
import org.playmore.common.lock.LockFailureException;

/**
 * 未经 {@code scope.parallel} fork 即并发发起两个同分支远端调用。
 */
public final class ConcurrentBranchException extends LockFailureException {

    public ConcurrentBranchException(String message) {
        super(LockFailureCode.CONCURRENT_BRANCH, message);
    }
}
