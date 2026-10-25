package org.playmore.common.transport.lock;

/**
 * 写权限下发起 cast/broadcast（docs/refactor/52 §9.4 规则 12）。
 */
public final class LockAuthorityLeakException extends RuntimeException {

    public LockAuthorityLeakException(String message) {
        super(message);
    }
}
