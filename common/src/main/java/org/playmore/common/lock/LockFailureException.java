package org.playmore.common.lock;

/**
 * 带 {@link LockFailureCode} 的锁子系统异常。
 */
public class LockFailureException extends RuntimeException {

    private final LockFailureCode code;

    public LockFailureException(LockFailureCode code, String message) {
        super(message);
        this.code = code;
    }

    public LockFailureException(LockFailureCode code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    public LockFailureCode code() {
        return code;
    }
}
