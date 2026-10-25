package org.playmore.common.concurrent.lock;

/**
 * 排队等待超过 {@link CoroutineLockOptions#queueTimeoutMillis()}。
 */
public final class CoroutineLockTimeoutException extends RuntimeException {

    public CoroutineLockTimeoutException(String message) {
        super(message);
    }
}
