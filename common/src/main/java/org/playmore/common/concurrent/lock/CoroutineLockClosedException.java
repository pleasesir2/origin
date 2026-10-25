package org.playmore.common.concurrent.lock;

/**
 * {@link CoroutineLock#closeAsync()} 之后拒绝新请求。
 */
public final class CoroutineLockClosedException extends RuntimeException {

    public CoroutineLockClosedException() {
        super("CoroutineLock 已关闭");
    }
}
