package org.playmore.common.concurrent.lock;

/**
 * 协程读写锁模式（docs/refactor/53）。{@link #SHARED} 已实现。
 */
public enum CoroutineLockMode {
    EXCLUSIVE,
    SHARED;

    public boolean isWrite() {
        return this == EXCLUSIVE;
    }

    public boolean isRead() {
        return this == SHARED;
    }

    public String metricTag() {
        return isWrite() ? "write" : "read";
    }
}
