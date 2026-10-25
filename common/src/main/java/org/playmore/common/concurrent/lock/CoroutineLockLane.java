package org.playmore.common.concurrent.lock;

/**
 * 排队车道。P1 全部走 {@link #NORMAL}；{@link #HIGH} 结构预留（docs/refactor/53 §10.4）。
 */
public enum CoroutineLockLane {
    NORMAL,
    HIGH
}
