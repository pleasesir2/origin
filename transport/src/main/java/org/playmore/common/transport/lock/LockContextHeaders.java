package org.playmore.common.transport.lock;

/**
 * 锁传播 header 名（docs/refactor/52 §9）。禁止业务直接读写。
 */
public final class LockContextHeaders {

    public static final String SCOPE = "x-lock-scope";
    public static final String CAPABILITY = "x-lock-capability";
    /** 进程内 EventBus 本地引用，非 gRPC。 */
    public static final String LOCAL_REF = "x-lock-ref";

    private LockContextHeaders() {
    }
}
