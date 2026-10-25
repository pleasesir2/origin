package org.playmore.common.concurrent.lock;

import io.vertx.core.Vertx;
import org.playmore.common.util.VertxHolder;

import java.util.concurrent.atomic.AtomicReference;

/**
 * {@link CoroutineLock} 工厂。进程实例由 {@code LockSubsystem} 绑定；测试用 {@link #create}。
 */
public final class CoroutineLocks {

    private static final AtomicReference<StripedCoroutineLock> PROCESS = new AtomicReference<>();

    private CoroutineLocks() {
    }

    public static StripedCoroutineLock create(Vertx vertx) {
        return create(vertx, CoroutineLockLimits.DEFAULT);
    }

    public static StripedCoroutineLock create(Vertx vertx, CoroutineLockLimits limits) {
        return new StripedCoroutineLock(vertx, limits);
    }

    public static void bindProcess(StripedCoroutineLock lock) {
        PROCESS.set(lock);
    }

    public static StripedCoroutineLock processOrNull() {
        return PROCESS.get();
    }

    public static StripedCoroutineLock requireProcess() {
        StripedCoroutineLock lock = PROCESS.get();
        if (lock == null) {
            throw new IllegalStateException("LockSubsystem 尚未绑定进程级 CoroutineLock");
        }
        return lock;
    }

    /** 业务侧入口：只暴露接口，避免依赖 {@link StripedCoroutineLock}（docs/53 A9）。 */
    public static CoroutineLock<CoroutineLockKey> keyed() {
        return requireProcess();
    }

    public static boolean isBound() {
        return PROCESS.get() != null;
    }

    /** 生产停机路径：drain 完成后解除进程绑定（doc/54 §8.4）。 */
    public static void unbind() {
        PROCESS.set(null);
    }

    /** 测试清理；生产停机请用 {@link #unbind()}（doc/54 §8.4）。 */
    public static void resetForTest() {
        unbind();
    }

    static Vertx resolveVertx() {
        Vertx vertx = VertxHolder.vertx;
        if (vertx != null) {
            return vertx;
        }
        throw new IllegalStateException("需要 Vertx，测试请用 CoroutineLocks.create(vertx)");
    }
}
