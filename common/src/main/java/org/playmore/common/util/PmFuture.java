package org.playmore.common.util;

import io.vertx.core.Future;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 虚拟线程上的阻塞等待入口。
 * <p>
 * 内部仍调用 Vert.x 4.5 的无超时 {@code Future.await(Future)}，让 {@code TaskQueue}
 * 在挂起时交还调度名额。带超时的重载把超时放在 {@link Future#timeout(long, TimeUnit)} 上，
 * 到点由 Future 失败唤醒 continuation，不会走会丢调度名额的
 * {@code Future.await(future, timeout, unit)}。
 * <p>
 * 4.5 的无超时 {@code await} 会接住 {@link TimeoutException} 并返回 {@code null}
 * （{@code future.timeout} 的失败类型 {@code NoStackTraceTimeoutException} 是它的子类）。
 * 本类在返回后检查 Future：成功的 {@code null}（例如 {@code Future<Void>}）原样返回；
 * 已失败且原因是 {@link TimeoutException} 时重新抛出，业务 {@code catch (Exception)} 能接到。
 *
 * @author playmore
 */
public final class PmFuture {

    private PmFuture() {
    }

    /**
     * 等到 {@code future} 完成。失败原因原样抛出；被 Vert.x 吞掉的超时重新抛出。
     */
    public static <T> T await(Future<T> future) {
        T value = Future.await(future);
        rethrowSwallowedTimeout(future, value);
        return value;
    }

    public static <T> T await(Future<T> future, long timeOut, TimeUnit unit) {
        Future<T> timed;
        T value = Future.await((timed = future.timeout(timeOut, unit)));
        rethrowSwallowedTimeout(timed, value);
        return value;
    }

    /**
     * Vert.x 4.5 把 {@code TimeoutException} 吃掉后返回 null。成功值为 null 时 Future 仍是成功态，不抛。
     */
    private static void rethrowSwallowedTimeout(Future<?> future, Object value) {
        if (value != null || future == null || !future.failed()) {
            return;
        }
        Throwable cause = future.cause();
        if (cause instanceof TimeoutException timeout) {
            throwAsUnchecked(timeout);
        }
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void throwAsUnchecked(Throwable throwable) throws E {
        throw (E) throwable;
    }
}
