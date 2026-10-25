package org.playmore.common.transport.grpc.proxy;

/**
 * fan-out 聚合器的作用域持有器（ThreadLocal）
 * <p>
 * 旧路径（grpc-java AsyncService）由调用方把 {@link FanOutResultObserver} 作为
 * StreamObserver 参数传入，代理按类型识别 fan-out；新路径（Vert.x Client 契约，
 * 方法只有 request 一个参数）没有 observer 形参，聚合器改由 ThreadLocal 传递：
 * {@link RpcFanOut} 在调用前 {@link #set}，代理 invoke 同步读取后立即生效，
 * finally 中 {@link #clear}。
 * <p>
 * 仅对同一线程内同步发起的调用有效（代理在 invoke 内同步读取），
 * 不会泄漏到异步回调或其他请求。
 *
 * @author zhangpeng
 */
public final class FanOutScope {

    private static final ThreadLocal<FanOutResultObserver<?>> CURRENT = new ThreadLocal<>();

    private FanOutScope() {
    }

    public static void set(FanOutResultObserver<?> observer) {
        CURRENT.set(observer);
    }

    public static FanOutResultObserver<?> current() {
        return CURRENT.get();
    }

    public static void clear() {
        CURRENT.remove();
    }
}
