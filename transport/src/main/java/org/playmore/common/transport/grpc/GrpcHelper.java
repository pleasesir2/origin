package org.playmore.common.transport.grpc;

import io.grpc.stub.StreamObserver;

import java.util.concurrent.CompletableFuture;

/**
 * gRPC 工具类。
 * <p>
 * 注：RpcRequest/RpcResponse 构建、路由计划附加等历史工具方法已随调用点消失而移除；
 * 构建请求请直接使用 proto builder（{@code RpcRequest.newBuilder()...setRouteMeta(plan.toProto())}）。
 *
 * @author zhangpeng
 */
public final class GrpcHelper {

    private GrpcHelper() {
    }

    /**
     * 将 StreamObserver 桥接为 CompletableFuture
     * <p>
     * 用于需要获取 RPC 返回值的场景。无论调用环境是平台线程还是虚拟线程，
     * 都可以通过 Future 安全地获取异步结果：
     * <pre>
     * // 纯异步回调（不阻塞任何线程）
     * CompletableFuture&lt;RpcResponse&gt; future = new CompletableFuture&lt;&gt;();
     * gameService.call(msg, GrpcHelper.futureObserver(future));
     * future.thenAccept(resp -&gt; { ... });
     * </pre>
     *
     * @param future 接收结果的 CompletableFuture
     * @param <T>    响应类型
     * @return 桥接到 Future 的 StreamObserver
     */
    public static <T> StreamObserver<T> futureObserver(CompletableFuture<T> future) {
        return new StreamObserver<>() {
            @Override
            public void onNext(T value) {
                future.complete(value);
            }

            @Override
            public void onError(Throwable t) {
                future.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
                // Unary RPC 中 onNext 已经 complete，这里无需操作
            }
        };
    }
}
