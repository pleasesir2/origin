package org.playmore.common.transport.grpc.provider;

import io.vertx.grpc.common.GrpcStatus;

/**
 * 携带 gRPC 状态码的 RPC 异常（Vert.x 4.5 降级后的统一状态载体）。
 * <p>
 * 5.x 时代框架直接使用 {@code io.vertx.grpc.server.StatusException} /
 * {@code io.vertx.grpc.client.InvalidStatusException}，二者在 4.5 中不存在
 * （4.5 服务端以 {@code status + statusMessage + end} 表达失败，
 * 客户端 {@code last()} 失败只给 {@code NoStackTraceThrowable("Invalid gRPC status ...")}，
 * 结构化状态码丢失）。本类把「状态码 + 消息」收回到框架自持的类型里：
 * <ul>
 *   <li><b>服务端</b>：{@code ProviderFutureProxyFactory} 把业务异常映射为
 *       {@link RpcStatusException}（缺省 {@link GrpcStatus#INTERNAL}），
 *       再以 {@code response.status(...).statusMessage(...).end()} 写回；</li>
 *   <li><b>客户端</b>：{@code RpcCallRuntime} 在 {@code last()} 失败时
 *       从 {@code GrpcClientResponse.status()/statusMessage()} 捞回结构化状态并包装成本异常；</li>
 *   <li><b>分类</b>：{@code RpcFailureClassifier} 依据本异常的 {@link #status()}
 *       区分「节点已应答的业务错误」与「传输层故障」。</li>
 * </ul>
 *
 * @author playmore
 */
public class RpcStatusException extends RuntimeException {

    private final GrpcStatus status;

    public RpcStatusException(GrpcStatus status, String message) {
        super(message);
        this.status = status;
    }

    public RpcStatusException(GrpcStatus status, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
    }

    /** 结构化 gRPC 状态码（永不为 null，未知时兜底 {@link GrpcStatus#UNKNOWN}） */
    public GrpcStatus status() {
        return status;
    }

    @Override
    public String toString() {
        return "RpcStatusException{status=" + status + ", message=" + getMessage() + '}';
    }
}
