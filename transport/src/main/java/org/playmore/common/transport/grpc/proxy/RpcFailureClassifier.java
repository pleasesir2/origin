package org.playmore.common.transport.grpc.proxy;

import io.vertx.grpc.common.GrpcStatus;
import org.playmore.common.transport.grpc.provider.RpcStatusException;

/**
 * RPC 调用失败分类器：区分"传输层失败"与"业务层失败"。
 * <p>
 * <b>判定原则</b>：节点只要返回了带 gRPC 状态码的响应（即使是错误状态），就证明它
 * 存活且正在处理请求，属于业务层失败，<b>不应</b>计入节点健康失败次数；只有连接
 * 建立失败、HTTP/2 流重置、调用超时等传输层故障才说明节点不可达，应计入健康。
 * <p>
 * 4.5 降级后的判定载体：客户端 {@code last()} 失败统一被
 * {@code RpcCallRuntime} 包装为 {@link RpcStatusException}
 * （从 {@code GrpcClientResponse.status()/statusMessage()} 捞回结构化状态）。
 * 其中 {@link GrpcStatus#UNAVAILABLE} / {@link GrpcStatus#DEADLINE_EXCEEDED} /
 * {@link GrpcStatus#CANCELLED} 视为传输故障，其余状态码说明服务端已应答，为业务错误。
 * <p>
 * 背景：Groovy 热更、业务校验等场景下服务端经常返回错误状态（如脚本执行异常），
 * 若把这些业务错误计入健康，连续几次业务失败就会把存活节点误摘除，导致后续调用
 * 全部 {@code NoAvailableNodeException}。
 */
final class RpcFailureClassifier {

    private RpcFailureClassifier() {
    }

    /**
     * 沿 cause 链判断失败是否为业务错误（节点已正常应答）。
     *
     * @param cause 调用失败原因（可为 null）
     * @return true 表示业务错误（节点存活，不计健康失败次数）
     */
    static boolean isBusinessError(Throwable cause) {
        int depth = 0;
        for (Throwable t = cause; t != null && depth < 8; t = t.getCause(), depth++) {
            if (t instanceof RpcStatusException statusError) {
                GrpcStatus status = statusError.status();
                return status != GrpcStatus.UNAVAILABLE
                        && status != GrpcStatus.DEADLINE_EXCEEDED
                        && status != GrpcStatus.CANCELLED;
            }
        }
        return false;
    }
}
