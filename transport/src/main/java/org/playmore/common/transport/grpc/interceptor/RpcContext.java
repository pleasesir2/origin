package org.playmore.common.transport.grpc.interceptor;

import io.opentelemetry.context.Context;
import lombok.Getter;
import lombok.Setter;

/**
 * RPC 调用上下文（拦截器链中传递的调用元数据）
 * <p>
 * 每次 RPC 调用创建一个 Context 实例，贯穿整个拦截器链和实际调用过程。
 * 拦截器可以通过 Context 获取调用信息、设置附加属性（如 traceId）。
 * <p>
 * 不可变字段（构造时设置）：interfaceName、method、serverId、callType
 * 可变字段（拦截器可设置）：attachments
 *
 * @author zhangpeng
 */
@Getter
public class RpcContext {

    /**
     * 调用类型枚举
     */
    public enum CallType {
        /**
         * fire-and-forget，无需等待响应
         */
        CAST,
        /**
         * request-response，需要等待响应
         */
        CALL,
        /**
         * 广播所有节点
         */
        BROADCAST
    }

    /**
     * gRPC 接口名（如 "RpcGameService"）
     */
    private final String interfaceName;

    /**
     * gRPC 方法名（如 "cast"、"asyncMessage"）
     */
    private final String method;

    /**
     * 目标 serverId（-1 表示负载均衡选择或广播）
     */
    private final int serverId;

    /**
     * 调用类型
     */
    private final CallType callType;

    /**
     * 调用开始时间（nanoTime，用于精确计算耗时）
     */
    private final long startTimeNanos;

    /**
     * 可扩展附加属性（拦截器间传递数据，如 traceId）
     */
    @Setter
    private Object attachment;

    /**
     * 本次调用的 OTel Context（含 CLIENT Span，由 TracingInterceptor.begin 写入）
     * <p>
     * 出站 header 注入（W3C traceparent + 兼容期旧 header）与发请求日志的 MDC 对齐
     * 都必须使用该<b>捕获的</b>上下文，禁止在异步回调里读 Context.current()
     * （回调线程上是别的调用/别的线程，见文档 §4.6 / §7.2.2）。
     */
    @Setter
    private Context callTraceContext;

    /**
     * 逻辑调用开始时捕获的 lock snapshot（禁止在异步回调里再读 ThreadLocal）。
     */
    @Setter
    private org.playmore.common.lock.LockPropagation lockSnapshot;

    /** unicast 才向出站注入 x-lock-*；broadcast 为 false。 */
    @Setter
    private boolean propagateLock;

    /** 选中目标节点后填充，写入 capability target 绑定。 */
    @Setter
    private String lockTargetServerId;

    public RpcContext(String interfaceName, String method, int serverId, CallType callType) {
        this.interfaceName = interfaceName;
        this.method = method;
        this.serverId = serverId;
        this.callType = callType;
        this.startTimeNanos = System.nanoTime();
    }

    /**
     * 获取调用已耗时（毫秒）
     */
    public long elapsedMs() {
        return (System.nanoTime() - startTimeNanos) / 1_000_000;
    }

    @Override
    public String toString() {
        return interfaceName + "." + method + "(serverId=" + serverId + ", type=" + callType + ")";
    }
}
