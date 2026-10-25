package org.playmore.common.transport.grpc.interceptor;

import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.RpcMetric;

import java.util.concurrent.TimeUnit;

/**
 * RPC 调用指标采集拦截器（内置框架级拦截器）
 * <p>
 * 对标 Dubbo 的 MetricsFilter，按异步生命周期模型（doc/refactor/55 §9.1）采集：
 * <ul>
 *   <li><b>Timer</b>：调用耗时分布（覆盖真实网络等待与 failover 重试）</li>
 *   <li><b>Counter</b>：调用总次数（成功/失败分开统计）</li>
 * </ul>
 * 指标名称经 {@link RpcMetric} 枚举收口（AGENTS.md §2），Meter 缓存由
 * {@link MetricsManager#cachedTimer} / {@link MetricsManager#cachedCounter} 门面承担：
 * <pre>
 * rpc.client.duration{interface="RpcGameService", method="cast", callType="CAST"}
 * rpc.client.total{interface="RpcGameService", method="cast", callType="CAST", result="success"}
 * </pre>
 * <p>
 * <b>零分配哨兵状态</b>：计时起点已内置于 {@link RpcContext}（startTimeNanos），
 * begin 只返回共享哨兵状态（不创建任何对象），complete 由
 * {@link RpcInvocation.SingleRpcInvocation} / {@code MultiRpcInvocation} 保证恰好一次回调。
 * 注意：不能返回 null —— 全空状态会被 {@link RpcInvocation#NOOP} 快速路径跳过 complete
 * （见 {@link RpcInterceptor#begin} 契约）。
 * <p>
 * order = 0（框架级，最先 begin、最后 complete，确保计时最准确）
 *
 * @author zhangpeng
 */
public class MetricsInterceptor implements RpcInterceptor {

    /**
     * 非空哨兵状态（零分配）：保证本拦截器进入 Single/Multi 路径，complete 必定回调。
     * 指标落点在拦截器级 {@link #complete}（携带 costMs），状态自身无异步资源需清理。
     */
    private static final InterceptorState METRICS_STATE = (context, costMs, error) -> {
        // 无异步资源：nothing to clean up
    };

    private static final String TAG_INTERFACE = "interface";
    private static final String TAG_METHOD = "method";
    private static final String TAG_CALL_TYPE = "callType";
    private static final String TAG_RESULT = "result";

    @Override
    public InterceptorState begin(RpcContext context) {
        return METRICS_STATE;
    }

    @Override
    public void complete(RpcContext context, InterceptorState state, long costMs, Throwable error) {
        String iface = context.getInterfaceName();
        String method = context.getMethod();
        String callType = context.getCallType().name();
        MetricsManager.cachedTimer(RpcMetric.CLIENT_DURATION,
                        TAG_INTERFACE, iface, TAG_METHOD, method, TAG_CALL_TYPE, callType)
                .record(costMs, TimeUnit.MILLISECONDS);
        MetricsManager.cachedCounter(RpcMetric.CLIENT_TOTAL,
                        TAG_INTERFACE, iface, TAG_METHOD, method, TAG_CALL_TYPE, callType,
                        TAG_RESULT, error == null ? "success" : "failure")
                .increment();
    }

    @Override
    public int order() {
        return 0; // 框架级：最先 begin、最后 complete，计时最准确
    }

    @Override
    public String name() {
        return "MetricsInterceptor";
    }
}
