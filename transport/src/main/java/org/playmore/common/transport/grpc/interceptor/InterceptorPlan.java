package org.playmore.common.transport.grpc.interceptor;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * 接口级不可变拦截计划（doc/refactor/55 §4.5 / §8）。
 * <p>
 * 由 {@link RpcInterceptorChain#bind(String)} 在启动后按 interfaceName 一次性计算：
 * 对已冻结（按 order 稳定排序）的拦截器数组执行一次 {@link RpcInterceptor#supports}，
 * 结果固化为精确长度数组。此后该接口的每次 RPC 只走 {@link #begin(RpcContext)}，
 * 不再重复筛选、不分配 List。
 * <p>
 * {@link #begin} 的分配策略（doc/55 §8.3）：
 * <ul>
 *   <li>计划为空 → 返回共享 {@link RpcInvocation#NOOP}（零分配）；</li>
 *   <li>单拦截器 → 非空状态返回 Single（无数组）；</li>
 *   <li>多拦截器 → 延迟分配状态数组：仅一个非空状态时仍返回 Single，
 *       出现第二个非空状态才创建数组（避免 Metrics/Tracing 一空一实时误入多状态路径）。</li>
 * </ul>
 * begin 中途异常时，对已 begin 完的拦截器逆序 complete 回滚（防 Span 泄漏）后再抛出。
 *
 * @author playmore
 */
public final class InterceptorPlan {

    private static final Logger log = LogManager.getLogger(InterceptorPlan.class);

    /** 空计划单例（该接口无任何适用拦截器）。 */
    public static final InterceptorPlan EMPTY = new InterceptorPlan(new RpcInterceptor[0]);

    private final RpcInterceptor[] interceptors;

    InterceptorPlan(RpcInterceptor[] interceptors) {
        this.interceptors = interceptors;
    }

    /** 计划内拦截器数量。 */
    public int size() {
        return interceptors.length;
    }

    /**
     * 调用发起：按计划顺序执行各拦截器 begin，聚合为 {@link RpcInvocation}。
     *
     * @param context 调用上下文
     * @return 聚合状态（NOOP / Single / Multi；调用方必须保证最终恰好一次 complete）
     */
    public RpcInvocation begin(RpcContext context) {
        RpcInterceptor[] all = interceptors;
        switch (all.length) {
            case 0:
                return RpcInvocation.NOOP;
            case 1: {
                RpcInterceptor interceptor = all[0];
                RpcInterceptor.InterceptorState state;
                try {
                    state = interceptor.begin(context);
                } catch (Exception e) {
                    throw beginFailure(interceptor, e);
                }
                return state == null ? RpcInvocation.NOOP
                        : new RpcInvocation.SingleRpcInvocation(context, interceptor, state);
            }
            default: {
                // 延迟数组分配：首个非空状态先记单状态，出现第二个才建数组（doc/55 §8.3）
                RpcInterceptor singleInterceptor = null;
                RpcInterceptor.InterceptorState singleState = null;
                int singleIndex = -1;
                RpcInterceptor.InterceptorState[] states = null;
                for (int i = 0; i < all.length; i++) {
                    RpcInterceptor interceptor = all[i];
                    RpcInterceptor.InterceptorState state;
                    try {
                        state = interceptor.begin(context);
                    } catch (Exception e) {
                        rollback(all, i, states, singleIndex, singleState, context);
                        throw beginFailure(interceptor, e);
                    }
                    if (state == null) {
                        continue;
                    }
                    if (states != null) {
                        states[i] = state;
                    } else if (singleState == null) {
                        singleInterceptor = interceptor;
                        singleState = state;
                        singleIndex = i;
                    } else {
                        states = new RpcInterceptor.InterceptorState[all.length];
                        states[singleIndex] = singleState;
                        states[i] = state;
                    }
                }
                if (states == null) {
                    return singleState == null ? RpcInvocation.NOOP
                            : new RpcInvocation.SingleRpcInvocation(context, singleInterceptor, singleState);
                }
                return new RpcInvocation.MultiRpcInvocation(context, all, states);
            }
        }
    }

    /**
     * begin 中途失败：对已完成 begin 且持有非空状态的拦截器（下标 [0, begunCount)）逆序 complete，
     * 防止 Span 等异步资源泄漏；null 状态 = 已放弃回调（{@link RpcInterceptor#begin} 契约），跳过。
     * 异常本身被吞掉（回滚失败只记日志）。
     */
    private static void rollback(RpcInterceptor[] all, int begunCount,
                                 RpcInterceptor.InterceptorState[] states,
                                 int singleIndex, RpcInterceptor.InterceptorState singleState,
                                 RpcContext context) {
        Throwable failure = new IllegalStateException("interceptor chain rollback");
        for (int i = begunCount - 1; i >= 0; i--) {
            RpcInterceptor.InterceptorState state = states != null ? states[i]
                    : (i == singleIndex ? singleState : null);
            if (state == null) {
                continue;
            }
            try {
                all[i].complete(context, state, context.elapsedMs(), failure);
            } catch (Exception e) {
                log.warn("拦截器回滚异常（忽略）: {}", e.toString());
            }
        }
    }

    private static IllegalStateException beginFailure(RpcInterceptor interceptor, Exception e) {
        return new IllegalStateException("RPC 拦截器 begin 失败: " + interceptor.getClass().getName(), e);
    }
}
