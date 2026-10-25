package org.playmore.common.transport.grpc.interceptor;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 一次 RPC 逻辑调用的拦截器聚合状态（begin → [onRetry...] → complete）。
 * <p>
 * 由 {@link InterceptorPlan#begin(RpcContext)} 创建，按非空状态数量分配专门化实现
 * （doc/refactor/55 §8.3/§8.5，稳态调用零 List / 零 toArray）：
 * <ul>
 *   <li>{@link #NOOP} —— 计划为空或所有拦截器 begin 均返回 null（零分配单例）；</li>
 *   <li>{@code SingleRpcInvocation} —— 仅一个拦截器返回非空状态（无状态数组）；</li>
 *   <li>{@code MultiRpcInvocation} —— 多个非空状态（恰好一个 {@code InterceptorState[]}）。</li>
 * </ul>
 * 生命周期挂钩规则（供调用方遵守）：
 * <ul>
 *   <li>{@code begin} 之后无论同步异常、异步失败、重试耗尽还是成功，都必须恰好调用一次
 *       {@code complete}（幂等兜底，重复调用被忽略）；</li>
 *   <li>failover 每次新的网络尝试前调用 {@link #onRetry(int, Throwable)} 追加重试观测事件。</li>
 * </ul>
 * 本类线程安全：complete 可能由超时线程或事件循环线程与业务回调竞争调用。
 *
 * @author zhangpeng
 */
public abstract class RpcInvocation {

    private static final Logger log = LogManager.getLogger(RpcInvocation.class);

    /**
     * 空计划 / 全空状态的共享单例：onRetry / complete 均为 no-op（doc/55 §8.3）。
     * <p>
     * 注意：拦截器 {@link RpcInterceptor#begin} 返回 null 表示放弃 complete 回调
     * （见其 javadoc）；需要 complete 副作用（如指标记录）的实现必须返回非空哨兵状态。
     */
    public static final RpcInvocation NOOP = new NoopRpcInvocation();

    RpcInvocation() {
    }

    /**
     * failover 重试即将发起：通知各拦截器（如给 CLIENT Span 追加 rpc.retry 事件）
     *
     * @param attempt 即将开始的是第几次尝试（从 2 开始）
     * @param error   上一次尝试的失败原因
     */
    public abstract void onRetry(int attempt, Throwable error);

    /**
     * 本次逻辑调用最终落定：按 begin 逆序结束各拦截器状态（幂等，只生效一次）
     *
     * @param error 最终失败原因；成功时为 null
     */
    public abstract void complete(Throwable error);

    // ==================== 专门化实现（doc/55 §8.5） ====================

    /** 空计划 / 全空状态：全部 no-op。 */
    static final class NoopRpcInvocation extends RpcInvocation {
        @Override
        public void onRetry(int attempt, Throwable error) {
        }

        @Override
        public void complete(Throwable error) {
        }
    }

    /** 单一非空状态：1 个拦截器 + 1 个状态，无状态数组。 */
    static final class SingleRpcInvocation extends RpcInvocation {
        private final RpcContext context;
        private final RpcInterceptor interceptor;
        private final RpcInterceptor.InterceptorState state;
        private final AtomicBoolean completed = new AtomicBoolean(false);

        SingleRpcInvocation(RpcContext context, RpcInterceptor interceptor,
                            RpcInterceptor.InterceptorState state) {
            this.context = context;
            this.interceptor = interceptor;
            this.state = state;
        }

        @Override
        public void onRetry(int attempt, Throwable error) {
            if (completed.get()) {
                return;
            }
            try {
                state.onRetry(context, attempt, error);
            } catch (Exception e) {
                log.warn("拦截器 onRetry 异常（忽略）: interceptor={}, attempt={}, e={}",
                        interceptor.getClass().getSimpleName(), attempt, e.toString());
            }
        }

        @Override
        public void complete(Throwable error) {
            if (!completed.compareAndSet(false, true)) {
                return;
            }
            try {
                interceptor.complete(context, state, context.elapsedMs(), error);
            } catch (Exception e) {
                log.warn("拦截器 complete 异常（忽略）: interceptor={}, e={}",
                        interceptor.getClass().getSimpleName(), e.toString());
            }
        }
    }

    /** 多个非空状态：恰好一个 InterceptorState[]，complete 按 begin 逆序结束非空状态（异常互不阻断）。 */
    static final class MultiRpcInvocation extends RpcInvocation {
        private final RpcContext context;
        private final RpcInterceptor[] interceptors;
        private final RpcInterceptor.InterceptorState[] states;
        private final AtomicBoolean completed = new AtomicBoolean(false);

        MultiRpcInvocation(RpcContext context, RpcInterceptor[] interceptors,
                           RpcInterceptor.InterceptorState[] states) {
            this.context = context;
            this.interceptors = interceptors;
            this.states = states;
        }

        @Override
        public void onRetry(int attempt, Throwable error) {
            if (completed.get()) {
                return;
            }
            for (int i = 0; i < interceptors.length; i++) {
                RpcInterceptor.InterceptorState state = states[i];
                if (state == null) {
                    continue;
                }
                try {
                    state.onRetry(context, attempt, error);
                } catch (Exception e) {
                    log.warn("拦截器 onRetry 异常（忽略）: interceptor={}, attempt={}, e={}",
                            interceptors[i].getClass().getSimpleName(), attempt, e.toString());
                }
            }
        }

        @Override
        public void complete(Throwable error) {
            if (!completed.compareAndSet(false, true)) {
                return;
            }
            long costMs = context.elapsedMs();
            // null 状态 = 该拦截器已放弃 complete 回调（见 RpcInterceptor#begin 契约），跳过
            for (int i = interceptors.length - 1; i >= 0; i--) {
                if (states[i] == null) {
                    continue;
                }
                try {
                    interceptors[i].complete(context, states[i], costMs, error);
                } catch (Exception e) {
                    log.warn("拦截器 complete 异常（忽略）: interceptor={}, e={}",
                            interceptors[i].getClass().getSimpleName(), e.toString());
                }
            }
        }
    }
}
