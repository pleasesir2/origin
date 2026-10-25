package org.playmore.common.transport.grpc.interceptor;

/**
 * RPC 调用拦截器（点对点 / 广播统一模型）
 * <p>
 * <b>异步生命周期模型</b>（见 doc/refactor/opentelemetry-tracing-unification-plan.md §7.1）：
 * RPC 是异步调用，一次逻辑调用从发起（begin）到网络结果落定（complete）可能跨越多次
 * 网络尝试（failover 重试）、多个线程与事件循环。拦截器必须按该模型工作：
 * <pre>
 * RpcInvocation invocation = interceptorChain.begin(ctx);   // 1. 调用发起：创建 Span 等异步状态
 * try {
 *     Future&lt;Void&gt; call = sendRequest(ctx);               // 2. 真实网络调用
 *     call.onComplete(outcome -&gt; invocation.complete(error)); // 3. 最终结果落定时结束 Span
 * } catch (Throwable t) {
 *     invocation.complete(t);                              // 同步失败同样必须结束
 * }
 * </pre>
 * 与旧模型的区别：
 * <ul>
 *   <li>旧 {@link #beforeCall}/{@link #afterCall} 在<b>同步发起段</b>首尾成对调用，
 *       afterCall 发生在异步结果落定之前——CLIENT Span / 耗时指标无法覆盖真实网络等待，
 *       且 failover 重试时会重复配对调用；</li>
 *   <li>新 {@link #begin} 返回<b>每次逻辑调用独立</b>的 {@link InterceptorState}
 *       （拦截器内部禁止 ThreadLocal 跨线程保存状态），由 {@link RpcInvocation#complete}
 *       在<b>最终结果落定时</b>幂等地结束（含超时、取消、无节点、重试耗尽）。</li>
 * </ul>
 *
 * @author zhangpeng
 */
public interface RpcInterceptor {

    /**
     * 单次逻辑调用的拦截器侧异步状态（如 CLIENT Span 及其携带的 OTel Context）。
     * <p>
     * 状态对象由 {@link #begin(RpcContext)} 创建，在调用最终落定时经
     * {@link #complete(RpcContext, InterceptorState, long, Throwable)} 结束；
     * 无异步状态的拦截器返回 {@code null} 即可。状态对象只在单次逻辑调用内使用，
     * <b>禁止</b>放入 ThreadLocal 跨线程/跨调用复用。
     */
    interface InterceptorState {

        /**
         * 本次逻辑调用最终落定（成功 / 失败 / 超时 / 取消），结束异步资源（如 Span）。
         * <p>
         * 由 {@link RpcInvocation#complete} 保证幂等且只调用一次。
         *
         * @param context 调用上下文
         * @param costMs  整个逻辑调用耗时（含重试）
         * @param error   最终失败原因；成功时为 null
         */
        void complete(RpcContext context, long costMs, Throwable error);

        /**
         * failover 重试即将发起（每次新的网络尝试前回调一次）
         * <p>
         * 用于在 Span 上追加 {@code rpc.retry} 事件等观测行为，默认不处理。
         *
         * @param context 调用上下文
         * @param attempt 即将开始的是第几次尝试（从 2 开始计）
         * @param error   上一次尝试的失败原因
         */
        default void onRetry(RpcContext context, int attempt, Throwable error) {
        }
    }

    /**
     * 调用发起：创建拦截器侧异步状态（如 CLIENT Span）
     * <p>
     * <b>null 语义（doc/refactor/55 §8.3）</b>：返回 null 表示该拦截器<b>放弃 complete 回调</b> ——
     * 全空状态的调用会走共享 {@link RpcInvocation#NOOP}，不分配聚合对象也不触发 complete。
     * 因此「无异步资源但需要 complete 副作用」的拦截器（如指标记录）<b>必须返回非空哨兵状态</b>
     * （参考 {@code MetricsInterceptor#begin} 的共享单例写法），不得返回 null。
     * <p>
     * 默认实现兼容旧模型（退化为同步 beforeCall，无异步状态）。
     *
     * @param context 调用上下文（含接口名、方法名、候选节点等）
     * @return 异步状态；放弃 complete 回调的拦截器返回 null
     */
    default InterceptorState begin(RpcContext context) {
        beforeCall(context);
        return null;
    }

    /**
     * 本次逻辑调用最终落定：结束异步状态
     * <p>
     * 默认实现兼容旧模型（退化为同步 afterCall）。
     *
     * @param context 调用上下文
     * @param state   {@link #begin} 返回的状态（可能为 null）
     * @param costMs  整个逻辑调用耗时（含重试）
     * @param error   最终失败原因；成功时为 null
     */
    default void complete(RpcContext context, InterceptorState state, long costMs, Throwable error) {
        afterCall(context, costMs, error);
    }

    // ==================== 旧同步模型（内部兼容保留，新实现请覆盖 begin/complete） ====================

    /**
     * 调用前同步钩子（旧模型，发起线程上执行）
     *
     * @deprecated 旧同步模型无法覆盖异步生命周期，新拦截器请实现 {@link #begin}/{@link #complete}
     */
    @Deprecated
    default void beforeCall(RpcContext context) {
    }

    /**
     * 调用后同步钩子（旧模型，发起线程上执行——注意此时异步结果尚未落定）
     *
     * @deprecated 旧同步模型无法覆盖异步生命周期，新拦截器请实现 {@link #begin}/{@link #complete}
     */
    @Deprecated
    default void afterCall(RpcContext context, long costMs, Throwable error) {
    }

    /**
     * 是否适用于指定服务
     *
     * @param interfaceName 契约接口名
     * @return 默认全部适用
     */
    default boolean supports(String interfaceName) {
        return true;
    }

    /**
     * 拦截器顺序（小值先 begin、后 complete；框架级拦截器最先记录、最准确）
     */
    default int order() {
        return 0;
    }

    /**
     * 拦截器名称（日志与观测用）
     */
    default String name() {
        return getClass().getSimpleName();
    }
}
