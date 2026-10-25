package org.playmore.common.transport.grpc.proxy;

/**
 * fan-out 结果收集观察者 —— 广播调用的"逐节点结果聚合"形态
 * <p>
 * 用法：请求携带 {@code RouteScope.ALL} 后，调用方通过 {@link RpcFanOut#call}
 * 将本接口实例挂到 {@link FanOutScope}；调用侧静态代理（{@link RpcCallRuntime}）
 * 检测到聚合器存在时，自动把广播升级为 fan-out：
 * <ul>
 *   <li>目标类型内每个可用节点独立发起一次调用；</li>
 *   <li>每个节点的响应经 {@link #onNodeResult(int, Object)} 按 serverId 回报；</li>
 *   <li>单节点失败经 {@link #onNodeError(int, Throwable)} 回报，<b>不影响其他节点</b>；</li>
 *   <li>所有节点落定（成功/失败）后回调 {@link #onCompleted()}（无可用节点时立即回调，空结果）。</li>
 * </ul>
 * <p>
 * 与普通广播的区别：普通广播不挂聚合器，为 fire-and-forget，不收集任何结果。
 * <p>
 * 通常不直接实现本接口，而是通过 {@link RpcFanOut#call} 获得
 * {@code Future<Map<serverId, Resp>>} 形式的聚合结果，再 {@code await}。
 *
 * @param <T> 响应消息类型
 * @author zhangpeng
 */
public interface FanOutResultObserver<T> {

    /**
     * 某个节点成功返回结果
     *
     * @param serverId 节点 serverId
     * @param value    该节点的响应
     */
    void onNodeResult(int serverId, T value);

    /**
     * 某个节点调用失败（含节点不可用/不健康）
     *
     * @param serverId 节点 serverId
     * @param error    失败原因
     */
    void onNodeError(int serverId, Throwable error);

    /**
     * 全部节点落定（成功/失败均计入）后回调一次；无可用节点时立即回调
     */
    void onCompleted();

    /**
     * 聚合窗口剩余超时（毫秒），供代理把逐节点请求的 per-request 超时封顶到
     * 聚合窗口内，避免「单请求超时晚于 fan-out 聚合超时」导致请求级兜底失效。
     *
     * @return 剩余毫秒；&lt;0 表示无聚合超时（不封顶）
     */
    default long remainingTimeoutMillis() {
        return -1;
    }
}
