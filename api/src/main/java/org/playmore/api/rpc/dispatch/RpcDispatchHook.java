package org.playmore.api.rpc.dispatch;

/**
 * 框架级直通钩子 —— 占用一个保留段 cmdId，但<b>不是业务 cmd</b>。
 * <p>
 * 判据：满足下列任一条即应实现本接口而不是写成 {@code @CmdHandler}：
 * <ul>
 *   <li>payload 不是业务 pb（如 {@code EventBusForwardRq} 这样的转发信封）；</li>
 *   <li>目标地址由载荷内容决定，而非由 cmdId 经命名路由决定；</li>
 *   <li>必须在传输线程上就地完成（不投递到 Actor 线程）。</li>
 * </ul>
 * 硬塞进 {@code @CmdHandler} 会让 {@code HandlerRoute} 长出「地址来自 payload」的特例。
 * <p>
 * <b>接入方式</b>：实现类登记进 {@link RpcDispatchHooks} 的内置清单，
 * 之后<b>所有</b>服务（game / chat / 未来新服务）的分发表都会自动带上它，
 * 不需要每个服务的路由器各写一遍 if。
 *
 * @author zhangpeng
 */
public interface RpcDispatchHook extends RpcDispatchTarget {

    /**
     * 本钩子拦截的 cmdId（保留段，见 {@code EventBusForwardCmd} / {@code TransportCmd} 的编号约定）。
     */
    int cmdId();

    /**
     * 钩子名（启动日志 / 冲突报错用）。
     */
    String name();
}
