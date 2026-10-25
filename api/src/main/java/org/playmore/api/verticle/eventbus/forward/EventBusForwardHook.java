package org.playmore.api.verticle.eventbus.forward;

import io.vertx.core.Future;
import org.playmore.api.rpc.dispatch.RpcDispatchHook;
import org.playmore.api.rpc.dispatch.RpcDispatchHooks;
import org.playmore.common.transport.EventBusForwardCmd;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

/**
 * EventBus 直通转发的接收侧前置钩子（D5）—— 框架直通，不是业务 cmd。
 * <p>
 * {@link EventBusForwardCmd#EVENT_BUS_FORWARD_RQ} 的 payload 是转发信封
 * （{@link org.playmore.common.internal.proto.EventBusForwardRq}）而非业务 pb，
 * 目标地址由信封内容决定而非由 cmdId 经命名路由决定，且 call 路径要返回
 * {@code Future<RpcResponse>}。硬塞进 {@code @CmdHandler} 会让路由表长出
 * 「地址来自 payload」的特例，故保留为显式钩子。
 * <p>
 * <b>接线</b>：本类登记在 {@link RpcDispatchHooks} 的内置清单里，会被自动装进每个服务的
 * {@code CmdDispatchTable}（game / chat / 未来任何服务），各服务不需要写任何接线代码。
 * 改造前是各服务路由器里各写一遍 {@code if (tryCast(request)) return;}，
 * 新服务漏抄不会编译报错，只会运行期静默拒绝转发。
 *
 * @author zhangpeng
 */
public final class EventBusForwardHook implements RpcDispatchHook {

    /**
     * 单例（无状态，转发逻辑全在 {@link EventBusForwardDispatcher}）。
     */
    public static final EventBusForwardHook INSTANCE = new EventBusForwardHook();

    private EventBusForwardHook() {
    }

    @Override
    public int cmdId() {
        return EventBusForwardCmd.EVENT_BUS_FORWARD_RQ;
    }

    @Override
    public String name() {
        return "eventbus-forward";
    }

    /**
     * Cast / Broadcast 路径直通（白名单校验 + 本地 EventBus 投递，不进业务 handler）。
     */
    @Override
    public void cast(RpcRequest request) {
        EventBusForwardDispatcher.cast(request);
    }

    /**
     * Call 路径直通（{@code reply=true} 时把 EventBus 应答封回 {@link RpcResponse}）。
     */
    @Override
    public Future<RpcResponse> call(RpcRequest request) {
        return EventBusForwardDispatcher.call(request);
    }
}
