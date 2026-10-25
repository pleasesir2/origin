package org.playmore.api.rpc.route;

import org.playmore.api.rpc.dispatch.EventBusCmdHandlerTarget;
import org.playmore.api.rpc.dispatch.RpcDispatchTarget;
import org.playmore.api.rpc.dispatch.RpcHandlerBinding;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.common.transport.proto.RpcRequest;

import java.util.Objects;
import java.util.function.Function;

/**
 * EventBus 执行域路由（doc/refactor/48 §6.3.1，P2）。
 * <p>
 * 「这条消息在哪个 EventBus 地址、哪个 Actor 上执行」的启动期声明。
 * {@link #bind(RpcHandlerBinding)} 把冻结 binding 绑定为
 * {@link EventBusCmdHandlerTarget}（投递 {@code RpcCmdEnvelope} 到目标 Actor mailbox）。
 * <p>
 * 使用条件（命中任一即必须走本路由而非虚拟路由）：读写 PlayerActor / 其他 Actor
 * 可变内存状态、依赖 mailbox 串行、依赖 mustDeliver 激活、依赖 Actor 生命周期钩子。
 * <p>
 * 注册约定：路由由「部署方」注册（如 login 由 LoginActor 部署器在 deployVerticle
 * 成功回调里注册），使「未部署」等价于「路由未注册」→ 启动期 fail-fast。
 *
 * @author playmore
 */
public final class EventBusHandlerRoute implements HandlerRoute {

    private final String name;
    private final Address address;
    private final Function<RpcRequest, String> targetIdExtractor;
    private final boolean mustDeliver;

    /**
     * @param name              路由名（{@code @CmdHandler(route = "...")} 引用的标识）
     * @param address           目标域事件地址（InternalAddress 归并 / BroadcastAddress 广播）
     * @param targetIdExtractor 实例后缀提取器（返回 null = 无后缀）
     * @param mustDeliver       是否需要投递前激活目标 Actor（必达）
     */
    public EventBusHandlerRoute(String name, Address address,
                                Function<RpcRequest, String> targetIdExtractor, boolean mustDeliver) {
        this.name = Objects.requireNonNull(name, "name");
        this.address = Objects.requireNonNull(address, "address");
        this.targetIdExtractor = Objects.requireNonNull(targetIdExtractor, "targetIdExtractor");
        this.mustDeliver = mustDeliver;
    }

    @Override
    public String name() {
        return name;
    }

    /**
     * 启动期绑定：为冻结 binding 生成 EventBus 分发目标。
     * <p>
     * 只在 {@code AbstractRpcDispatcherComponent.freeze()} 调用，返回最终不可变 target；
     * 运行期 {@code RpcCmdRouter} 不再看到本对象。
     */
    @Override
    public RpcDispatchTarget bind(RpcHandlerBinding binding) {
        return new EventBusCmdHandlerTarget(binding.rqCmd(), binding.rsCmd(), binding.handlerName(),
                name, address, targetIdExtractor, mustDeliver);
    }

    /** 目标域事件地址（测试与注册日志用） */
    public Address address() {
        return address;
    }

    /** 实例后缀提取（测试用） */
    public String targetId(RpcRequest rq) {
        return targetIdExtractor.apply(rq);
    }

    /** 是否必达激活（测试用） */
    public boolean mustDeliver() {
        return mustDeliver;
    }
}
