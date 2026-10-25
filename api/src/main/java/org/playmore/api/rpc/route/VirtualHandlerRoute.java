package org.playmore.api.rpc.route;

import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.rpc.dispatch.RpcDispatchTarget;
import org.playmore.api.rpc.dispatch.RpcHandlerBinding;
import org.playmore.api.rpc.dispatch.VirtualCmdHandlerTarget;
import org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain;

import java.util.Objects;

/**
 * 虚拟线程执行域路由（doc/refactor/48 §6.3.2，P2/P3）。
 * <p>
 * 「这条消息在有界虚拟线程中直接执行」的启动期声明 —— 适用于 Actor 无关、
 * 允许并发、需要 {@code PmFuture.await()} 的 Handler。{@link #bind(RpcHandlerBinding)}
 * 校验执行资格后生成 {@link VirtualCmdHandlerTarget}。
 * <p>
 * <b>使用条件</b>（必须全部满足，见 doc/48 §9.2）：Handler 显式实现
 * {@link ActorIndependentRpcHandler}、不读写 Actor 内存状态、不要求同 key 串行、
 * 共享状态由并发安全机制保护、超载与停机语义已定义。
 * <b>禁止自动分析 Handler 代码后"猜"执行域 —— 虚拟执行必须显式 opt-in。</b>
 * <p>
 * 执行域容量与生命周期由业务组件（如 game 的 {@code GameRpcVirtualExecutionComponent}）
 * 管理；不同业务域使用隔离执行域（禁止全塞一个全局大池）。
 *
 * @author playmore
 */
public final class VirtualHandlerRoute implements HandlerRoute {

    private final String name;
    private final RpcVirtualExecutionDomain domain;
    private final String serviceTag;
    private final int busyCode;

    /**
     * @param name       路由名（{@code @CmdHandler(route = "...")} 引用的标识）
     * @param domain     有界虚拟线程执行域（由生命周期组件管理，构造前必须已创建）
     * @param serviceTag 服务名（指标低基数标签，如 "game-ops" / "game-login"）
     * @param busyCode   超载业务码（如 {@code GameError.SERVER_IS_BUSY.getCode()}）
     */
    public VirtualHandlerRoute(String name, RpcVirtualExecutionDomain domain, String serviceTag, int busyCode) {
        this.name = Objects.requireNonNull(name, "name");
        this.domain = Objects.requireNonNull(domain, "domain");
        this.serviceTag = Objects.requireNonNull(serviceTag, "serviceTag");
        if (serviceTag.isBlank()) {
            throw new IllegalArgumentException("serviceTag 不能为空: " + name);
        }
        if (busyCode == 0) {
            throw new IllegalArgumentException("busyCode 不能为 0（0 = 未设置）: " + name);
        }
        this.busyCode = busyCode;
    }

    @Override
    public String name() {
        return name;
    }

    /**
     * 启动期绑定：校验执行资格并生成虚拟分发目标。
     * <p>
     * fail-fast 校验：Handler 必须显式实现 {@link ActorIndependentRpcHandler}
     * （禁止把非 Player Handler 自动视为 Actor 无关）。「不继承 Player 专用基类」
     * 的结构约束由 ArchUnit 上锁（api 模块不感知业务基类）。
     */
    @Override
    public RpcDispatchTarget bind(RpcHandlerBinding binding) {
        if (!ActorIndependentRpcHandler.class.isAssignableFrom(binding.handlerType())) {
            throw new IllegalStateException(String.format(
                    "路由 %s 要求 Actor 无关执行，但 handler %s（rqCmd=%d）未实现 %s ——"
                            + "虚拟执行必须显式 opt-in，禁止自动视为 Actor 无关",
                    name, binding.handlerName(), binding.rqCmd(),
                    ActorIndependentRpcHandler.class.getSimpleName()));
        }
        return new VirtualCmdHandlerTarget(binding, domain, serviceTag, busyCode);
    }

    /** 执行域引用（测试 / 诊断用） */
    public RpcVirtualExecutionDomain domain() {
        return domain;
    }
}
