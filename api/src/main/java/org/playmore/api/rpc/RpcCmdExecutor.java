package org.playmore.api.rpc;

import io.vertx.core.Vertx;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.player.PlayerEntity;
import org.playmore.api.handler.BaseFutureHandler;
import org.playmore.api.handler.BaseRpcHandler;
import org.playmore.api.rpc.dispatch.RpcHandlerBinding;
import org.playmore.api.util.VertxUtil;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

/**
 * {@code BaseRpcHandler} 的统一生命周期执行器（doc/refactor/48 §7，P1）。
 * <p>
 * 只负责五件事：从 binding 创建每请求 Handler → 显式注入 Actor 或 null →
 * {@code handler.run()} → 对 {@link BaseFutureHandler} 返回 {@link RpcResponse}
 * （对 void / side-channel Handler 返回 null）→ 记录执行失败与契约错误。
 * <p>
 * <b>两类执行域共用本执行器</b>（Actor 行为不变）：
 * <ul>
 *   <li><b>EventBus Actor 路径</b>：归并 consumer 在目标 Actor mailbox 调
 *       {@link #execute(RpcCmdEnvelope)}，Actor 上下文从当前 Vert.x Context 解析；</li>
 *   <li><b>虚拟线程路径</b>：{@code VirtualCmdHandlerTarget} 在
 *       {@code RpcVirtualExecutionDomain} 管理的虚拟线程上调
 *       {@link #execute(RpcHandlerBinding, RpcRequest, PlayerEntity)}，显式传 {@code null}。</li>
 * </ul>
 * 执行正确性不依赖 {@code Vertx.currentContext()} 的偶然值 —— 正确性依赖「显式传入」。
 * <p>
 * <b>线程前置条件</b>（二选一，不得在 gRPC EventLoop 上直接调用）：
 * 当前在目标 Actor mailbox 中且传入正确 Actor；或当前为执行域管理的虚拟线程且 actor 为 null。
 *
 * @author playmore
 */
public final class RpcCmdExecutor {

    private static final Logger log = LogManager.getLogger(RpcCmdExecutor.class);

    /**
     * 冻结 binding 解析 SPI：cmdId → {@link RpcHandlerBinding}（启动期注册，只读）。
     *
     * @see #registerResolver(BindingResolver)
     */
    @FunctionalInterface
    public interface BindingResolver {

        /**
         * 按 cmdId 解析冻结的 Handler binding。
         *
         * @param rqCmd 请求 cmdId
         * @return binding；未注册返回 null
         */
        RpcHandlerBinding resolve(int rqCmd);
    }

    private static volatile BindingResolver resolver;

    private RpcCmdExecutor() {
    }

    /**
     * 注册冻结 binding 解析器（启动期由 {@code AbstractRpcDispatcherComponent.freeze()} 调用）。
     *
     * @param bindingResolver 解析器实现
     */
    public static void registerResolver(BindingResolver bindingResolver) {
        resolver = bindingResolver;
        log.info("RpcCmdExecutor binding 解析器已注册: {}", bindingResolver.getClass().getName());
    }

    /**
     * 清理解析器（组件 stop / 测试 teardown 调用，防同 JVM 重启引用旧组件，doc/48 §19.5）。
     */
    public static void clearResolver() {
        resolver = null;
        log.info("RpcCmdExecutor binding 解析器已清理");
    }

    /**
     * 统一执行入口：从 binding 创建 Handler 并执行（目标执行线程调用）。
     * <p>
     * Actor 路径显式传当前 Actor；虚拟路径显式传 {@code null}。
     *
     * @param binding 冻结的 Handler binding（不得为 null）
     * @param request 已归一化的请求
     * @param actor   目标 Actor（虚拟线程路径为 null）
     * @return {@code BaseFutureHandler} 返回 {@link RpcResponse}；其他返回 null
     */
    public static RpcResponse execute(RpcHandlerBinding binding, RpcRequest request, PlayerEntity actor) {
        BaseRpcHandler handler = binding.create(request);
        handler.setPlayerActor(actor);
        handler.run();
        return handler instanceof BaseFutureHandler<?> futureHandler
                ? futureHandler.getResponse()
                : null;
    }

    /**
     * EventBus 兼容入口：按信封 cmdId 解析 binding 后执行（归并 consumer 在目标
     * Actor / Verticle 线程调用）。
     * <p>
     * Actor 上下文从当前 Vert.x Context 解析（与 {@code BasePlayerHandler.response()}
     * 的 {@code VertxUtil.actor()} 取法一致）；无 Context（普通虚拟线程）时为 null。
     *
     * @param envelope RPC 命令信封
     * @return {@code BaseFutureHandler} 返回 {@link RpcResponse}；其他返回 null
     */
    public static RpcResponse execute(RpcCmdEnvelope envelope) {
        BindingResolver currentResolver = resolver;
        if (currentResolver == null) {
            log.error("RpcCmdExecutor 解析器未注册, 丢弃命令, rqCmd: {}", envelope.rqCmd());
            return null;
        }

        RpcHandlerBinding binding = currentResolver.resolve(envelope.rqCmd());
        if (binding == null) {
            log.warn("未找到 cmdId: {} 对应的 handler binding", envelope.rqCmd());
            return null;
        }
        if (envelope.rsCmd() != binding.rsCmd()) {
            // 迁移期兼容：热更后信封与冻结 binding 的 rsCmd 漂移只告警，以 binding 为准
            log.warn("信封 rsCmd={} 与冻结 binding rsCmd={} 不一致（信封过期?）, handler={}, 以 binding 为准",
                    envelope.rsCmd(), binding.rsCmd(), binding.handlerName());
        }

        PlayerEntity actor = Vertx.currentContext() == null ? null : VertxUtil.actor();
        return execute(binding, envelope.request(), actor);
    }
}
