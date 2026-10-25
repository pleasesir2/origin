package org.playmore.chat.rpc.route;

import org.playmore.api.exception.GameError;
import org.playmore.api.rpc.route.HandlerRoute;
import org.playmore.api.rpc.route.VirtualHandlerRoute;
import org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain;

/**
 * chat 侧命名路由定义。
 * <p>
 * chat 服务全程无状态（Redis Lua / Mongo 保证并发一致性，见 doc/refactor/44），
 * 所有业务 {@code @CmdHandler} 均实现 {@code ActorIndependentRpcHandler}，
 * 经 {@link VirtualHandlerRoute} 直接在有界虚拟线程执行域中创建并运行 {@code BaseRpcHandler}。
 *
 * @author playmore
 */
public final class ChatHandlerRoutes {

    private ChatHandlerRoutes() {
    }

    /** 默认虚拟执行域路由名 */
    public static final String CHAT_VIRTUAL = "chat-virtual";

    /**
     * chat 业务 Handler 虚拟线程路由。
     *
     * @param domain chat 有界虚拟线程执行域（由 {@code ChatVirtualExecutionComponent} 管理生命周期）
     */
    public static HandlerRoute chatVirtual(RpcVirtualExecutionDomain domain) {
        return new VirtualHandlerRoute(CHAT_VIRTUAL, domain, "RpcChatService",
                GameError.SERVER_IS_BUSY.getCode());
    }
}
