package org.playmore.game.rpc.route;

import org.playmore.api.rpc.route.EventBusHandlerRoute;
import org.playmore.api.rpc.route.HandlerRoute;
import org.playmore.api.rpc.route.VirtualHandlerRoute;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain;

/**
 * game 侧命名路由定义（doc/refactor/48 §6.3 / §10.1）。
 * <p>
 * <b>注册约定</b>（由「部署方」注册，使「未部署」等价于「路由未注册」→ 启动期 fail-fast）：
 * <ul>
 *   <li>{@link #player()} / {@link #playerTransient()} / {@link #ops(RpcVirtualExecutionDomain)}：
 *       由 {@code GameRpcDispatcherComponent.routes()} 声明、组件 start 时注册
 *       （PlayerActor 域由激活服务保证按需拉起；ops 执行域由
 *       {@code GameRpcVirtualExecutionComponent} 管理生命周期）；</li>
 *   <li>{@link #login(RpcVirtualExecutionDomain)}：登录走 game-login 虚拟执行域，
 *       容量在 {@code transport.grpc.virtual-execution.game-login}。</li>
 * </ul>
 *
 * @author playmore
 */
public final class GameHandlerRoutes {

    private GameHandlerRoutes() {
    }

    /** 路由名常量（与 {@code @CmdHandler(route=...)} 引用对应） */
    public static final String PLAYER = "player";
    public static final String PLAYER_TRANSIENT = "player-transient";
    public static final String LOGIN = "login";
    public static final String OPS = "ops";
    /**
     * 已退役（docs/refactor/49 D3）：进程级控制面事件（网关下线）统一走 {@link #OPS}
     * 虚拟执行域（进程唯一），不再经 EventBus 广播给 N 个 Actor。常量保留仅为历史引用兼容，
     * 勿在新的 @CmdHandler 中使用。
     */
    public static final String BROADCAST = "broadcast";

    /**
     * 缺省路由：客户端业务消息 → PlayerActor（必达激活，roleId 后缀）。
     */
    public static HandlerRoute player() {
        return new EventBusHandlerRoute(PLAYER, PlayerEvent.EXC_PLAYER_EVENT,
                rq -> rq.getRoleId() > 0 ? String.valueOf(rq.getRoleId()) : null, true);
    }

    /**
     * 玩家域但<b>不</b>必达：不值得为它把已被 TTL 淘汰的 PlayerActor 从存档拉起来的消息。
     * roleId 后缀，无激活。断线通知已迁到 {@link #ops}（索引清理不依赖 Actor）。
     */
    public static HandlerRoute playerTransient() {
        return new EventBusHandlerRoute(PLAYER_TRANSIENT, PlayerEvent.EXC_PLAYER_EVENT,
                rq -> rq.getRoleId() > 0 ? String.valueOf(rq.getRoleId()) : null, false);
    }

    /**
     * 登录域：无玩家上下文（begingame），在 game-login 虚拟执行域上跑。
     */
    public static HandlerRoute login(RpcVirtualExecutionDomain opsDomain) {
        return new VirtualHandlerRoute(LOGIN, opsDomain, "game-login",
                org.playmore.api.exception.GameError.SERVER_IS_BUSY.getCode());
    }

    /**
     * 运维控制面：Actor 无关 handler（如熔断状态同步）在 game-ops 有界虚拟线程执行域
     * 直接执行（doc/refactor/48 §10.1，P4）。可查 Mongo/Redis、可 {@code PmFuture.await()}，
     * 不占 gRPC event-loop、不需要 mailbox 串行。
     * <p>
     * 执行域容量由 {@code transport.grpc.virtual-execution.game-ops} 配置（独立于
     * chat 通用执行域），生命周期由 {@code GameRpcVirtualExecutionComponent} 管理。
     * 绑定到本路由的 handler 必须实现 {@code ActorIndependentRpcHandler}（启动期 fail-fast）。
     *
     * @param opsDomain game-ops 执行域（由 GameRpcVirtualExecutionComponent 提供）
     */
    public static HandlerRoute ops(RpcVirtualExecutionDomain opsDomain) {
        return new VirtualHandlerRoute(OPS, opsDomain, "game-ops",
                org.playmore.api.exception.GameError.SERVER_IS_BUSY.getCode());
    }

}
