package org.playmore.game.rpc.handler.transport;

import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.handler.abs.BaseVoidHandler;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.common.transport.TransportCmd;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.game.domain.logic.playerservice.chat.ChatFanoutIndex;
import org.playmore.game.rpc.route.GameHandlerRoutes;
import org.playmore.game.util.ChannelUtil;

/**
 * 客户端断线通知（传输控制面 handler 化，D4）。
 * <p>
 * gateway 以 {@code closeStatus=CLIENT_CLOSING} 上报，经 {@code RpcCmdRouter.normalize}
 * 归一化为 {@link TransportCmd#CLIENT_CLOSING_NTF}。
 * <p>
 * <b>route="ops"</b>：聊天扇出索引是进程级 ConcurrentHashMap，清理不需要 PlayerActor。
 * 原先 {@code player-transient} 在 Actor 已被 TTL 淘汰时整条丢弃，索引条目残留，
 * 后续 {@code BatchChatMsgNtf} 会打到网关上已关闭的连接。
 * <p>
 * Actor 仍在内存时，再投递 {@link PlayerEvent#CLIENT_DISCONNECT}（不必达）做登出 / 场景离场。
 *
 * @author playmoreo
 */
@Log4j2
@CmdHandler(rqCmd = TransportCmd.CLIENT_CLOSING_NTF, rsCmd = 0, route = GameHandlerRoutes.OPS)
public class ClientDisconnectHandler extends BaseVoidHandler implements ActorIndependentRpcHandler {

    @Override
    protected void action() {
        RpcRequest request = packet;
        PbChannelId pbChannelId = request.getChannelId();
        AppContext.getBean(ChatFanoutIndex.class)
                .removeOnDisconnect(ChannelUtil.toChannelId(pbChannelId));

        long roleId = request.getRoleId();
        if (roleId <= 0) {
            log.warn("收到客户端断开消息但 roleId 无效, channelId: {}", pbChannelId);
            return;
        }
        log.info("客户端断开连接, roleId: {}, fromGatewayId: {}, channelId: {}", roleId,
                request.getFromServerId(), pbChannelId);
        VertxUtil.sendEvent(PlayerEvent.CLIENT_DISCONNECT, request, String.valueOf(roleId));
    }
}
