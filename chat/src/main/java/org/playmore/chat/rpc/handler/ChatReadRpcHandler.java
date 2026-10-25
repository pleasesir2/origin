package org.playmore.chat.rpc.handler;

import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.exception.GameError;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.handler.BaseTypedFutureHandler;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.chat.channel.ChannelKind;
import org.playmore.chat.rpc.route.ChatHandlerRoutes;
import org.playmore.chat.store.ChatChannelStore;
import org.playmore.common.transport.ChatRpcCmd;
import org.playmore.common.transport.proto.ChatReadRq;
import org.playmore.common.transport.proto.ChatReadRs;
import org.playmore.common.util.PmFuture;

/**
 * 私聊已读上报 Handler。
 *
 * @author playmore
 */
@Log4j2
@CmdHandler(rqCmd = ChatRpcCmd.CHAT_READ_RQ, rsCmd = ChatRpcCmd.CHAT_READ_RS, route = ChatHandlerRoutes.CHAT_VIRTUAL)
public class ChatReadRpcHandler extends BaseTypedFutureHandler<ChatReadRq, ChatReadRs>
        implements ActorIndependentRpcHandler {

    @Override
    protected ChatReadRs response(ChatReadRq request) {
        ChannelKind kind = ChannelKind.fromProtoValue(request.getKind());
        if (kind != ChannelKind.PRIVATE) {
            return ChatReadRs.newBuilder()
                    .setCode(GameError.PARAM_ERROR.getCode()).build();
        }
        final ChannelKey ck;
        try {
            ck = ChannelKey.privateChat(request.getRoleId(), request.getTargetId());
        } catch (IllegalArgumentException e) {
            return ChatReadRs.newBuilder()
                    .setCode(GameError.PARAM_ERROR.getCode()).build();
        }
        try {
            ChatChannelStore channelStore = AppContext.getBean(ChatChannelStore.class);
            ChatChannelStore.ReadOutcome outcome =
                    PmFuture.await(channelStore.markRead(ck, request.getRoleId(), request.getReadMid()));
            return ChatReadRs.newBuilder()
                    .setCode(GameError.OK.getCode())
                    .setCk(ck.canonical())
                    .setUnread(outcome.unread())
                    .build();
        } catch (Throwable t) {
            log.error("[markRead] 已读上报失败 ck={}", ck, t);
            return ChatReadRs.newBuilder()
                    .setCode(GameError.SERVER_EXCEPTION.getCode()).setCk(ck.canonical()).build();
        }
    }
}
