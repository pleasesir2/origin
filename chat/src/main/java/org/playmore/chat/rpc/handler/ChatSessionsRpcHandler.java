package org.playmore.chat.rpc.handler;

import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.exception.GameError;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.handler.BaseTypedFutureHandler;
import org.playmore.chat.rpc.route.ChatHandlerRoutes;
import org.playmore.chat.store.ChatSessionStore;
import org.playmore.common.transport.ChatRpcCmd;
import org.playmore.common.transport.proto.ChatSession;
import org.playmore.common.transport.proto.ChatSessionsRq;
import org.playmore.common.transport.proto.ChatSessionsRs;
import org.playmore.common.util.PmFuture;

import java.util.List;

/**
 * 私聊会话列表拉取 Handler。
 *
 * @author playmore
 */
@Log4j2
@CmdHandler(rqCmd = ChatRpcCmd.CHAT_SESSIONS_RQ, rsCmd = ChatRpcCmd.CHAT_SESSIONS_RS, route = ChatHandlerRoutes.CHAT_VIRTUAL)
public class ChatSessionsRpcHandler extends BaseTypedFutureHandler<ChatSessionsRq, ChatSessionsRs>
        implements ActorIndependentRpcHandler {

    @Override
    protected ChatSessionsRs response(ChatSessionsRq request) {
        int limit = Math.clamp(request.getLimit(), 1, 50);
        try {
            ChatSessionStore sessionStore = AppContext.getBean(ChatSessionStore.class);
            List<ChatSessionStore.SessionView> views =
                    PmFuture.await(sessionStore.sessions(request.getRoleId(), limit));
            ChatSessionsRs.Builder b = ChatSessionsRs.newBuilder()
                    .setCode(GameError.OK.getCode());
            for (ChatSessionStore.SessionView v : views) {
                b.addSessions(ChatSession.newBuilder()
                        .setCk(v.ck())
                        .setPeerRoleId(v.peerRoleId())
                        .setPeerName(v.peerName())
                        .setPeerPortrait(v.peerPortrait())
                        .setLastContent(v.lastContent())
                        .setLastMsgTime(v.lastMsgTime())
                        .setLatestMid(v.latestMid())
                        .setReadMid(v.readMid())
                        .setUnread(v.unread())
                        .build());
            }
            return b.build();
        } catch (Throwable t) {
            log.error("[sessions] 会话列表读取失败 roleId={}", request.getRoleId(), t);
            return ChatSessionsRs.newBuilder()
                    .setCode(GameError.SERVER_EXCEPTION.getCode()).build();
        }
    }
}
