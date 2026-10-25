package org.playmore.game.rpc.handler.chat;

import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.util.VertxUtil;
import org.playmore.common.chat.ChatCmd;
import org.playmore.common.chat.client.proto.ChatSessionListRq;
import org.playmore.common.chat.client.proto.ChatSessionListRs;
import org.playmore.game.domain.logic.playerservice.PlayerActor;
import org.playmore.game.domain.logic.playerservice.chat.ChatClient;
import org.playmore.game.rpc.handler.BaseGatewayHandler;

/**
 * 私聊会话列表（chatsessionlist，doc/refactor/44 §13.1）。
 * <p>
 * chat 侧读 Redis：会话 ZSET（最近活跃倒序）+ meta 批量拉取（§7.2 P8）。
 *
 * @author playmore
 */
@CmdHandler(rqCmd = ChatCmd.CHAT_SESSION_LIST_RQ, rsCmd = ChatCmd.CHAT_SESSION_LIST_RS)
public class ChatSessionListHandler extends BaseGatewayHandler<ChatSessionListRq, ChatSessionListRs> {

    @Override
    public ChatSessionListRs response(ChatSessionListRq rq) throws Exception {
        PlayerActor actor = VertxUtil.actor();
        ChatClient client = AppContext.getBean(ChatClient.class);
        return client.sessions(actor.getRoleId(), rq);
    }
}
