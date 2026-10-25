package org.playmore.game.rpc.handler.chat;

import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.util.VertxUtil;
import org.playmore.common.chat.ChatCmd;
import org.playmore.common.chat.client.proto.ChatReadRq;
import org.playmore.common.chat.client.proto.ChatReadRs;
import org.playmore.game.domain.logic.playerservice.PlayerActor;
import org.playmore.game.domain.logic.playerservice.chat.ChatClient;
import org.playmore.game.rpc.handler.BaseGatewayHandler;

/**
 * 私聊已读上报（chatread，doc/refactor/44 §13.1）。
 * <p>
 * 幂等覆盖写（HSET read:{roleId}）；unread 由水位重算（D18：容忍已读回退，取新值为准）。
 *
 * @author playmore
 */
@CmdHandler(rqCmd = ChatCmd.CHAT_READ_RQ, rsCmd = ChatCmd.CHAT_READ_RS)
public class ChatReadHandler extends BaseGatewayHandler<ChatReadRq, ChatReadRs> {

    @Override
    public ChatReadRs response(ChatReadRq rq) throws Exception {
        PlayerActor actor = (PlayerActor) VertxUtil.actor();
        ChatClient client = AppContext.getBean(ChatClient.class);
        return client.markRead(actor.getRoleId(), rq);
    }
}
