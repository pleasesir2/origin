package org.playmore.game.rpc.handler.chat;

import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.util.VertxUtil;
import org.playmore.common.chat.ChatCmd;
import org.playmore.common.chat.client.proto.ChatBlockListRq;
import org.playmore.common.chat.client.proto.ChatBlockListRs;
import org.playmore.game.domain.logic.playerservice.PlayerActor;
import org.playmore.game.domain.logic.playerservice.chat.ChatClient;
import org.playmore.game.rpc.handler.BaseGatewayHandler;

/**
 * 私聊黑名单列表（docs/refactor/45 §8.2）——查询无参数校验，limit 交服务端 clamp。
 *
 * @author playmore
 */
@CmdHandler(rqCmd = ChatCmd.CHAT_BLOCK_LIST_RQ, rsCmd = ChatCmd.CHAT_BLOCK_LIST_RS)
public class ChatBlockListHandler extends BaseGatewayHandler<ChatBlockListRq, ChatBlockListRs> {

    @Override
    public ChatBlockListRs response(ChatBlockListRq rq) throws Exception {
        PlayerActor actor = (PlayerActor) VertxUtil.actor();
        return AppContext.getBean(ChatClient.class).blockList(actor.getRoleId(), rq.getLimit());
    }
}
