package org.playmore.chat.rpc.handler;

import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.handler.BaseTypedFutureHandler;
import org.playmore.chat.rpc.route.ChatHandlerRoutes;
import org.playmore.chat.service.ChatBlockService;
import org.playmore.common.transport.ChatRpcCmd;
import org.playmore.common.transport.proto.ChatBlockListRq;
import org.playmore.common.transport.proto.ChatBlockListRs;
import org.playmore.common.util.PmFuture;

/**
 * 私聊黑名单列表查询 Handler。
 *
 * @author playmore
 */
@CmdHandler(rqCmd = ChatRpcCmd.CHAT_BLOCK_LIST_RQ, rsCmd = ChatRpcCmd.CHAT_BLOCK_LIST_RS, route = ChatHandlerRoutes.CHAT_VIRTUAL)
public class ChatBlockListRpcHandler extends BaseTypedFutureHandler<ChatBlockListRq, ChatBlockListRs>
        implements ActorIndependentRpcHandler {

    @Override
    protected ChatBlockListRs response(ChatBlockListRq request) {
        return PmFuture.await(AppContext.getBean(ChatBlockService.class).blockList(request));
    }
}
