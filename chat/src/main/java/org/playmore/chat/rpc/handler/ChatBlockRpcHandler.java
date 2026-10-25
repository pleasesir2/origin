package org.playmore.chat.rpc.handler;

import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.handler.BaseTypedFutureHandler;
import org.playmore.chat.rpc.route.ChatHandlerRoutes;
import org.playmore.chat.service.ChatBlockService;
import org.playmore.common.transport.ChatRpcCmd;
import org.playmore.common.transport.proto.ChatBlockRq;
import org.playmore.common.transport.proto.ChatBlockRs;
import org.playmore.common.util.PmFuture;

/**
 * 私聊黑名单变更 Handler。
 *
 * @author playmore
 */
@CmdHandler(rqCmd = ChatRpcCmd.CHAT_BLOCK_RQ, rsCmd = ChatRpcCmd.CHAT_BLOCK_RS, route = ChatHandlerRoutes.CHAT_VIRTUAL)
public class ChatBlockRpcHandler extends BaseTypedFutureHandler<ChatBlockRq, ChatBlockRs>
        implements ActorIndependentRpcHandler {

    @Override
    protected ChatBlockRs response(ChatBlockRq request) {
        return PmFuture.await(AppContext.getBean(ChatBlockService.class).block(request));
    }
}
