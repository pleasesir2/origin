package org.playmore.chat.rpc.handler;

import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.exception.GameError;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.handler.BaseTypedFutureHandler;
import org.playmore.chat.rpc.route.ChatHandlerRoutes;
import org.playmore.chat.service.ChatPublishService;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.ChatRpcCmd;
import org.playmore.common.transport.proto.ChatPublishRq;
import org.playmore.common.transport.proto.ChatPublishRs;
import org.playmore.common.util.PmFuture;

/**
 * 聊天消息发布 Handler（chat 服统一写入口）。
 *
 * @author playmore
 */
@CmdHandler(rqCmd = ChatRpcCmd.CHAT_PUBLISH_RQ, rsCmd = ChatRpcCmd.CHAT_PUBLISH_RS, route = ChatHandlerRoutes.CHAT_VIRTUAL)
public class ChatPublishRpcHandler extends BaseTypedFutureHandler<ChatPublishRq, ChatPublishRs>
        implements ActorIndependentRpcHandler {

    @Override
    protected ChatPublishRs response(ChatPublishRq rq) {
        try {
            return PmFuture.await(AppContext.getBean(ChatPublishService.class).publish(rq));
        } catch (IllegalArgumentException e) {
            MetricsManager.increment(ChatMetric.PUBLISH_REJECTED, "reason", "BAD_KIND", "side", "chat");
            return ChatPublishRs.newBuilder()
                    .setCode(GameError.PARAM_ERROR.getCode())
                    .build();
        }
    }
}
