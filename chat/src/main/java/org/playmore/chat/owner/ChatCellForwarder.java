package org.playmore.chat.owner;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.google.protobuf.InvalidProtocolBufferException;
import io.vertx.core.Future;
import org.playmore.api.exception.GameError;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.ChatRpcCmd;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.ChatHistoryRq;
import org.playmore.common.transport.proto.ChatHistoryRs;
import org.playmore.common.transport.proto.ChatPublishRq;
import org.playmore.common.transport.proto.ChatPublishRs;
import org.playmore.common.transport.proto.RpcChatServiceClient;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;
import org.playmore.common.transport.proto.ServerType;

/**
 * 把发言和热历史转到 cell 的主节点。请求体带 {@link CellHop}，主节点不再二次转发。
 */
@Singleton
public class ChatCellForwarder {

    private final RpcChatServiceClient chat;

    @Inject
    public ChatCellForwarder(RpcChatServiceClient chat) {
        this.chat = chat;
    }

    public Future<ChatPublishRs> publish(ChatPublishRq rq, int ownerId) {
        MetricsManager.increment(ChatMetric.CELL_FORWARD, "op", "publish");
        RpcRequest.Builder request = RpcRequest.newBuilder()
                .setCmdId(ChatRpcCmd.CHAT_PUBLISH_RQ)
                .setRoleId(rq.getSender().getRoleId())
                .setRouteMeta(RpcRoutes.direct(ServerType.CHAT, ownerId).toProto());
        TransportBody.write(request, CellHop.mark(rq));
        return chat.call(request.build()).map(this::publishRs).recover(err ->
                Future.succeededFuture(ChatPublishRs.newBuilder()
                        .setCode(GameError.CHAT_CHANNEL_REBUILDING.getCode())
                        .setClientMsgId(rq.getClientMsgId())
                        .build()));
    }

    public Future<ChatHistoryRs> history(ChatHistoryRq rq, int ownerId) {
        MetricsManager.increment(ChatMetric.CELL_FORWARD, "op", "history");
        RpcRequest.Builder request = RpcRequest.newBuilder()
                .setCmdId(ChatRpcCmd.CHAT_HISTORY_RQ)
                .setRoleId(rq.getRoleId())
                .setRouteMeta(RpcRoutes.direct(ServerType.CHAT, ownerId).toProto());
        TransportBody.write(request, CellHop.mark(rq));
        return chat.call(request.build()).map(this::historyRs).recover(err ->
                Future.succeededFuture(ChatHistoryRs.newBuilder()
                        .setCode(GameError.CHAT_CHANNEL_REBUILDING.getCode())
                        .build()));
    }

    private ChatPublishRs publishRs(RpcResponse rpc) {
        ChatPublishRs parsed = parse(rpc, ChatPublishRs.parser());
        if (parsed != null) {
            return parsed;
        }
        int code = rpc != null && rpc.getCode() != 0 ? rpc.getCode() : GameError.SERVER_EXCEPTION.getCode();
        return ChatPublishRs.newBuilder().setCode(code).build();
    }

    private ChatHistoryRs historyRs(RpcResponse rpc) {
        ChatHistoryRs parsed = parse(rpc, ChatHistoryRs.parser());
        if (parsed != null) {
            return parsed;
        }
        int code = rpc != null && rpc.getCode() != 0 ? rpc.getCode() : GameError.SERVER_EXCEPTION.getCode();
        return ChatHistoryRs.newBuilder().setCode(code).build();
    }

    private static <T extends com.google.protobuf.Message> T parse(RpcResponse rpc,
                                                                   com.google.protobuf.Parser<T> parser) {
        if (rpc == null) {
            return null;
        }
        com.google.protobuf.ByteString body = TransportBody.of(rpc);
        if (body == null || body.isEmpty()) {
            return null;
        }
        try {
            return parser.parseFrom(body);
        } catch (InvalidProtocolBufferException e) {
            return null;
        }
    }
}
