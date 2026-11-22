package org.playmore.chat.rpc.handler;

import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.exception.GameError;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.handler.BaseTypedFutureHandler;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.chat.channel.ChannelKind;
import org.playmore.chat.owner.CellHop;
import org.playmore.chat.owner.ChatCellDirectory;
import org.playmore.chat.owner.ChatCellForwarder;
import org.playmore.chat.rpc.route.ChatHandlerRoutes;
import org.playmore.chat.store.ChatChannelStore;
import org.playmore.common.transport.ChatRpcCmd;
import org.playmore.common.transport.proto.ChatHistoryRq;
import org.playmore.common.transport.proto.ChatHistoryRs;
import org.playmore.common.transport.proto.ChatMsg;
import org.playmore.common.util.PmFuture;

/**
 * 聊天历史拉取 Handler（Stream 热态 → Mongo 回落）。
 *
 * @author playmore
 */
@Log4j2
@CmdHandler(rqCmd = ChatRpcCmd.CHAT_HISTORY_RQ, rsCmd = ChatRpcCmd.CHAT_HISTORY_RS, route = ChatHandlerRoutes.CHAT_VIRTUAL)
public class ChatHistoryRpcHandler extends BaseTypedFutureHandler<ChatHistoryRq, ChatHistoryRs>
        implements ActorIndependentRpcHandler {

    @Override
    protected ChatHistoryRs response(ChatHistoryRq request) {
        ChannelKind kind = ChannelKind.fromProtoValue(request.getKind());
        if (kind == null) {
            return ChatHistoryRs.newBuilder()
                    .setCode(GameError.PARAM_ERROR.getCode()).build();
        }
        ChannelKey ck = switch (kind) {
            case PRIVATE -> {
                try {
                    yield ChannelKey.privateChat(request.getRoleId(), request.getTargetId());
                } catch (IllegalArgumentException e) {
                    yield null;
                }
            }
            case WORLD -> ChannelKey.world((int) request.getTargetId());
            case SYSTEM -> ChannelKey.system((int) request.getTargetId());
            default -> null;
        };
        if (ck == null) {
            return ChatHistoryRs.newBuilder()
                    .setCode(GameError.PARAM_ERROR.getCode()).build();
        }
        if (cursorInvalid(request.getSinceMid(), request.getBeforeMid())) {
            return ChatHistoryRs.newBuilder()
                    .setCode(GameError.PARAM_ERROR.getCode()).setCk(ck.canonical()).build();
        }
        ChatCellDirectory directory = AppContext.getBean(ChatCellDirectory.class);
        if (directory.enforce() && request.getBeforeMid() <= 0) {
            int cell = directory.cellOf(ck);
            if (!directory.owns(cell)) {
                if (CellHop.hopped(request)) {
                    return ChatHistoryRs.newBuilder()
                            .setCode(GameError.CHAT_CHANNEL_REBUILDING.getCode())
                            .setCk(ck.canonical()).build();
                }
                int owner = directory.ownerOf(cell);
                if (owner <= 0 || owner == directory.self()) {
                    return ChatHistoryRs.newBuilder()
                            .setCode(GameError.CHAT_CHANNEL_REBUILDING.getCode())
                            .setCk(ck.canonical()).build();
                }
                return PmFuture.await(AppContext.getBean(ChatCellForwarder.class).history(request, owner));
            }
        }
        int limit = Math.clamp(request.getLimit(), 1, 50);
        try {
            ChatChannelStore channelStore = AppContext.getBean(ChatChannelStore.class);
            ChatChannelStore.HistoryResult r = PmFuture.await(channelStore.history(
                    ck, request.getSinceMid(), request.getBeforeMid(), limit));
            ChatHistoryRs.Builder b = ChatHistoryRs.newBuilder()
                    .setCode(GameError.OK.getCode())
                    .setCk(ck.canonical())
                    .setHasMore(r.hasMore())
                    .setOldestMid(r.oldestMid())
                    .setLatestMid(r.latestMid());
            for (ChatChannelStore.ChatMsgData m : r.msgs()) {
                b.addMsgs(toProtoMsg(ck.canonical(), m));
            }
            return b.build();
        } catch (Throwable t) {
            log.error("[history] 读取失败 ck={}", ck, t);
            return ChatHistoryRs.newBuilder()
                    .setCode(GameError.SERVER_EXCEPTION.getCode()).setCk(ck.canonical()).build();
        }
    }

    /**
     * 游标非法判定（负游标非法；sinceMid 与 beforeMid 互斥）。
     */
    public static boolean cursorInvalid(long sinceMid, long beforeMid) {
        return sinceMid < 0 || beforeMid < 0 || (sinceMid > 0 && beforeMid > 0);
    }

    private static ChatMsg toProtoMsg(String ck, ChatChannelStore.ChatMsgData m) {
        return ChatMsg.newBuilder()
                .setCk(ck)
                .setMid(m.mid())
                .setSenderRoleId(m.senderRoleId())
                .setSenderName(m.senderName())
                .setContent(m.content())
                .setMsgType(m.msgType())
                .setChatTime(m.ts())
                .setExtra(m.extra())
                .setUid(m.uid())
                .build();
    }
}
