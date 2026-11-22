package org.playmore.game.domain.logic.playerservice.chat;

import com.google.inject.Singleton;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.exception.GameError;
import org.playmore.common.chat.client.proto.ChatBlockEntry;
import org.playmore.common.chat.client.proto.ChatBlockListRs;
import org.playmore.common.chat.client.proto.ChatBlockRs;
import org.playmore.common.chat.client.proto.ChatChannelRef;
import org.playmore.common.chat.client.proto.ChatHistoryRq;
import org.playmore.common.chat.client.proto.ChatHistoryRs;
import org.playmore.common.chat.client.proto.ChatMsg;
import org.playmore.common.chat.client.proto.ChatReadRq;
import org.playmore.common.chat.client.proto.ChatReadRs;
import org.playmore.common.chat.client.proto.ChatSendRq;
import org.playmore.common.chat.client.proto.ChatSendRs;
import org.playmore.common.chat.client.proto.ChatSession;
import org.playmore.common.chat.client.proto.ChatSessionListRq;
import org.playmore.common.chat.client.proto.ChatSessionListRs;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.ChatPublishRq;
import org.playmore.common.transport.proto.ChatPublishRs;
import org.playmore.common.transport.proto.ChatSenderContext;
import org.playmore.common.transport.proto.ServerType;
import org.playmore.game.rpc.chat.ChatRpcClient;

/**
 * chat 服务转发客户端（doc/refactor/44 §2.6 —— game 是玩家上下文权威 + 消息出入门卫）。
 * <p>
 * 跨进程调用统一委托生成的强类型门面 {@link ChatRpcClient}（按账本 rq/rs 对生成：
 * 封包 / 解包 / 错误码兜底 / 硬超时内建）；本类只保留「客户端视图协议 ↔ 传输协议」的
 * 逐字段映射与转发耗时指标，不再手拼 {@code RpcRequest} / 手持 Parser 解包。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatClient {

    /** 生成的强类型调用门面（无状态，进程内单例即可） */
    private static final ChatRpcClient RPC = new ChatRpcClient();

    /** 超时兜底观测对齐：门面把超时折算成 Rs.code=RPC_TIMEOUT（不抛异常），这里补记指标 */
    private static void recordForwardTimeout(String kind, int code) {
        if (code == GameError.RPC_TIMEOUT.getCode()) {
            MetricsManager.increment(ChatMetric.FORWARD_TIMEOUT, "kind", kind);
        }
    }

    // ==================== 发言（§7.1 game 通道） ====================

    public ChatSendRs send(ChatSenderContext sender, ChatSendRq rq, int zoneId, long allianceId,
                           boolean preValidated) {
        long start = System.currentTimeMillis();
        ChatChannelRef channel = rq.getChannel();
        ChatPublishRq.Builder pub = ChatPublishRq.newBuilder()
                .setSender(sender)
                .setKind(channel.getKind().getNumber())
                .setTargetId(resolveTarget(channel, zoneId))
                .setContent(rq.getContent())
                .setMsgType(rq.getMsgType())
                .setExtra(rq.getExtra())
                .setClientMsgId(rq.getClientMsgId())
                .setPreValidated(preValidated)
                .setFromServerId(AppConfig.getInt("treasure.game.server.id", 1));
        stampOwner(pub, publishCk(sender, channel, zoneId, allianceId));
        ChatPublishRs rs = RPC.chatPublish(sender.getRoleId(), pub.build());
        recordForwardTimeout(channel.getKind().name(), rs.getCode());
        MetricsManager.record(ChatMetric.FORWARD_DURATION,
                java.time.Duration.ofMillis(System.currentTimeMillis() - start),
                "kind", channel.getKind().name(), "result",
                rs.getCode() == GameError.OK.getCode() ? "ok" : "rejected");
        return ChatSendRs.newBuilder()
                .setCode(rs.getCode())
                .setMid(rs.getMid())
                .setCk(rs.getCk())
                .setUid(rs.getUid())
                .setCdMs(rs.getCdMs())
                .setClientMsgId(rs.getClientMsgId())
                .build();
    }

    private static long resolveTarget(ChatChannelRef channel, int zoneId) {
        return switch (channel.getKind()) {
            case CHANNEL_PRIVATE, CHANNEL_REGION -> channel.getTargetId();
            default -> 0;
        };
    }

    // ==================== 历史（§7.2） ====================

    public ChatHistoryRs history(long roleId, int zoneId, ChatHistoryRq rq) {
        long start = System.currentTimeMillis();
        ChatChannelRef channel = rq.getChannel();
        org.playmore.common.transport.proto.ChatHistoryRq.Builder req =
                org.playmore.common.transport.proto.ChatHistoryRq.newBuilder()
                        .setRoleId(roleId)
                        .setKind(channel.getKind().getNumber())
                        .setTargetId(resolveHistoryTarget(channel, zoneId))
                        .setSinceMid(rq.getSinceMid())
                        .setLimit(rq.getLimit())
                        .setBeforeMid(rq.getBeforeMid());
        if (rq.getBeforeMid() <= 0) {
            stampOwner(req, historyCk(roleId, zoneId, channel));
        }
        org.playmore.common.transport.proto.ChatHistoryRs rs = RPC.chatHistory(roleId, req.build());
        recordForwardTimeout("history", rs.getCode());
        MetricsManager.record(ChatMetric.FORWARD_DURATION,
                java.time.Duration.ofMillis(System.currentTimeMillis() - start),
                "kind", channel.getKind().name(), "result", "history");
        ChatHistoryRs.Builder b = ChatHistoryRs.newBuilder()
                .setCode(rs.getCode())
                .setCk(rs.getCk())
                .setHasMore(rs.getHasMore())
                .setOldestMid(rs.getOldestMid())
                .setLatestMid(rs.getLatestMid());
        for (org.playmore.common.transport.proto.ChatMsg m : rs.getMsgsList()) {
            b.addMsgs(ChatMsg.newBuilder()
                    .setCk(m.getCk())
                    .setMid(m.getMid())
                    .setSenderRoleId(m.getSenderRoleId())
                    .setSenderName(m.getSenderName())
                    .setSenderPortrait(m.getSenderPortrait())
                    .setSenderFrame(m.getSenderFrame())
                    .setSenderCamp(m.getSenderCamp())
                    .setSenderAllianceTag(m.getSenderAllianceTag())
                    .setContent(m.getContent())
                    .setMsgType(m.getMsgType())
                    .setChatTime(m.getChatTime())
                    .setTemplateId(m.getTemplateId())
                    .setExtra(m.getExtra())
                    .setUid(m.getUid())
                    .build());
        }
        return b.build();
    }

    private static long resolveHistoryTarget(ChatChannelRef channel, int zoneId) {
        return switch (channel.getKind()) {
            case CHANNEL_PRIVATE, CHANNEL_REGION -> channel.getTargetId();
            case CHANNEL_WORLD, CHANNEL_SYSTEM -> zoneId;
            default -> 0;
        };
    }

    private static void stampOwner(com.google.protobuf.GeneratedMessageV3.Builder<?> builder, String ck) {
        if (ck == null) {
            return;
        }
        int owner = ChatCellRouteCache.ownerOf(ck);
        if (owner > 0) {
            if (builder instanceof ChatPublishRq.Builder pub) {
                pub.setRouteMeta(RpcRoutes.direct(ServerType.CHAT, owner).toProto());
            } else if (builder instanceof org.playmore.common.transport.proto.ChatHistoryRq.Builder hist) {
                hist.setRouteMeta(RpcRoutes.direct(ServerType.CHAT, owner).toProto());
            }
        }
    }

    private static String publishCk(ChatSenderContext sender, ChatChannelRef channel, int zoneId, long allianceId) {
        int zone = sender.getZoneId() > 0 ? (int) sender.getZoneId() : zoneId;
        return switch (channel.getKind()) {
            case CHANNEL_WORLD -> ChatChannelKeys.world(zone);
            case CHANNEL_SYSTEM -> ChatChannelKeys.system(zone);
            case CHANNEL_ALLIANCE -> allianceId > 0 ? ChatChannelKeys.alliance(allianceId) : null;
            case CHANNEL_PRIVATE -> ChatChannelKeys.privateChat(sender.getRoleId(), channel.getTargetId());
            case CHANNEL_REGION -> "rg:" + zone + "-" + channel.getTargetId();
            case CHANNEL_CROSS -> "cs:default";
            default -> null;
        };
    }

    private static String historyCk(long roleId, int zoneId, ChatChannelRef channel) {
        return switch (channel.getKind()) {
            case CHANNEL_WORLD -> ChatChannelKeys.world(zoneId);
            case CHANNEL_SYSTEM -> ChatChannelKeys.system(zoneId);
            case CHANNEL_PRIVATE -> ChatChannelKeys.privateChat(roleId, channel.getTargetId());
            case CHANNEL_REGION -> "rg:" + zoneId + "-" + channel.getTargetId();
            default -> null;
        };
    }

    // ==================== 会话列表（§7.2 P8） ====================

    public ChatSessionListRs sessions(long roleId, ChatSessionListRq rq) {
        org.playmore.common.transport.proto.ChatSessionsRq req =
                org.playmore.common.transport.proto.ChatSessionsRq.newBuilder()
                        .setRoleId(roleId)
                        .setLimit(rq.getLimit())
                        .build();
        org.playmore.common.transport.proto.ChatSessionsRs rs = RPC.chatSessions(roleId, req);
        recordForwardTimeout("sessions", rs.getCode());
        ChatSessionListRs.Builder b = ChatSessionListRs.newBuilder().setCode(rs.getCode());
        for (org.playmore.common.transport.proto.ChatSession s : rs.getSessionsList()) {
            b.addSessions(ChatSession.newBuilder()
                    .setCk(s.getCk())
                    .setPeerRoleId(s.getPeerRoleId())
                    .setPeerName(s.getPeerName())
                    .setPeerPortrait(s.getPeerPortrait())
                    .setLastContent(s.getLastContent())
                    .setLastMsgTime(s.getLastMsgTime())
                    .setLatestMid(s.getLatestMid())
                    .setReadMid(s.getReadMid())
                    .setUnread(s.getUnread())
                    .build());
        }
        return b.build();
    }

    // ==================== 已读上报（P7） ====================

    public ChatReadRs markRead(long roleId, ChatReadRq rq) {
        ChatChannelRef channel = rq.getChannel();
        org.playmore.common.transport.proto.ChatReadRq req =
                org.playmore.common.transport.proto.ChatReadRq.newBuilder()
                        .setRoleId(roleId)
                        .setKind(channel.getKind().getNumber())
                        .setTargetId(channel.getTargetId())
                        .setReadMid(rq.getReadMid())
                        .build();
        org.playmore.common.transport.proto.ChatReadRs rs = RPC.chatRead(roleId, req);
        recordForwardTimeout("mark_read", rs.getCode());
        return ChatReadRs.newBuilder()
                .setCode(rs.getCode())
                .setCk(rs.getCk())
                .setUnread(rs.getUnread())
                .build();
    }

    // ==================== 私聊黑名单（docs/refactor/45 §8.4） ====================

    public ChatBlockRs block(long roleId, long target, int op, String targetName) {
        long start = System.currentTimeMillis();
        org.playmore.common.transport.proto.ChatBlockRq req =
                org.playmore.common.transport.proto.ChatBlockRq.newBuilder()
                        .setRoleId(roleId)
                        .setTargetRoleId(target)
                        .setOp(op)
                        .setTargetName(targetName == null ? "" : targetName)
                        .setByGm(false)
                        .setOperator("player")
                        .build();
        org.playmore.common.transport.proto.ChatBlockRs rs = RPC.chatBlock(roleId, req);
        recordForwardTimeout("block", rs.getCode());
        MetricsManager.record(ChatMetric.FORWARD_DURATION,
                java.time.Duration.ofMillis(System.currentTimeMillis() - start),
                "kind", "block", "result",
                rs.getCode() == GameError.OK.getCode() ? "ok" : "rejected");
        return ChatBlockRs.newBuilder()
                .setCode(rs.getCode())
                .setTargetRoleId(rs.getTargetRoleId())
                .setOp(rs.getOp())
                .setTotal(rs.getTotal())
                .setLimit(rs.getLimit())
                .build();
    }

    public ChatBlockListRs blockList(long roleId, int limit) {
        org.playmore.common.transport.proto.ChatBlockListRq req =
                org.playmore.common.transport.proto.ChatBlockListRq.newBuilder()
                        .setRoleId(roleId)
                        .setLimit(limit)
                        .build();
        org.playmore.common.transport.proto.ChatBlockListRs rs = RPC.chatBlockList(roleId, req);
        recordForwardTimeout("block_list", rs.getCode());
        ChatBlockListRs.Builder b = ChatBlockListRs.newBuilder()
                .setCode(rs.getCode()).setLimit(rs.getLimit());
        for (org.playmore.common.transport.proto.ChatBlockEntryView e : rs.getEntriesList()) {
            b.addEntries(ChatBlockEntry.newBuilder()
                    .setRoleId(e.getRoleId())
                    .setName(e.getName())
                    .setBlockTime(e.getBlockTime())
                    .build());
        }
        return b.build();
    }
}
