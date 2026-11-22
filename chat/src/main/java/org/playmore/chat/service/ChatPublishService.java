package org.playmore.chat.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.exception.GameError;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.chat.channel.ChannelKind;
import org.playmore.chat.fanout.ChatFanout;
import org.playmore.chat.owner.CellHop;
import org.playmore.chat.owner.ChatCellDirectory;
import org.playmore.chat.owner.ChatCellForwarder;
import org.playmore.chat.pipeline.ChatPipeline;
import org.playmore.chat.pipeline.PublishGuard;
import org.playmore.chat.store.ChatChannelStore;
import org.playmore.chat.store.ChatSessionStore;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.chat.client.proto.ChatMsg;
import org.playmore.common.chat.client.proto.ChatMsgNtf;
import org.playmore.common.transport.proto.ChatPublishRq;
import org.playmore.common.transport.proto.ChatPublishRs;
import org.playmore.common.transport.proto.ChatSenderContext;

/**
 * 发言服务（doc/refactor/44 §7.1 三段式：pipeline → Lua 一次 RTT → fanout）。
 * <p>
 * 全程无本地共享可变状态（无状态实例，任意实例可服务任意请求）。
 * 回包（ChatPublishRs）只含 mid/uid，完整消息体由推送通道（ChatMsgNtf）或
 * 客户端幂等本地回显（uid 对齐后自动落列表，D17）补全。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatPublishService {

    private final ChatPipeline pipeline;
    private final ChatChannelStore channelStore;
    private final ChatSessionStore sessionStore;
    private final ChatFanout fanout;
    private final ChatMsgIdGenerator idGenerator;
    private final ChatCellDirectory directory;
    private final ChatCellForwarder forwarder;

    @Inject
    public ChatPublishService(ChatPipeline pipeline, ChatChannelStore channelStore,
                              ChatSessionStore sessionStore, ChatFanout fanout,
                              ChatMsgIdGenerator idGenerator,
                              ChatCellDirectory directory, ChatCellForwarder forwarder) {
        this.pipeline = pipeline;
        this.channelStore = channelStore;
        this.sessionStore = sessionStore;
        this.fanout = fanout;
        this.idGenerator = idGenerator;
        this.directory = directory;
        this.forwarder = forwarder;
    }

    /**
     * 发布一条消息（chat 服的统一写入口）。
     * <p>
     * await 顺序编排（doc/refactor/47 §5.1）：运行在 Provider 虚拟线程执行域，
     * {@code PmFuture.await()} 挂起当前虚拟线程让出调度名额，不阻塞 EventLoop。
     * Publish 并发正确性由 {@code chat_publish.lua}（幂等 / 限流 / 频道 mid 定序）
     * 保证，不依赖本地执行顺序（doc/refactor/47 §2.2）。
     *
     * @param rq 发布请求（sender 由 game 权威填充 / GM 自带系统身份）
     */
    public Future<ChatPublishRs> publish(ChatPublishRq rq) {
        long start = System.currentTimeMillis();
        // ⓪ B2（doc/refactor/49 §4.17）：风暴降级开关 —— chat.publish.enabled=false 冻结新发言
        //（此前该配置无人读取；上线 SOP §10.2 第 1 步依赖它做切换期冻结）
        if (!AppConfig.getBoolean("chat.publish.enabled", true)) {
            MetricsManager.increment(ChatMetric.PUBLISH_REJECTED, "reason", "publish_disabled", "side", "chat");
            return finish(ChatPublishRs.newBuilder()
                    .setCode(GameError.SERVER_IS_BUSY.getCode())
                    .setClientMsgId(rq.getClientMsgId())
                    .build(), start, "n/a");
        }
        // ① 寻址：ChannelKey = (kind, scopeId) 纯计算（零 IO；WORLD 的 zoneId / ALLIANCE 的
        //    allianceId 均取 sender 上下文 —— 权威侧填充，客户端无法伪造）
        ChannelKey ck = resolve(rq);
        String kindTag = ck.kind().name();
        if (directory.enforce()) {
            int cell = directory.cellOf(ck);
            if (!directory.owns(cell)) {
                int owner = directory.ownerOf(cell);
                if (CellHop.hopped(rq) || owner <= 0 || owner == directory.self()) {
                    return finish(reject(GameError.CHAT_CHANNEL_REBUILDING, 0L), start, kindTag);
                }
                return forwarder.publish(rq, owner);
            }
        }
        try {
            // ② pipeline：禁言 / 敏感词 / 拉黑 / 陌生人（首个拒绝短路）
            PublishGuard.Verdict verdict =
                    PmFuture.await(pipeline.check(ck, rq.getSender(), rq.getContent(), rq.getMsgType()));
            if (!verdict.allowed()) {
                MetricsManager.increment(ChatMetric.PUBLISH_COUNT, kindTag, "rejected");
                return finish(reject(verdict.error(), verdict.cdMs()), start, kindTag);
            }
            // ③ Lua 一次 RTT：幂等 / 定序 / 热态 / 归档投递
            long uid = idGenerator.next();
            ChatChannelStore.PublishOutcome outcome = PmFuture.await(channelStore.publish(ck, rq, uid));
            if (!outcome.success()) {
                MetricsManager.increment(ChatMetric.PUBLISH_COUNT, kindTag, "rejected");
                // RATE_LIMITED 时 mid 位承载剩余冷却毫秒（ChatChannelStore.rateLimited）
                long cd = outcome.error() == GameError.CHAT_COOLDOWN ? outcome.mid() : 0L;
                return finish(reject(outcome.error(), cd), start, kindTag);
            }
            MetricsManager.increment(ChatMetric.PUBLISH_COUNT, kindTag, outcome.status().name());
            // ④ 扇出 + 私聊会话列表更新（仅首次成功 OK 时执行，fire-and-forget）
            //    DUPLICATE = 客户端重试命中幂等占位：只回原 mid，不再扇出——
            //    否则同一 clientMsgId 重试 N 次产生 N 倍 gRPC 广播 / Gateway
            //    下行 / 会话活跃刷新（客户端 mid 去重救不了网络与 CPU 浪费）
            if (outcome.status() == ChatChannelStore.PublishOutcome.Status.OK) {
                ChatMsgNtf ntf = buildNtf(rq.getSender(), ck, outcome.mid(), uid, rq);
                // 广播路由：非跨服 direct 回源 game（from_server_id）；
                // 跨服按 participant_game_ids 逐个 direct（空则 all 兜底）
                fanout.fanout(ck, rq.getSender().getRoleId(), ntf,
                        rq.getFromServerId(), rq.getParticipantGameIdsList());
                if (ck.kind() == ChannelKind.PRIVATE) {
                    sessionStore.onNewMessage(ck, System.currentTimeMillis());
                }
            }
            return finish(ChatPublishRs.newBuilder()
                    .setCode(GameError.OK.getCode())
                    .setMid(outcome.mid())
                    .setCk(ck.canonical())
                    .setUid(uid)
                    // 客户端幂等 id 回传：回执与本条发言配对（回包驱动显示）
                    .setClientMsgId(rq.getClientMsgId())
                    .build(), start, kindTag);
        } catch (Throwable t) {
            MetricsManager.record(ChatMetric.PUBLISH_DURATION,
                    java.time.Duration.ofMillis(System.currentTimeMillis() - start),
                    "kind", kindTag, "result", "error");
            log.error("[publish] 发布失败 ", t);
            // 存储异常向上传播（框架 failResponse 以 INTERNAL 终止，等价旧版 onFailure 链）
            throw t;
        }
    }

    /** 成功路径收尾（记 PUBLISH_DURATION 后包装 succeededFuture） */
    private Future<ChatPublishRs> finish(ChatPublishRs rs, long start, String kindTag) {
        MetricsManager.record(ChatMetric.PUBLISH_DURATION,
                java.time.Duration.ofMillis(System.currentTimeMillis() - start),
                "kind", kindTag, "result", rs.getCode() == GameError.OK.getCode() ? "ok" : "rejected");
        return Future.succeededFuture(rs);
    }

    /**
     * 寻址（§6.2 频道策略表的代码化）。
     * <p>
     * WORLD 的 zoneId / ALLIANCE 的 allianceId 一律取 sender 上下文（权威填充）。
     */
    private ChannelKey resolve(ChatPublishRq rq) {
        ChannelKind kind = ChannelKind.fromProtoValue(rq.getKind());
        if (kind == null) {
            throw new IllegalArgumentException("未知频道类型: " + rq.getKind());
        }
        ChatSenderContext sender = rq.getSender();
        return switch (kind) {
            case WORLD -> ChannelKey.world(sender.getZoneId());
            case ALLIANCE -> ChannelKey.alliance(sender.getAllianceId());
            case SYSTEM -> ChannelKey.system(sender.getZoneId());
            case PRIVATE -> ChannelKey.privateChat(sender.getRoleId(), rq.getTargetId());
            case REGION -> ChannelKey.region(sender.getZoneId(), (int) rq.getTargetId());
            case CROSS -> new ChannelKey(ChannelKind.CROSS, "default");   // 预留：跨服分组
        };
    }

    /** 组装下行通知（§5.4：所有展示字段在 publish 时已冻结） */
    private ChatMsgNtf buildNtf(ChatSenderContext sender, ChannelKey ck, long mid, long uid, ChatPublishRq rq) {
        ChatMsg msg = ChatMsg.newBuilder()
                .setCk(ck.canonical())
                .setMid(mid)
                .setSenderRoleId(sender.getRoleId())
                .setSenderName(sender.getName())
                .setSenderPortrait(sender.getPortrait())
                .setSenderFrame(sender.getFrame())
                .setSenderCamp(sender.getCamp())
                .setSenderAllianceTag(sender.getAllianceTag())
                .setContent(rq.getContent())
                .setMsgType(rq.getMsgType())
                .setChatTime(System.currentTimeMillis())
                .setTemplateId(0)
                .setExtra(rq.getExtra())
                .setUid(uid)
                .build();
        return ChatMsgNtf.newBuilder().setMsg(msg).build();
    }

    /** 拒绝回包（错误码统一取 {@link GameError#getCode()}） */
    private ChatPublishRs reject(GameError error, long cdMs) {
        ChatPublishRs.Builder b = ChatPublishRs.newBuilder()
                .setCode(error == null ? GameError.SERVER_EXCEPTION.getCode() : error.getCode());
        if (cdMs > 0) {
            b.setCdMs(cdMs);
        }
        return b.build();
    }
}
