package org.playmore.chat.fanout;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.config.AppContext;
import org.playmore.api.session.SessionPushComponent;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.chat.channel.ChannelKind;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.ChatRpcCmd;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.ChatBroadcastRq;
import org.playmore.common.transport.proto.RpcGameServiceClient;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.ServerType;
import org.playmore.common.chat.ChatNtfCmd;
import org.playmore.common.chat.client.proto.ChatMsgNtf;

import java.util.List;

/**
 * 扩散器（chat → game → gateway → client；订阅语义收敛在 game，gateway 纯转发零业务）。
 * <ul>
 *   <li>{@code BROADCAST}：广播请求 → game 查本地频道索引选择性扇出（WORLD / ALLIANCE / REGION）</li>
 *   <li>{@code BROADCAST_ALL}：game 对全部在线连接下发（SYSTEM 公告）</li>
 *   <li>{@code UNICAST_PAIR}：接收方经 SessionRegistry 单播；发送方沿 Rpc 回执（PRIVATE）</li>
 * </ul>
 * 广播帧 body 为已序列化下行体（game / gateway 全程零解码直通）。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatFanout {

    private final SessionPushComponent sessionPush;

    private volatile RpcGameServiceClient gameService;

    @Inject
    public ChatFanout(SessionPushComponent sessionPush) {
        this.sessionPush = sessionPush;
    }

    private RpcGameServiceClient game() {
        RpcGameServiceClient svc = gameService;
        if (svc == null) {
            synchronized (this) {
                if (gameService == null) {
                    try {
                        gameService = AppContext.getBean(RpcGameServiceClient.class);
                    } catch (Exception e) {
                        // 无 game consumer 配置（单进程联调等）：每次重试获取
                        return null;
                    }
                }
                svc = gameService;
            }
        }
        return svc;
    }

    /**
     * 扩散一条消息。
     *
     * @param ck                 频道 key
     * @param senderRoleId       发送者（BROADCAST 帧排除本人——回执链路已含）
     * @param ntf                已组装的下行通知
     * @param fromServerId       源 game serverId（发言上行的 ChatPublishRq.from_server_id，
     *                           非跨服频道广播定向回源 game）
     * @param participantGameIds 跨服（CROSS）参与 game 列表（跨服业务系统随发言上行；
     *                           非跨服传空）
     */
    public void fanout(ChannelKey ck, long senderRoleId, ChatMsgNtf ntf,
                       int fromServerId, List<Integer> participantGameIds) {
        long start = System.currentTimeMillis();
        ChannelKind.Fanout mode = ck.kind().fanout();
        byte[] body = ntf.toByteArray();
        Future<Void> dispatch = switch (mode) {
            case BROADCAST -> broadcast(ck, body, senderRoleId, false, ntf, fromServerId, participantGameIds);
            case BROADCAST_ALL -> broadcast(ck, body, senderRoleId, true, ntf, fromServerId, participantGameIds);
            case UNICAST_PAIR -> unicastPair(ck, senderRoleId, ntf);
        };
        dispatch
                .onSuccess(v -> MetricsManager.record(ChatMetric.FANOUT_DURATION,
                        java.time.Duration.ofMillis(System.currentTimeMillis() - start), "mode", mode.name()))
                .onFailure(t -> log.error("[fanout] 扩散失败 ck={}", ck, t));
    }

    /**
     * 广播帧 → game（game 持频道索引，选择性扇出到各 gateway；fire-and-forget）。
     * <p>
 * <b>传输归并</b>（用户裁决 2026-10-18）：不再走独立 gRPC 方法 RpcGameService/ChatBroadcast，
 * 统一走通用 {@code Cast(RpcRequest)} 通道——{@code ChatBroadcastRq} 降级为 body 载荷
 * （{@code cmd_id = ChatRpcCmd.CHAT_BROADCAST_RQ}），路由元数据上移到 {@code RpcRequest.route_meta}；
 * game 侧 {@code ChatBroadcastHook}（RpcDispatchHook 直通钩子）解包后喂 {@code ChatFanoutIndex.fanout}。
     * <p>
     * <b>路由策略</b>（多 game 不漏玩家 + 不浪费）：
     * <ul>
     *   <li>非跨服频道：{@code direct(fromServerId)} 定向回源 game——频道索引是 PlayerActor
     *       状态的本地投影（单 game 语义），广播其他 game 只是空查索引；</li>
     *   <li>跨服频道（CROSS）：participantGameIds 非空时逐个 direct（跨服业务系统提供参与
     *       列表）；为空（跨服成员表未接入）兜底 {@code all}——宁可多投不漏玩家；</li>
     *   <li>fromServerId 无效（老协议 / 异常）：兜底 {@code all}。</li>
     * </ul>
     */
    private Future<Void> broadcast(ChannelKey ck, byte[] body, long excludeRole, boolean broadcastAll,
                                   ChatMsgNtf ntf, int fromServerId, List<Integer> participantGameIds) {
        RpcGameServiceClient svc = game();
        if (svc == null) {
            log.warn("[broadcast] game client 不可用，跳过广播 ck={}", ck);
            return Future.succeededFuture();
        }
        ChatBroadcastRq broadcastRq = ChatBroadcastRq.newBuilder()
                .setCk(ck.canonical())
                .setCmdId(ChatNtfCmd.CHAT_MSG_NTF)
                .setBody(com.google.protobuf.ByteString.copyFrom(body))
                .setMsgId(ntf.getMsg().getUid())   // 消息 uid（观测/对账）
                .setExcludeRole(excludeRole)
                .setBroadcastAll(broadcastAll)
                // doc/refactor/49 D1：mid 上随广播帧下发——game 侧 Hint / reorder 判定缺口的依据
                .setMid(ntf.getMsg().getMid())
                .build();
        // 归并通道：RpcRequest{cmd_id=CHAT_BROADCAST_RQ, body=ChatBroadcastRq 序列化字节}
        RpcRequest.Builder request = RpcRequest.newBuilder().setCmdId(ChatRpcCmd.CHAT_BROADCAST_RQ);
        TransportBody.write(request, broadcastRq);
        // fire-and-forget：game 查本地索引 → 分组 → gateway batch 通道
        if (ck.kind() == ChannelKind.CROSS && participantGameIds != null && !participantGameIds.isEmpty()) {
            // 跨服：参与 game 逐个 direct（空则走下方 all 兜底）
            for (Integer gameId : participantGameIds) {
                svc.cast(request.setRouteMeta(RpcRoutes.direct(ServerType.GAME, gameId).toProto()).build());
            }
            MetricsManager.increment(ChatMetric.FANOUT_TARGETS, "mode", "broadcast_cross_games");
            return Future.succeededFuture();
        }
        if (fromServerId > 0) {
            // 非跨服：定向回源 game（广播其他 game 只是空查本地索引）
            request.setRouteMeta(RpcRoutes.direct(ServerType.GAME, fromServerId).toProto());
            MetricsManager.increment(ChatMetric.FANOUT_TARGETS, "mode", "broadcast_direct_game");
        } else {
            // 兜底：fromServerId 无效（老协议 / 异常）或跨服参与者未提供——全量 game
            request.setRouteMeta(RpcRoutes.all(ServerType.GAME).toProto());
            MetricsManager.increment(ChatMetric.FANOUT_TARGETS, "mode", "broadcast_all_games");
        }
        svc.cast(request.build());
        return Future.succeededFuture();
    }

    /** 私聊：接收方单播（L2 Redis 注册表定位连接） */
    private Future<Void> unicastPair(ChannelKey ck, long senderRoleId, ChatMsgNtf ntf) {
        long peer = ck.peerOf(senderRoleId);
        return sessionPush.push(peer, ChatNtfCmd.CHAT_MSG_NTF, ntf)
                .map(sent -> {
                    if (!sent) {
                        // 对方离线：正常（私聊完整性由历史拉取补齐，§10.6.0）
                        log.debug("[unicastPair] 接收方离线 ck={} peer={}", ck, peer);
                    }
                    return null;
                });
    }
}
