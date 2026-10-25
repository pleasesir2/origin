package org.playmore.api.session;

import com.google.protobuf.Message;
import io.vertx.core.Future;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.config.AppContext;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.msg.ChannelId;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.GatewayMessage;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.RpcGatewayServiceClient;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.ServerType;

/**
 * 会话推送门面组件（跨服务直推客户端的统一出口）。
 * <p>
 * 任意服务的任意 actor，只凭 {@code roleId} 即可推送消息到客户端：
 * <ol>
 *   <li>查 Redis 注册表获取 {@link SessionInfo}（channelId + gatewayServerId）</li>
 *   <li>构建 {@link GatewayMessage}，通过 gRPC direct 路由到目标网关</li>
 *   <li>网关 {@code forwardMsg2Player} 写回 WebSocket</li>
 * </ol>
 * <p>
 * <b>分层查找模型</b>：
 * <ul>
 *   <li>L0 = actor 内存（game 推自己的玩家，走 NetComponent，本组件不参与）</li>
 *   <li>L2 = Redis 注册表（本组件，服务"手里没有 channelId 的推送方"）</li>
 * </ul>
 * <p>
 * 降级策略：RpcGatewayServiceGrpc bean 拿不到时降级为只查不发并告警。
 *
 * @author playmore
 */
@AutoBind
public class SessionPushComponent implements ComponentLifecycle {

    private static final Logger log = LogManager.getLogger(SessionPushComponent.class);

    private RpcGatewayServiceClient gatewayService;
    private RedisManagerComponent redis;

    @Override
    public String name() {
        return "session-push";
    }

    @Override
    public void start() {
        this.redis = AppContext.getBean(RedisManagerComponent.class);
        try {
            this.gatewayService = AppContext.getBean(RpcGatewayServiceClient.class);
            log.info("[start] SessionPushComponent 启动完成, gatewayService 已就绪");
        } catch (Exception e) {
            log.warn("[start] RpcGatewayServiceClient 不可用, 降级为只查不发模式. error: {}", e.getMessage());
            this.gatewayService = null;
        }
    }

    @Override
    public void stop() {
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }

    /**
     * 凭 roleId 推送消息到客户端。
     * <p>
     * 异步执行：查 Redis → 构建 GatewayMessage → gRPC direct 发送到网关。
     *
     * @param roleId  目标玩家角色 id
     * @param cmdId   协议 id
     * @param payload Protobuf 消息体
     * @return Future&lt;Boolean&gt;：true=已发送（不保证到达），false=未找到会话/降级
     */
    public Future<Boolean> push(long roleId, int cmdId, Message payload) {
        if (redis == null || !redis.isEnabled()) {
            MetricsManager.increment("session.push.skip", "reason", "redis_disabled");
            return Future.succeededFuture(false);
        }

        return SessionRegistry.get(redis, roleId)
                .map(session -> {
                    if (session == null) {
                        MetricsManager.increment("session.push.miss", "reason", "session_not_found");
                        log.debug("推送未命中会话, roleId: {}, cmdId: {}", roleId, cmdId);
                        return false;
                    }

                    if (gatewayService == null) {
                        MetricsManager.increment("session.push.skip", "reason", "gateway_service_unavailable");
                        log.warn("推送降级（gatewayService 不可用）, roleId: {}, cmdId: {}", roleId, cmdId);
                        return false;
                    }

                    // 构建 GatewayMessage（参照 PlayerActor.flushClientDirty + NetComponent.publish）
                    ChannelId channelId = new ChannelId(session.channelId(), session.gatewayServerId());
                    GatewayMessage.Builder message = GatewayMessage.newBuilder()
                            .setRoleId(roleId)
                            .setCmdId(cmdId)
                            .setChannelId(PbChannelId.newBuilder().setChannelId(channelId.channelId()).setGatewayServerId(channelId.gatewayServerId()).build())
                            .setRouteMeta(RpcRoutes.direct(ServerType.GATEWAY, session.gatewayServerId()).toProto());
                    TransportBody.write(message, payload);

                    gatewayService.asyncMessage(message.build());
                    MetricsManager.increment("session.push.sent");
                    // 下行明细：与 NetComponent.publish 的 [cs-out] 同格式（本组件是绕过 game NetComponent 的唯一下行路径）
                    log.info("[cs-out] 发出消息: cmdId={}, code=0, roleId={}, resp={}", cmdId, roleId, payload);
                    return true;
                })
                .recover(e -> {
                    MetricsManager.increment("session.push.error");
                    log.error("跨服推送异常, roleId: {}, cmdId: {}, error: {}", roleId, cmdId, e.getMessage());
                    return Future.succeededFuture(false);
                });
    }
}
