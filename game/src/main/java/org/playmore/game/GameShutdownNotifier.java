package org.playmore.game;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import org.playmore.api.config.AppContext;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.RpcGatewayServiceClient;
import org.playmore.common.transport.proto.ServerOfflineNotice;
import org.playmore.common.transport.proto.ServerType;

/**
 * 游戏服下线通知器
 * <p>
 * 通过 RpcGatewayServiceClient（Future 契约）广播通知所有网关游戏服即将下线，
 * 网关收到后按 serverId 刷掉全部关联的客户端连接（见
 * {@code GatewayMessageSinkImpl#notifyServerOffline} → {@code disConnectServer}）。
 * <p>
 * 挂载点：{@code GameBootstrap → ServerBootstrap.beforeStopCallback}
 * （GracefulShutdown Phase 2，此时 gRPC/EventBus 全部在线，Phase 2 自带 500ms
 * 异步消息排空窗口；先踢连接再做 Phase 2.5 全量存档，避免关服期间产生新写入）。
 * 与网关侧 {@code GatewayShutdownNotifier} 完全对称。
 *
 * @author zhangpeng
 */
public class GameShutdownNotifier {

    private static final Logger log = LogManager.getLogger(GameShutdownNotifier.class);

    /**
     * 通知所有网关：当前游戏服即将下线
     * <p>
     * fire-and-forget、best-effort：任何异常只记日志，绝不阻塞/破坏关服流程。
     */
    public static void notifyGameOffline() {
        try {
            int serverId = AppConfig.getInt("treasure.game.server.id", 1);
            log.info("通知所有网关游戏服即将下线! serverId: {}", serverId);

            ServerOfflineNotice notice = ServerOfflineNotice.newBuilder()
                    .setServerType(ServerType.GAME)
                    .setServerId(serverId)
                    .setReason("graceful shutdown")
                    .setRouteMeta(RpcRoutes.all(ServerType.GATEWAY).toProto())
                    .build();

            RpcGatewayServiceClient gatewayService = AppContext.getBean(RpcGatewayServiceClient.class);
            gatewayService.notifyServerOffline(notice);
        } catch (Exception ex) {
            log.error("通知网关游戏服下线失败 ", ex);
        }
    }
}
