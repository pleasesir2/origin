package org.playmore.gateway.bootstrap;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import org.playmore.api.config.AppContext;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.RpcGameServiceClient;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.ServerType;
import org.playmore.gateway.component.GateServerComponent;
import org.playmore.common.constant.SocketStatus;

/**
 * 网关下线通知器
 * 通过 RpcGameServiceClient（Future 契约）代理广播通知所有游戏服网关下线
 *
 * @author zhangpeng
 */
public class GatewayShutdownNotifier {

    private static final Logger log = LogManager.getLogger(GatewayShutdownNotifier.class);


    /**
     * 通知所有游戏服：当前网关即将下线
     */
    public static void notifyGatewayOffline() {
        try {
            GateServerComponent gatewayServer = AppContext.getBean(GateServerComponent.class);
            log.info("通知游戏服务网关服务下线! gatewayId: {}", gatewayServer.getGatewayId());

            RpcRequest request = RpcRequest.newBuilder()
                    .setFromServerId(gatewayServer.getGatewayId())
                    .setCloseStatus(SocketStatus.GATEWAY_SERVER_CLOSING)
                    .setRouteMeta(RpcRoutes.all(ServerType.GAME).toProto())
                    .build();

            RpcGameServiceClient gameService = AppContext.getBean(RpcGameServiceClient.class);
            gameService.cast(request);
        } catch (Exception ex) {
            log.error("通知游戏服网关下线失败 ", ex);
        }
    }
}
