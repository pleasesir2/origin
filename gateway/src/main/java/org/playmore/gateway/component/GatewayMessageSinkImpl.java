package org.playmore.gateway.component;

import com.google.inject.Inject;
import io.vertx.core.Future;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.config.AppContext;
import org.playmore.api.disruptor.task.impl.AsyncTask;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.GatewayMetric;
import org.playmore.common.protocol.ProtocolNames;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.grpc.GrpcHelper;
import org.playmore.common.transport.grpc.sink.RpcGatewayServiceSink;
import org.playmore.common.transport.proto.*;

import java.util.concurrent.CompletableFuture;

/**
 * {@link RpcGatewayServiceSink} 的 Gateway 侧实现 —— Game → Gateway 回包/推送与断连控制
 * <p>
 * 逻辑与原 {@code GatewayGrpcHandlerRegistrar} / {@code GrpcTransportComponent}
 * 注册的 handler 逐一对应（行为不变）：
 * <ul>
 *   <li>{@link #asyncMessage} —— 单条回包，直接转发给对应玩家连接</li>
 *   <li>{@link #batchAsyncMessage} —— 批量回包，按 channelList 逐连接转发</li>
 *   <li>{@link #disconnect} —— 断连控制：委托 {@link GateNetComponent#handleGatewayDisconnect}，
 *       异步 ACK 经 {@code futureObserver} 桥为 Future；入口异常兜底回
 *       {@code CLOSE_FAILED}，保证调用方不会 hang 住</li>
 *   <li>{@link #notifyServerOffline} —— 服务下线通知：按 serverType+serverId 刷掉全部关联连接</li>
 * </ul>
 * <p>
 * 绑定：{@code GatewayModule.configure() → bind(RpcGatewayServiceSink.class).to(GatewayMessageSinkImpl.class)}
 *
 * @author zhangpeng
 */
@Log4j2
public class GatewayMessageSinkImpl implements RpcGatewayServiceSink {

    private final GateServerComponent gateServerComponent;

    @Inject
    public GatewayMessageSinkImpl(GateServerComponent gateServerComponent) {
        this.gateServerComponent = gateServerComponent;
        // 原 GatewayGrpcHandlerRegistrar.register() 中的初始化动作（幂等字段赋值）：
        // GateNetComponent 延迟装配 gameService / executor 依赖
        gateServerComponent.getGatewayNettyServer().initDependencies();
    }

    @Override
    public void asyncMessage(GatewayMessage message) {
        try {
            gateServerComponent.getGatewayNettyServer().forwardMsg2Player(message);
        } catch (Exception e) {
            log.error("gRPC 异步回包处理异常, roleId: {}, cmdId: {}, e: {}", message.getRoleId(), ProtocolNames.tag(message.getCmdId()), e);
        }
    }

    @Override
    public void batchAsyncMessage(BatchGatewayMessage batchMessage) {
        try {
            if (batchMessage.getChannelListCount() > 0) {
                // body：单份原始下行字节 × channelList 逐连接扇出（v2 线格式，与 GatewayMessage.body 对称）
                for (PbChannelId pbChannelId : batchMessage.getChannelListList()) {
                    GatewayMessage singleMessage = GatewayMessage.newBuilder()
                            .setChannelId(pbChannelId)
                            .setCmdId(batchMessage.getCmdId())
                            .setBody(TransportBody.of(batchMessage))
                            .setRoleId(batchMessage.getRoleId())
                            .build();
                    gateServerComponent.getGatewayNettyServer().forwardMsg2Player(singleMessage);
                }
            }
        } catch (Exception e) {
            log.error("gRPC 批量异步回包处理异常, roleId: {}, cmdId: {}, e: {}", batchMessage.getRoleId(), ProtocolNames.tag(batchMessage.getCmdId()), e);
        }
    }

    @Override
    public Future<GatewayDisconnectResponse> disconnect(GatewayDisconnectRequest request) {
        CompletableFuture<GatewayDisconnectResponse> ack = new CompletableFuture<>();
        try {
            gateServerComponent.getGatewayNettyServer()
                    .handleGatewayDisconnect(request, GrpcHelper.futureObserver(ack));
        } catch (Exception e) {
            log.error("断连控制处理异常, roleId: {}, channelId: {}, requestId: {}, e: {}",
                    request.getRoleId(), request.getChannelId().getChannelId(), request.getRequestId(), e);
            ack.complete(GatewayDisconnectResponse.newBuilder()
                    .setResult(DisconnectResult.DISCONNECT_RESULT_CLOSE_FAILED)
                    .setMessage("internal error: " + e.getMessage())
                    .setRequestId(request.getRequestId())
                    .build());
        }
        return Future.fromCompletionStage(ack);
    }

    @Override
    public void notifyServerOffline(ServerOfflineNotice notice) {
        AppContext.getBean(GateExecutorComponent.class).publishNoOrderReceiveTask(new AsyncTask() {
            @Override
            protected void action() {
                try {
                    if (notice.getServerType() == ServerType.GAME) {
                        int kicked = gateServerComponent.getGatewayNettyServer()
                                .disConnectServer(notice.getServerId(), "游戏服下线: " + notice.getReason());
                        MetricsManager.increment(GatewayMetric.SERVER_OFFLINE_KICKED, kicked,
                                "server_type", notice.getServerType().name(),
                                "server_id", String.valueOf(notice.getServerId()));
                        log.info("收到游戏服下线通知, serverId: {}, reason: {}, 刷掉连接数: {}",
                                notice.getServerId(), notice.getReason(), kicked);
                    } else {
                        // 前向兼容：未知服务类型暂不处理（后续扩展按 serverType 分发）
                        log.warn("收到未知类型的服务下线通知, 忽略: serverType: {}, serverId: {}, reason: {}",
                                notice.getServerType(), notice.getServerId(), notice.getReason());
                    }
                } catch (Exception e) {
                    log.error("服务下线通知处理异常, serverType: {}, serverId: {}, e: {}",
                            notice.getServerType(), notice.getServerId(), e);
                }
            }
        });

    }
}
