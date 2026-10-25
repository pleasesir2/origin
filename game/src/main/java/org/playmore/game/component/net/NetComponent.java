package org.playmore.game.component.net;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.account.AccountRoleDto;
import org.playmore.api.config.AppContext;
import org.playmore.common.component.AutoBind;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.protocol.ProtocolMessages;
import org.playmore.common.protocol.ProtocolNames;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.transport.proto.BatchGatewayMessage;
import org.playmore.common.transport.proto.DisconnectReason;
import org.playmore.common.transport.proto.DisconnectResult;
import org.playmore.common.transport.proto.GatewayDisconnectRequest;
import org.playmore.common.transport.proto.GatewayDisconnectResponse;
import org.playmore.common.transport.proto.GatewayMessage;
import org.playmore.common.transport.proto.RpcGatewayServiceClient;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.ServerType;
import org.playmore.common.transport.util.ProtoLogSanitizer;


import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 网络组件 —— 负责 Game → Gateway 的消息发送
 * <p>
 * 全链路直传 {@link GatewayMessage}（Protobuf 生成类），语义清晰。
 * <p>
 * 统一使用 {@link GatewayMessage} 承载回包/推送（含 code 返回码），
 * 不再依赖 {@code RpcRequest} 作为回包载体。
 *
 * @author Administrator
 */
@AutoBind
public class NetComponent implements ComponentLifecycle {

    private static final Logger log = LogManager.getLogger(NetComponent.class);


    private static NetComponent component;
    private RpcGatewayServiceClient gatewayService;

    /**
     * 断连请求序号（进程内单调递增；跨重启的精确性由完整 PbChannelId 兜底）
     */
    private static final AtomicLong DISCONNECT_REQUEST_SEQ = new AtomicLong();

    @Override
    public String name() {
        return "net-component";
    }

    @Override
    public void start() {
        gatewayService = AppContext.getBean(RpcGatewayServiceClient.class);
        component = this;
    }

    public static NetComponent getInstance() {
        return component;
    }

    @Override
    public void stop() {
        log.info("[stop] ===================={} 组件停止完成====================", name());
    }

    /**
     * 向指定 Gateway 发送物理断连请求（W2 慢玩家物理断连，发送侧脚手架）
     * <p>
     * 通过 {@code route_meta} 按 {@code channelId.gatewayServerId} DIRECT 路由到目标 Gateway；
     * 全程异步（gRPC 代理在后台完成发送与 ACK 回收），不阻塞调用方线程。
     * <p>
     * 失败/超时只记录指标与日志，不向调用方抛异常——断连是 best-effort 通知，
     * 调用方（后续阶段的 PlayerActor）无论 ACK 结果如何都继续本地逻辑清理。
     *
     * @param roleId     玩家 id（Gateway 侧校验用）
     * @param channelId  完整连接标识（精确断连目标，含 gatewayServerId）
     * @param reason     断连原因码（枚举，禁止自由文本）
     * @param reasonText 可读原因（仅用于日志/观测，可为 null）
     * @return 本次断连请求序号（requestId，供调用方关联 ACK/日志）
     */
    public long disconnectChannel(long roleId, PbChannelId channelId, DisconnectReason reason, String reasonText) {
        long requestId = DISCONNECT_REQUEST_SEQ.incrementAndGet();
        int gatewayId = channelId.getGatewayServerId();

        GatewayDisconnectRequest request = GatewayDisconnectRequest.newBuilder()
                .setRoleId(roleId)
                .setChannelId(channelId)
                .setReason(reason)
                .setReasonText(reasonText != null ? reasonText : "")
                .setRequestId(requestId)
                .setRouteMeta(RpcRoutes.direct(ServerType.GATEWAY, gatewayId).toProto())
                .build();

        MetricsManager.increment("gateway.disconnect.request",
                "reason", reason.name(),
                "gateway", String.valueOf(gatewayId));

        gatewayService.disconnect(request).onComplete(ar -> {
            if (ar.succeeded()) {
                GatewayDisconnectResponse response = ar.result();
                MetricsManager.increment("gateway.disconnect.result",
                        "result", response.getResult().name(),
                        "reason", reason.name(),
                        "gateway", String.valueOf(gatewayId));
                if (response.getResult() != DisconnectResult.DISCONNECT_RESULT_SUCCESS) {
                    log.warn("断连请求未成功关闭连接, roleId: {}, channelId: {}, reason: {}, requestId: {}, result: {}, message: {}",
                            roleId, channelId.getChannelId(), reason, requestId,
                            response.getResult(), response.getMessage());
                } else {
                    log.info("断连请求 ACK, roleId: {}, channelId: {}, reason: {}, requestId: {}, result: {}",
                            roleId, channelId.getChannelId(), reason, requestId, response.getResult());
                }
                return;
            }
            // 发送失败/超时（含目标 Gateway 不可达）：只埋点，不阻塞、不重试，
            // 调用方继续本地清理（W2-2 约定）
            Throwable t = ar.cause();
            String errorMsg = String.valueOf(t.getMessage()).toLowerCase();
            String outcome = t instanceof java.util.concurrent.TimeoutException
                    || errorMsg.contains("timeout") || errorMsg.contains("deadline")
                    ? "timeout" : "error";
            MetricsManager.increment("gateway.disconnect.result",
                    "result", outcome,
                    "reason", reason.name(),
                    "gateway", String.valueOf(gatewayId));
            log.error("断连请求发送失败, roleId: {}, channelId: {}, reason: {}, requestId: {}, outcome: {}, e: {}",
                    roleId, channelId.getChannelId(), reason, requestId, outcome, t);
        });
        return requestId;
    }

    /**
     * 发送网关消息（单条）
     * <p>
     * GatewayMessage 自包含所有回包信息（cmdId + code + payload），
     * 日志追踪直接使用 GatewayMessage 中的 cmdId 和 code 字段。
     *
     * @param hashCode  channelId hashCode（保留参数，便于未来扩展）
     * @param gatewayId 网关服务器 id
     * @param message   GatewayMessage（Protobuf 生成类，含 code 返回码）
     */
    public void publish(long hashCode, int gatewayId, GatewayMessage message) {
        if (Objects.nonNull(message)) {
            // 下行明细：按 cmdId 反解业务 PB 打印脱敏后的消息内容，与 [cs-in] 收到消息 / gRPC 层日志对账
            // （安全审计 issue 3：字节载荷/敏感字段不入日志）
            // INFO 关闭时 parseCsBody 反解 + safeLog 遍历脱敏零执行
            if (log.isInfoEnabled()) {
                log.info("[cs-out] 发出消息: cmdId={}, code={}, roleId={}, resp={}",
                        ProtocolNames.tag(message.getCmdId()), message.getCode(), message.getRoleId(),
                        ProtoLogSanitizer.safeLog(parseCsBody(message)));
            }
        }
        GatewayMessage routed = message.toBuilder()
                .setRouteMeta(RpcRoutes.direct(ServerType.GATEWAY, gatewayId).toProto())
                .build();
        gatewayService.asyncMessage(routed);
    }

    /**
     * 发送网关批量消息
     *
     * @param message   批量回包/推送消息
     * @param gatewayId 网关服务器id
     */
    public void publish(BatchGatewayMessage message, int gatewayId) {
        // INFO 关闭时 parseCsBody 反解 + safeLog 遍历脱敏零执行
        if (log.isInfoEnabled()) {
            log.info("[cs-out] 发出批量消息: cmdId={}, roleId={}, channelCount={}, resp={}",
                    ProtocolNames.tag(message.getCmdId()), message.getRoleId(), message.getChannelListCount(),
                    ProtoLogSanitizer.safeLog(parseCsBody(message)));
        }
        BatchGatewayMessage routed = message.toBuilder()
                .setRouteMeta(RpcRoutes.direct(ServerType.GATEWAY, gatewayId).toProto())
                .build();
        gatewayService.batchAsyncMessage(routed);
    }

    /**
     * 按 cmdId 反解下行消息体为业务 PB（仅日志用）：
     * cmdId 未注册 / 无体 / 解析失败时降级为 null，绝不影响发送链路。
     */
    private static Message parseCsBody(GatewayMessage message) {
        try {
            return parseCsBody(message.getCmdId(), TransportBody.of(message));
        } catch (Exception e) {
            return null;
        }
    }

    private static Message parseCsBody(BatchGatewayMessage message) {
        try {
            // body：原始下行字节（v2 线格式，类型由 cmdId 唯一决定）
            return parseCsBody(message.getCmdId(), TransportBody.of(message));
        } catch (Exception e) {
            return null;
        }
    }

    private static Message parseCsBody(int cmdId, ByteString body) {
        if (body == null || body.isEmpty()) {
            return null;
        }
        try {
            Parser<? extends Message> parser = ProtocolMessages.parser(cmdId);
            return parser == null ? null : parser.parseFrom(body);
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * 发布rpc离线通知
     */
    public void publishRpcOffline(long roleId, long uniqueId, int mapServerId, AccountRoleDto dto) {
        // TODO: 通过集群 EventBus 通知目标服务器玩家离线
    }

    public void publishRpcOnline(long roleId, AccountRoleDto dto) {
        // TODO: 通过集群 EventBus 通知目标服务器玩家上线
    }
}
