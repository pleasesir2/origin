package org.playmore.game.rpc.handler;

import com.google.protobuf.Message;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.handler.BaseReturnHandler;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.api.util.HandlerUtil;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.GatewayMessage;
import org.playmore.common.util.NumberUtil;
import org.playmore.game.component.net.NetComponent;

import java.util.concurrent.TimeUnit;

/**
 * 网关消息 Handler 基类
 * <p>
 * proto3 + Any 版本：回包通过 {@link GatewayMessage} 直传，业务消息体通过 承载。
 * <p>
 * 统一使用 {@link GatewayMessage} 承载回包（含 code 返回码），
 * 语义清晰：区别于 {@code RpcRequest} 的请求方向。
 *
 * @author Administrator
 */
public abstract class BaseGatewayHandler<Rq extends Message, Result extends Message> extends BaseReturnHandler<Result> {

    private static final Logger log = LogManager.getLogger(BaseGatewayHandler.class);


    public BaseGatewayHandler() {
    }

    @Override
    protected void onCompletion() {
        // rsPb != null 且 rsCode 未设置时，标记为成功
        if (rsPb != null && rsCode == 0) {
            rsCode = org.playmore.api.exception.GameError.OK.getCode();
        }
        // rsCode != 0 表示有回包（成功或错误）
        if (rsCode != 0) {
            long roleId = playerActor == null ? 0 : playerActor.getRoleId();
            long costMills;
            if ((costMills = System.currentTimeMillis() - startTime) >= NumberUtil.HALF_OF_HUNDRED) {
                log.warn("{} roleId:{}, costMills:{}ms", this.getClass(), roleId, costMills);
            }
            sendMsg();
        }
        monitor();
    }

    void monitor() {
        MetricsManager.cachedTimer("game_request_timer", "cmdId", String.valueOf(rqCmd))
                .record(System.currentTimeMillis() - startTime, TimeUnit.MILLISECONDS);
    }

    @Override
    public void sendMsg() {
        var response = createResponse();
        if (response != null) {
            NetComponent.getInstance().publish(
                    packet.getChannelId().getChannelId().hashCode(),
                    packet.getFromServerId(),
                    response);
        }
    }

    /**
    * 构建回包 GatewayMessage（body 承载业务消息体，code 承载返回码）
     * <p>
     * GatewayMessage 自包含所有回包信息（cmdId + code + payload + channelId），
     * 语义清晰：这是 Game → Gateway 方向的回包/推送消息。
     *
     * @return 回包 GatewayMessage，或 null（如果没有响应数据）
     */
    protected GatewayMessage createResponse() {
        if (rsCode == 0) {
            return null;
        }

        long roleId = playerActor == null ? 0 : playerActor.getRoleId();

        GatewayMessage.Builder builder = GatewayMessage.newBuilder()
                .setChannelId(packet.getChannelId())
                .setRoleId(roleId)
                .setCmdId(rsCmd)
                .setCode(rsCode);

        // 如果有业务回包数据，写入 body（v2 线格式）
        if (rsPb != null) {
            TransportBody.write(builder, rsPb);
        }

        return builder.build();
    }

    @Override
    public void handleInvokeThrowable(Throwable t) {
        rsCode = HandlerUtil.resolveErrorCode(t);
    }

    /**
     * 框架已按 rqCmd 绑定解析好的请求 PB（零反射、永不为 null）。
     * <p>
     * 类型安全性由生成期（{@code ProtocolIdCodeGenerator} 泛型一致性校验）+
     * 启动期（{@code AbstractRpcDispatcherComponent#freeze()} 再校验）双重护栏保证。
     */
    @SuppressWarnings("unchecked")
    protected final Rq rq() {
        return (Rq) rqMessage();
    }

    /**
     * 响应结果（带请求参数的出口签名）。编译器强制接收请求 → 漏调/传错/重复解析三类错法消失。
     *
     * @param rq 框架层解析好的请求 PB
     * @return 响应结果 pb
     * @throws Exception 抛错异常
     */
    protected abstract Result response(Rq rq) throws Exception;

    @Override
    protected final Result response() throws Exception {
        return response(rq());
    }
}
