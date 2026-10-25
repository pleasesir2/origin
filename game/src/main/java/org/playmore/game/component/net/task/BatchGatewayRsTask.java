package org.playmore.game.component.net.task;

import org.playmore.api.config.AppContext;
import org.playmore.api.disruptor.task.impl.AsyncTask;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.BatchGatewayMessage;
import org.playmore.common.transport.proto.RpcGatewayServiceClient;
import org.playmore.common.transport.proto.ServerType;

/**
 * 批量网关回包任务
 * <p>
 * 全链路直传 {@link BatchGatewayMessage}（Protobuf 生成类），语义清晰。
 *
 * @author Administrator
 */
public class BatchGatewayRsTask extends AsyncTask {

    private final int gatewayId;
    private final BatchGatewayMessage msg;

    public BatchGatewayRsTask(int gatewayId, BatchGatewayMessage msg) {
        super(System.currentTimeMillis());
        this.gatewayId = gatewayId;
        this.msg = msg;
    }

    @Override
    protected void actionBefore(Object... args) {
    }

    @Override
    protected void onCompletion() {
    }

    @Override
    protected void action() throws Exception {
        BatchGatewayMessage routed = msg.toBuilder()
                .setRouteMeta(RpcRoutes.direct(ServerType.GATEWAY, gatewayId).toProto())
                .build();
        AppContext.getBean(RpcGatewayServiceClient.class)
                .batchAsyncMessage(routed);
    }
}
