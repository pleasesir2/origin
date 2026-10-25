package org.playmore.api.handler;

import com.google.protobuf.Message;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.RpcResponse;

/**
 * 异步/RPC Call 回包 Handler 基类。
 * <p>
 * {@code onCompletion()} 将 {@link BaseReturnHandler} 的执行结果经
 * {@link TransportBody#writeResponse} 封进 {@code RpcResponse} 的
 * {@code rpc_request} 载体分支（{@code body} = 响应业务体序列化字节，
 * {@code cmd_id} = 本 handler 的 rsCmd；类型由 cmdId 决定，一次拷贝）。
 *
 * @author playmore
 */
public abstract class BaseFutureHandler<Result extends Message> extends BaseReturnHandler<Result> {

    @Override
    protected void onCompletion() {
        super.onCompletion();
        response = toRpcResponse(this);
    }

    @Override
    public void sendMsg() {
        // do nothing
    }

    private static RpcResponse toRpcResponse(BaseReturnHandler<?> handler) {
        RpcResponse.Builder builder = RpcResponse.newBuilder().setCode(handler.getRsCode());
        Message rsPb = handler.getRsPb();
        if (rsPb != null) {
            TransportBody.writeResponse(builder, handler.rsCmd, rsPb);
        }
        return builder.build();
    }
}
