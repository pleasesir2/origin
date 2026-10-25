package org.playmore.api.handler;


import com.google.protobuf.Any;
import com.google.protobuf.Message;
import lombok.Getter;
import org.playmore.api.exception.GameError;
import org.playmore.common.transport.proto.RpcResponse;

import java.util.Objects;

/**
 * 有返回值的 Handler 基类
 * <p>
 * proto3 版本：不再使用 extensions，业务回包通过 {@link Any} 承载在 RpcRequest.payload 中。
 * <p>
 * 统一使用 {@link org.playmore.common.transport.proto.RpcRequest} 回包，
 * 不再依赖 {@code BasePb.Base} 作为中间层。
 *
 * @param <Result> 业务回包的 Protobuf 消息类型
 * @author zhangpeng
 */
@Getter
public abstract class BaseReturnHandler<Result extends Message>
        extends BaseRpcHandler {

    protected RpcResponse response;
    /**
     * 回包 PB 信息（业务消息体）
     * -- GETTER --
     * 获取回包的业务消息体（用于构建 RpcRequest.payload）
     *
     * @return 业务 Protobuf 消息，通过 Any.pack() 包装后放入 RpcRequest
     */
    protected Result rsPb;

    @Override
    public void action() throws Exception {
        rsPb = response();
    }

    @Override
    protected void onCompletion() {
        // rsPb != null 表示有回包数据，设置成功返回码
        if (Objects.nonNull(rsPb)) {
            if (rsCode == 0) {
                rsCode = GameError.OK.getCode();
            }
            sendMsg();
        }
        super.onCompletion();
    }

    /**
     * 发送回包消息
     */
    public abstract void sendMsg();

    /**
     * 响应结果
     *
     * @return 响应结果 pb
     * @throws Exception 抛错异常
     */
    protected abstract Result response() throws Exception;
}
