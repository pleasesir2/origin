package org.playmore.api.handler;

import com.google.protobuf.Message;
import org.playmore.api.util.HandlerUtil;

/**
 * 强类型请求/响应 {@link BaseFutureHandler} 基类（服务端内部 RPC call 统一 Handler 模板）。
 * <p>
 * 请求 PB 由框架层按 {@code cmdId} 绑定 {@code ProtocolMessages.parser(cmdId)} 在 {@code actionBefore()}
 * 中零反射解析并注入 {@link #response(Message)}；响应 PB 由 {@link BaseFutureHandler#onCompletion()}
 * 封装进 {@code RpcResponse.payload}。
 * <p>
 * 泛型实参 {@code <Rq>} 在生成期（{@code ProtocolIdCodeGenerator}）与启动期
 * （{@code AbstractRpcDispatcherComponent#freeze()}）经 {@link HandlerGenerics} 与协议账本双重校验。
 *
 * @param <Rq>     请求 Protobuf 消息类型
 * @param <Result> 响应 Protobuf 消息类型
 * @author playmore
 */
public abstract class BaseTypedFutureHandler<Rq extends Message, Result extends Message>
        extends BaseFutureHandler<Result> {

    @SuppressWarnings("unchecked")
    protected final Rq rq() {
        return (Rq) rqMessage();
    }

    @Override
    protected final Result response() throws Exception {
        return response(rq());
    }

    /**
     * 处理请求并返回强类型响应 PB。
     *
     * @param rq 框架层按 cmdId 解析好的请求 PB（永不为 null）
     * @return 响应 PB
     * @throws Exception 业务或下游异常（由 {@link #handleInvokeThrowable(Throwable)} 统一折算为 rsCode）
     */
    protected abstract Result response(Rq rq) throws Exception;

    @Override
    protected void handleInvokeThrowable(Throwable t) {
        rsCode = HandlerUtil.resolveErrorCode(t);
    }
}
