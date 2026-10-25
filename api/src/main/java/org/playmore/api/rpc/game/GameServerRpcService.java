package org.playmore.api.rpc.game;

import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

/**
 * Game 服务器 RPC 接口
 * <p>
 * 全链路使用 {@link RpcRequest} / {@link RpcResponse}。
 *
 * @author Administrator
 */
public interface GameServerRpcService {

    /**
     * 推送（fire-and-forget）
     *
     * @param request RPC 请求
     */
    void cast(RpcRequest request);

    /**
     * 调用（需要等待响应）
     *
     * @param request RPC 请求
     * @return RPC 响应
     */
    RpcResponse call(RpcRequest request);
}
