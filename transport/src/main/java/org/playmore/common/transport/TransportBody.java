package org.playmore.common.transport;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.protobuf.UnsafeByteOperations;
import org.playmore.common.transport.proto.BatchGatewayMessage;
import org.playmore.common.transport.proto.GatewayMessage;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

/**
 * RPC 线格式业务消息体（body）的唯一读写入口。
 * <p>
 * <b>判定规则（架构约定）</b>：信封上带 {@code cmd_id} 的地方，类型由 cmdId 决定，用
 * {@code optional bytes body}；信封上没有 cmdId、类型确实动态的地方
 * （{@code EventBusForwardRq.payload}），才用 {@code google.protobuf.Any}。
 * <p>
 * 2026-10-18 起全服统一 body 模式：旧 {@code Any payload} 字段已从
 * {@code RpcRequest} / {@code GatewayMessage} / {@code BatchGatewayMessage} 删除，
 * {@code RpcResponse} 的 {@code bytes payload} oneof 分支退役——回包统一走
 * {@code rpc_request} 载体分支（{@code body} = 响应业务体序列化字节，
 * {@code cmd_id} = 响应协议号），与本类收口。
 *
 * @author playmore
 */
public final class TransportBody {

    private TransportBody() {
    }

    // ==================== 读 ====================

    /**
     * 取 {@link RpcRequest} 的业务消息体原始字节（永不返回 null；无载荷时返回 {@link ByteString#EMPTY}）。
     */
    public static ByteString of(RpcRequest request) {
        return request != null && request.hasBody() ? request.getBody() : ByteString.EMPTY;
    }

    /**
     * 取 {@link GatewayMessage} 的业务消息体原始字节（永不返回 null；无载荷时返回 {@link ByteString#EMPTY}）。
     */
    public static ByteString of(GatewayMessage message) {
        return message != null && message.hasBody() ? message.getBody() : ByteString.EMPTY;
    }

    /**
     * 取 {@link BatchGatewayMessage} 的业务消息体原始字节（永不返回 null；无载荷时返回 {@link ByteString#EMPTY}）。
     */
    public static ByteString of(BatchGatewayMessage message) {
        return message != null && message.hasBody() ? message.getBody() : ByteString.EMPTY;
    }

    /**
     * 取 {@link RpcResponse} 的响应业务体原始字节（{@code rpc_request} 载体分支的
     * {@code body}；非该分支或无载荷时返回 {@link ByteString#EMPTY}）。
     */
    public static ByteString of(RpcResponse response) {
        return response != null && response.getResultCase() == RpcResponse.ResultCase.RPC_REQUEST
                ? of(response.getRpcRequest())
                : ByteString.EMPTY;
    }

    // ==================== 写 ====================

    /**
     * 向 {@link RpcRequest} 写业务消息体（{@code body}）。
     */
    public static void write(RpcRequest.Builder builder, Message msg) {
        builder.setBody(msg.toByteString());
    }

    /**
     * 向 {@link RpcRequest} 写客户端原始字节（网关入站零拷贝包装）。
     * <p>
     * <b>unsafeWrap 约束</b>：{@code bytes} 必须是本调用方新分配且此后不再写入的数组
     * （网关入站 {@code buffer.getBytes(...)} / 解密后的临时数组满足该约束）；
     * 会被复用或后续还会改写的数组一律走 {@code copyFrom}，不得调本方法。
     */
    public static void writeRaw(RpcRequest.Builder builder, byte[] bytes) {
        builder.setBody(UnsafeByteOperations.unsafeWrap(bytes));
    }

    /**
     * 向 {@link GatewayMessage} 写业务消息体（{@code body}）。
     */
    public static void write(GatewayMessage.Builder builder, Message msg) {
        builder.setBody(msg.toByteString());
    }

    /**
     * 向 {@link BatchGatewayMessage} 写业务消息体（{@code body}）。
     */
    public static void write(BatchGatewayMessage.Builder builder, Message msg) {
        builder.setBody(msg.toByteString());
    }

    /**
     * 把响应业务体封进 {@link RpcResponse}（{@code rpc_request} 载体分支）。
     *
     * @param builder 响应构造器（调用方按需先 setCode/setMessage）
     * @param rsCmd   响应协议号（可传 0：EventBus 直通等无独立响应协议号的场景）
     * @param rsPb    响应业务体
     */
    public static void writeResponse(RpcResponse.Builder builder, int rsCmd, Message rsPb) {
        builder.setRpcRequest(RpcRequest.newBuilder()
                .setCmdId(rsCmd)
                .setBody(rsPb.toByteString()));
    }
}
