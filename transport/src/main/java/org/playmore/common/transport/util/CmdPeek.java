package org.playmore.common.transport.util;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.WireFormat;
import org.playmore.common.constant.SocketStatus;
import org.playmore.common.transport.TransportCmd;
import org.playmore.common.transport.proto.GatewayMessage;
import org.playmore.common.transport.proto.RpcRequest;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * 路由节点轻量字段直读工具（替代整包 {@code RpcRequest.parseFrom}）。
 * <p>
 * 网关 / 代理 / 转发路由节点往往只需要读取 {@code cmd_id}（field 7）与 {@code role_id}（field 1）
 * （以及可选的 {@code close_status} field 5、{@code from_server_id} field 3），
 * 若直接调用 {@code RpcRequest.parseFrom(bytes)}，会对 {@code body}（field 11）、
 * {@code payload}（field 2）、{@code channel_id}（field 4）、{@code route_meta}（field 10）
 * 等全部嵌套消息与字节数组做完整反序列化与对象分配。
 * <p>
 * 本类基于 {@link CodedInputStream} 按 protobuf wire tag 顺序扫描：
 * <ul>
 *   <li>命中目标字段号（varint）时直接读取数值；</li>
 *   <li>遇到 {@code body}/{@code payload}/{@code route_meta} 等 length-delimited 字段时
 *       {@link CodedInputStream#skipField(int)} 直接按长度跳过指针，零对象分配、零字节拷贝；</li>
 *   <li>目标字段全部齐备后立即短路退出循环，无需扫完整个缓冲区。</li>
 * </ul>
 *
 * @author playmore
 */
public final class CmdPeek {

    // ==================== RpcRequest 字段号（与 transport.proto 严格对齐） ====================

    public static final int FIELD_ROLE_ID = RpcRequest.ROLE_ID_FIELD_NUMBER;               // 1 (int64, varint)
    public static final int FIELD_FROM_SERVER_ID = RpcRequest.FROM_SERVER_ID_FIELD_NUMBER; // 3 (int32, varint)
    public static final int FIELD_CLOSE_STATUS = RpcRequest.CLOSE_STATUS_FIELD_NUMBER;     // 5 (int32, varint)
    public static final int FIELD_CMD_ID = RpcRequest.CMD_ID_FIELD_NUMBER;                 // 7 (int32, varint)

    // ==================== Wire Tag 常量（fieldNumber << 3 | WIRETYPE_VARINT(0)） ====================

    private static final int TAG_ROLE_ID = (FIELD_ROLE_ID << 3) | WireFormat.WIRETYPE_VARINT;               // 8
    private static final int TAG_FROM_SERVER_ID = (FIELD_FROM_SERVER_ID << 3) | WireFormat.WIRETYPE_VARINT; // 24
    private static final int TAG_CLOSE_STATUS = (FIELD_CLOSE_STATUS << 3) | WireFormat.WIRETYPE_VARINT;     // 40
    private static final int TAG_CMD_ID = (FIELD_CMD_ID << 3) | WireFormat.WIRETYPE_VARINT;                 // 56

    /**
     *GatewayMessage.cmd_id 字段号（field 4, varint）
     */
    public static final int GW_FIELD_CMD_ID = GatewayMessage.CMD_ID_FIELD_NUMBER;          // 4
    private static final int GW_TAG_CMD_ID = (GW_FIELD_CMD_ID << 3) | WireFormat.WIRETYPE_VARINT;           // 32

    private CmdPeek() {
    }

    /**
     * 路由头直读快照（值类型 record，含归一化后的有效 cmdId）。
     *
     * @param cmdId        原始 cmd_id（field 7）
     * @param roleId       玩家 role_id（field 1）
     * @param closeStatus  连接关闭状态码（field 5）
     * @param fromServerId 来源服 id（field 3）
     */
    public record RouteHeader(int cmdId, long roleId, int closeStatus, int fromServerId) {

        /**
         * 归一化后的有效 cmdId（与 {@code RpcCmdRouter.normalize} 语义对齐）：
         * {@code closeStatus > 0} 时映射为传输控制面命令号，否则返回 {@link #cmdId}。
         */
        public int effectiveCmdId() {
            if (closeStatus <= 0) {
                return cmdId;
            }
            return switch (closeStatus) {
                case SocketStatus.CLIENT_CLOSING -> TransportCmd.CLIENT_CLOSING_NTF;
                case SocketStatus.GATEWAY_SERVER_CLOSING -> TransportCmd.GATEWAY_OFFLINE_NTF;
                default -> 0;
            };
        }
    }

    // ==================== 仅读 cmd_id（最快路径，读到即短路） ====================

    /**
     * 从 {@link RpcRequest} 序列化字节中直读 {@code cmd_id}（field 7），读到立即返回。
     *
     * @param raw RpcRequest protobuf 序列化字节
     * @return cmd_id（未设置或空输入时返回 0）
     * @throws IOException 畸形 protobuf 字节流
     */
    public static int peekCmdId(byte[] raw) throws IOException {
        if (raw == null || raw.length == 0) {
            return 0;
        }
        return peekCmdId(CodedInputStream.newInstance(raw));
    }

    public static int peekCmdId(byte[] raw, int offset, int length) throws IOException {
        if (raw == null || length <= 0) {
            return 0;
        }
        return peekCmdId(CodedInputStream.newInstance(raw, offset, length));
    }

    public static int peekCmdId(ByteString raw) throws IOException {
        if (raw == null || raw.isEmpty()) {
            return 0;
        }
        return peekCmdId(raw.newCodedInput());
    }

    public static int peekCmdId(ByteBuffer raw) throws IOException {
        if (raw == null || !raw.hasRemaining()) {
            return 0;
        }
        return peekCmdId(CodedInputStream.newInstance(raw));
    }

    private static int peekCmdId(CodedInputStream in) throws IOException {
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            if (tag == 0) {
                break;
            }
            if (tag == TAG_CMD_ID) {
                return in.readInt32();
            }
            in.skipField(tag);
        }
        return 0;
    }

    // ==================== 仅读 role_id（读到即短路；proto 默认按字段号升序写出，role_id=1 通常在首字节） ====================

    /**
     * 从 {@link RpcRequest} 序列化字节中直读 {@code role_id}（field 1），读到立即返回。
     */
    public static long peekRoleId(byte[] raw) throws IOException {
        if (raw == null || raw.length == 0) {
            return 0L;
        }
        return peekRoleId(CodedInputStream.newInstance(raw));
    }

    public static long peekRoleId(ByteString raw) throws IOException {
        if (raw == null || raw.isEmpty()) {
            return 0L;
        }
        return peekRoleId(raw.newCodedInput());
    }

    private static long peekRoleId(CodedInputStream in) throws IOException {
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            if (tag == 0) {
                break;
            }
            if (tag == TAG_ROLE_ID) {
                return in.readInt64();
            }
            in.skipField(tag);
        }
        return 0L;
    }

    // ==================== 一次扫描同时提取路由四元组（cmd_id + role_id + close_status + from_server_id） ====================

    /**
     * 单遍扫描提取路由头（{@code role_id} / {@code from_server_id} / {@code close_status} / {@code cmd_id}），
     * 跳过 {@code body}、{@code payload}、{@code channel_id}、{@code route_meta} 等重字段。
     * <p>
     * 当四个路由字段全部读到时立即短路退出，即使包尾还有大块 {@code body}（field 11）也不再触碰。
     */
    public static RouteHeader peekRouteHeader(byte[] raw) throws IOException {
        if (raw == null || raw.length == 0) {
            return new RouteHeader(0, 0L, 0, 0);
        }
        return peekRouteHeader(CodedInputStream.newInstance(raw));
    }

    public static RouteHeader peekRouteHeader(byte[] raw, int offset, int length) throws IOException {
        if (raw == null || length <= 0) {
            return new RouteHeader(0, 0L, 0, 0);
        }
        return peekRouteHeader(CodedInputStream.newInstance(raw, offset, length));
    }

    public static RouteHeader peekRouteHeader(ByteString raw) throws IOException {
        if (raw == null || raw.isEmpty()) {
            return new RouteHeader(0, 0L, 0, 0);
        }
        return peekRouteHeader(raw.newCodedInput());
    }

    public static RouteHeader peekRouteHeader(ByteBuffer raw) throws IOException {
        if (raw == null || !raw.hasRemaining()) {
            return new RouteHeader(0, 0L, 0, 0);
        }
        return peekRouteHeader(CodedInputStream.newInstance(raw));
    }

    private static RouteHeader peekRouteHeader(CodedInputStream in) throws IOException {
        int cmdId = 0;
        long roleId = 0L;
        int closeStatus = 0;
        int fromServerId = 0;
        int mask = 0;

        while (!in.isAtEnd()) {
            int tag = in.readTag();
            if (tag == 0) {
                break;
            }
            switch (tag) {
                case TAG_ROLE_ID -> {
                    roleId = in.readInt64();
                    mask |= 1;
                }
                case TAG_FROM_SERVER_ID -> {
                    fromServerId = in.readInt32();
                    mask |= 2;
                }
                case TAG_CLOSE_STATUS -> {
                    closeStatus = in.readInt32();
                    mask |= 4;
                }
                case TAG_CMD_ID -> {
                    cmdId = in.readInt32();
                    mask |= 8;
                }
                default -> in.skipField(tag);
            }
            if (mask == 0b1111) {
                break;
            }
        }
        return new RouteHeader(cmdId, roleId, closeStatus, fromServerId);
    }

    // ==================== GatewayMessage 直读 ====================

    /**
     * 从 {@link GatewayMessage} 序列化字节中直读 {@code cmd_id}（field 4）与 {@code role_id}（field 1）。
     */
    public static int peekGatewayCmdId(byte[] raw) throws IOException {
        if (raw == null || raw.length == 0) {
            return 0;
        }
        CodedInputStream in = CodedInputStream.newInstance(raw);
        while (!in.isAtEnd()) {
            int tag = in.readTag();
            if (tag == 0) {
                break;
            }
            if (tag == GW_TAG_CMD_ID) {
                return in.readInt32();
            }
            in.skipField(tag);
        }
        return 0;
    }

    // ==================== 已解码实例零反射读取（供 RpcCallRuntime 等替代 Descriptor 反射） ====================

    /**
     * 提取任意传输层消息的 {@code cmd_id}（常见信封走 instanceof 快路径，零反射）。
     *
     * @param message 消息对象
     * @return cmd_id（无 cmd_id 字段或未设置时返回 0）
     */
    public static int cmdIdOf(Object message) {
        return switch (message) {
            case RpcRequest req -> req.getCmdId();
            case GatewayMessage gw -> gw.getCmdId();
            case org.playmore.common.transport.proto.BatchGatewayMessage batch -> batch.getCmdId();
            case org.playmore.common.transport.proto.ChatBroadcastRq chat -> chat.getCmdId();
            // RpcResponse 的 cmd_id 在 rpc_request 载体分支（响应协议号）
            case org.playmore.common.transport.proto.RpcResponse resp
                    when resp.getResultCase() == org.playmore.common.transport.proto.RpcResponse.ResultCase.RPC_REQUEST
                    -> resp.getRpcRequest().getCmdId();
            case null, default -> 0;
        };
    }

    /**
     * 提取任意传输层消息的 {@code role_id}（常见信封走 instanceof 快路径，零反射）。
     */
    public static long roleIdOf(Object message) {
        return switch (message) {
            case RpcRequest req -> req.getRoleId();
            case GatewayMessage gw -> gw.getRoleId();
            case org.playmore.common.transport.proto.BatchGatewayMessage batch -> batch.getRoleId();
            case org.playmore.common.transport.proto.GatewayDisconnectRequest disc -> disc.getRoleId();
            case null, default -> 0L;
        };
    }
}
