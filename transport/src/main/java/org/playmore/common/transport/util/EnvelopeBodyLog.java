package org.playmore.common.transport.util;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import org.playmore.common.protocol.ProtocolMessages;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.BatchGatewayMessage;
import org.playmore.common.transport.proto.ChatBroadcastRq;
import org.playmore.common.transport.proto.GatewayMessage;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

import java.util.concurrent.ConcurrentHashMap;

/**
 * 信封类消息日志解码器：把信封里的 {@code body}（bytes，业务 PB 序列化字节，
 * 类型由 {@code cmd_id} 唯一决定）按 {@link ProtocolMessages} 反解成业务消息结构体，
 * 再交 {@link ProtoLogSanitizer#safeLog} 输出。
 * <p>
 * <b>解决的问题</b>：信封日志（{@code [grpc-in]} / {@code [grpc-out]}）打印的是
 * {@code RpcRequest} / {@code RpcResponse} / {@code GatewayMessage} 等信封本身，
 * {@code body} 字段是 {@code bytes}，proto {@code toString} 输出八进制转义二进制串，
 * 日志不可读。本工具按 cmdId 反解业务体后打印 {@code XxxRq { ... } / XxxRs { ... }} 结构体。
 * <p>
 * <b>性能</b>（仅日志路径执行，调用点必须由 {@code log.isInfoEnabled()} 守卫）：
 * <ul>
 *   <li>信封识别零反射：per-class 访问器缓存（{@link #ACCESSORS}），每个信封类首次
 *       访问经 {@link #resolveAccessor} 的 instanceof 链解析一次，此后
 *       {@code ConcurrentHashMap.get} 一次命中直接调 lambda（monomorphic 调用点，
 *       JIT 可内联）；</li>
 *   <li>cmdId → Parser 走 {@link ProtocolMessages#parser} 生成期 switch
 *       （tableswitch，零反射零 Map 查找）；</li>
 *   <li>反解失败（坏包 / 未注册 cmdId / 空体）降级为信封原样打印，绝不抛出影响业务链路。</li>
 * </ul>
 * <p>
 * <b>扩展</b>：新增一种信封消息 = 在 {@link #resolveAccessor} 加一行 instanceof 分支
 * + 一个静态 decode 方法，缓存自动生效，调用点零改动。
 * <p>
 * <b>安全</b>：反解出的业务体仍走 {@link ProtoLogSanitizer#safeLog} 脱敏
 * （token/password/secret 等敏感字段在开关打开时替换为 {@code <redacted>}）；
 * 旧版 {@code Any payload} 线格式不在本工具范围（业务侧已由
 * {@code TransportBody} 统一收口到 {@code body}）。
 *
 * @author playmore
 */
public final class EnvelopeBodyLog {

    /**
     * 非信封消息的访问器哨兵：命中后直接退回 {@link ProtoLogSanitizer#safeLog}，
     * 避免每个非信封类重复走 instanceof 链。
     */
    private static final EnvelopeAccessor NONE = envelope -> null;

    /**
     * 信封类 → 访问器缓存。Descriptor / 生成类是进程级单例，可安全作并发 map key；
     * 访问器是无状态方法引用，缓存后等价于按类分派的 monomorphic 调用。
     */
    private static final ConcurrentHashMap<Class<?>, EnvelopeAccessor> ACCESSORS = new ConcurrentHashMap<>();

    /**
     * 信封访问器：从信封实例提取 {@code (cmd_id, body)} 并反解业务消息。
     * <p>
     * 返回 {@code null} 表示「无需 / 无法反解」（非信封、无体、cmdId 未注册、坏包），
     * 调用方降级为信封原样打印。
     */
    @FunctionalInterface
    private interface EnvelopeAccessor {
        Message decode(Message envelope);
    }

    private EnvelopeBodyLog() {
    }

    /**
     * 生成可安全写入日志的消息文本：信封 → 反解业务体打印；非信封 / 无体 / 解不开 →
     * 退回 {@link ProtoLogSanitizer#safeLog} 原样（含脱敏）输出。
     * <p>
     * 仅应在 {@code log.isInfoEnabled()} 守卫的日志分支调用（内部有解析开销）。
     *
     * @param message 任意对象（通常为 proto 消息）
     * @return 脱敏后的可读文本
     */
    public static String safeLog(Object message) {
        if (!(message instanceof Message proto)) {
            return String.valueOf(message);
        }
        // computeIfAbsent 对已缓存类是单次 get（JDK 内部仍有 box 检查），
        // 先 get 快路径再兜底，稳态零 lambda 分配
        EnvelopeAccessor accessor = ACCESSORS.get(proto.getClass());
        if (accessor == null) {
            accessor = ACCESSORS.computeIfAbsent(proto.getClass(), EnvelopeBodyLog::resolveAccessor);
        }
        if (accessor == NONE) {
            return ProtoLogSanitizer.safeLog(proto);
        }
        Message body;
        try {
            body = accessor.decode(proto);
        } catch (RuntimeException e) {
            body = null;
        }
        return body == null ? ProtoLogSanitizer.safeLog(proto) : ProtoLogSanitizer.safeLog(body);
    }

    /**
     * 信封家族注册点（唯一扩展点）：新增信封消息在此加一行 instanceof 分支。
     * 按「子类 / 代理类也能命中」用 {@code isAssignableFrom} 匹配，
     * 结果按具体类缓存，匹配成本每类只付一次。
     */
    private static EnvelopeAccessor resolveAccessor(Class<?> type) {
        if (RpcRequest.class.isAssignableFrom(type)) {
            return EnvelopeBodyLog::decodeRpcRequest;
        }
        if (RpcResponse.class.isAssignableFrom(type)) {
            return EnvelopeBodyLog::decodeRpcResponse;
        }
        if (GatewayMessage.class.isAssignableFrom(type)) {
            return EnvelopeBodyLog::decodeGatewayMessage;
        }
        if (BatchGatewayMessage.class.isAssignableFrom(type)) {
            return EnvelopeBodyLog::decodeBatchGatewayMessage;
        }
        return NONE;
    }

    private static Message decodeRpcRequest(Message envelope) {
        RpcRequest req = (RpcRequest) envelope;
        return decode(req.getCmdId(), TransportBody.of(req));
    }

    /**
     * {@code RpcResponse} 的业务体在 oneof 分支 {@code rpc_request}（RPC 请求回包：
     * 复用 RpcRequest 作载体，{@code body} = 响应消息序列化字节，{@code cmd_id} = 响应协议号）。
     * 其余分支（text / int / bool）无需或无法按 cmdId 反解，原样打印。
     */
    private static Message decodeRpcResponse(Message envelope) {
        RpcResponse resp = (RpcResponse) envelope;
        if (resp.getResultCase() != RpcResponse.ResultCase.RPC_REQUEST) {
            return null;
        }
        RpcRequest req = resp.getRpcRequest();
        return decode(req.getCmdId(), TransportBody.of(req));
    }

    private static Message decodeGatewayMessage(Message envelope) {
        GatewayMessage gw = (GatewayMessage) envelope;
        return decode(gw.getCmdId(), TransportBody.of(gw));
    }

    /**
     * {@code BatchGatewayMessage} 的业务体在 v2 {@code body} 字段
     * （单份 body × channelList 扇出；空体 → 返回 null 降级）。
     */
    private static Message decodeBatchGatewayMessage(Message envelope) {
        BatchGatewayMessage batch = (BatchGatewayMessage) envelope;
        return decode(batch.getCmdId(), TransportBody.of(batch));
    }

    /**
     * {@code ChatBroadcastRq}（chat → game 广播信封）：{@code body} = 已序列化下行体
     * （game 零解码直通），类型由信封内 {@code cmd_id} 决定（如 6306 ChatMsgNtf）。
     */
    private static Message decodeChatBroadcast(Message envelope) {
        ChatBroadcastRq rq = (ChatBroadcastRq) envelope;
        return decode(rq.getCmdId(), rq.getBody());
    }

    /**
     * 按 cmdId 反解业务体。cmdId 未注册 / 无体 / 坏包一律返回 {@code null}
     * （调用方降级为信封原样打印），绝不抛出。
     */
    private static Message decode(int cmdId, ByteString body) {
        if (cmdId == 0 || body.isEmpty()) {
            return null;
        }
        Parser<? extends Message> parser = ProtocolMessages.parser(cmdId);
        if (parser == null) {
            return null;
        }
        try {
            return parser.parseFrom(body);
        } catch (InvalidProtocolBufferException e) {
            return null;
        }
    }
}