package org.playmore.common.transport.util;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import org.playmore.common.config.AppConfig;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * proto 消息日志消毒器（安全审计 issue 3：凭据不入日志）。
 * <p>
 * 客户端转发消息的业务体（{@code RpcRequest.body}/{@code payload}）是原始业务 PB
 * 字节（如 BeginGameRq 含登录 token），<b>禁止全文入日志/trace/指标</b>；
 * 传输层框架日志（{@code [grpc-in]} / {@code [grpc-out]}）对账需要的是消息元数据，
 * 本工具把字节载荷脱敏为长度占位符、把敏感字符串字段替换为标记后再输出。
 * <p>
 * 脱敏规则（proto 反射，按字段名，对所有消息类型通用，<b>递归下钻嵌套消息</b>，
 * 如 {@code RpcResponse.rpc_request} 回包嵌套的 {@code RpcRequest.body}）：
 * <ul>
 *   <li>{@code bytes} 字段（名 {@code body}/{@code payload}/{@code content}/{@code bytecode}）
 *       → {@code <redacted:N>}（N 为字节长度）；</li>
 *   <li>名为 {@code token}/{@code password}/{@code secret} 的 {@code string} 字段
 *       → {@code <redacted>}；</li>
 *   <li>消息类型字段：递归脱敏子消息（含 repeated/map 元素）；</li>
 *   <li>其余叶子字段原样保留。</li>
 * </ul>
 * 消毒失败时降级为仅输出类名 + 字节大小，绝不影响业务链路。
 * <p>
 * <b>开关</b>：配置项 {@code transport.log-sanitizer.enabled}（默认 {@code false} = 不脱敏，
 * 日志输出原始消息文本；系统属性 {@code -Dtransport.log-sanitizer.enabled=true} 或
 * {@code transport.conf} 可打开）。⚠️ 关闭状态下 token/body 等敏感字段会全文入日志，
 * 安全审计 issue 3 的约束仅在开关打开时成立；首次访问时读取并缓存，运行期可用
 * {@link #setEnabled(boolean)} 覆盖（测试/GM 动态开关）。
 *
 * @author playmore
 */
public final class ProtoLogSanitizer {

    /**
     * Descriptor →「深层（含全部嵌套）是否含敏感字段」缓存。
     * Descriptor 是生成类持有的进程级单例，可安全作并发 map key；
     * 命中后 {@link #sanitize} 对干净消息零遍历、零 Stream 分配直接返回原实例。
     */
    private static final ConcurrentHashMap<Descriptors.Descriptor, Boolean> DEEP_SENSITIVE = new ConcurrentHashMap<>();

    /** {@code <redacted:N>} 占位 ByteString 缓存，避免重复字符串拼接 + UTF-8 编码 */
    private static final ConcurrentHashMap<Integer, ByteString> REDACTED_BYTES = new ConcurrentHashMap<>();

    /** 脱敏开关配置键（默认 false = 不脱敏） */
    private static final String CONFIG_KEY = "transport.log-sanitizer.enabled";

    /** 脱敏开关：null = 未初始化（首次访问时从 AppConfig 读取并缓存） */
    private static volatile Boolean enabled;

    private ProtoLogSanitizer() {
    }

    /**
     * 脱敏是否启用。首次访问时从配置 {@code transport.log-sanitizer.enabled} 读取（默认 false）并缓存。
     */
    public static boolean isEnabled() {
        Boolean state = enabled;
        if (state == null) {
            state = AppConfig.getBoolean(CONFIG_KEY, false);
            enabled = state;
        }
        return state;
    }

    /**
     * 运行期覆盖脱敏开关（测试 / GM 动态开关）；不改变配置文件的默认值。
     */
    public static void setEnabled(boolean value) {
        enabled = value;
    }

    /**
     * 生成可安全写入日志的消息文本。
     *
     * @param message 任意对象（通常为 proto 消息）；非 proto 消息原样 {@code toString}
     * @return 脱敏后的文本
     */
    public static String safeLog(Object message) {
        if (!(message instanceof Message proto)) {
            return String.valueOf(message);
        }
        if (!isEnabled()) {
            // 开关关闭：不脱敏，原样输出（注意敏感字段全文入日志）
            return proto.toString();
        }
        try {
            return sanitize(proto).toString();
        } catch (Exception e) {
            return proto.getClass().getSimpleName() + "<redacted:" + proto.getSerializedSize() + ">";
        }
    }

    /**
     * 递归脱敏 proto 消息（仅用于日志展示，不回写任何业务状态）。
     * <p>
     * 无敏感字段（含嵌套）时原样返回同一实例（零拷贝快路径）；
     * 有脱敏点时基于 {@code mergeFrom} 复制并只改命中字段，unknown fields 与未命中字段原样保留。
     */
    public static Message sanitize(Message message) {
        if (!isEnabled()) {
            return message;
        }
        Descriptors.Descriptor descriptor = message.getDescriptorForType();
        if (!deepHasSensitive(descriptor)) {
            return message;
        }
        Message.Builder builder = message.newBuilderForType().mergeFrom(message);
        boolean changed = false;
        for (Descriptors.FieldDescriptor field : descriptor.getFields()) {
            if (needsRedaction(field)) {
                changed |= redactField(builder, message, field);
            } else if (field.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE) {
                changed |= sanitizeNestedField(builder, message, field);
            }
        }
        return changed ? builder.build() : message;
    }

    /**
     * 深层敏感判定（含嵌套消息，结果按 Descriptor 缓存）。
     * 递归类型成环时按「环内已扫描」处理，不会死循环。
     */
    private static boolean deepHasSensitive(Descriptors.Descriptor descriptor) {
        Boolean cached = DEEP_SENSITIVE.get(descriptor);
        if (cached != null) {
            return cached;
        }
        Set<Descriptors.Descriptor> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        boolean result = scanDeepSensitive(descriptor, visited);
        DEEP_SENSITIVE.put(descriptor, result);
        return result;
    }

    private static boolean scanDeepSensitive(Descriptors.Descriptor descriptor, Set<Descriptors.Descriptor> visited) {
        if (!visited.add(descriptor)) {
            return false;
        }
        for (Descriptors.FieldDescriptor field : descriptor.getFields()) {
            if (needsRedaction(field)) {
                return true;
            }
            if (field.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE
                    && scanDeepSensitive(field.getMessageType(), visited)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 脱敏单个顶层字段，返回是否实际修改。
     */
    private static boolean redactField(Message.Builder builder, Message message, Descriptors.FieldDescriptor field) {
        if (field.isRepeated()) {
            int count = message.getRepeatedFieldCount(field);
            if (count == 0) {
                return false;
            }
            builder.clearField(field);
            for (int i = 0; i < count; i++) {
                builder.addRepeatedField(field, redactedValue(field, message.getRepeatedField(field, i)));
            }
            return true;
        }
        if (message.hasField(field)) {
            builder.setField(field, redactedValue(field, message.getField(field)));
            return true;
        }
        return false;
    }

    /**
     * 递归脱敏消息类型字段（含 repeated 元素），只替换确实发生脱敏的子消息。
     */
    private static boolean sanitizeNestedField(Message.Builder builder, Message message,
                                               Descriptors.FieldDescriptor field) {
        if (field.isMapField()) {
            // map 元素（entry message）重建：clear + add，绕开 setRepeatedField 对 map 的兼容性疑虑
            int count = message.getRepeatedFieldCount(field);
            List<Message> sanitizedEntries = new ArrayList<>(count);
            boolean changed = false;
            for (int i = 0; i < count; i++) {
                Message original = (Message) message.getRepeatedField(field, i);
                Message sanitized = sanitize(original);
                changed |= sanitized != original;
                sanitizedEntries.add(sanitized);
            }
            if (changed) {
                builder.clearField(field);
                for (Message entry : sanitizedEntries) {
                    builder.addRepeatedField(field, entry);
                }
            }
            return changed;
        }
        if (field.isRepeated()) {
            boolean changed = false;
            int count = message.getRepeatedFieldCount(field);
            for (int i = 0; i < count; i++) {
                Message original = (Message) message.getRepeatedField(field, i);
                Message sanitized = sanitize(original);
                if (sanitized != original) {
                    builder.setRepeatedField(field, i, sanitized);
                    changed = true;
                }
            }
            return changed;
        }
        if (message.hasField(field)) {
            Message original = (Message) message.getField(field);
            Message sanitized = sanitize(original);
            if (sanitized != original) {
                builder.setField(field, sanitized);
                return true;
            }
        }
        return false;
    }

    private static boolean needsRedaction(Descriptors.FieldDescriptor field) {
        String name = field.getName();
        if (field.getType() == Descriptors.FieldDescriptor.Type.BYTES) {
            return name.equals("body") || name.equals("payload")
                    || name.equals("content") || name.equals("bytecode");
        }
        if (field.getType() == Descriptors.FieldDescriptor.Type.STRING) {
            return name.equals("token") || name.equals("password") || name.equals("secret");
        }
        return false;
    }

    private static Object redactedValue(Descriptors.FieldDescriptor field, Object original) {
        if (field.getType() == Descriptors.FieldDescriptor.Type.BYTES && original instanceof ByteString bytes) {
            // 保留长度信息便于对账，但不保留任何内容
            return REDACTED_BYTES.computeIfAbsent(bytes.size(),
                    size -> ByteString.copyFromUtf8("<redacted:" + size + ">"));
        }
        return "<redacted>";
    }
}
