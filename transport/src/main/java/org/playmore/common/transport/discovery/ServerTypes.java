package org.playmore.common.transport.discovery;

import org.playmore.common.transport.proto.ServerType;

import java.util.Arrays;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * {@link ServerType} 与字符串配置值之间的规范化转换（fail-fast）。
 * <p>
 * 四元组路由的第一维统一使用 proto 枚举 {@link ServerType}，字符串只允许出现在两个边界：
 * <ul>
 *   <li><b>配置边界</b>：{@code application.conf / transport.conf} 中的
 *       {@code transport.server-type}、consumer 的 {@code provider(s)} —— 加载时经
 *       {@link #fromConfig(String)} 解析，非法值立即抛异常（启动期暴露拼写错误）；</li>
 *   <li><b>注册边界</b>：etcd key 路径段（小写枚举名）—— 经 {@link #toEtcdName(ServerType)}
 *       写入、{@link #fromConfig(String)} 读回。</li>
 * </ul>
 * 业务代码中不应再出现 {@code "game"}/{@code "chat"} 之类的散写字面量。
 *
 * @author zhangpeng
 */
public final class ServerTypes {

    private ServerTypes() {
    }

    /**
     * 配置字符串 → 枚举（大小写不敏感，fail-fast）
     *
     * @param name 配置值（如 "game"、"GAME"）
     * @return 对应枚举（{@code SERVER_TYPE_UNSPECIFIED} 视为非法输入）
     * @throws IllegalArgumentException name 为空或不是合法服务类型
     */
    public static ServerType fromConfig(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("服务类型为空, 合法值: " + validValues());
        }
        String normalized = name.trim().toUpperCase(Locale.ROOT);
        try {
            ServerType type = ServerType.valueOf(normalized);
            if (type == ServerType.SERVER_TYPE_UNSPECIFIED || type == ServerType.UNRECOGNIZED) {
                throw new IllegalArgumentException("非法服务类型: " + name + ", 合法值: " + validValues());
            }
            return type;
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("非法服务类型: " + name + ", 合法值: " + validValues(), e);
        }
    }

    /**
     * 枚举 → etcd key 路径段 / 配置规范形式（小写枚举短名，如 GAME → "game"）
     */
    public static String toEtcdName(ServerType type) {
        if (type == null || type == ServerType.SERVER_TYPE_UNSPECIFIED || type == ServerType.UNRECOGNIZED) {
            throw new IllegalArgumentException("非法服务类型: " + type);
        }
        return type.name().toLowerCase(Locale.ROOT);
    }

    /**
     * 合法值列表（用于错误提示）
     */
    public static String validValues() {
        return Arrays.stream(ServerType.values())
                .filter(t -> t != ServerType.SERVER_TYPE_UNSPECIFIED && t != ServerType.UNRECOGNIZED)
                .map(ServerTypes::toEtcdName)
                .collect(Collectors.joining(", "));
    }
}
