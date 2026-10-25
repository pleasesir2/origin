package org.playmore.account.config;

import org.playmore.common.config.AppConfig;

import java.util.Arrays;
import java.util.List;

/**
 * 聊天禁言 GM 接口 account 侧配置（{@code chat.mute-gm.*}，chat-mute 三级缓存）。
 * <p>
 * 与 {@link ChatBlockAdminConfig} 同款自洽性校验风格：
 * 配置不安全时 {@link #validateConfig()} 返回非空原因，
 * {@code ChatMuteRoutes} 据此一律拒绝服务（503）。
 * <p>
 * 使用<b>独立</b>的 {@code chat.mute-gm.secret} 与独立开关，不与 chat.gm/groovy/hotfix 共用。
 *
 * @author playmore
 */
public final class ChatMuteAdminConfig {

    private ChatMuteAdminConfig() {
    }

    /** 禁言 GM HTTP 接口是否启用（默认关闭）。 */
    public static boolean enabled() {
        return getBoolean("chat.mute-gm.enabled", false);
    }

    /** 鉴权密钥（HMAC-SHA256）。 */
    public static String secret() {
        return getString("chat.mute-gm.secret", "");
    }

    /** 允许访问 GM 禁言接口的 CIDR 列表（逗号分隔）。 */
    public static List<String> allowedCidrs() {
        String raw = getString("chat.mute-gm.allowed-cidrs",
                "127.0.0.1/32,::1/128,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16");
        return Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    /** 密钥最小长度要求。 */
    public static int minSecretLength() {
        return 16;
    }

    /**
     * 校验 GM 禁言接口相关配置的自洽性。
     *
     * @return 校验失败原因；{@code null} 表示通过
     */
    public static String validateConfig() {
        if (!enabled()) {
            return null;
        }
        String secret = secret();
        if (secret == null || secret.isBlank()) {
            return "chat.mute-gm.enabled=true 但 chat.mute-gm.secret 为空："
                    + "空密钥等于把 GM 禁言接口对外开放，拒绝服务";
        }
        if (secret.length() < minSecretLength()) {
            return "chat.mute-gm.secret 长度不足 " + minSecretLength()
                    + " 字符（当前 " + secret.length() + "），强度不足";
        }
        if (allowedCidrs().isEmpty()) {
            return "chat.mute-gm.allowed-cidrs 为空：必须限制可访问的来源网段";
        }
        return null;
    }

    // ==================== AppConfig 安全包装（未初始化时回退默认） ====================

    private static boolean getBoolean(String key, boolean def) {
        try {
            return AppConfig.getBoolean(key, def);
        } catch (Throwable t) {
            return def;
        }
    }

    private static String getString(String key, String def) {
        try {
            return AppConfig.getString(key, def);
        } catch (Throwable t) {
            return def;
        }
    }
}
