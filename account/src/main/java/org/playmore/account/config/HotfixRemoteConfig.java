package org.playmore.account.config;

import org.playmore.common.config.AppConfig;

import java.util.Arrays;
import java.util.List;

/**
 * Java 热更平台 account 侧配置（{@code hotfix.remote.*}）。
 * <p>
 * 与 {@code GroovySandboxConfig} 同款自洽性校验风格：
 * 配置不安全时 {@link #validateRemoteConfig()} 返回非空原因，
 * {@code HotfixRoutes} 据此一律拒绝服务（503）。
 * <p>
 * 使用<b>独立</b>的 {@code hotfix.remote.secret} 与独立开关，不与 groovy 共用。
 *
 * @author playmore
 */
public final class HotfixRemoteConfig {

    private HotfixRemoteConfig() {
    }

    /** 热更 HTTP 接口是否启用（默认关闭）。 */
    public static boolean remoteEnabled() {
        return getBoolean("hotfix.remote.enabled", false);
    }

    /** 鉴权密钥（HMAC-SHA256）。 */
    public static String remoteSecret() {
        return getString("hotfix.remote.secret", "");
    }

    /** 允许访问热更接口的 CIDR 列表（逗号分隔）。 */
    public static List<String> allowedCidrs() {
        String raw = getString("hotfix.remote.allowed-cidrs",
                "127.0.0.1/32,::1/128,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16");
        return Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    /** 补丁仓库 Mongo 集合名。 */
    public static String repositoryCollection() {
        return getString("hotfix.remote.repository-collection", "hotfix_patch");
    }

    /** 密钥最小长度要求。 */
    public static int minSecretLength() {
        return 16;
    }

    /**
     * 校验热更接口相关配置的自洽性，供启动期调用。
     *
     * @return 校验失败原因；{@code null} 表示通过
     */
    public static String validateRemoteConfig() {
        if (!remoteEnabled()) {
            return null;
        }
        String secret = remoteSecret();
        if (secret == null || secret.isBlank()) {
            return "hotfix.remote.enabled=true 但 hotfix.remote.secret 为空："
                    + "空密钥等于把远程热更接口对外开放，拒绝服务";
        }
        if (secret.length() < minSecretLength()) {
            return "hotfix.remote.secret 长度不足 " + minSecretLength()
                    + " 字符（当前 " + secret.length() + "），强度不足";
        }
        if (allowedCidrs().isEmpty()) {
            return "hotfix.remote.allowed-cidrs 为空：必须限制可访问的来源网段";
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
