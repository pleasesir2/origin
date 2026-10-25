package org.playmore.common.config;

import lombok.extern.log4j.Log4j2;
import org.playmore.common.util.Environment;

/**
 * 生产环境安全守卫 —— 在密钥/环境隔离未完成时拒绝带病上线。
 * <p>
 * <b>背景</b>：仓库内的 application.conf 提交了默认 AES secret（token 加解密）、
 * 热更远程密钥等敏感值，且 {@code allow-default-secret = true}、{@code environment = dev/test}
 * 常态化。一旦照抄这份配置以 release 档启动，等于生产环境运行在「仓库公开密钥 + 开发档开关」上。
 * <p>
 * <b>守卫规则</b>（{@code environment = release} 时全部生效，任一命中即抛异常终止启动）：
 * <ol>
 *   <li>{@code security.allow-default-secret = true} —— 明确声明允许默认密钥，生产档不允许；</li>
 *   <li>{@code security.secret} 为空 —— 没有任何密钥；</li>
 *   <li>{@code security.secret} 命中「已提交进仓库的已知默认值」黑名单 —— 换密钥再来。</li>
 * </ol>
 * <b>告警项</b>（不阻断启动，但打 ERROR 提示复核）：开发期专用开关在 release 档仍为开启
 * （热更远程、Groovy 远程、内部鉴权直连、GM 开关等）。
 * <p>
 * <b>密钥注入方式</b>：HOCON 支持 {@code ${?ENV_VAR}} 环境变量替换，生产档配置
 * （application-release.conf）中 secret 一律写作
 * {@code secret = ${?PLAYMORE_SECRET}}，未注入环境变量时解析为空 → 守卫拦截。
 * <p>
 * <b>调用时机</b>：ServerBootstrap 在 AppConfig.init 之后立即调用
 * {@link #verifyProdSafety()}——早于任何组件启动，fail-fast 成本最低。
 *
 * @author playmore
 */
@Log4j2
public final class EnvironmentGuard {

    /**
     * 已提交进仓库的默认密钥黑名单（历史提交值，用于阻止「照抄开发配置上生产」）。
     * 这些值已随仓库公开，不构成新的泄露面。
     */
    private static final String[] KNOWN_COMMITTED_SECRETS = {
            // account.token.secret（账号/网关/游戏三方共享的 AES 密钥）
            "SHJjhZbjp5ZWZW35vWMABJAcZQDLbnCG",
            // hotfix.remote.secret（热更远程通道）
            "qyFiGYv8882iQC1vO4yD0YucxM2ipGe/82gWAmb/470=",
            // groovy.remote.secret（Groovy 远程执行通道）
            "ZOCmGWoHiVPNEKm3FE2ScvmFGla/PD1gubzTIkoADs0=",
            "HMtfMy2n3VbnhzhSJFYf4XnrkTpX",
            "woshiyigemimi"
    };

    /** 生产档必须存在的密钥配置（主密钥；空值即拒绝启动）。 */
    private static final String PRIMARY_SECRET_KEY = "account.token.secret";

    /** 逐一比对的全部密钥配置（缺失/为空跳过，命中黑名单即拒绝启动）。 */
    private static final String[] SECRET_KEYS = {
            "account.token.secret",
            "hotfix.remote.secret",
            "groovy.remote.secret"
    };

    /** release 档下需要复核的开发期开关（key → 描述），开启即打 ERROR。 */
    private static final String[][] DEV_ONLY_TOGGLE_KEYS = {
            {"hotfix.remote.enabled", "热更远程通道（生产应经 CI 发布，不开远程直连）"},
            {"groovy.remote.enabled", "Groovy 远程推送（生产应禁用远程动态代码）"},
            {"account.http.internal.enabled", "内部鉴权直连通道（生产必须走正式鉴权）"},
            {"gm.flag", "GM 模式（生产默认关闭）"},
    };

    private EnvironmentGuard() {
    }

    /**
     * 校验生产环境安全性：非 release 档直接放行；release 档命中硬性规则即抛
     * {@link IllegalStateException} 终止启动。
     */
    public static void verifyProdSafety() {
        String env = currentEnvironment();
        if (!Environment.isRelease(env)) {
            return;
        }

        // ---- 硬性规则：默认密钥不得上生产 ----
        boolean allowDefault = AppConfig.getBoolean("account.token.allow-default-secret", false);
        if (allowDefault) {
            throw new IllegalStateException(String.format(
                    "[EnvironmentGuard] 生产环境禁止 allow-default-secret=true（environment=%s）。"
                            + "请通过环境变量注入真实密钥（application-release.conf: secret = ${?PLAYMORE_SECRET}）", env));
        }
        String secret = AppConfig.getString(PRIMARY_SECRET_KEY, "");
        if (secret == null || secret.isBlank()) {
            throw new IllegalStateException(String.format(
                    "[EnvironmentGuard] 生产环境缺少 %s（environment=%s）。"
                            + "请注入环境变量 PLAYMORE_SECRET 后再启动", PRIMARY_SECRET_KEY, env));
        }
        for (String secretKey : SECRET_KEYS) {
            String value = AppConfig.getString(secretKey, "");
            for (String known : KNOWN_COMMITTED_SECRETS) {
                if (known.equals(value)) {
                    throw new IllegalStateException(String.format(
                            "[EnvironmentGuard] 生产环境仍在使用仓库已提交的默认密钥: %s（environment=%s）。"
                                    + "必须轮换为独立密钥后才能上线", secretKey, env));
                }
            }
        }

        String lockRole = AppConfig.getString("lock.role", "");
        String capMode = AppConfig.getString("lock.capability.mode", "HMAC");
        if ("FULL".equalsIgnoreCase(lockRole) && "HMAC".equalsIgnoreCase(capMode)) {
            String lockSecret = AppConfig.getString("lock.capability.active-secret", "");
            if (lockSecret == null || lockSecret.isBlank()) {
                throw new IllegalStateException(String.format(
                        "[EnvironmentGuard] 生产环境 lock.role=FULL 缺少 lock.capability.active-secret"
                                + "（environment=%s）。请注入 PLAYMORE_LOCK_CAPABILITY_SECRET", env));
            }
        }

        // ---- 告警项：开发期专用开关不应在生产档开启 ----
        for (String[] toggle : DEV_ONLY_TOGGLE_KEYS) {
            if (AppConfig.getBoolean(toggle[0], false)) {
                log.error("[EnvironmentGuard] 生产环境（environment={}）检测到开发期开关 {} = true：{} —— 请立即复核",
                        env, toggle[0], toggle[1]);
            }
        }

        log.info("[EnvironmentGuard] 生产环境安全校验通过（environment={}）", env);
    }

    /**
     * 当前环境档位（供 etcd namespace 隔离等消费方使用）。
     *
     * @return 配置的 environment，缺省 "dev"
     */
    public static String currentEnvironment() {
        try {
            return AppConfig.getString("environment", "dev");
        } catch (Throwable t) {
            return "dev";
        }
    }

    /**
     * 当前环境是否需要注册中心/服务发现层面的隔离（release 与 pre-release 档
     * 追加环境后缀，dev/test 共用默认命名空间避免影响既有部署）。
     */
    public static boolean needsEtcdIsolation() {
        String env = currentEnvironment();
        return Environment.isRelease(env) || "pre-release".equalsIgnoreCase(env);
    }
}
