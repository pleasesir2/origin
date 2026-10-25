package org.playmore.common.groovy;

import org.codehaus.groovy.control.CompilerConfiguration;
import org.codehaus.groovy.control.customizers.ASTTransformationCustomizer;
import org.codehaus.groovy.control.customizers.SecureASTCustomizer;
import org.playmore.common.config.AppConfig;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Groovy 编译沙箱配置：远程脚本编译期安全约束 + 循环 checkpoint 插桩。
 * <p>
 * <b>解决的风险</b>：远程 Groovy 执行原先是「无沙箱的任意代码执行」——
 * {@code GroovyClassLoader.parseClass(scriptContent)} 直接编译外部传入的源码，
 * 脚本可自由 {@code System.exit(0)}、读写任意文件、发起网络连接、
 * 反射突破封装，甚至 {@code while(true){}} 烧穿 WORKER 线程。
 * <p>
 * <b>三道防线</b>：
 * <ol>
 *   <li><b>{@link SecureASTCustomizer}（编译期静态拦截）</b>：
 *       黑名单禁止危险包/类的 import 与 receiver 调用，
 *       禁止 {@code System.exit}、{@code Runtime.exec}、文件与反射 API</li>
 *   <li><b>{@link LoopCheckpointTransformer}（编译期插桩）</b>：
 *       所有循环体注入 {@link ScriptExecutionGuard#checkpoint()}，
 *       使死循环脚本可被 deadline 真正中止</li>
 *   <li><b>执行期 deadline</b>：由 {@link GroovyExecutor} 在调用前后
 *       {@code enter/exit}，配合上一条插桩生效</li>
 * </ol>
 * <p>
 * <b>为什么黑名单而非白名单</b>：白名单（{@code setAllowedImports}）更安全，但会
 * 直接掐死既有运维脚本（它们需要访问项目内的业务类，白名单无法穷举）。
 * 因此默认采用黑名单拦截「明确危险」的能力，同时提供
 * {@code groovy.sandbox.mode = strict} 切换到白名单模式供高安全环境使用。
 * <p>
 * <b>配置</b>：
 * <pre>
 * groovy {
 *   remote {
 *     enabled = false            # 远程执行总开关，默认关闭
 *     secret = ""                # 鉴权密钥，enabled=true 时必须非空且 >= 16 字符
 *     allowed-cidrs = "127.0.0.1/32,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16"
 *     timeout-ms = 5000          # 单次脚本执行超时（配合循环插桩生效）
 *   }
 *   sandbox {
 *     enabled = true             # 沙箱开关（关闭仅用于排障，生产必须开启）
 *     mode = "blacklist"         # blacklist（默认）| strict（白名单）
 *     loop-checkpoint = true     # 循环 checkpoint 插桩开关
 *   }
 * }
 * </pre>
 *
 * @author playmore
 */
public final class GroovySandboxConfig {

    /**
     * 禁止 import / 使用的危险包前缀。
     * <p>覆盖：进程控制、文件系统、网络、反射、类加载、脚本引擎嵌套、Unsafe。
     */
    private static final List<String> BLOCKED_PACKAGE_PREFIXES = List.of(
            "java.io",
            "java.nio.file",
            "java.net",
            "java.lang.reflect",
            "java.lang.invoke",
            "javax.script",
            "sun.misc",
            "jdk.internal",
            "java.util.concurrent"
    );

    /**
     * 禁止作为方法调用 receiver 的危险类（全限定名）。
     * <p>
     * {@code System} 被禁是因为 {@code System.exit()} 可直接杀死整个游戏服进程；
     * {@code Runtime}/{@code ProcessBuilder} 可执行任意系统命令；
     * {@code Class}/{@code ClassLoader} 可反射突破前述黑名单。
     */
    private static final List<String> BLOCKED_RECEIVERS = List.of(
            "java.lang.System",
            "java.lang.Runtime",
            "java.lang.ProcessBuilder",
            "java.lang.Class",
            "java.lang.ClassLoader",
            "java.lang.Thread",
            "groovy.lang.GroovyShell",
            "groovy.lang.GroovyClassLoader",
            "java.io.File",
            "java.nio.file.Files",
            "java.nio.file.Paths"
    );

    /**
     * strict 模式下允许的 import（白名单）。
     * <p>仅保留纯计算与集合操作，足够编写数据处理类运维脚本。
     */
    private static final List<String> STRICT_ALLOWED_STAR_IMPORTS = List.of(
            "java.lang",
            "java.util",
            "java.math",
            "java.time"
    );

    private GroovySandboxConfig() {
    }

    /**
     * 构建远程脚本编译配置。
     *
     * @return 已装配沙箱与插桩的 {@link CompilerConfiguration}
     */
    public static CompilerConfiguration buildRemoteConfig() {
        CompilerConfiguration config = new CompilerConfiguration();

        if (sandboxEnabled()) {
            config.addCompilationCustomizers(buildSecureCustomizer());
        }
        if (loopCheckpointEnabled()) {
            // 循环插桩：使死循环脚本可被 deadline 中止
            config.addCompilationCustomizers(
                    new ASTTransformationCustomizer(new LoopCheckpointTransformer()));
        }
        return config;
    }

    /**
     * 构建 {@link SecureASTCustomizer}。
     */
    private static SecureASTCustomizer buildSecureCustomizer() {
        SecureASTCustomizer secure = new SecureASTCustomizer();

        // 统一禁止的高危语法结构
        secure.setIndirectImportCheckEnabled(true);   // 阻止用全限定名绕过 import 检查

        if (isStrictMode()) {
            // 白名单模式：只允许纯计算相关 import
            secure.setAllowedStarImports(STRICT_ALLOWED_STAR_IMPORTS);
            secure.setAllowedImports(Collections.emptyList());
            secure.setAllowedStaticImports(Collections.emptyList());
            secure.setAllowedStaticStarImports(Collections.emptyList());
        } else {
            // 黑名单模式（默认）：拦截明确危险的包与类
            secure.setDisallowedStarImports(BLOCKED_PACKAGE_PREFIXES);
            secure.setDisallowedImports(BLOCKED_RECEIVERS);
            secure.setDisallowedStaticImports(BLOCKED_RECEIVERS);
            secure.setDisallowedStaticStarImports(BLOCKED_RECEIVERS);
        }

        // receiver 黑名单：即使通过某种方式取得了类引用，也禁止在其上调用方法
        secure.setDisallowedReceivers(BLOCKED_RECEIVERS);

        return secure;
    }

    // ==================== 配置读取 ====================

    /** 远程 Groovy 执行是否启用（默认关闭）。 */
    public static boolean remoteEnabled() {
        return getBoolean("groovy.remote.enabled", false);
    }

    /** 远程执行鉴权密钥。 */
    public static String remoteSecret() {
        return getString("groovy.remote.secret", "");
    }

    /** 允许访问远程执行接口的 CIDR 列表（逗号分隔）。 */
    public static List<String> allowedCidrs() {
        String raw = getString("groovy.remote.allowed-cidrs",
                "127.0.0.1/32,::1/128,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16");
        return Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    /** 单次脚本执行超时（毫秒），&lt;=0 表示不限制。 */
    public static long timeoutMillis() {
        return getLong("groovy.remote.timeout-ms", 5000L);
    }

    /** 沙箱是否启用（默认启用）。 */
    public static boolean sandboxEnabled() {
        return getBoolean("groovy.sandbox.enabled", true);
    }

    /** 是否为 strict（白名单）模式。 */
    public static boolean isStrictMode() {
        return "strict".equalsIgnoreCase(getString("groovy.sandbox.mode", "blacklist"));
    }

    /** 循环 checkpoint 插桩是否启用（默认启用）。 */
    public static boolean loopCheckpointEnabled() {
        return getBoolean("groovy.sandbox.loop-checkpoint", true);
    }

    /** 密钥最小长度要求。 */
    public static int minSecretLength() {
        return 16;
    }

    /**
     * 校验远程执行相关配置的自洽性，供启动期调用。
     *
     * @return 校验失败原因；{@code null} 表示通过
     */
    public static String validateRemoteConfig() {
        if (!remoteEnabled()) {
            return null;
        }
        String secret = remoteSecret();
        if (secret == null || secret.isBlank()) {
            return "groovy.remote.enabled=true 但 groovy.remote.secret 为空："
                    + "空密钥等于把任意代码执行接口对外开放，拒绝启动";
        }
        if (secret.length() < minSecretLength()) {
            return "groovy.remote.secret 长度不足 " + minSecretLength()
                    + " 字符（当前 " + secret.length() + "），强度不足";
        }
        if (!sandboxEnabled()) {
            return "groovy.remote.enabled=true 但 groovy.sandbox.enabled=false："
                    + "远程执行必须开启沙箱";
        }
        if (allowedCidrs().isEmpty()) {
            return "groovy.remote.allowed-cidrs 为空：必须限制可访问的来源网段";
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

    private static long getLong(String key, long def) {
        try {
            return AppConfig.getLong(key, def);
        } catch (Throwable t) {
            return def;
        }
    }
}
