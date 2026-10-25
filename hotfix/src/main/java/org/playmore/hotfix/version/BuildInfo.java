package org.playmore.hotfix.version;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.InputStream;
import java.net.URL;
import java.util.Enumeration;
import java.util.jar.Attributes;
import java.util.jar.Manifest;

/**
 * 节点 build 指纹（L1 版本守卫，节点级）。
 * <p>
 * 构建期由 {@code git-commit-id-maven-plugin} 把 commit hash + 构建时间写入
 * {@code MANIFEST.MF}（{@code Git-Commit} / {@code Build-Time} 属性），
 * 本类在运行期从 fat jar 的 manifest 读回，格式 {@code {commitShort}-{buildTime}}。
 * <p>
 * 用途：Apply 前的逐节点 build 一致性守卫 + GM 页面展示每台节点跑的版本；
 * 节点启动时经 {@code ServiceMetadataKeys.tag("build")} 注册到 etcd。
 * <p>
 * 可用系统属性 {@code -Dhotfix.build-id=xxx} 强制覆盖（测试/应急用）。
 *
 * @author playmore
 */
public final class BuildInfo {

    private static final Logger logger = LogManager.getLogger("HOTFIX");

    /** MANIFEST.MF 属性名：git commit 短 hash */
    public static final String ATTR_GIT_COMMIT = "Git-Commit";
    /** MANIFEST.MF 属性名：构建时间 */
    public static final String ATTR_BUILD_TIME = "Build-Time";

    private static final String UNKNOWN = "unknown";

    private static volatile String cached;

    private BuildInfo() {
    }

    /**
     * 当前进程的 build 指纹（{@code {commitShort}-{buildTime}}）。
     * <p>
     * 无 manifest 信息（如 IDE 直接运行）时返回 {@code "unknown"}——
     * unknown 之间视为一致（开发环境不拦截），与 unknown 之外的指纹比较则不一致。
     */
    public static String buildId() {
        String v = cached;
        if (v == null) {
            synchronized (BuildInfo.class) {
                v = cached;
                if (v == null) {
                    v = resolve();
                    cached = v;
                }
            }
        }
        return v;
    }

    /** 两个 build 指纹是否一致（unknown 与 unknown 一致，其余严格相等） */
    public static boolean matches(String a, String b) {
        if (a == null || b == null) {
            return false;
        }
        return a.equals(b);
    }

    private static String resolve() {
        String override = System.getProperty("hotfix.build-id");
        if (override != null && !override.isBlank()) {
            return override;
        }
        try {
            ClassLoader cl = BuildInfo.class.getClassLoader();
            Enumeration<URL> urls = cl.getResources("META-INF/MANIFEST.MF");
            while (urls.hasMoreElements()) {
                URL url = urls.nextElement();
                try (InputStream in = url.openStream()) {
                    Manifest manifest = new Manifest(in);
                    Attributes attrs = manifest.getMainAttributes();
                    String commit = attrs.getValue(ATTR_GIT_COMMIT);
                    if (commit == null || commit.isBlank()) {
                        continue;
                    }
                    String buildTime = attrs.getValue(ATTR_BUILD_TIME);
                    String id = commit + (buildTime == null || buildTime.isBlank() ? "" : "-" + buildTime);
                    logger.info("节点 build 指纹: {} (from {})", id, url);
                    return id;
                } catch (Exception ignored) {
                    // 尝试下一个 manifest
                }
            }
        } catch (Exception e) {
            logger.warn("读取 MANIFEST.MF 构建指纹失败: {}", e.toString());
        }
        logger.info("未找到构建指纹（非 fat jar 运行？），buildId=unknown");
        return UNKNOWN;
    }
}
