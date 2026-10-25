
package org.playmore.common.config;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigRenderOptions;
import io.vertx.core.json.JsonObject;
import lombok.Getter;
import lombok.extern.log4j.Log4j2;

import java.util.List;

/**
 * 全局配置加载工具（替代 Spring 的 @Value 和 application.yml）
 * <p>
 * 使用 Lightbend Config (HOCON) 格式，支持：
 * - reference.conf（默认配置）
 * - application.conf（用户配置）
 * - 环境 profile 加载（如 application-dev.conf）
 * - 系统属性覆盖（-Dkey=value）
 * </p>
 *
 * @author zhangpeng
 */
@Log4j2
public final class AppConfig {

    @Getter
    private static volatile Config config;

    private AppConfig() {
    }

    /**
     * 初始化配置（不带 profile）
     * 加载顺序：系统属性 > application.conf > reference.conf
     */
    public static void init() {
        config = ConfigFactory.load();
        log.info("配置加载完成（默认）");
    }

    /**
     * 初始化配置（指定 profile）
     * 加载顺序：系统属性 > application-{profile}.conf > application.conf > reference.conf
     *
     * @param profile 环境名称，如 dev, test, release
     */
    public static void init(String profile) {
        if (profile == null || profile.isBlank()) {
            init();
            return;
        }

        // 先加载 profile 配置，再 fallback 到默认配置
        Config profileConfig = ConfigFactory.load("application-" + profile);
        Config defaultConfig = ConfigFactory.load();
        config = profileConfig.withFallback(defaultConfig).resolve();
        log.info("配置加载完成，profile: {}", profile);
    }

    /**
     * 获取字符串配置
     */
    public static String getString(String path) {
        return config.getString(path);
    }

    /**
     * 获取字符串配置，带默认值
     */
    public static String getString(String path, String defaultValue) {
        Config c = config;
        return c != null && c.hasPath(path) ? c.getString(path) : defaultValue;
    }

    /**
     * 获取整数配置
     */
    public static int getInt(String path) {
        return config.getInt(path);
    }

    /**
     * 获取整数配置，带默认值
     */
    public static int getInt(String path, int defaultValue) {
        Config c = config;
        return c != null && c.hasPath(path) ? c.getInt(path) : defaultValue;
    }

    /**
     * 获取长整型配置
     */
    public static long getLong(String path) {
        return config.getLong(path);
    }

    /**
     * 获取长整型配置，带默认值
     */
    public static long getLong(String path, long defaultValue) {
        Config c = config;
        return c != null && c.hasPath(path) ? c.getLong(path) : defaultValue;
    }

    /**
     * 获取布尔配置
     */
    public static boolean getBoolean(String path) {
        return config.getBoolean(path);
    }

    /**
     * 获取布尔配置，带默认值
     */
    public static boolean getBoolean(String path, boolean defaultValue) {
        Config c = config;
        return c != null && c.hasPath(path) ? c.getBoolean(path) : defaultValue;
    }

    /**
     * 获取双精度浮点配置
     */
    public static double getDouble(String path) {
        return config.getDouble(path);
    }

    /**
     * 获取双精度浮点配置，带默认值
     */
    public static double getDouble(String path, double defaultValue) {
        Config c = config;
        return c != null && c.hasPath(path) ? c.getDouble(path) : defaultValue;
    }

    /**
     * 判断配置是否存在
     */
    public static boolean hasPath(String path) {
        Config c = config;
        return c != null && c.hasPath(path);
    }

    /**
     * 获取子配置
     */
    public static Config getSubConfig(String path) {
        return config.getConfig(path);
    }

    /**
     * 获取配置列表（HOCON 数组中的每个元素都是一个 Config 对象）
     * <p>
     * 适用于列表类型的配置，如：
     * <pre>
     * transport.game.nodes = [
     *   { id = 1, host = "127.0.0.1", port = 50051 }
     * ]
     * </pre>
     *
     * @param path 配置路径
     * @return Config 对象列表
     */
    public static List<? extends Config> getConfigList(String path) {
        return config.getConfigList(path);
    }

    /**
     * 获取子配置并转换为 Vert.x JsonObject
     * <p>
     * 适用于需要将 HOCON 配置传递给 Vert.x 组件（如 MongoClient）的场景。
     *
     * @param path 配置路径
     * @return JsonObject 格式的配置
     */
    public static JsonObject getJsonObject(String path) {
        Config subConfig = config.getConfig(path);
        String json = subConfig.root().render(ConfigRenderOptions.concise());
        return new JsonObject(json);
    }
}
