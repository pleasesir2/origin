package org.playmore.common.component;

import com.google.inject.Injector;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigParseOptions;
import lombok.extern.log4j.Log4j2;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 组件管理器 —— 配置驱动的可插拔组件加载器
 * <p>
 * 从 {@code components.conf} 文件读取组件类清单，通过 Guice Injector 实例化，
 * 按配置顺序 start，停服时按逆序 stop，实现「加/删配置一行 = 加/删一个组件」。
 * <p>
 * 配置文件格式（HOCON）：
 * <pre>
 * components = [
 *   {
 *     class = "org.playmore.game.component.net.NetComponent"
 *     enabled = true      # 可选，默认 true
 *   }
 *   { class = "org.playmore.game.component.backup.DataBackupComponent" }
 *   { class = "org.playmore.common.component.GrpcTransportComponent" }
 * ]
 * </pre>
 * <p>
 * 与 {@link org.playmore.common.config.AppConfig} 独立：
 * <ul>
 *   <li>components.conf 只描述「装配」信息，避免混入 application.conf</li>
 *   <li>支持 profile：优先加载 components-{profile}.conf，回退 components.conf</li>
 * </ul>
 *
 * @author zhangpeng
 */
@Log4j2
public class ComponentManager {

    private static final String DEFAULT_RESOURCE = "components.conf";
    private static final String COMPONENTS_KEY = "components";

    /**
     * 已按配置顺序启动的组件（供 GracefulShutdown 逆序停止）
     */
    private final List<ComponentLifecycle> startedComponents = new ArrayList<>();

    private final Injector injector;

    public ComponentManager(Injector injector) {
        this.injector = injector;
    }

    /**
     * 加载并启动所有组件（默认从 components.conf 读取，支持 profile 覆盖）
     *
     * @param profile 环境标识，如 "dev"、"release"；为 null 或空则不使用 profile
     */
    public void loadAndStart(String profile) {
        Config config = loadConfig(profile);
        List<? extends Config> entries = config.hasPath(COMPONENTS_KEY)
                ? config.getConfigList(COMPONENTS_KEY)
                : Collections.emptyList();

        if (entries.isEmpty()) {
            log.warn("[ComponentManager] 未在 components.conf 中找到任何组件声明，跳过启动");
            return;
        }

        log.info("[ComponentManager] 开始按配置顺序启动 {} 个组件...", entries.size());

        for (Config entry : entries) {
            String className = entry.getString("class");
            boolean enabled = !entry.hasPath("enabled") || entry.getBoolean("enabled");
            if (!enabled) {
                log.info("[ComponentManager] 跳过已禁用组件: {}", className);
                continue;
            }

            ComponentLifecycle component = instantiate(className);

            try {
                log.info("[ComponentManager] 启动组件: {}", component.name());
                component.start();
                startedComponents.add(component);
            } catch (Exception e) {
                log.error("[ComponentManager] 启动组件失败: {}, e: ", component.name(), e);
                throw new RuntimeException("启动组件失败: " + component.name(), e);
            }
        }

        // 所有组件 start 完成后，统一执行 afterStart
        // fail-fast：afterStart 承担启动期校验（如路由注册完整性），异常必须中断启动，
        // 否则校验形同虚设（静默跳过的失败模式同 B0）
        for (ComponentLifecycle component : startedComponents) {
            try {
                component.afterStart();
            } catch (Exception e) {
                log.error("[ComponentManager] afterStart 异常: {}, e: {}", component.name(), e);
                throw new RuntimeException("组件 afterStart 失败: " + component.name(), e);
            }
        }

        // 所有组件 afterStart 完成（含 etcd 对外注册 readiness 就绪）后，触发后台 onReady 钩子
        for (ComponentLifecycle component : startedComponents) {
            try {
                component.onReady();
            } catch (Exception e) {
                log.warn("[ComponentManager] onReady 异常（不中断已就绪服务）: {}, e: {}",
                        component.name(), e.getMessage(), e);
            }
        }

        log.info("[ComponentManager] 所有组件启动完成，共 {} 个", startedComponents.size());
    }

    /**
     * 加载配置文件：优先 components-{profile}.conf，回退 components.conf
     */
    private Config loadConfig(String profile) {
        ConfigParseOptions options = ConfigParseOptions.defaults().setAllowMissing(true);

        if (profile != null && !profile.isBlank()) {
            Config profileConfig = ConfigFactory.parseResources("components-" + profile + ".conf", options);
            Config defaultConfig = ConfigFactory.parseResources(DEFAULT_RESOURCE, options);
            Config merged = profileConfig.withFallback(defaultConfig).resolve();
            log.info("[ComponentManager] 加载组件配置完成，profile: {}", profile);
            return merged;
        }

        Config config = ConfigFactory.parseResources(DEFAULT_RESOURCE, options).resolve();
        log.info("[ComponentManager] 加载组件配置完成: {}", DEFAULT_RESOURCE);
        return config;
    }

    /**
     * 反射加载类并通过 Guice 获取单例实例
     * <p>
     * <b>fail-fast</b>：组件清单里写了名字就必须存在且实现 {@link ComponentLifecycle}。
     * 静默跳过是比崩溃更坏的失败模式（B0：类名写错导致整条 cmd 分发链失效却无任何告警）。
     *
     * @throws IllegalStateException 类不存在或未实现 {@link ComponentLifecycle}
     */
    private ComponentLifecycle instantiate(String className) {
        final Class<?> clazz;
        try {
            clazz = Class.forName(className);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("[ComponentManager] 组件类不存在: " + className, e);
        }
        if (!ComponentLifecycle.class.isAssignableFrom(clazz)) {
            throw new IllegalStateException("[ComponentManager] 类 " + className + " 未实现 ComponentLifecycle 接口");
        }
        @SuppressWarnings("unchecked")
        Class<? extends ComponentLifecycle> componentClass = (Class<? extends ComponentLifecycle>) clazz;
        return injector.getInstance(componentClass);
    }

    /**
     * 返回已按启动顺序排列的组件列表（GracefulShutdown 会按此顺序逆序 stop）
     */
    public List<ComponentLifecycle> getStartedComponents() {
        return Collections.unmodifiableList(startedComponents);
    }
}
