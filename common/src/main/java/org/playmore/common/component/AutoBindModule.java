package org.playmore.common.component;

import com.google.inject.AbstractModule;
import com.google.inject.Singleton;
import io.github.classgraph.ClassGraph;
import io.github.classgraph.ClassInfo;
import io.github.classgraph.ScanResult;
import lombok.extern.log4j.Log4j2;

import java.util.ArrayList;
import java.util.List;

/**
 * 自动绑定模块 —— 扫描 @AutoBind 注解的类并自动注册到 Guice 容器
 * <p>
 * 替代手动在 Module 中逐个 bind() 的笨重方式。
 * 使用 ClassGraph 库进行高性能 classpath 扫描。
 * <p>
 * 使用方式：
 * <pre>
 *   Injector injector = Guice.createInjector(
 *       new AutoBindModule("org.playmore.game", "org.playmore.api"),
 *       new GameCustomModule()  // 只保留 @Provides 等特殊绑定
 *   );
 * </pre>
 * <p>
 * <b>行为说明</b>：
 * <ul>
 *   <li>@AutoBind 默认将类绑定为 Guice 单例（不再自动加入 ComponentLifecycle Multibinder，
 *       组件是否启动由 {@code components.conf} 决定）</li>
 *   <li>如果指定了 bindTo，同时绑定 接口 → 实现</li>
 * </ul>
 *
 * @author zhangpeng
 */
@Log4j2
public class AutoBindModule extends AbstractModule {

    private final String[] scanPackages;

    /**
     * @param scanPackages 需要扫描的包路径（支持多个）
     */
    public AutoBindModule(String... scanPackages) {
        this.scanPackages = scanPackages;
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    protected void configure() {
        List<Class<?>> boundClasses = new ArrayList<>();

        try (ScanResult scanResult = new ClassGraph()
                .acceptPackages(scanPackages)
                .enableAnnotationInfo()
                .enableClassInfo()
                .scan()) {

            for (ClassInfo classInfo : scanResult.getClassesWithAnnotation(AutoBind.class)) {
                Class<?> clazz = classInfo.loadClass();
                AutoBind annotation = clazz.getAnnotation(AutoBind.class);

                if (annotation == null) {
                    continue;
                }

                // 1. 绑定自身为单例
                bind(clazz).in(Singleton.class);

                // 2. 如果指定了 bindTo 接口，绑定 接口 → 实现
                Class<?> bindToInterface = annotation.bindTo();
                if (bindToInterface != void.class) {
                    bind((Class) bindToInterface).to((Class) clazz).in(Singleton.class);
                }

                boundClasses.add(clazz);
            }
        }

        if (!boundClasses.isEmpty()) {
            log.info("AutoBind 扫描完成，共注册 {} 个组件: {}", boundClasses.size(),
                    boundClasses.stream().map(Class::getSimpleName).toList());
        }
    }
}
