package org.playmore.api.config;

import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import lombok.Getter;

import java.lang.annotation.Annotation;
import java.util.*;

/**
 * 全局 DI 容器上下文（使用 Google Guice 替代 Spring ApplicationContext）
 * <p>
 * 保持 API 接口不变，对调用方透明。
 * 内部从 Spring ApplicationContext 切换为 Guice Injector。
 * </p>
 *
 * @author zhangpeng
 * @version 2.0
 */
public class AppContext {

    @Getter
    private static volatile Injector injector;

    /**
     * 初始化 Guice 容器
     *
     * @param injector Guice Injector 实例
     */
    public static void init(Injector injector) {
        AppContext.injector = injector;
    }

    /**
     * 获取容器中的 bean 实例
     *
     * @param clazz 要获取的 bean 的类型
     * @param <T>   要获取的 bean 的类型
     * @return 容器中的 bean
     */
    public static <T> T getBean(Class<T> clazz) {
        return injector.getInstance(clazz);
    }

    /**
     * 根据类型和注解限定符获取 bean
     *
     * @param clazz      要获取的 bean 的类型
     * @param annotation 注解限定符
     * @param <T>        要获取的 bean 的类型
     * @return 容器中的 bean
     */
    public static <T> T getBean(Class<T> clazz, Class<? extends Annotation> annotation) {
        return injector.getInstance(Key.get(clazz, annotation));
    }

    /**
     * 根据名字和类型获取容器中的 bean（兼容旧 API）
     *
     * @param name 要获取的 bean 的名字（Guice 中使用 @Named 注解匹配）
     * @param type 要获取的 bean 的类型
     * @param <T>  要获取的 bean 的类型
     * @return 容器中的 bean
     */
    public static <T> Optional<T> getBean(String name, Class<T> type) {
        if (injector == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(injector.getInstance(Key.get(type, com.google.inject.name.Names.named(name))));
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    /**
     * 获取某个类型的所有绑定实例（替代 Spring 的 getBeansOfType）
     * <p>
     * Guice 没有直接的 getBeansOfType，通过遍历所有 Binding 实现。
     * </p>
     *
     * @param type 要查找的类型
     * @param <T>  类型泛型
     * @return 所有匹配的实例，key 为类名
     */
    @SuppressWarnings("unchecked")
    public static <T> Map<String, T> getBeansOfType(Class<T> type) {
        if (injector == null) {
            return Collections.emptyMap();
        }
        Map<String, T> result = new LinkedHashMap<>();
        injector.getAllBindings().forEach((key, binding) -> {
            Class<?> rawType = key.getTypeLiteral().getRawType();
            if (type.isAssignableFrom(rawType)) {
                try {
                    T instance = (T) injector.getInstance(key);
                    result.put(rawType.getSimpleName(), instance);
                } catch (Exception ignored) {
                    // 跳过无法实例化的绑定
                }
            }
        });
        return result;
    }

    /**
     * 判断容器是否已初始化
     */
    public static boolean isInitialized() {
        return injector != null;
    }
}
