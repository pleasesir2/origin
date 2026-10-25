package org.playmore.api.config;

/**
 * Bean 注册器（已移除 Spring ImportBeanDefinitionRegistrar 依赖）
 * <p>
 * 在 Guice 环境下，Bean 绑定在各模块的 Guice Module 中完成。
 * 此类保留以兼容引用，但不再有实际功能。
 * </p>
 *
 * @author Administrator
 */
public class PlayerMoreBeanRegistrar {
    // Guice 环境下不再需要此类，Bean 绑定由各模块 Module 完成
}
