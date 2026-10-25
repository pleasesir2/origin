package org.playmore.api.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标记注解：启用 PlayMore 框架功能
 * <p>
 * 已移除 Spring @Import 依赖，改为标记注解。
 * Guice 模块绑定在各模块的 Module 类中完成。
 * </p>
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
public @interface EnablePlayerMore {
}
