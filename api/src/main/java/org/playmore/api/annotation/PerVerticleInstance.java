package org.playmore.api.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标记类为"按 Verticle 线程分别持有实例"的类型。
 * <p>
 * <b>用途</b>：某些类放在共享作用域包（{@code domain.logic.shared}）供多个 Verticle 复用<b>类定义</b>，
 * 但每个 Verticle 会<b>各自创建自己的实例</b>，实例不跨线程共享。
 * <p>
 * 典型例子：{@code PlayerDataBackupManager}，类定义共用，实例只在所属 Verticle 线程内访问。
 * <p>
 * <b>效果</b>：被本注解标记的类，{@code ScopeIsolationProcessor} 会<b>跳过
 * "共享作用域字段必须 final + 线程安全"的校验</b>，允许持有可变状态（如 {@code long version}、
 * {@code Object[] slots}、{@code HashMap} 等）。
 * <p>
 * <b>前置约束</b>（由开发者保证，Processor 不校验）：
 * <ol>
 *   <li>该类的实例必须只在单个 Verticle 线程内访问，不得跨线程传递</li>
 *   <li>该类不能作为单例注入（否则会跨线程共享破坏语义）</li>
 *   <li>仍须遵守跨作用域 import 规则（共享包仍不能 import 业务包）</li>
 * </ol>
 *
 * @author zhangpeng
 */
@Retention(RetentionPolicy.CLASS)
@Target(ElementType.TYPE)
public @interface PerVerticleInstance {
}
