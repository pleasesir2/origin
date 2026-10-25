package org.playmore.common.component;

import java.lang.annotation.*;

/**
 * 自动绑定注解 —— 标记的类会被 ClassGraph 扫描并自动注册到 Guice 容器
 * <p>
 * 使用示例：
 * <pre>
 *   // 普通单例组件（线程安全的工具/服务/基础设施）
 *   {@literal @}AutoBind
 *   public class LockComponent { ... }
 *
 *   // ComponentLifecycle 组件（也用同一注解绑定为单例，是否启动由 components.conf 决定）
 *   {@literal @}AutoBind
 *   public class NetComponent implements ComponentLifecycle { ... }
 * </pre>
 * <p>
 * ⚠️ 安全守则（Actor 模型兼容）：
 * <ul>
 *   <li>@AutoBind 默认以单例模式绑定，仅用于<b>无可变业务状态</b>的组件</li>
 *   <li>可变业务数据应放在 Actor（Verticle）内部，而非单例组件</li>
 *   <li>跨 Actor 共享的可变数据应使用独立 Verticle + EventBus 消息交互</li>
 * </ul>
 * <p>
 * ⚠️ 生命周期变更（策略 A）：
 * 组件是否参与 {@link ComponentLifecycle} 启停由 {@code components.conf} 配置文件决定，
 * 不再通过注解的 lifecycle 属性控制。原来的 lifecycle 属性已保留但不再生效。
 *
 * @author zhangpeng
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface AutoBind {

    /**
     * @deprecated 已废弃。组件是否启动由 {@code components.conf} 配置文件的顺序决定，
     *             与本属性无关。保留字段仅为兼容旧代码，不再有实际效果。
     */
    @Deprecated
    boolean lifecycle() default false;

    /**
     * 绑定的接口类型
     * <p>
     * 默认 void.class 表示只绑定自身类型。
     * 如果指定了接口类型，将同时绑定 接口 → 实现类 的映射（例如 Service → ServiceImpl）。
     */
    Class<?> bindTo() default void.class;
}
