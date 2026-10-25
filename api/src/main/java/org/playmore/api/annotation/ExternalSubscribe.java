package org.playmore.api.annotation;


import org.playmore.api.verticle.BaseVerticle;

import java.lang.annotation.*;

/**
 * @author zhangpeng
 * @version 1.0
 * @date 2025-04-26 23:16
 * @description TODO
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.METHOD})
public @interface ExternalSubscribe {

    /**
     * 绑定的verticle模块
     *
     * @return 对应模块的class
     */
    Class<? extends BaseVerticle> verticle();

    /**
     * 订阅的 eventbus 事件（引用已存在的事件枚举）。
     * <p>
     * 用于订阅编译期已定义的枚举事件。若热更需要订阅一个「全新事件」
     * （枚举中不存在的），改用 {@link #dynamicEvent()} 声明。
     *
     * @return 订阅的eventbus事件
     */
    Subscribe subscribe() default @Subscribe;

    /**
     * 全新动态事件名（热更专用）。
     * <p>
     * 由于 Java 枚举运行时不能新增常量，热更子类若要订阅一个「全新事件」，
     * 无法在 {@link #subscribe()} 中引用新枚举值。此时用字符串声明事件名，
     * 框架会根据 {@link #dynamicSemantic()} 构造归并或广播语义的
     * {@code Address.DynamicInternalAddress} / {@code Address.DynamicBroadcastAddress}，
     * 并动态注册。
     * <p>
     * 发送端（同样是热更代码）通过 {@code Address.DynamicAddress.resolve(name)} 取回地址后：
     * <ul>
     *   <li>归并语义：{@code VertxUtil.sendEvent(addr, msg, roleId)}（定向某实例）</li>
     *   <li>广播语义：{@code VertxUtil.publishEvent(addr, msg)}（一对多）</li>
     * </ul>
     * <p>
     * 与 {@link #subscribe()} 互斥：非空时优先使用 dynamicEvent。
     *
     * @return 动态事件名（默认空串表示不使用）
     */
    String dynamicEvent() default "";

    /**
     * 动态事件的语义（仅当 {@link #dynamicEvent()} 非空时生效）。
     * <p>
     * <b>新增方法不一定是归并事件</b>，须由声明方显式选择：
     * <ul>
     *   <li>{@link DynamicSemantic#INTERNAL 归并}（默认）：定向发给某个 Actor 实例
     *       （如玩家/全局/世界域），需 {@link #verticle()} 能推导出归并入口。</li>
     *   <li>{@link DynamicSemantic#BROADCAST 广播}：一对多、不区分实例，每个在线
     *       {@link #verticle()} 实例注册独立 consumer 接收。</li>
     * </ul>
     *
     * @return 动态事件语义（默认归并）
     */
    DynamicSemantic dynamicSemantic() default DynamicSemantic.INTERNAL;

    /**
     * 动态事件语义类型。
     */
    enum DynamicSemantic {
        /** 归并语义：定向投递到目标 Actor 域的归并 consumer（点对点，带实例后缀） */
        INTERNAL,
        /** 广播语义：publish 到共享地址，每个在线实例注册独立 consumer（一对多，无实例后缀） */
        BROADCAST
    }
}
