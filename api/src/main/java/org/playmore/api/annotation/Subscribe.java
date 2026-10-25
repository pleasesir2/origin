package org.playmore.api.annotation;


import org.playmore.api.verticle.eventbus.event.impl.*;

import java.lang.annotation.*;

/**
 * EventBus 事件订阅注解。
 * <p>
 * 事件属性按 Actor / Verticle 域收敛，语义完全由所选枚举的 marker 类型决定：
 * <ul>
 *   <li>实现 {@code InternalAddress} 的枚举（{@link PlayerEvent} / {@link GlobalEvent} /
 *       {@link DatabaseEvent} / {@link GroovyEvent} / {@link HttpEvent}）→ 归并 + dispatch() 分发</li>
 *   <li>实现 {@code BroadcastAddress} 的枚举（{@link ShareEvent}）→ 广播，每实例独立 consumer</li>
 * </ul>
 * 不再有 {@code uniqueAddress} 布尔——「选枚举 = 声明语义」。
 *
 * @author zhangpeng
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.METHOD})
public @interface Subscribe {

    /**
     * 玩家域事件（PlayerActor）
     */
    PlayerEvent[] playerEvent() default {};

    /**
     * 全局域事件（GlobalVerticle）
     */
    GlobalEvent[] globalEvent() default {};

    /**
     * 广播共享事件
     */
    ShareEvent[] shareEvent() default {};

    /**
     * groovy 脚本事件
     */
    GroovyEvent[] groovyEvent() default {};

    /**
     * 数据库事件
     */
    DatabaseEvent[] dbEvent() default {};

    /**
     * gm 事件
     */
    GmEvent[] gmEvent() default {};

    /**
     * http 事件
     */
    HttpEvent[] httpEvent() default {};

    /**
     * chat 数据域事件（ChatDataActor）
     */
    ChatEvent[] chatEvent() default {};

    TaskEvent[] taskEvent() default {};

    /**
     * 登录域事件（LoginActor）
     */
    LoginEvent[] loginEvent() default {};

    /**
     * Java 热更平台事件（HotfixActor）
     */
    HotfixEvent[] hotfixEvent() default {};

}
