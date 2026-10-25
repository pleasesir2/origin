package org.playmore.api.verticle.eventbus.event;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 声明 {@link InternalAddress} 枚举所属的归并入口地址。
 * <p>
 * 标注在实现 {@link InternalAddress} 的枚举类上，value 为 {@code EventBusEntry} 常量名
 * （如 {@code "PLAYER_INTERNAL_EVENT"}），供编译期 {@code SubscribeCodegenProcessor}
 * 判定同一个 Verticle 订阅的多个内部事件枚举是否归并到同一个域入口。
 * <p>
 * <b>为什么需要此注解</b>：{@code SubscribeCodegenProcessor} 需要知道每个 {@link InternalAddress}
 * 枚举的 {@code internalEventAddress()} 指向哪个 {@code EventBusEntry} 常量，以判断是否跨域。
 * 但该方法体在跨模块编译时无法通过 Trees API 解析（classpath 上的 .class 没有 AST），
 * 因此需要此注解显式声明，保证跨模块场景下编译期检查的可靠性。
 * <p>
 * <b>注意</b>：此注解的 {@code value} 必须与枚举的 {@code internalEventAddress()} 返回值
 * 对应的 {@code EventBusEntry} 常量名保持一致，否则编译期检查会产生误判。
 *
 * @author playmore
 */
@Retention(RetentionPolicy.CLASS)
@Target(ElementType.TYPE)
public @interface InternalEntry {

    /**
     * 归并入口地址的 {@code EventBusEntry} 常量名（如 {@code "PLAYER_INTERNAL_EVENT"}）。
     */
    String value();
}
