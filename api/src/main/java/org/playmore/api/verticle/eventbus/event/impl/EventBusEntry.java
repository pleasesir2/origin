package org.playmore.api.verticle.eventbus.event.impl;

import org.playmore.api.verticle.eventbus.event.Address;

/**
 * 各 Actor / Verticle 域的 EventBus 归并入口地址。
 * <p>
 * 这些是「归并 consumer 注册地址」，不是业务事件，故不实现
 * {@link org.playmore.api.verticle.eventbus.event.InternalAddress} marker。
 * <p>
 * 发送 {@link org.playmore.api.verticle.eventbus.event.InternalAddress} 事件时，
 * 框架取该事件的 {@code internalEventAddress()} 作为归并入口，并在其后拼接实例后缀：
 * <ul>
 *   <li>{@link #PLAYER_INTERNAL_EVENT}：PlayerActor，后缀 = roleId</li>
 *   <li>{@link #GLOBAL_INTERNAL_EVENT}：GlobalVerticle，无后缀（单实例）</li>
 *   <li>{@link #DB_INTERNAL_EVENT}：MongoDbActor，无后缀（多实例 round-robin）</li>
 *   <li>{@link #GROOVY_INTERNAL_EVENT}：DoGroovyActor，无后缀（多实例 round-robin）</li>
 *   <li>{@link #HTTP_INTERNAL_EVENT}：Http 相关 Verticle，无后缀</li>
 *   <li>{@link #LOGIN_INTERNAL_EVENT}：LoginActor，无后缀（多实例 round-robin）</li>
 *   <li>{@link #CHAT_INTERNAL_EVENT}：ChatDataActor，无后缀（单实例）</li>
 * </ul>
 * @author playmore
 */
public enum EventBusEntry implements Address {

    /** PlayerActor 归并入口（后缀 = roleId） */
    PLAYER_INTERNAL_EVENT,

    /** GlobalVerticle 归并入口（无后缀，单实例） */
    GLOBAL_INTERNAL_EVENT,

    /** MongoDbActor 归并入口（无后缀，多实例 round-robin） */
    DB_INTERNAL_EVENT,

    /** DoGroovyActor 归并入口（无后缀，多实例 round-robin） */
    GROOVY_INTERNAL_EVENT,

    /** Http 相关 Verticle 归并入口（无后缀） */
    HTTP_INTERNAL_EVENT,

    /** LoginActor 归并入口（无后缀，多实例 round-robin） */
    LOGIN_INTERNAL_EVENT,

    /** ChatDataActor 归并入口（无后缀，单实例） */
    CHAT_INTERNAL_EVENT,

    /** HotfixActor 归并入口（无后缀，单实例，引擎内部有全局串行锁） */
    HOTFIX_INTERNAL_EVENT,
    ;
}
