package org.playmore.api.verticle.eventbus.event;

/**
 * 广播共享事件 marker。
 * <p>
 * 实现该接口的枚举 = 「广播」语义：不归并，按事件名共享全局地址（无实例后缀），
 * {@code publish} 给所有订阅实例。不同 Actor 可共订同一 {@code BroadcastAddress} 事件。
 *
 * @author playmore
 */
public interface BroadcastAddress extends Address {
}
