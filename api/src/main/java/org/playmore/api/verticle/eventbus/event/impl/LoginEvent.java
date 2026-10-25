package org.playmore.api.verticle.eventbus.event.impl;

import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;
import org.playmore.api.verticle.eventbus.event.InternalEntry;

/**
 * LoginActor 域 EventBus 事件（登录域）。
 * <p>
 * 归并入口 = {@link EventBusEntry#LOGIN_INTERNAL_EVENT}，<b>无实例后缀</b>
 * （多实例 LoginActor round-robin，提升登录吞吐）。
 * <p>
 * 承接「无 PlayerActor 上下文」的登录类命令信封（如 begingame），
 * 载荷为 {@code RpcCmdEnvelope}，由 LoginActor 归并 consumer 统一接收后
 * 经 {@code RpcCmdExecutor} 在登录虚拟线程上构造并执行 handler。
 *
 * @author playmore
 */
@InternalEntry("LOGIN_INTERNAL_EVENT")
public enum LoginEvent implements InternalAddress {

    /**
     * 登录命令执行入口（RpcCmdRouter → LoginActor）
     */
    EXC_LOGIN_CMD,
    ;

    @Override
    public Address internalEventAddress() {
        return EventBusEntry.LOGIN_INTERNAL_EVENT;
    }

    @Override
    public boolean hasUniqueAddress() {
        return false;
    }
}
