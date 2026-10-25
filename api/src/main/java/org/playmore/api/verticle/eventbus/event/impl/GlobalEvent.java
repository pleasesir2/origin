package org.playmore.api.verticle.eventbus.event.impl;

import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;
import org.playmore.api.verticle.eventbus.event.InternalEntry;

/**
 * GlobalVerticle 域 EventBus 事件（单实例全局服务）。
 * <p>
 * 归并入口 = {@link EventBusEntry#GLOBAL_INTERNAL_EVENT}，无实例后缀。
 * <p>
 * 目前暂无常量，作为全局域事件的落点预留（GlobalVerticle 建设完成后按需追加）。
 *
 * @author playmore
 */
@InternalEntry("GLOBAL_INTERNAL_EVENT")
public enum GlobalEvent implements InternalAddress {
    ;

    @Override
    public Address internalEventAddress() {
        return EventBusEntry.GLOBAL_INTERNAL_EVENT;
    }

    @Override
    public boolean hasUniqueAddress() {
        return false;
    }
}
