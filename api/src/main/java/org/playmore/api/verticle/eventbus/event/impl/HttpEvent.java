package org.playmore.api.verticle.eventbus.event.impl;

import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;
import org.playmore.api.verticle.eventbus.event.InternalEntry;

/**
 * Http 相关 Verticle 事件。
 * <p>
 * 归并入口 = {@link EventBusEntry#HTTP_INTERNAL_EVENT}，无实例后缀。
 *
 * @author zhangpeng
 */
@InternalEntry("HTTP_INTERNAL_EVENT")
public enum HttpEvent implements InternalAddress {

    NONE,

    TEST_MYSQL,

    SIMPLE_BACK,

    TEST_SLEEP,
    ;

    @Override
    public Address internalEventAddress() {
        return EventBusEntry.HTTP_INTERNAL_EVENT;
    }

    @Override
    public boolean hasUniqueAddress() {
        return false;
    }
}
