package org.playmore.api.verticle.eventbus.event.impl;

import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;
import org.playmore.api.verticle.eventbus.event.InternalEntry;

/**
 * Groovy 脚本执行事件。
 * <p>
 * 归并入口 = {@link EventBusEntry#GROOVY_INTERNAL_EVENT}，无实例后缀（多实例 DoGroovyActor round-robin）。
 *
 * @author zhangpeng
 */
@InternalEntry("GROOVY_INTERNAL_EVENT")
public enum GroovyEvent implements InternalAddress {

    NONE,

    /**
     * 执行 groovy脚本
     */
    EXECUTE_GROOVY_SCRIPTS,
    ;

    @Override
    public Address internalEventAddress() {
        return EventBusEntry.GROOVY_INTERNAL_EVENT;
    }

    @Override
    public boolean hasUniqueAddress() {
        return false;
    }
}
