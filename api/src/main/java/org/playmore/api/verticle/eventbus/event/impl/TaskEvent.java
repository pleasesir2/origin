package org.playmore.api.verticle.eventbus.event.impl;

import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;
import org.playmore.api.verticle.eventbus.event.InternalEntry;

@InternalEntry("PLAYER_INTERNAL_EVENT")
public enum TaskEvent implements InternalAddress {
    TASK_EVENT;


    @Override
    public Address internalEventAddress() {
        return EventBusEntry.PLAYER_INTERNAL_EVENT;
    }
}
