package org.playmore.chat.scripts.groovy

import org.playmore.api.util.VertxUtil
import org.playmore.api.verticle.eventbus.event.impl.HttpEvent

class Test {
    String doGroovy(String args) {
        return VertxUtil.requestEvent(HttpEvent.SIMPLE_BACK, null)
    }
}
