package org.playmore.game.scripts.groovy

import org.playmore.api.config.AppContext
import org.playmore.game.domain.logic.shared.PlayerManagerComponent

class HttpTest {
    String online() {
        return AppContext.getBean(PlayerManagerComponent.class).onlineCount()
    }
}
