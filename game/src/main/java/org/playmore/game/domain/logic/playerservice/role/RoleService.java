package org.playmore.game.domain.logic.playerservice.role;


import com.google.inject.Singleton;
import com.google.protobuf.MessageLite;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.ExternalSubscribe;
import org.playmore.api.annotation.Subscribe;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.api.verticle.eventbus.event.impl.TaskEvent;
import org.playmore.game.domain.logic.playerservice.PlayerActor;

/**
 * @ClassName RoleService
 * @Description: 类描述
 * @Author: Administrator
 * @CreateDate: 2026/7/16 00:38
 * @UpdateUser: 更新人
 * @UpdateDate: 2026/7/16 00:38
 * @UpdateRemark: 更新的信息
 * @Version: 1.0
 */
@Log4j2
@Singleton
public class RoleService {

    @ExternalSubscribe(verticle = PlayerActor.class, subscribe = @Subscribe(playerEvent = PlayerEvent.DO_SOMETHING))
    public void doSomething(MessageLite msg) {
        PlayerActor playerActor = VertxUtil.actor();
        log.info("uid= {} Doing something...", playerActor.getRoleId());
    }

    @ExternalSubscribe(verticle = PlayerActor.class, subscribe = @Subscribe(taskEvent = TaskEvent.TASK_EVENT))
    public void task(MessageLite msg) {
        PlayerActor playerActor = VertxUtil.actor();
        log.info("uid= {} Doing task...", playerActor.getRoleId());
    }
}
