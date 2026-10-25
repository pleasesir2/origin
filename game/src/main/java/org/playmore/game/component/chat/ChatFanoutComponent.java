package org.playmore.game.component.chat;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.game.domain.logic.playerservice.chat.ChatFanoutIndex;

/**
 * 聊天扇出 Lane 生命周期组件（docs/refactor/49 D16）。
 * <p>
 * 改造前：16 条虚拟线程在 {@link ChatFanoutIndex} 构造函数里直接启动，无 stop / drain /
 * 重启保护，Lane 数、容量、批上限硬编码 ⇒ 容器优雅停机会遗留线程并丢弃队列中的消息。
 * <p>
 * 生命周期：{@code start()} 启动 Lane（幂等，配置经 {@link ChatFanoutIndex.LaneConfig#fromAppConfig()}）；
 * {@code beforeStop()} 先停接收（此后 fanout 转 Hint）；{@code stop()} 限时 drain 后 interrupt。
 * <p>
 * 注册顺序：必须在 {@code GameRpcDispatcherComponent} / {@code NetComponent} 之后
 * （依赖路由与 gateway client）—— 见 components.conf 声明顺序。
 *
 * @author playmore
 */
@Log4j2
@AutoBind
@Singleton
public class ChatFanoutComponent implements ComponentLifecycle {

    private final ChatFanoutIndex index;

    @Inject
    public ChatFanoutComponent(ChatFanoutIndex index) {
        this.index = index;
    }

    @Override
    public String name() {
        return "chat-fanout";
    }

    @Override
    public void start() {
        index.startLanes(ChatFanoutIndex.LaneConfig.fromAppConfig());
        log.info("[start] ==================== ChatFanoutComponent 启动完成: {} ====================",
                index.laneConfig());
    }

    @Override
    public void beforeStop() {
        index.stopAccepting();      // 先停接收（此后 fanout 转 Hint），再由 stop() 排空
    }

    @Override
    public void stop() {
        index.stopLanes();
    }
}
