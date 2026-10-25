package org.playmore.api.verticle.eventbus.event.impl;

import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;
import org.playmore.api.verticle.eventbus.event.InternalEntry;

/**
 * Chat 数据域事件（{@code ChatArchiveActor} —— 归档链路，docs/refactor/44 §7.4）。
 * <p>
 * 旧路径事件（TEST / ROOM_GET / MSG_APPEND）随「有状态 ChatDataComponent 双写模型」退役
 * （§2.4-改动 4）：热态真相源已迁 Redis（Stream + Lua），Mongo 只剩归档消费者。
 * <p>
 * 归并入口 = {@link EventBusEntry#CHAT_INTERNAL_EVENT}，<b>无实例后缀</b>（ChatArchiveActor 单实例）。
 * 消费侧用 {@code @Subscribe(chatEvent = ChatEvent.XXX)} 声明处理方法，
 * 由编译期生成的 {@code ChatArchiveActor$$SubscribeDispatcher} 在归并 consumer 内 O(1) 分发。
 *
 * @author playmore
 */
@InternalEntry("CHAT_INTERNAL_EVENT")
public enum ChatEvent implements InternalAddress {

    NONE,

    /** 归档积压观测：返回 JsonObject（lag 条数 / enabled 状态），供 GM / 巡检调用 */
    ARCHIVE_STATUS,

    /**
     * 优雅停服排空：同步消费 {@code chat:arch} 直至清空（上限轮次保护），
     * 返回 JsonObject（drained 条数）——ChatDataComponent 停止时调用，
     * 保证停服后 Mongo 数据完整（备份/迁移窗口干净）。
     */
    ARCHIVE_DRAIN,
    ;

    @Override
    public Address internalEventAddress() {
        return EventBusEntry.CHAT_INTERNAL_EVENT;
    }

    @Override
    public boolean hasUniqueAddress() {
        // 单实例 Actor，无实例后缀
        return false;
    }
}
