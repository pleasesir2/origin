package org.playmore.api.verticle.eventbus.event.impl;

import org.playmore.api.verticle.eventbus.event.BroadcastAddress;

/**
 * 广播共享事件（发给所有订阅实例，不归并）。
 * <p>
 * 承接原 {@code GameEvent} 中 {@code uniqueAddress=false} 的框架级广播常量。
 * 不同类型 Verticle 可共订同一事件；按事件名共享全局地址（无实例后缀），一次 publish 全类型命中。
 *
 * @author playmore
 */
public enum ShareEvent implements BroadcastAddress {

    /**
     * 框架启动广播
     */
    SERVER_START,

    /**
     * 停服前全量存档广播
     */
    SAVE_ALL_BEFORE_SHUTDOWN,

    /**
     * 网关下线 —— <b>已退役</b>（docs/refactor/49 D3）：改由 route="ops" 的
     * {@code GatewayOfflineHandler} 进程唯一处理（清理扇出索引 + 分片通知玩家下线）。
     * <b>无订阅者，勿新增使用</b>。枚举保留仅为地址兼容（旧实例滚动升级期广播不落空），一个迭代后删除。
     */
    GATEWAY_SERVER_OFFLINE,
    ;

    @Override
    public boolean hasUniqueAddress() {
        return false;
    }
}
