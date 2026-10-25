package org.playmore.api.verticle.eventbus.event.impl;

import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;
import org.playmore.api.verticle.eventbus.event.InternalEntry;

/**
 * PlayerActor 域 EventBus 事件（承接原 {@code GameEvent} 的玩家域常量）。
 * <p>
 * 归并入口 = {@link EventBusEntry#PLAYER_INTERNAL_EVENT}，实例后缀 = roleId。
 * <p>
 * <b>全部事件均走归并入口</b>：包括 {@code EXC_PLAYER_EVENT}（客户端业务入口）/
 * {@code CLIENT_DISCONNECT} / {@code SAVE_AND_ACK} 在内的所有常量，
 * 发送侧一律走 {@code VertxUtil.sendEvent(event, msg, roleId)} /
 * {@code VertxUtil.futureRequestEvent(event, msg, roleId)}（归并入口 + {@code eventAddress} header），
 * 消费侧由 {@code BaseVerticle} 注册的归并 consumer 统一接收，
 * 再由编译期生成的 {@code $$SubscribeDispatcher} 的 switch 分发到 {@code @Subscribe} 方法。
 * <p>
 * <b>禁止</b>用 {@code VertxUtil.buildAddress(event, roleId)} 手拼收发地址 —— 归并模型下
 * 事件专用地址上没有 consumer，手拼地址发送只会得到 {@code NO_HANDLERS}（B2 的教训）。
 *
 * @author playmore
 */
@InternalEntry("PLAYER_INTERNAL_EVENT")
public enum PlayerEvent implements InternalAddress {

    /**
     * 客户端业务入口（RpcCmdRouter → PlayerActor，经归并入口分发）
     */
    EXC_PLAYER_EVENT,

    /**
     * 客户端断线（经归并入口分发）
     */
    CLIENT_DISCONNECT,

    /**
     * 停服 ACK 存档（request-reply，经归并入口分发）
     */
    SAVE_AND_ACK,

    /**
     * 跨天处理
     */
    ROLE_ACROSS_DAY,

    /**
     * 配置重载
     */
    ROLE_CONFIG_RELOAD,

    /**
     * 玩家登出
     */
    ROLE_LOG_OUT,

    /**
     * 停服踢下线
     */
    TICK_ONLINE_BY_STOP,

    /**
     * 获取玩家详情
     */
    GET_PLAYER_DETAIL,

    /**
     * 获取玩家详情 pb
     */
    GET_PLAYER_DETAIL_PB,

    /**
     * 同步玩家 pb
     */
    SYNC_PLAYER_PB,

    /**
     * 测试占位（@ExternalSubscribe 示例）
     */
    DO_SOMETHING,

    /**
     * 补齐玩家激活上下文。仅「已在内存但未在线」使用（Actor 已部署，须在其线程内改连接标识）。
     * 冷部署 / 创角在 deployVerticle 前直写，不走本事件。
     */
    APPLY_ACTIVATE_CONTEXT,
    ;

    @Override
    public Address internalEventAddress() {
        return EventBusEntry.PLAYER_INTERNAL_EVENT;
    }
}
