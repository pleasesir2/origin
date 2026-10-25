package org.playmore.api.actor;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.verticle.eventbus.event.Address;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Actor 激活器注册表（域入口 Address → {@link ActorActivator}）。
 * <p>
 * key 为 Actor 家族归并入口地址的 {@code name()}（如
 * {@code EventBusEntry.PLAYER_INTERNAL_EVENT} 的 "PLAYER_INTERNAL_EVENT"）——
 * {@code InternalAddress.internalEventAddress()} 返回的正是域归并入口，
 * 业务方调 {@code VertxUtil.sendEventMustDeliver(address, targetId, msg, hints)}
 * 时域名可自动推导，无需显式指定。
 * <p>
 * 启动期注册，之后只读。未注册的域由激活拦截器自动退化为普通投递
 * （gateway/account/chat 的现有行为不变）。
 *
 * @author playmore
 */
public final class ActorActivatorRegistry {

    private static final Logger log = LogManager.getLogger(ActorActivatorRegistry.class);

    private static final Map<String, ActorActivator> ACTIVATORS = new ConcurrentHashMap<>();

    private ActorActivatorRegistry() {
    }

    /**
     * 按域入口地址注册激活器（启动期调用）。
     *
     * @param domainEntry Actor 家族归并入口地址（如 {@code EventBusEntry.PLAYER_INTERNAL_EVENT}）
     * @param activator   激活器实现
     * @throws IllegalStateException 同域重复注册
     */
    public static void register(Address domainEntry, ActorActivator activator) {
        ActorActivator prev = ACTIVATORS.putIfAbsent(domainEntry.name(), activator);
        if (prev != null) {
            throw new IllegalStateException(
                    "重复注册 Actor 激活器, domain: " + domainEntry.name()
                            + ", 已有: " + prev.getClass().getName()
                            + ", 新: " + activator.getClass().getName());
        }
        log.info("注册 Actor 激活器, domain: {}, activator: {}", domainEntry.name(), activator.getClass().getName());
    }

    /**
     * 注销指定域的激活器（停服 / 测试用）。
     *
     * @param domainEntry 域入口地址
     */
    public static void unregister(Address domainEntry) {
        ACTIVATORS.remove(domainEntry.name());
    }

    /**
     * 按域名查找激活器。
     *
     * @param domainName 域入口地址的 {@code name()}
     * @return 激活器；未注册返回 null（调用方按普通投递处理）
     */
    public static ActorActivator lookup(String domainName) {
        return ACTIVATORS.get(domainName);
    }

    /**
     * 按域入口地址查找激活器（便捷重载）。
     *
     * @param domainEntry 域入口地址
     * @return 激活器；未注册返回 null
     */
    public static ActorActivator lookup(Address domainEntry) {
        return ACTIVATORS.get(domainEntry.name());
    }
}
