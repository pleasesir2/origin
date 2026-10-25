package org.playmore.api.verticle.eventbus;

import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.manager.ExternalEventManager;

/**
 * @Subscribe / @ExternalSubscribe 编译期统一分发器接口。
 * <p>
 * 注解处理器为每个包含 @Subscribe 或 @ExternalSubscribe 方法的 Verticle 子类生成一个实现此接口的 Dispatcher，
 * 通过 Class.forName 命名约定（{ClassName}$$SubscribeDispatcher）加载，缓存后零反射。
 * <p>
 * 合并了两种注解的路由：dispatch() 中通过 switch 直接方法调用，
 * @ExternalSubscribe 通过 static volatile Service 字段直接调用（无 HashMap）。
 *
 * @author playmore
 */
public interface SubscribeDispatcher {

    /**
     * 编译期生成的静态路由分发（@Subscribe + @ExternalSubscribe，uniqueAddress=true）。
     * <p>
     * 内部实现为 switch 直接方法调用，零反射零 HashMap。
     *
     * @param self    Verticle 实例（this）
     * @param address 事件地址（Address 枚举）
     * @param payload 消息体
     * @return 方法执行结果，或 RouteMiss.MISSING 表示未命中
     */
    Object dispatch(Object self, Address address, Object payload);

    /**
     * 编译期生成的广播事件注册（@Subscribe + @ExternalSubscribe，uniqueAddress=false）。
     * <p>
     * 内部实现为 self.register(address, name, self::method) 或 fieldRef::method，
     * 只捕获 self 或 Service 字段引用（1个引用），比 MethodAccess.invoke 更省内存。
     *
     * @param self Verticle 实例（this）
     */
    void registerBroadcast(Object self);

    /**
     * 初始化 @ExternalSubscribe 的 Service 引用并注册 consumer 到 ExternalEventManager。
     * <p>
     * 由 BaseVerticle.registerExternal() 在每个实例启动时调用。
     * 实现内部通过幂等检查保证 static 字段设置和 consumer 注册只执行一次（类级别）。
     * <p>
     * 无 @ExternalSubscribe 的 Verticle 生成空方法。
     *
     * @param self    Verticle 实例（this）
     * @param manager ExternalEventManager 实例
     */
    default void registerExternal(Object self, ExternalEventManager manager) {
        // 默认无操作（无 @ExternalSubscribe 的 Verticle 使用此默认实现）
    }

    /**
     * 本 Verticle 的内部归并入口地址（{@code InternalAddress} 事件所属域）。
     * <p>
     * 约束：一个 Verticle 最多归属 1 个内部域。生成器对该 Verticle 所有 InternalAddress
     * 事件的 {@code internalEventAddress()} 去重，去重后恒为 1 个，否则编译期报错。
     * <p>
     * 无 InternalAddress 事件（仅广播 / 无 @Subscribe）的 Verticle 返回 {@code null}，
     * BaseVerticle 据此判断是否注册归并 consumer。
     *
     * @return 归并入口地址，无内部域时返回 null
     */
    default Address internalEventAddress() {
        return null;
    }

    /**
     * 本 Verticle 处理的全部事件地址（@Subscribe + @ExternalSubscribe，归并 + 广播）。
     * <p>
     * 供 BaseVerticle 构建 {@code Address.name() → Address} 反向映射缓存，
     * 用于归并 consumer 从 header 还原事件枚举。
     *
     * @return 处理的事件地址列表（去重）
     */
    default java.util.List<Address> handledAddresses() {
        return java.util.List.of();
    }
}
