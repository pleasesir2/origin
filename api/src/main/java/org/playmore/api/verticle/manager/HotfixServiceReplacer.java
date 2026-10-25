package org.playmore.api.verticle.manager;

import org.playmore.common.util.PmFuture;

import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.ExternalSubscribe;
import org.playmore.api.annotation.Subscribe;
import org.playmore.api.config.AppContext;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.api.verticle.eventbus.ExternalEventConsumer;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.*;

/**
 * 子类热更 Service 替换器
 * <p>
 * 作为子类热更后的实例替换入口，负责：
 * <ol>
 *   <li>通过 Javassist 生成的子类 Class 创建新实例</li>
 *   <li>将 Guice 管理的依赖注入到新实例中（通过 Guice.injectMembers）</li>
 *   <li>替换 {@link ExternalEventManager} 中所有引用旧 Service 的 consumer</li>
 *   <li>检测新增的 {@code @ExternalSubscribe} 方法，通过编程式注册 API 动态追加路由</li>
 * </ol>
 * <p>
 * <b>热更替换简化</b>：
 * <ul>
 *   <li>已有方法：只需 replaceInstance()，生成的 Consumer 子类虚方法分派自动生效</li>
 *   <li>新增方法：使用 MethodHandle 版本 Consumer（通过 registerDynamic）</li>
 * </ul>
 *
 * @author playmore
 */
@Log4j2
public class HotfixServiceReplacer {

    /**
     * 执行子类热更 Service 替换（完整流程）
     *
     * @param originalClass 原始 Service 类（如 RoleService.class）
     * @param newSubClass   Javassist 生成的子类 Class
     * @return 替换的 consumer 数量（包括新增注册的）
     * @throws Exception 实例化或注入失败时抛出
     */
    public static int replaceService(Class<?> originalClass, Class<?> newSubClass) throws Exception {
        log.info("开始子类热更替换: {} -> {}", originalClass.getName(), newSubClass.getName());

        // doc/54 §5.5：动态注册前校验同步订阅契约，违规整体失败（旧实例继续服务）
        validateSynchronousReturns(newSubClass);

        Object newInstance = createInstance(newSubClass);
        injectDependencies(newInstance);

        ExternalEventManager manager = AppContext.getBean(ExternalEventManager.class);
        int replacedCount = manager.replaceServiceInstance(originalClass, newInstance);
        int newCount = scanAndRegisterNewMethods(originalClass, newSubClass, newInstance, manager);

        int totalCount = replacedCount + newCount;
        if (totalCount > 0) {
            log.info("子类热更替换完成: {} -> {}, 替换 {} 个 + 新增 {} 个 consumer",
                    originalClass.getSimpleName(), newSubClass.getSimpleName(), replacedCount, newCount);
        } else {
            log.warn("子类热更替换: {} 没有关联的 ExternalEventConsumer，替换无效",
                    originalClass.getSimpleName());
        }

        return totalCount;
    }

    /**
     * 检测新子类中新增的 @ExternalSubscribe 方法，并通过编程式 API 动态注册
     * <p>
     * 从 @ExternalSubscribe.subscribe() 内嵌注解中提取真实事件枚举地址（如 PlayerEvent.XXX），
     * 而非创建 DynamicAddress。这样发送方使用真实事件枚举发送时，归并 consumer 能正确路由到热更新增方法。
     * <p>
     * 使用 MethodHandle 版本 Consumer（通过 registerDynamic），替代旧的 MethodAccess 方式。
     */
    private static int scanAndRegisterNewMethods(Class<?> originalClass, Class<?> newSubClass,
                                                  Object newInstance, ExternalEventManager manager) {
        Set<String> existingMethodNames = new HashSet<>();
        for (Method method : originalClass.getMethods()) {
            if (method.getAnnotation(ExternalSubscribe.class) != null) {
                existingMethodNames.add(method.getName());
            }
        }

        int newCount = 0;

        for (Method method : newSubClass.getDeclaredMethods()) {
            ExternalSubscribe es = method.getAnnotation(ExternalSubscribe.class);
            if (es == null) {
                continue;
            }

            if (existingMethodNames.contains(method.getName())) {
                continue;
            }

            if (method.getParameterCount() != 1) {
                log.error("热更新增方法参数数量不正确（必须为1）: {}.{}()",
                        newSubClass.getSimpleName(), method.getName());
                continue;
            }

            Class<? extends BaseVerticle> verticleClass = es.verticle();

            // 提取事件地址：优先 dynamicEvent（全新事件），否则从 subscribe() 提取已有枚举
            List<Address> eventAddresses;
            String dynamicEvent = es.dynamicEvent();
            if (dynamicEvent != null && !dynamicEvent.isEmpty()) {
                // 全新事件：由声明方 dynamicSemantic 决定归并 or 广播语义（新增方法不一定是归并）
                Address dyn;
                if (es.dynamicSemantic() == ExternalSubscribe.DynamicSemantic.BROADCAST) {
                    // 全新广播事件：无归并入口，publish 到共享地址，每个在线实例注册独立 consumer
                    dyn = Address.DynamicAddress.registerBroadcast("hotfix", dynamicEvent);
                    log.info("热更新增方法使用动态广播事件: {}.{}() -> dynamicEvent={}",
                            newSubClass.getSimpleName(), method.getName(), dyn.name());
                } else {
                    // 全新归并事件：以 verticle 所属域的归并入口构造
                    Address internalEntry = BaseVerticle.internalEventAddressOf(verticleClass);
                    if (internalEntry == null) {
                        log.error("热更新增方法声明了归并 dynamicEvent 但目标 Verticle 无归并入口: {}.{}() -> verticle={}",
                                newSubClass.getSimpleName(), method.getName(), verticleClass.getSimpleName());
                        continue;
                    }
                    dyn = Address.DynamicAddress.registerInternal("hotfix", dynamicEvent, internalEntry);
                    log.info("热更新增方法使用动态归并事件: {}.{}() -> dynamicEvent={}, 归并入口={}",
                            newSubClass.getSimpleName(), method.getName(), dyn.name(), internalEntry.name());
                }
                eventAddresses = List.of(dyn);
            } else {
                // 已有事件：从 @ExternalSubscribe.subscribe() 中提取真实事件枚举地址
                eventAddresses = extractEventAddresses(es);
                if (eventAddresses.isEmpty()) {
                    log.error("热更新增方法 @ExternalSubscribe 未声明任何事件（subscribe/dynamicEvent 均为空）: {}.{}()",
                            newSubClass.getSimpleName(), method.getName());
                    continue;
                }
            }

            int methodRegistered = 0;
            for (Address targetAddress : eventAddresses) {
                Address[] addrArray = new Address[]{targetAddress};

                ExternalEventConsumer.MethodHandleConsumer consumer =
                        ExternalEventConsumer.forMethod(
                                newInstance, newInstance.getClass(), method.getName(),
                                Object.class, addrArray, null);

                // 注册到 ExternalEventManager 的 consumerMap 和 serviceConsumerIndex
                manager.addConsumerDirectly(verticleClass, consumer);
                manager.indexServiceConsumer(
                        manager.findOriginalServiceClass(newInstance.getClass()), consumer);

                // 追加到 Verticle 的路由表（归并 → CLASS_EXTERNAL_ROUTE_REGISTRY，广播 → CLASS_EXTERNAL_BROADCAST_REGISTRY）
                BaseVerticle.appendExternalRoute(verticleClass, consumer);

                methodRegistered++;
                log.info("热更新增方法注册成功: {}.{}() -> verticle={}, address={}({})",
                        newSubClass.getSimpleName(), method.getName(),
                        verticleClass.getSimpleName(), targetAddress.name(),
                        targetAddress instanceof InternalAddress ? "归并" : "广播");
            }

            if (methodRegistered > 0) {
                newCount++;
            }
        }

        if (newCount > 0) {
            log.info("热更新增方法扫描完成: {} 新增 {} 个 @ExternalSubscribe 方法",
                    newSubClass.getSimpleName(), newCount);
        }

        return newCount;
    }

    /**
     * doc/54 §5.5/§5.6：动态注册前运行期校验同步订阅契约——
     * 任何 {@code @ExternalSubscribe} 方法返回 {@code io.vertx.core.Future}
     * 直接抛 {@link IllegalStateException}，热更原子失败（旧实例继续服务）。
     * 与 {@code SubscribeCodegenProcessor#validateSynchronousReturn} 构成「编译期 + 注册期」双防线，
     * 此处兜住绕过编译器的动态注册路径。
     */
    private static void validateSynchronousReturns(Class<?> newSubClass) {
        for (Method method : newSubClass.getMethods()) {
            if (method.getAnnotation(ExternalSubscribe.class) == null) {
                continue;
            }
            if (io.vertx.core.Future.class.isAssignableFrom(method.getReturnType())) {
                throw new IllegalStateException("@ExternalSubscribe 方法必须同步返回（doc/54 §5.6 同步订阅契约）: "
                        + newSubClass.getName() + "#" + method.getName() + " 返回 "
                        + method.getReturnType().getName()
                        + "；虚拟线程模型请用 PmFuture.await()，EVENT_LOOP 模型请用 lockAsync + compose");
            }
        }
    }

    /**
     * 从 @ExternalSubscribe.subscribe() 内嵌 @Subscribe 注解中提取所有事件枚举地址。
     * <p>
     * 遍历 @Subscribe 的所有事件属性（playerEvent、globalEvent、shareEvent 等），
     * 收集其中声明的枚举常量（这些枚举都实现了 Address 接口）。
     *
     * @param es @ExternalSubscribe 注解实例
     * @return 事件地址列表（可能为空）
     */
    private static List<Address> extractEventAddresses(ExternalSubscribe es) {
        List<Address> addresses = new ArrayList<>();
        Subscribe sub = es.subscribe();

        // 遍历 @Subscribe 的所有事件属性，收集枚举值
        collectEnumAddresses(sub.playerEvent(), addresses);
        collectEnumAddresses(sub.globalEvent(), addresses);
        collectEnumAddresses(sub.shareEvent(), addresses);
        collectEnumAddresses(sub.groovyEvent(), addresses);
        collectEnumAddresses(sub.dbEvent(), addresses);
        collectEnumAddresses(sub.gmEvent(), addresses);
        collectEnumAddresses(sub.httpEvent(), addresses);
        collectEnumAddresses(sub.hotfixEvent(), addresses);

        return addresses;
    }

    /**
     * 将枚举数组中的值收集到地址列表（枚举必须实现 Address 接口）
     */
    private static <E extends Enum<E>> void collectEnumAddresses(E[] events, List<Address> addresses) {
        for (E event : events) {
            if (event instanceof Address addr) {
                addresses.add(addr);
            }
        }
    }

    private static Object createInstance(Class<?> newSubClass) throws Exception {
        try {
            Constructor<?> constructor = newSubClass.getDeclaredConstructor();
            constructor.setAccessible(true);
            Object instance = constructor.newInstance();
            log.info("新子类实例创建成功: {}", newSubClass.getName());
            return instance;
        } catch (NoSuchMethodException e) {
            throw new RuntimeException("新子类没有无参构造函数: " + newSubClass.getName(), e);
        }
    }

    private static void injectDependencies(Object instance) {
        if (!AppContext.isInitialized()) {
            log.warn("AppContext 未初始化，跳过依赖注入");
            return;
        }

        try {
            AppContext.getInjector().injectMembers(instance);
            log.info("依赖注入完成: {}", instance.getClass().getName());
        } catch (Exception e) {
            log.warn("依赖注入失败（Service 可能没有 @Inject 字段，可忽略）: {}", e.getMessage());
        }
    }
}
