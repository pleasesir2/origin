package org.playmore.api.verticle.manager;


import lombok.extern.log4j.Log4j2;
import org.playmore.api.config.AppContext;
import org.playmore.api.config.BaseGmCmdProcessor;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.api.verticle.eventbus.ExternalEventConsumer;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.common.component.AutoBind;
import org.playmore.common.util.CheckNull;

import java.lang.reflect.Method;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;


/**
 * 外部事件管理器（编译期代码生成版本）
 * <p>
 * 支持运行时热更替换 Service 实例：
 * <ul>
 *   <li>子类热更后，通过 {@link #replaceServiceInstance(Class, Object)} 替换所有引用该 Service 的 consumer</li>
 *   <li>替换是原子的，所有 Verticle 实例无感知自动生效</li>
 * </ul>
 * <p>
 * 初始化流程：
 * <ol>
 *   <li>Bootstrap 调用 {@link #init()} 处理 GM 命令注册</li>
 *   <li>各 Verticle 的 registerExternal() 委托 dispatcher.registerExternal() 注册 consumer</li>
 * </ol>
 *
 * @author zhangpeng
 * @version 2.0
 */
@Log4j2
@AutoBind
public class ExternalEventManager {

    protected final Map<Class<? extends BaseVerticle>, List<ExternalEventConsumer>> consumerMap = new ConcurrentHashMap<>();

    /**
     * 原始 Service 类 → 该类所有 ExternalEventConsumer 的映射
     * <p>
     * 用于热更时快速定位需要替换 instance 的 consumer。
     * Key 是原始 Service 类（如 RoleService.class），不是子类。
     * <p>
     * 使用 ConcurrentHashMap 保证热更线程和业务线程的并发安全。
     */
    private final Map<Class<?>, List<ExternalEventConsumer>> serviceConsumerIndex = new ConcurrentHashMap<>();

    /**
     * 原始 Service 类 → dispatcher static setter 方法列表
     * <p>
     * 编译期 {@code @ExternalSubscribe} 的分发已收敛为 dispatcher 内 {@code get{Service}()} 读取
     * static volatile 字段（{@link org.playmore.api.config.AppContext#getBean} 兜底），不再依赖
     * {@link ExternalEventConsumer}。热更时通过这里登记的 static setter 将字段重指向热更子类实例。
     * 存储的是 dispatcher 类的 static setter Method，热更时用 newInstance 调用。
     */
    private final Map<Class<?>, List<Method>> dispatcherSetters = new ConcurrentHashMap<>();

    /**
     * 已完成编译期外部订阅初始化的 Verticle 类集合（幂等标记）。
     * <p>
     * 替代原先借 {@link #consumerMap} 的 {@link #hasConsumerFor} 幂等判断——编译期
     * {@code @ExternalSubscribe} 不再注册 consumer，改用本集合保证每个 Verticle 类只登记一次 setter。
     */
    private final Set<Class<? extends BaseVerticle>> externalInitialized = ConcurrentHashMap.newKeySet();

    /**
     * 注册 dispatcher 的 static setter（供编译期生成的 Registrar 调用）
     * <p>
     * 热更时通过此 setter 同步更新 dispatcher 的 static volatile Service 字段。
     *
     * @param serviceClass    原始 Service 类
     * @param dispatcherClass dispatcher 类（包含 static setter）
     * @param setterName      static setter 方法名（如 setRoleService）
     */
    public void registerDispatcherSetter(Class<?> serviceClass, Class<?> dispatcherClass, String setterName) {
        try {
            Method setter = dispatcherClass.getMethod(setterName, serviceClass);
            dispatcherSetters.computeIfAbsent(serviceClass, k -> new ArrayList<>()).add(setter);
        } catch (NoSuchMethodException e) {
            log.error("dispatcher setter 未找到: {}.{}", dispatcherClass.getSimpleName(), setterName);
        }
    }

    public void addConsumer(Class<? extends BaseVerticle> clazz, ExternalEventConsumer consumers) {
        consumerMap.computeIfAbsent(clazz, k -> new ArrayList<>()).add(consumers);
    }

    public List<ExternalEventConsumer> getConsumer(Class<? extends BaseVerticle> clazz) {
        return consumerMap.get(clazz);
    }

    /**
     * 检查指定 Verticle 类是否已经注册过 consumer（GM 命令等仍走 consumerMap 的路径使用）。
     *
     * @param clazz Verticle 类
     * @return true 表示已注册
     */
    public boolean hasConsumerFor(Class<? extends BaseVerticle> clazz) {
        List<ExternalEventConsumer> list = consumerMap.get(clazz);
        return list != null && !list.isEmpty();
    }

    /**
     * 标记某 Verticle 的编译期外部订阅（dispatcher setter）已初始化（幂等）。
     * <p>
     * 由编译期生成的 {@code registerExternal()} 调用：返回 {@code true} 表示本次为首次注册、
     * 应继续登记 dispatcher setter；返回 {@code false} 表示已初始化、直接跳过。
     *
     * @param clazz Verticle 类
     * @return 首次调用返回 true，重复调用返回 false
     */
    public boolean markExternalInitialized(Class<? extends BaseVerticle> clazz) {
        return externalInitialized.add(clazz);
    }

    /**
     * 初始化：处理 GM 命令注册。
     * <p>
     * @ExternalSubscribe 的 consumer 注册已迁移到各 Verticle 的 dispatcher.registerExternal()，
     * 不再通过 ServiceLoader 加载。
     */
    public void init() {
        handleGmCmd();
    }

    /**
     * 处理gm命令
     */
    private void handleGmCmd() {
        Map<String, BaseGmCmdProcessor> processorMap = AppContext.getBeansOfType(BaseGmCmdProcessor.class);
        if (CheckNull.nonEmpty(processorMap)) {
            processorMap.values().forEach(processor -> {
                if (CheckNull.isEmpty(processor.getRelationMap())) {
                    return;
                }
                processor.getRelationMap().values().forEach(relation -> {
                    addConsumer(relation.getClazz(), relation.getConsumer());
                    relation.clear();
                });
            });
        }
    }

    // ======================== 热更替换 ========================

    /**
     * 替换指定 Service 类的所有 ExternalEventConsumer 中的实例（子类热更核心入口）
     * <p>
     * 简化后只需替换 instance，生成的 Consumer 子类 invoke() 中的虚方法分派自动指向新方法。
     *
     * @param originalServiceClass 原始 Service 类（如 RoleService.class，不是子类）
     * @param newInstance          新子类的实例
     * @return 替换的 consumer 数量，0 表示该类没有注册任何 ExternalEventConsumer
     */
    public int replaceServiceInstance(Class<?> originalServiceClass, Object newInstance) {
        List<ExternalEventConsumer> consumers = serviceConsumerIndex.get(originalServiceClass);
        List<Method> setters = dispatcherSetters.get(originalServiceClass);

        boolean hasConsumers = CheckNull.nonEmpty(consumers);
        boolean hasSetters = setters != null && !setters.isEmpty();

        if (!hasConsumers && !hasSetters) {
            log.warn("热更替换: 未找到 {} 的 ExternalEventConsumer 或 dispatcher setter",
                    originalServiceClass.getSimpleName());
            return 0;
        }

        // 替换动态注册 consumer（热更新增方法 / 广播）的实例——虚方法分派自动指向新方法
        int replacedCount = 0;
        if (hasConsumers) {
            for (ExternalEventConsumer consumer : consumers) {
                consumer.replaceInstance(newInstance);
                replacedCount++;
            }
        }

        // 更新 dispatcher 的 static volatile Service 字段（编译期 @ExternalSubscribe 走此路径）
        int setterCount = 0;
        if (hasSetters) {
            for (Method setter : setters) {
                try {
                    setter.invoke(null, newInstance);
                    setterCount++;
                } catch (Exception e) {
                    log.error("dispatcher setter 调用失败: {}", setter, e);
                }
            }
        }

        log.info("热更替换完成: {} -> {}, 替换 consumer {} 个, 更新 dispatcher 字段 {} 个",
                originalServiceClass.getSimpleName(),
                newInstance.getClass().getSimpleName(),
                replacedCount, setterCount);
        return replacedCount + setterCount;
    }

    /**
     * 获取已注册的 Service 类集合（用于热更模块判断哪些类支持子类热更替换）
     * <p>
     * 合并两个来源：动态 consumer 索引（{@link #serviceConsumerIndex}）与编译期 dispatcher
     * setter 登记（{@link #dispatcherSetters}），后者覆盖编译期 {@code @ExternalSubscribe} 的 Service。
     *
     * @return 不可修改的 Service 类集合
     */
    public Set<Class<?>> getRegisteredServiceClasses() {
        Set<Class<?>> all = new HashSet<>(serviceConsumerIndex.keySet());
        all.addAll(dispatcherSetters.keySet());
        return Collections.unmodifiableSet(all);
    }

    // ======================== 编程式注册（热更场景专用） ========================

    /**
     * 编程式注册外部事件消费者（热更场景专用，使用 MethodHandle 版本）
     *
     * @param verticleClass 目标 Verticle 类
     * @param address       动态地址
     * @param instance      Service 实例
     * @param methodName    方法名
     * @return 新创建的 ExternalEventConsumer，如果注册失败返回 null
     */
    public ExternalEventConsumer registerDynamic(Class<? extends BaseVerticle> verticleClass,
                                                 Address address,
                                                 Object instance,
                                                 String methodName) {
        try {
            Address[] addresses = new Address[]{address};

            ExternalEventConsumer.MethodHandleConsumer consumer =
                    ExternalEventConsumer.forMethod(
                            instance, instance.getClass(), methodName,
                            Object.class, addresses, null);

            consumerMap.computeIfAbsent(verticleClass, k -> new CopyOnWriteArrayList<>()).add(consumer);

            Class<?> serviceClass = findOriginalServiceClass(instance.getClass());
            serviceConsumerIndex.computeIfAbsent(serviceClass, k -> new CopyOnWriteArrayList<>()).add(consumer);

            log.info("编程式注册成功: verticle={}, address={}, method={}.{}()",
                    verticleClass.getSimpleName(), address.name(),
                    instance.getClass().getSimpleName(), methodName);

            return consumer;
        } catch (Exception e) {
            log.error("编程式注册失败: verticle={}, method={}",
                    verticleClass.getSimpleName(), methodName, e);
            return null;
        }
    }

    public Class<?> findOriginalServiceClass(Class<?> clazz) {
        if (serviceConsumerIndex.containsKey(clazz)) {
            return clazz;
        }
        Class<?> superClass = clazz.getSuperclass();
        while (superClass != null && superClass != Object.class) {
            if (serviceConsumerIndex.containsKey(superClass)) {
                return superClass;
            }
            superClass = superClass.getSuperclass();
        }
        return clazz;
    }

    /**
     * 将指定 Service 类注册到 serviceConsumerIndex（供编译期生成的 Registrar 调用）
     *
     * @param serviceClass 原始 Service 类
     * @param consumer     ExternalEventConsumer 实例
     */
    public void indexServiceConsumer(Class<?> serviceClass, ExternalEventConsumer consumer) {
        serviceConsumerIndex.computeIfAbsent(serviceClass, k -> new ArrayList<>()).add(consumer);
    }

    /**
     * 直接添加 consumer 到 consumerMap（热更动态注册专用）
     * <p>
     * 与 {@link #registerDynamic} 不同，此方法接受已创建的 ExternalEventConsumer 实例，
     * 允许调用方为同一个方法的多个事件地址分别创建 consumer。
     *
     * @param verticleClass 目标 Verticle 类
     * @param consumer      已创建的 ExternalEventConsumer 实例
     */
    public void addConsumerDirectly(Class<? extends BaseVerticle> verticleClass, ExternalEventConsumer consumer) {
        consumerMap.computeIfAbsent(verticleClass, k -> new CopyOnWriteArrayList<>()).add(consumer);
    }
}
