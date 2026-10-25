package org.playmore.api.verticle.eventbus;


import org.playmore.api.annotation.Subscribe;
import org.playmore.api.verticle.eventbus.event.Address;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

/**
 * 外部事件消费者（重构后）。
 * <p>
 * invoke() 改为抽象方法：
 * - 编译期生成的子类直接 cast + 虚方法调用（零反射）
 * - 热更动态注册场景使用 MethodHandle 版本子类（fallback）
 * <p>
 * 热更替换只需替换 instance 字段：
 * - 生成的子类 invoke() 内部是 ((Service) instance()).method(msg)
 * - instance 替换为子类实例后，Java 虚方法分派自动调用 overridden 方法
 *
 * @author zhangpeng
 */
public abstract class ExternalEventConsumer {

    /** Service 单例实例，热更时替换为新子类实例 */
    protected volatile Object instance;

    /** 事件地址（不可变，热更不影响） */
    private final Address[] addresses;

    /** 订阅注解信息（不可变，热更不影响） */
    private final Subscribe subscribe;

    public ExternalEventConsumer(Object instance, Address[] addresses, Subscribe subscribe) {
        this.instance = instance;
        this.addresses = addresses;
        this.subscribe = subscribe;
    }

    /**
     * 执行事件消费（由生成的子类实现直接方法调用）
     */
    public abstract Object invoke(Object msg) throws Throwable;

    /**
     * 热更替换 Service 实例（简化后）
     * <p>
     * 只替换 instance，invoke() 中的虚方法分派自动指向新子类的 overridden 方法。
     *
     * @param newInstance 新子类的实例
     */
    public void replaceInstance(Object newInstance) {
        this.instance = newInstance;
    }

    // ==================== Getter ====================

    public Object instance() {
        return instance;
    }

    public Address[] addresses() {
        return addresses;
    }

    public Subscribe subscribe() {
        return subscribe;
    }

    // ==================== MethodHandle fallback（热更动态注册专用） ====================

    /**
     * MethodHandle 版本的 ExternalEventConsumer。
     * <p>
     * 用于热更动态新增的 @ExternalSubscribe 方法（运行时编译，无法走编译期生成）。
     * 通过 MethodHandle 实现虚方法调用，同样支持 instance 替换。
     */
    public static class MethodHandleConsumer extends ExternalEventConsumer {

        private final MethodHandle handle;

        public MethodHandleConsumer(Object instance, MethodHandle handle,
                                    Address[] addresses, Subscribe subscribe) {
            super(instance, addresses, subscribe);
            this.handle = handle;
        }

        @Override
        public Object invoke(Object msg) throws Throwable {
            return handle.invoke(instance(), msg);
        }
    }

    /**
     * 创建 MethodHandle 版本 Consumer（热更动态注册专用）。
     *
     * @param instance      Service 实例
     * @param serviceClass  Service 类（或子类）
     * @param methodName    方法名
     * @param paramType     参数类型
     * @param addresses     事件地址数组
     * @param subscribe     订阅注解
     * @return MethodHandleConsumer 实例
     */
    public static MethodHandleConsumer forMethod(
            Object instance, Class<?> serviceClass, String methodName,
            Class<?> paramType, Address[] addresses, Subscribe subscribe) {
        try {
            MethodHandle handle = MethodHandles.lookup().findVirtual(
                    serviceClass, methodName,
                    MethodType.methodType(Object.class, paramType));
            return new MethodHandleConsumer(instance, handle, addresses, subscribe);
        } catch (Exception e) {
            throw new RuntimeException("无法创建 MethodHandle for " +
                    serviceClass.getSimpleName() + "." + methodName, e);
        }
    }
}
