package org.playmore.hotfix.subclass;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import java.lang.reflect.Method;
import java.util.Map;
import java.util.function.BiConsumer;

/**
 * 子类重编译热更包装器
 * <p>
 * 封装 {@link RecompileHotSwap} 的调用，提供完整的子类热更流程：
 * <ol>
 *   <li>通过 Javassist 生成原类的子类</li>
 *   <li>通过回调函数或反射通知上层模块执行实例替换</li>
 * </ol>
 * <p>
 * <b>实例替换机制（双重保障）</b>：
 * <p>
 * 方式一：上层模块主动注册回调（推荐）
 * <pre>
 * HotfixSubClassWrapper.setReplaceCallback((originalClass, newSubClass) -> {
 *     HotfixServiceReplacer.replaceService(originalClass, newSubClass);
 * });
 * </pre>
 * <p>
 * 方式二：自动反射发现（零配置）
 * <p>
 * 如果未注册回调，会自动尝试通过反射调用
 * {@code org.playmore.api.verticle.manager.HotfixServiceReplacer.replaceService(Class, Class)}。
 * 这样即使 hotfix 模块不依赖 api 模块，也能在运行时完成实例替换。
 *
 * @author playmore
 */
public class HotfixSubClassWrapper {

    private static final Logger logger = LogManager.getLogger("HOTFIX");

    /** HotfixServiceReplacer 的全限定类名 */
    private static final String SERVICE_REPLACER_CLASS = "org.playmore.api.verticle.manager.HotfixServiceReplacer";

    /** HotfixServiceReplacer.replaceService 方法的缓存（避免每次反射查找） */
    private static volatile Method replaceServiceMethod;

    /** 是否已尝试过反射查找（避免重复查找失败） */
    private static volatile boolean reflectAttempted = false;

    /**
     * 子类热更后的实例替换回调
     * <p>
     * 参数1: 原始 Service 类（如 RoleService.class）
     * 参数2: Javassist 生成的新子类 Class
     */
    private static volatile BiConsumer<Class<?>, Class<?>> replaceCallback;

    /**
     * 注册子类热更替换回调
     * <p>
     * 上层模块（如 game）在启动时调用此方法注册回调，
     * 当子类热更完成后，会通过此回调通知上层执行实例替换。
     *
     * @param callback 替换回调函数（originalClass, newSubClass）
     */
    public static void setReplaceCallback(BiConsumer<Class<?>, Class<?>> callback) {
        replaceCallback = callback;
        logger.info("子类热更替换回调已注册");
    }

    /**
     * 对指定类执行子类重编译热更（完整流程：生成子类 + 触发实例替换）
     * <p>
     * 替换优先级：
     * <ol>
     *   <li>如果注册了回调，使用回调</li>
     *   <li>否则尝试反射调用 HotfixServiceReplacer.replaceService</li>
     *   <li>都不可用时，仅生成子类，不执行替换</li>
     * </ol>
     *
     * @param oldClass 原类的 Class 对象
     * @return 新子类的 Class 对象
     * @throws Exception 热更失败时抛出
     */
    public static Class<?> hotfix(Class<?> oldClass) throws Exception {
        Class<?> newClass = RecompileHotSwap.recompileClass(oldClass);
        logger.info("子类热更完成: {} → {}", oldClass.getName(), newClass.getName());

        // 触发实例替换
        boolean replaced = tryReplace(oldClass, newClass);
        if (!replaced) {
            logger.warn("未能执行实例替换，仅生成了子类。请确保 HotfixServiceReplacer 可用或注册了替换回调");
        }

        return newClass;
    }

    /**
     * 源码热更（完整流程：进程内编译源码 → 派生子类 → 触发实例替换），全程不落盘。
     * <p>
     * 面向“开发者上传 .java 源码 → 服务器自动编译并热更”的自动化场景：
     * <ol>
     *   <li>{@code Class.forName(fqcn)} 取当前已加载的原类</li>
     *   <li>{@link InMemoryJavaCompiler#compile} 用运行时 classpath 把源码编译成内存字节码</li>
     *   <li>{@link RecompileHotSwap#recompileFromBytes} 由主类字节码派生子类并加载</li>
     *   <li>回调 / 反射触发 {@code HotfixServiceReplacer.replaceService} 完成实例替换</li>
     * </ol>
     * <p>
     * <b>限制</b>：源码不应包含匿名/命名内部类（Javassist 仅改写并加载主类，内部类
     * {@code Fqcn$Xxx} 不会被加载，运行期会 {@code NoClassDefFoundError}）；新增逻辑请写成
     * 主类内的普通方法并由覆写方法分流调用。static/final/private 方法无法覆写（会被移除）。
     *
     * @param fqcn       目标类全限定名（如 {@code org.playmore.game.domain.logic.playerservice.role.RoleService}）
     * @param sourceCode 改过的原类完整 {@code .java} 源码
     * @return 生成的新子类 Class
     * @throws Exception 类未找到 / 编译失败 / 子类派生失败时抛出
     */
    public static Class<?> hotfixFromSource(String fqcn, String sourceCode) throws Exception {
        Class<?> oldClass = Class.forName(fqcn);
        logger.info("源码热更开始: {}", fqcn);

        // 1. 进程内编译源码 → 内存字节码
        Map<String, byte[]> compiled = InMemoryJavaCompiler.compile(fqcn, sourceCode);
        byte[] mainBytes = compiled.get(fqcn);
        if (mainBytes == null) {
            throw new IllegalStateException("编译产物中未找到主类字节码: " + fqcn + "，实际产物: " + compiled.keySet());
        }
        if (compiled.size() > 1) {
            logger.warn("源码含内部类 {}，仅主类会被加载，内部类可能导致 NoClassDefFoundError，建议改写为主类普通方法",
                    compiled.keySet());
        }

        // 2. 由字节码派生子类并加载 + 触发实例替换
        return hotfixFromBytes(oldClass, mainBytes);
    }

    /**
     * 基于“原类新版字节码”执行子类热更（派生子类 + 触发实例替换）。
     * <p>
     * 供 {@code HotfixEngine} 的结构变更降级路径调用：字节码来源为
     * {@link InMemoryJavaCompiler} 编译产物，<b>不再重读 codeSource</b>——
     * 修复了原先 Agent 降级时 {@link #hotfix(Class)} 从原 jar 重读旧字节码、导致改动不生效的问题。
     *
     * @param oldClass        原类
     * @param newVersionBytes 原类新版字节码
     * @return 生成的新子类 Class
     * @throws Exception 子类派生失败时抛出
     */
    public static Class<?> hotfixFromBytes(Class<?> oldClass, byte[] newVersionBytes) throws Exception {
        Class<?> newClass = RecompileHotSwap.recompileFromBytes(oldClass, newVersionBytes);
        logger.info("子类生成完成(from bytes): {} → {}", oldClass.getName(), newClass.getName());

        boolean replaced = tryReplace(oldClass, newClass);
        if (!replaced) {
            logger.warn("未能执行实例替换，仅生成了子类。请确保 HotfixServiceReplacer 可用或注册了替换回调");
        }
        return newClass;
    }

    /**
     * 尝试执行实例替换（回调优先，反射兜底）
     *
     * @return 是否成功触发替换
     */
    private static boolean tryReplace(Class<?> oldClass, Class<?> newClass) {
        // 优先使用回调
        if (replaceCallback != null) {
            try {
                replaceCallback.accept(oldClass, newClass);
                logger.info("通过回调执行实例替换成功: {}", oldClass.getSimpleName());
                return true;
            } catch (Exception e) {
                logger.error("回调执行实例替换失败: {}", oldClass.getSimpleName(), e);
                return false;
            }
        }

        // 反射兜底
        return tryReflectReplace(oldClass, newClass);
    }

    /**
     * 通过反射调用 HotfixServiceReplacer.replaceService
     * <p>
     * 由于 hotfix 模块不依赖 api 模块，通过反射在运行时发现并调用。
     * 方法引用会被缓存，避免每次热更都进行反射查找。
     */
    private static boolean tryReflectReplace(Class<?> oldClass, Class<?> newClass) {
        if (replaceServiceMethod == null && !reflectAttempted) {
            synchronized (HotfixSubClassWrapper.class) {
                if (replaceServiceMethod == null && !reflectAttempted) {
                    reflectAttempted = true;
                    try {
                        Class<?> replacerClass = Class.forName(SERVICE_REPLACER_CLASS);
                        replaceServiceMethod = replacerClass.getMethod("replaceService", Class.class, Class.class);
                        logger.info("反射发现 HotfixServiceReplacer，子类热更将自动执行实例替换");
                    } catch (ClassNotFoundException e) {
                        logger.info("未找到 HotfixServiceReplacer（api 模块可能未加载），子类热更将不执行实例替换");
                        return false;
                    } catch (NoSuchMethodException e) {
                        logger.error("HotfixServiceReplacer 中未找到 replaceService 方法", e);
                        return false;
                    }
                }
            }
        }

        if (replaceServiceMethod == null) {
            return false;
        }

        try {
            Object result = replaceServiceMethod.invoke(null, oldClass, newClass);
            int replacedCount = (result instanceof Integer) ? (Integer) result : 0;
            logger.info("通过反射执行实例替换成功: {}, 替换 {} 个 consumer", oldClass.getSimpleName(), replacedCount);
            return replacedCount > 0;
        } catch (Exception e) {
            logger.error("反射执行实例替换失败: {}", oldClass.getSimpleName(), e);
            return false;
        }
    }

    /**
     * 对指定类执行子类重编译热更，返回新子类的实例（不触发替换）
     * <p>
     * 适用于需要手动控制实例化和替换流程的场景。
     *
     * @param oldClass 原类的 Class 对象
     * @return 新子类的实例
     * @throws Exception 热更失败时抛出
     */
    public static Object hotfixAndInstantiate(Class<?> oldClass) throws Exception {
        Class<?> newClass = RecompileHotSwap.recompileClass(oldClass);
        Object instance = newClass.getDeclaredConstructor().newInstance();
        logger.info("子类热更并实例化完成: {} → {}", oldClass.getName(), newClass.getName());
        return instance;
    }

    /**
     * 对指定类执行子类重编译热更，仅返回新子类的 Class 对象（不实例化，不触发替换）
     *
     * @param oldClass 原类的 Class 对象
     * @return 新子类的 Class 对象
     * @throws Exception 热更失败时抛出
     */
    public static Class<?> hotfixClass(Class<?> oldClass) throws Exception {
        return RecompileHotSwap.recompileClass(oldClass);
    }
}
