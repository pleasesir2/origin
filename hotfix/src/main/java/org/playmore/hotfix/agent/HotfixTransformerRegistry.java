package org.playmore.hotfix.agent;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.lang.instrument.ClassFileTransformer;
import java.security.ProtectionDomain;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 补丁 retransform 登记表（常驻 {@link ClassFileTransformer}，进程内唯一实例）。
 * <p>
 * 与一次性 {@code redefineClasses} 不同，本类在首次使用时注册<b>一个</b>常驻
 * transformer（{@code addTransformer(t, true)}），补丁字节码写入登记表：
 * <ul>
 *   <li><b>Apply</b>：写入登记表 → {@code retransformClasses} 批量触发 → JVM 用补丁字节码</li>
 *   <li><b>Revert</b>：从登记表移除 → 再次 {@code retransformClasses} → transformer 返回
 *       {@code null} → JVM 恢复 jar 原始字节码（「一键撤销」的语义来源）</li>
 *   <li><b>未加载的类天然生效</b>：transformer 常驻，类首次加载时也会走
 *       {@code transform()} 回调 —— 补丁可以早于业务代码装载就位</li>
 * </ul>
 * <p>
 * 另持有<b>动态类叠加表</b>（已生效补丁字节码 + 历史 {@code $$$SUBCLASS} 派生类），
 * 供 {@code ClassLoaderFileManager} 在编译期叠加可见性，使「同一类连续热更、
 * 第二次引用第一次新增成员」可以编译通过。
 *
 * @author playmore
 */
public final class HotfixTransformerRegistry {

    private static final Logger logger = LogManager.getLogger("HOTFIX");

    /** 生效模式（决定撤销语义） */
    public enum ApplyMode {
        /** retransform 常驻补丁（可撤销） */
        RETRANSFORM,
        /** 子类降级（替换对象引用，transformer 无法表达，<b>不可撤销</b>，需重启回退） */
        SUBCLASS
    }

    /** 单个补丁的登记条目 */
    public record PatchEntry(String patchId, Map<String, byte[]> classes, Map<String, ApplyMode> modes) {
    }

    /** 补丁字节码登记表：internalName（a/b/C）→ 补丁字节码 */
    private static final Map<String, byte[]> PATCHED = new ConcurrentHashMap<>();

    /** 补丁台账：patchId → 条目 */
    private static final Map<String, PatchEntry> PATCHES = new ConcurrentHashMap<>();

    /** 动态类叠加表：fqcn → 字节码（补丁 + 派生子类，供编译期可见性叠加） */
    private static final Map<String, byte[]> DYNAMIC_CLASSES = new ConcurrentHashMap<>();

    private static volatile boolean registered;

    private HotfixTransformerRegistry() {
    }

    /** 常驻 transformer：命中登记表返回补丁字节码，否则返回 null（JVM 用原始字节码） */
    private static final ClassFileTransformer TRANSFORMER = new ClassFileTransformer() {
        @Override
        public byte[] transform(ClassLoader loader, String className, Class<?> classBeingRedefined,
                                ProtectionDomain protectionDomain, byte[] classfileBuffer) {
            if (className == null) {
                return null;
            }
            return PATCHED.get(className);
        }
    };

    /**
     * 注册常驻 transformer（幂等）。Agent 未加载时返回 false。
     */
    public static synchronized boolean ensureRegistered() {
        if (registered) {
            return true;
        }
        if (HotfixAgent.inst == null) {
            return false;
        }
        if (!HotfixAgent.inst.isRetransformClassesSupported()) {
            logger.error("当前 JVM 不支持 retransformClasses，热更登记表不可用");
            return false;
        }
        HotfixAgent.inst.addTransformer(TRANSFORMER, true);
        registered = true;
        logger.info("热更 retransform 常驻 transformer 已注册");
        return true;
    }

    /**
     * 登记补丁字节码（仅写表，不触发 retransform；触发由调用方批量完成）。
     *
     * @param patchId 补丁 id
     * @param classes fqcn → 补丁字节码
     */
    public static void register(String patchId, Map<String, byte[]> classes) {
        ensureRegistered();
        classes.forEach((fqcn, bytes) -> {
            PATCHED.put(fqcn.replace('.', '/'), bytes);
            DYNAMIC_CLASSES.put(fqcn, bytes);
        });
        PatchEntry old = PATCHES.get(patchId);
        Map<String, byte[]> merged = new LinkedHashMap<>();
        Map<String, ApplyMode> modes = new ConcurrentHashMap<>();
        if (old != null) {
            merged.putAll(old.classes());
            modes.putAll(old.modes());
        }
        merged.putAll(classes);
        classes.keySet().forEach(fqcn -> modes.put(fqcn, ApplyMode.RETRANSFORM));
        PATCHES.put(patchId, new PatchEntry(patchId, merged, modes));
    }

    /** 记录补丁中某类的实际生效模式（子类降级时改写） */
    public static void markMode(String patchId, String fqcn, ApplyMode mode) {
        PatchEntry entry = PATCHES.get(patchId);
        if (entry != null) {
            entry.modes().put(fqcn, mode);
        }
    }

    /**
     * 从登记表中静默移除补丁的单个类（该类 apply 失败/降级子类时回收登记）。
     */
    public static void removeClass(String patchId, String fqcn) {
        String internalName = fqcn.replace('.', '/');
        PATCHED.remove(internalName);
        DYNAMIC_CLASSES.remove(fqcn);
        PatchEntry entry = PATCHES.get(patchId);
        if (entry != null) {
            entry.classes().remove(fqcn);
            entry.modes().remove(fqcn);
        }
    }

    /**
     * 撤销补丁：从登记表移除该补丁的 RETRANSFORM 类。
     *
     * @return 被移除的 internalName → 字节码（调用方据此触发 retransform 恢复原始字节码）；
     *         补丁不存在时返回空 map
     */
    public static Map<String, byte[]> unregister(String patchId) {
        PatchEntry entry = PATCHES.remove(patchId);
        if (entry == null) {
            return Map.of();
        }
        Map<String, byte[]> removed = new LinkedHashMap<>();
        entry.classes().forEach((fqcn, bytes) -> {
            if (entry.modes().getOrDefault(fqcn, ApplyMode.RETRANSFORM) == ApplyMode.RETRANSFORM) {
                String internalName = fqcn.replace('.', '/');
                if (PATCHED.remove(internalName, bytes)) {
                    removed.put(internalName, bytes);
                }
                DYNAMIC_CLASSES.remove(fqcn, bytes);
            }
        });
        return removed;
    }

    /** 查询补丁条目（不存在返回 null） */
    public static PatchEntry patch(String patchId) {
        return PATCHES.get(patchId);
    }

    /** 当前全部已生效补丁 id */
    public static Set<String> activePatchIds() {
        return Collections.unmodifiableSet(PATCHES.keySet());
    }

    /** 编译期动态类叠加视图（fqcn → 字节码，只读） */
    public static Map<String, byte[]> dynamicClassOverlay() {
        return Collections.unmodifiableMap(DYNAMIC_CLASSES);
    }

    /** 登记运行期动态派生的类（如 $$$SUBCLASS），供后续编译叠加可见 */
    public static void registerDynamicClass(String fqcn, byte[] bytes) {
        DYNAMIC_CLASSES.putIfAbsent(fqcn, bytes);
    }
}
