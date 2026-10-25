package org.playmore.hotfix.api;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.hotfix.agent.HotfixAgent;
import org.playmore.hotfix.agent.HotfixTransformerRegistry;
import org.playmore.hotfix.subclass.HotfixSubClassWrapper;
import org.playmore.hotfix.subclass.InMemoryJavaCompiler;
import org.playmore.hotfix.version.BuildInfo;
import org.playmore.hotfix.version.ClassFingerprint;
import org.playmore.hotfix.version.ClassStructure;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * 热更引擎（对外唯一入口）。
 * <p>
 * 所有操作在调用线程上执行，由一把<b>全局串行锁</b>互斥：
 * 子类降级路径会改 {@code ExternalEventManager} 的 consumer map 与 {@code BaseVerticle}
 * 的路由注册表，并发执行有数据竞争，因此 compile / apply / revert 一律串行。
 * <p>
 * <b>生效机制</b>：优先 {@code retransform} 登记表（常驻补丁、可一键撤销、
 * 对未加载的类在首次加载时自动生效）；结构变更（新增/删除方法与字段、改继承关系）
 * 自动降级既有 {@code HotfixSubClassWrapper} 子类链（不可撤销，需重启回退）。
 * <p>
 * <b>版本守卫</b>：L1 build 指纹（{@link BuildInfo}，节点级）+ L2 类级原始字节码指纹
 * （{@link ClassFingerprint}，补丁级），Apply 前逐类校验，不一致拒绝。
 *
 * @author playmore
 */
public final class HotfixEngine {

    private static final Logger logger = LogManager.getLogger("HOTFIX");

    /**
     * 全局串行锁：compile / apply / revert 互斥执行。
     * 可重入，允许引擎内部（如子类降级路径）再次调用引擎 API。
     */
    private static final ReentrantLock SERIAL_LOCK = new ReentrantLock();

    /** 等待串行锁的上限（前一个任务可能是较慢的大补丁编译） */
    private static final long LOCK_TIMEOUT_MINUTES = 5;

    /** 单文件源码大小上限（256 KB，防止异常大文件打爆编译） */
    public static final int MAX_SOURCE_BYTES = 256 * 1024;

    /** 单次提交文件数上限 */
    public static final int MAX_SOURCE_COUNT = 64;

    /** 允许热更的包前缀（安全白名单） */
    private static final String ALLOWED_PACKAGE_PREFIX = "org.playmore.";

    /** 显式拒绝的包前缀（JVM 本身也会拒绝，提前拦截是为了给出清晰错误） */
    private static final List<String> DENIED_PACKAGE_PREFIXES = List.of(
            "java.", "javax.", "jdk.", "sun.", "com.sun.");

    private HotfixEngine() {
    }

    // ======================== 数据模型 ========================

    /** 类的生效模式 */
    public enum ApplyMode {
        /** retransform 常驻补丁（可撤销） */
        RETRANSFORM,
        /** 子类降级（不可撤销，需重启节点回退） */
        SUBCLASS,
        /** 失败 */
        FAILED
    }

    /** 编译产物单元：类字节码 + 基线指纹 */
    public record Artifact(String fqcn, byte[] bytecode, String baselineSha256, boolean baselineMissing) {
    }

    /** 逐类 apply 结果 */
    public record ClassResult(String fqcn, ApplyMode mode, String message) {
    }

    /** 编译结果 */
    public record CompileResult(boolean success, String diagnostics, String buildId,
                                List<Artifact> artifacts) {
    }

    /** apply / revert 结果 */
    public record ApplyResult(boolean success, String message, String buildId,
                              List<ClassResult> results) {
    }

    // ======================== 可用性 ========================

    /** Agent 是否就绪（未就绪时所有操作失败） */
    public static boolean available() {
        return HotfixAgent.inst != null;
    }

    /** 当前节点 build 指纹 */
    public static String buildId() {
        return BuildInfo.buildId();
    }

    /** 指定类的 jar 原始字节码指纹（不存在返回 null） */
    public static String baselineSha256(String fqcn) {
        return ClassFingerprint.sha256(HotfixEngine.class.getClassLoader(), fqcn);
    }

    /** 当前已生效补丁 id 集合 */
    public static Set<String> listActivePatchIds() {
        return HotfixTransformerRegistry.activePatchIds();
    }

    // ======================== 编译 ========================

    /**
     * 进程内多源码原子编译（串行执行）。
     * <p>
     * 编译成功后为每个产物类（含内部类）计算 jar 基线指纹，随结果返回。
     *
     * @param sources fqcn → 完整 .java 源码
     * @return 编译结果（失败时 diagnostics 含 javac 原始报错）
     */
    public static CompileResult compile(Map<String, String> sources) {
        return serial("compile", () -> {
            // 安全校验：包名白名单 + 体积限制
            String check = validateSources(sources);
            if (check != null) {
                return new CompileResult(false, check, buildId(), List.of());
            }

            InMemoryJavaCompiler.CompilationResult result = InMemoryJavaCompiler.compileAll(
                    sources, HotfixEngine.class.getClassLoader());
            if (!result.success()) {
                return new CompileResult(false, result.diagnostics(), buildId(), List.of());
            }

            ClassLoader cl = HotfixEngine.class.getClassLoader();
            List<Artifact> artifacts = new ArrayList<>(result.classes().size());
            result.classes().forEach((fqcn, bytes) -> {
                String baseline = ClassFingerprint.sha256(cl, fqcn);
                artifacts.add(new Artifact(fqcn, bytes, baseline, baseline == null));
            });
            return new CompileResult(true, result.diagnostics(), buildId(), artifacts);
        });
    }

    // ======================== 生效 ========================

    /**
     * 应用补丁（串行执行）。
     * <p>
     * 处理顺序（逐类）：包名白名单 → build 指纹守卫 → 基线指纹校验 →
     * retransform 登记表批量生效；结构变更类异常降级子类链；非结构性失败不降级。
     *
     * @param patchId       补丁 id（同一 patchId 重复 apply 覆盖旧登记）
     * @param artifacts     编译产物（含逐类基线指纹，来自本节点或其他同 build 节点的 compile）
     * @param expectBuildId 期望的 build 指纹（null 表示不校验；不一致整批拒绝）
     * @param dryRun        true = 只校验不生效（全量前预检）
     */
    public static ApplyResult apply(String patchId, List<Artifact> artifacts,
                                    String expectBuildId, boolean dryRun) {
        return serial("apply", () -> doApply(patchId, artifacts, expectBuildId, dryRun));
    }

    private static ApplyResult doApply(String patchId, List<Artifact> artifacts,
                                       String expectBuildId, boolean dryRun) {
        String selfBuild = buildId();
        List<ClassResult> results = new ArrayList<>(artifacts.size());

        // L1 守卫：build 指纹不一致整批拒绝
        if (expectBuildId != null && !BuildInfo.matches(expectBuildId, selfBuild)) {
            String msg = "build 指纹不一致: expect=" + expectBuildId + ", actual=" + selfBuild;
            logger.warn("[{}] {}", patchId, msg);
            artifacts.forEach(a -> results.add(new ClassResult(a.fqcn(), ApplyMode.FAILED, msg)));
            return new ApplyResult(false, msg, selfBuild, results);
        }

        ClassLoader cl = HotfixEngine.class.getClassLoader();
        Map<String, Class<?>> loaded = buildLoadedClassMap(artifacts);

        // 逐类预检（包名白名单 + 基线指纹）
        List<Artifact> passed = new ArrayList<>(artifacts.size());
        for (Artifact a : artifacts) {
            String deny = validateClassName(a.fqcn());
            if (deny != null) {
                results.add(new ClassResult(a.fqcn(), ApplyMode.FAILED, deny));
                continue;
            }
            String actualBaseline = ClassFingerprint.sha256(cl, a.fqcn());
            if (a.baselineMissing()) {
                // 编译节点上 jar 里不存在该类（新增类）；本节点已存在同名词条时需指纹一致
                if (actualBaseline != null && !actualBaseline.equals(ClassFingerprint.sha256Bytes(a.bytecode()))) {
                    // 目标节点已有同名类且内容不同——按新增类处理会覆盖已有定义，风险高，拒绝
                    results.add(new ClassResult(a.fqcn(), ApplyMode.FAILED,
                            "目标节点已存在同名类且与补丁字节码不一致（编译节点视其为新增类），拒绝"));
                    continue;
                }
            } else if (!a.baselineSha256().equals(actualBaseline)) {
                results.add(new ClassResult(a.fqcn(), ApplyMode.FAILED,
                        "基线指纹不一致: expect=" + a.baselineSha256() + ", actual=" + actualBaseline
                                + "（该类在新 build 中已被修改，补丁可能已过期）"));
                continue;
            }
            passed.add(a);
        }

        if (dryRun) {
            passed.forEach(a -> results.add(new ClassResult(a.fqcn(), ApplyMode.RETRANSFORM, "dry-run 校验通过")));
            boolean ok = results.stream().noneMatch(r -> r.mode() == ApplyMode.FAILED);
            return new ApplyResult(ok, ok ? "dry-run 校验通过" : "dry-run 存在校验失败的类", selfBuild, results);
        }

        // 正式生效：先整批 retransform（一次 safepoint），失败再逐类处理
        if (!passed.isEmpty()) {
            applyBatch(patchId, passed, loaded, results);
        }
        boolean ok = results.stream().noneMatch(r -> r.mode() == ApplyMode.FAILED);
        return new ApplyResult(ok, ok ? "apply 成功" : "部分类 apply 失败", selfBuild, results);
    }

    /**
     * 批量 retransform：所有类一次 {@code retransformClasses} 调用，只触发一次 safepoint。
     * 批量失败时逐类重试，结构性失败降级子类链。
     */
    private static void applyBatch(String patchId, List<Artifact> artifacts,
                                   Map<String, Class<?>> loaded, List<ClassResult> results) {
        HotfixTransformerRegistry.ensureRegistered();

        // 1. 全部写入登记表（含未加载类——transformer 常驻，首次加载时自动生效）
        Map<String, byte[]> classBytes = new LinkedHashMap<>();
        for (Artifact a : artifacts) {
            classBytes.put(a.fqcn(), a.bytecode());
        }
        HotfixTransformerRegistry.register(patchId, classBytes);

        // 2. 已加载类批量 retransform（先过 ClassStructure 前置预检：确定性判定替代异常关键字猜测）
        ClassLoader cl = HotfixEngine.class.getClassLoader();
        List<Class<?>> toRetransform = new ArrayList<>();
        Map<String, Class<?>> retransformTargets = new LinkedHashMap<>();
        for (Artifact a : artifacts) {
            Class<?> c = loaded.get(a.fqcn());
            if (c != null) {
                if (!HotfixAgent.inst.isModifiableClass(c)) {
                    HotfixTransformerRegistry.removeClass(patchId, a.fqcn());
                    results.add(new ClassResult(a.fqcn(), ApplyMode.FAILED, "类不可修改（isModifiableClass=false）"));
                    continue;
                }
                // 结构兼容预检：明确不兼容（新增/删除方法与字段、改继承等）直接走子类降级，
                // 不再让 retransform 试错（isStructuralError 猜关键字仅作兜底）。
                byte[] original = a.baselineMissing() ? null : ClassFingerprint.readOriginal(cl, a.fqcn());
                String incompatible = original == null ? null
                        : ClassStructure.incompatibleReason(original, a.bytecode());
                if (incompatible != null) {
                    results.addAll(subclassFallback(patchId, a.fqcn(), c, a.bytecode()));
                    continue;
                }
                toRetransform.add(c);
                retransformTargets.put(a.fqcn(), c);
            }
        }

        Set<String> pending = new java.util.HashSet<>(retransformTargets.keySet());
        if (!toRetransform.isEmpty()) {
            long start = System.currentTimeMillis();
            try {
                HotfixAgent.inst.retransformClasses(toRetransform.toArray(new Class<?>[0]));
                logger.info("[{}] 批量 retransform 成功: 类数={}, 耗时={}ms",
                        patchId, toRetransform.size(), System.currentTimeMillis() - start);
                pending.clear();
            } catch (Throwable batchError) {
                logger.warn("[{}] 批量 retransform 失败，转为逐类处理: {}", patchId, batchError.toString());
                // 3. 逐类重试 + 子类降级
                for (Map.Entry<String, Class<?>> e : retransformTargets.entrySet()) {
                    String fqcn = e.getKey();
                    try {
                        HotfixAgent.inst.retransformClasses(e.getValue());
                        pending.remove(fqcn);
                    } catch (Throwable singleError) {
                        pending.remove(fqcn);
                        if (isStructuralError(singleError)) {
                            results.addAll(subclassFallback(patchId, fqcn, e.getValue(), classBytes.get(fqcn)));
                        } else {
                            logger.error("[{}] retransform 失败（非结构性，不降级）: {}", patchId, fqcn, singleError);
                            HotfixTransformerRegistry.removeClass(patchId, fqcn);
                            results.add(new ClassResult(fqcn, ApplyMode.FAILED,
                                    "retransform 失败: " + singleError));
                        }
                    }
                }
            }
        }

        // 4. retransform 成功的类登记结果；未加载类由常驻 transformer 在首次加载时生效
        for (Artifact a : artifacts) {
            if (results.stream().anyMatch(r -> r.fqcn().equals(a.fqcn()))) {
                continue;
            }
            if (loaded.containsKey(a.fqcn())) {
                results.add(new ClassResult(a.fqcn(), ApplyMode.RETRANSFORM, "retransform 生效"));
            } else {
                results.add(new ClassResult(a.fqcn(), ApplyMode.RETRANSFORM,
                        "类未加载，补丁已登记，首次加载时自动生效"));
            }
        }
    }

    /** 子类降级（仅主类；结构变更导致 retransform 失败时调用） */
    private static List<ClassResult> subclassFallback(String patchId, String fqcn,
                                                      Class<?> oldClass, byte[] newBytes) {
        logger.warn("[{}] 结构变更，降级子类热更: {}", patchId, fqcn);
        // 从 retransform 登记表移除（子类模式不由 transformer 表达）
        HotfixTransformerRegistry.removeClass(patchId, fqcn);
        try {
            HotfixSubClassWrapper.hotfixFromBytes(oldClass, newBytes);
            HotfixTransformerRegistry.markMode(patchId, fqcn, HotfixTransformerRegistry.ApplyMode.SUBCLASS);
            return List.of(new ClassResult(fqcn, ApplyMode.SUBCLASS,
                    "结构变更，已降级子类热更（注意：子类模式补丁不可撤销，需重启节点回退）"));
        } catch (Exception e) {
            logger.error("[{}] 子类热更失败: {}", patchId, fqcn, e);
            return List.of(new ClassResult(fqcn, ApplyMode.FAILED, "子类降级失败: " + e.getMessage()));
        }
    }

    // ======================== 撤销 ========================

    /**
     * 撤销补丁（串行执行）：从登记表移除 → 批量 retransform → JVM 恢复原始字节码。
     * <p>
     * 子类降级类无法用 transformer 表达，只能提示重启回退。
     */
    public static ApplyResult revert(String patchId) {
        return serial("revert", () -> {
            String selfBuild = buildId();
            HotfixTransformerRegistry.PatchEntry entry = HotfixTransformerRegistry.patch(patchId);
            if (entry == null) {
                return new ApplyResult(false, "补丁不存在: " + patchId, selfBuild, List.of());
            }

            Map<String, byte[]> removed = HotfixTransformerRegistry.unregister(patchId);
            List<ClassResult> results = new ArrayList<>();

            // 收集被移除类的已加载 Class，批量 retransform 恢复原始字节码
            Map<String, Class<?>> loadedByInternalName = new LinkedHashMap<>();
            for (Class<?> c : HotfixAgent.inst.getAllLoadedClasses()) {
                loadedByInternalName.put(c.getName().replace('.', '/'), c);
            }
            List<Class<?>> toRestore = new ArrayList<>();
            for (String internalName : removed.keySet()) {
                Class<?> c = loadedByInternalName.get(internalName);
                if (c != null) {
                    toRestore.add(c);
                }
            }
            if (!toRestore.isEmpty()) {
                try {
                    HotfixAgent.inst.retransformClasses(toRestore.toArray(new Class<?>[0]));
                    logger.info("[{}] revert retransform 完成: 恢复 {} 个类", patchId, toRestore.size());
                } catch (Throwable e) {
                    logger.error("[{}] revert retransform 失败: {}", patchId, patchId, e);
                    results.add(new ClassResult(patchId, ApplyMode.FAILED, "恢复原始字节码失败: " + e));
                    return new ApplyResult(false, "revert 部分失败", selfBuild, results);
                }
            }
            removed.keySet().forEach(internalName -> results.add(new ClassResult(
                    internalName.replace('/', '.'), ApplyMode.RETRANSFORM, "已撤销，恢复原始字节码")));

            // 子类降级类提示不可撤销
            entry.modes().forEach((fqcn, mode) -> {
                if (mode == HotfixTransformerRegistry.ApplyMode.SUBCLASS) {
                    results.add(new ClassResult(fqcn, ApplyMode.SUBCLASS,
                            "子类模式补丁不可撤销（对象引用已替换），需重启节点回退"));
                }
            });
            return new ApplyResult(true, "revert 完成", selfBuild, results);
        });
    }

    // ======================== 内部工具 ========================

    /**
     * 持有全局串行锁在调用线程上执行任务。
     * <p>
     * 调用方（{@code HotfixActor} 的 Worker 线程 / 对账虚拟线程 / account HTTP 线程）本就阻塞等待结果，
     * 因此不再额外派发到专用线程，只保留互斥语义。超时只作用于<b>等锁</b>阶段：
     * 已经拿到锁的任务不设超时，避免补丁生效到一半就向上抛错。
     */
    private static <T> T serial(String action, Supplier<T> task) {
        if (!available()) {
            throw new IllegalStateException(
                    "HotfixAgent 未加载（hotfix.enabled=false 或 Attach 失败），无法执行 " + action);
        }
        boolean locked;
        try {
            locked = SERIAL_LOCK.tryLock(LOCK_TIMEOUT_MINUTES, TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("热更 " + action + " 等待串行锁被中断", e);
        }
        if (!locked) {
            throw new IllegalStateException("热更 " + action + " 等待串行锁超时（"
                    + LOCK_TIMEOUT_MINUTES + " 分钟），已有补丁正在编译或生效");
        }
        try {
            return task.get();
        } finally {
            SERIAL_LOCK.unlock();
        }
    }

    /** 结构变更类异常判定 */
    private static boolean isStructuralError(Throwable e) {
        if (e instanceof UnsupportedOperationException) {
            return true;
        }
        String msg = e.getMessage() != null ? e.getMessage() : "";
        return msg.contains("attempted to") || msg.contains("schema")
                || msg.contains("add") || msg.contains("delete") || msg.contains("hierarchy");
    }

    /** 包名白名单校验（仅允许 org.playmore.**，显式拒绝 JDK 内部包） */
    private static String validateClassName(String fqcn) {
        for (String prefix : DENIED_PACKAGE_PREFIXES) {
            if (fqcn.startsWith(prefix)) {
                return "禁止热更 JDK 内部包: " + fqcn;
            }
        }
        if (!fqcn.startsWith(ALLOWED_PACKAGE_PREFIX)) {
            return "仅允许热更 " + ALLOWED_PACKAGE_PREFIX + "** 下的类: " + fqcn;
        }
        return null;
    }

    private static String validateSources(Map<String, String> sources) {
        if (sources == null || sources.isEmpty()) {
            return "补丁为空";
        }
        if (sources.size() > MAX_SOURCE_COUNT) {
            return "单次提交文件数超过上限: " + sources.size() + " > " + MAX_SOURCE_COUNT;
        }
        for (Map.Entry<String, String> e : sources.entrySet()) {
            String deny = validateClassName(e.getKey());
            if (deny != null) {
                return deny;
            }
            int size = e.getValue().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            if (size > MAX_SOURCE_BYTES) {
                return "单文件源码超过大小上限: " + e.getKey() + " (" + size + " > " + MAX_SOURCE_BYTES + ")";
            }
        }
        return null;
    }

    /** 从已加载类中构建查找表（只遍历一次 getAllLoadedClasses） */
    private static Map<String, Class<?>> buildLoadedClassMap(List<Artifact> artifacts) {
        Set<String> names = new java.util.HashSet<>();
        artifacts.forEach(a -> names.add(a.fqcn()));
        Map<String, Class<?>> result = new LinkedHashMap<>();
        for (Class<?> clazz : HotfixAgent.inst.getAllLoadedClasses()) {
            if (names.contains(clazz.getName())) {
                result.put(clazz.getName(), clazz);
            }
        }
        return result;
    }
}
