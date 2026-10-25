package org.playmore.processor;

import com.google.auto.service.AutoService;

import javax.annotation.processing.AbstractProcessor;
import javax.annotation.processing.Processor;
import javax.annotation.processing.RoundEnvironment;
import javax.annotation.processing.SupportedAnnotationTypes;
import javax.annotation.processing.SupportedSourceVersion;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.PackageElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.tools.Diagnostic;
import java.util.List;
import java.util.Set;

/**
 * 作用域隔离（Scope Isolation）编译期检查器。
 * <p>
 * 为了在 Actor 模型下保证不同作用域之间的数据/线程隔离，项目将业务代码划分为以下作用域：
 * <ul>
 *   <li>{@code org.playmore.game.domain.logic.playerservice} —— 玩家作用域，在 PlayerActor 单线程内执行</li>
 *   <li>{@code org.playmore.game.domain.logic.globalservice} —— 全局作用域，在 GlobalVerticle 单线程内执行</li>
 *   <li>{@code org.playmore.game.domain.logic.shared} —— 跨作用域共享组件，必须自身线程安全</li>
 * </ul>
 * <p>
 * <b>本处理器强制执行以下规则</b>（编译期 ERROR）：
 * <ol>
 *   <li>所有业务作用域之间两两互禁 import（详见 {@link #SCOPES} 矩阵）</li>
 *   <li>共享作用域（{@code shared}）不得引用任一业务作用域</li>
 *   <li>共享作用域下的类的实例字段与 static 字段必须 {@code final}，且类型必须为不可变类型或已知线程安全并发容器</li>
 * </ol>
 * <p>
 * <b>实现方式</b>：通过 {@code @SupportedAnnotationTypes("*")} 在每一轮注解处理时扫描本轮
 * 全部 RootElement（即本次被编译的所有源文件的顶层类），按其所在包应用对应规则。
 *
 * @author zhangpeng
 */
@AutoService(Processor.class)
@SupportedAnnotationTypes("*")
@SupportedSourceVersion(SourceVersion.RELEASE_25)
public class ScopeIsolationProcessor extends AbstractProcessor {

    // ==================== 作用域定义 ====================

    /**
     * 业务作用域定义。
     * <p>
     * 每个作用域包含：包前缀、短名、是否共享作用域（字段必须 final + 线程安全）、
     * 禁止引用的其他作用域短名列表。
     * <p>
     * <b>隔离规则矩阵</b>（✅ = 允许；❌ = 编译期报 ERROR）：
     * <pre>
     *                player  global  shared
     *   player        ✅      ❌      ✅
     *   global        ❌      ✅      ✅
     *   shared        ❌      ❌      ✅
     * </pre>
     * <p>
     * <b>设计要点</b>：
     * <ul>
     *   <li>playerservice / globalservice 仍允许引用全局 shared（业务需要：MongoManager、PlayerManager 等）</li>
     *   <li>playerservice 与 globalservice 互禁：跨线程通讯只能走 EventBus</li>
     *   <li>shared 不得反向引用任一业务作用域</li>
     * </ul>
     */
    private static final List<Scope> SCOPES = List.of(
            new Scope(
                    "playerservice",
                    "org.playmore.game.domain.logic.playerservice",
                    false,
                    List.of("globalservice")
            ),
            new Scope(
                    "globalservice",
                    "org.playmore.game.domain.logic.globalservice",
                    false,
                    List.of("playerservice")
            ),
            new Scope(
                    "shared",
                    "org.playmore.game.domain.logic.shared",
                    true,
                    List.of("playerservice", "globalservice")
            )
    );

    /**
     * 单个作用域定义。
     *
     * @param name            短名（错误消息中使用）
     * @param packagePrefix   包前缀（全限定名）
     * @param shared          是否共享作用域（字段必须 final + 线程安全）
     * @param forbiddenScopes 禁止引用的其他作用域短名列表
     */
    private record Scope(String name,
                         String packagePrefix,
                         boolean shared,
                         List<String> forbiddenScopes) {
        boolean contains(String pkg) {
            return pkg.equals(packagePrefix) || pkg.startsWith(packagePrefix + ".");
        }
    }

    // ==================== shared 作用域允许的线程安全并发容器 ====================

    /**
     * shared 作用域允许的字段类型（全限定名精确匹配）。
     * <p>
     * 除了基本类型、String、枚举、不可变类型（由 {@link #SHARED_SAFE_PREFIXES} 前缀放行）外，
     * 共享单例只能持有这些 JUC 并发容器 / 原子类型作为字段。
     */
    private static final List<String> SHARED_ALLOWED_CONCURRENT_TYPES = List.of(
            // 并发容器
            "java.util.concurrent.ConcurrentHashMap",
            "java.util.concurrent.ConcurrentSkipListMap",
            "java.util.concurrent.ConcurrentSkipListSet",
            "java.util.concurrent.ConcurrentLinkedQueue",
            "java.util.concurrent.ConcurrentLinkedDeque",
            "java.util.concurrent.CopyOnWriteArrayList",
            "java.util.concurrent.CopyOnWriteArraySet",
            // 原子类型（共享单例允许使用，因为本身就是线程安全原语）
            "java.util.concurrent.atomic.AtomicInteger",
            "java.util.concurrent.atomic.AtomicLong",
            "java.util.concurrent.atomic.AtomicBoolean",
            "java.util.concurrent.atomic.AtomicReference",
            "java.util.concurrent.atomic.LongAdder",
            "java.util.concurrent.atomic.DoubleAdder",
            // Caffeine 缓存（本身线程安全：内部基于 ConcurrentHashMap + 异步淘汰）
            "com.github.benmanes.caffeine.cache.Cache",
            "com.github.benmanes.caffeine.cache.LoadingCache",
            "com.github.benmanes.caffeine.cache.AsyncCache",
            "com.github.benmanes.caffeine.cache.AsyncLoadingCache",
            // 多级缓存（CHM 索引 + 零锁读 + 维护线程串行化顺序结构）
            "org.playmore.api.cache.multilevel.MultiLevelCache",
            // 登录准入（原子计数 + 无锁队列，等待只走 PmFuture.await）
            "org.playmore.game.domain.logic.shared.LoginAdmission"
    );

    /**
     * 集合接口（JDK 层面类型擦除，编译期无法判断实际实现类线程安全性）。
     * <p>
     * 典型合法用法：{@code private final Set<Long> s = ConcurrentHashMap.newKeySet();}
     * 此时声明类型是 {@code Set}，但运行期是线程安全的 KeySetView。
     * <p>
     * 对此类声明类型我们放行（信任开发者）。仅对下方 {@link #SHARED_FORBIDDEN_IMPL_TYPES}
     * 中的"明确可变实现类"（{@code HashMap} / {@code ArrayList} 等）报错。
     */
    private static final List<String> COLLECTION_INTERFACE_TYPES = List.of(
            "java.util.Collection",
            "java.util.List",
            "java.util.Set",
            "java.util.Map",
            "java.util.Queue",
            "java.util.Deque",
            "java.util.SortedMap",
            "java.util.SortedSet",
            "java.util.NavigableMap",
            "java.util.NavigableSet",
            "java.util.concurrent.ConcurrentMap",
            "java.util.concurrent.BlockingQueue",
            "java.util.concurrent.BlockingDeque"
    );

    /**
     * 明确可变、非线程安全的集合实现类——shared 作用域下禁止作为字段声明类型。
     */
    private static final List<String> SHARED_FORBIDDEN_IMPL_TYPES = List.of(
            "java.util.HashMap",
            "java.util.LinkedHashMap",
            "java.util.TreeMap",
            "java.util.WeakHashMap",
            "java.util.IdentityHashMap",
            "java.util.EnumMap",
            "java.util.ArrayList",
            "java.util.LinkedList",
            "java.util.ArrayDeque",
            "java.util.HashSet",
            "java.util.LinkedHashSet",
            "java.util.TreeSet",
            "java.util.PriorityQueue",
            "java.util.Stack",
            "java.util.Vector",
            "java.util.Hashtable",
            "java.util.Properties"
    );

    /**
     * shared 作用域允许作为字段类型的包前缀（不可变 / 线程安全）。
     */
    private static final List<String> SHARED_SAFE_PREFIXES = List.of(
            "java.lang.",                      // String, Integer, Long 等（StringBuilder 等会在下面的精确黑名单里拦住）
            "java.math.",                      // BigDecimal, BigInteger
            "java.time.",                      // LocalDate, Instant 等
            "java.util.Optional",
            "java.util.UUID",
            "java.util.regex.Pattern",
            "java.util.Locale",
            "com.google.common.collect.Immutable",
            "com.google.protobuf.",
            "org.apache.logging.log4j."
    );

    /**
     * java.lang 前缀下仍然不安全、不允许出现在 shared 字段中的类型
     */
    private static final List<String> JAVA_LANG_BLACKLIST = List.of(
            "java.lang.StringBuilder",
            "java.lang.StringBuffer",
            "java.lang.ThreadLocal",
            "java.lang.InheritableThreadLocal",
            "java.lang.Thread"
    );

    @Override
    public boolean process(Set<? extends TypeElement> annotations, RoundEnvironment roundEnv) {
        for (Element root : roundEnv.getRootElements()) {
            if (!(root instanceof TypeElement typeElement)) {
                continue;
            }
            String pkg = packageOf(typeElement);
            if (pkg == null) {
                continue;
            }

            Scope selfScope = findScope(pkg);
            if (selfScope == null) {
                continue;
            }

            // 规则 1/2：检查所有禁止引用的作用域
            for (String forbiddenName : selfScope.forbiddenScopes()) {
                Scope forbidden = findScopeByName(forbiddenName);
                if (forbidden != null) {
                    checkImportScope(typeElement, forbidden.packagePrefix(),
                            selfScope.name(), forbidden.name());
                }
            }

            // 规则 3：共享作用域的字段必须 final + 线程安全
            if (selfScope.shared()) {
                checkSharedFields(typeElement, selfScope);
            }
        }
        // 不消费注解
        return false;
    }

    // ==================== 作用域归属判断 ====================

    /**
     * 按包路径查找类所属的作用域。
     * <p>
     * 返回最长前缀匹配的作用域，避免较短的包前缀盖住更具体的子包。
     */
    private static Scope findScope(String pkg) {
        Scope best = null;
        int bestLen = -1;
        for (Scope s : SCOPES) {
            if (s.contains(pkg) && s.packagePrefix().length() > bestLen) {
                best = s;
                bestLen = s.packagePrefix().length();
            }
        }
        return best;
    }

    private static Scope findScopeByName(String name) {
        for (Scope s : SCOPES) {
            if (s.name().equals(name)) {
                return s;
            }
        }
        return null;
    }

    private static String packageOf(TypeElement typeElement) {
        Element e = typeElement.getEnclosingElement();
        while (e != null && e.getKind() != ElementKind.PACKAGE) {
            e = e.getEnclosingElement();
        }
        return e instanceof PackageElement pe ? pe.getQualifiedName().toString() : null;
    }

    // ==================== 规则 1/2：跨作用域禁止引用 ====================

    /**
     * 扫描类中所有出现的 TypeMirror（字段、方法签名、父类、接口等），
     * 禁止引用指定禁区作用域下的类型。
     */
    private void checkImportScope(TypeElement typeElement,
                                  String forbiddenScopePrefix,
                                  String selfScopeName, String forbiddenScopeName) {
        // 父类
        checkTypeNotInScope(typeElement.getSuperclass(), forbiddenScopePrefix,
                typeElement, typeElement, selfScopeName, forbiddenScopeName, "父类");
        // 接口
        for (TypeMirror iface : typeElement.getInterfaces()) {
            checkTypeNotInScope(iface, forbiddenScopePrefix,
                    typeElement, typeElement, selfScopeName, forbiddenScopeName, "接口");
        }
        // 字段 / 方法参数 / 方法返回值
        for (Element member : typeElement.getEnclosedElements()) {
            switch (member.getKind()) {
                case FIELD -> checkTypeNotInScope(member.asType(), forbiddenScopePrefix,
                        member, typeElement, selfScopeName, forbiddenScopeName, "字段");
                case METHOD, CONSTRUCTOR -> {
                    javax.lang.model.element.ExecutableElement method =
                            (javax.lang.model.element.ExecutableElement) member;
                    checkTypeNotInScope(method.getReturnType(), forbiddenScopePrefix,
                            method, typeElement, selfScopeName, forbiddenScopeName, "方法返回值");
                    for (VariableElement param : method.getParameters()) {
                        checkTypeNotInScope(param.asType(), forbiddenScopePrefix,
                                param, typeElement, selfScopeName, forbiddenScopeName, "方法参数");
                    }
                }
                default -> { /* 忽略其他成员 */ }
            }
        }
    }

    private void checkTypeNotInScope(TypeMirror typeMirror, String forbiddenScopePrefix,
                                     Element errorAnchor, TypeElement ownerClass,
                                     String selfScopeName, String forbiddenScopeName,
                                     String location) {
        String qn = getQualifiedTypeName(typeMirror);
        if (qn == null) {
            return;
        }
        if (qn.startsWith(forbiddenScopePrefix + ".") || qn.equals(forbiddenScopePrefix)) {
            processingEnv.getMessager().printMessage(
                    Diagnostic.Kind.ERROR,
                    String.format(
                            "[作用域隔离] %s 作用域的类 '%s' 的 %s 引用了 %s 作用域的类型 '%s'。"
                                    + "不同作用域运行在不同 Verticle 单线程上下文中，禁止直接 import。"
                                    + "跨作用域通讯请通过 EventBus（send/publish/request）。",
                            selfScopeName, ownerClass.getQualifiedName(),
                            location, forbiddenScopeName, qn
                    ),
                    errorAnchor
            );
        }
        // 递归检查泛型参数
        if (typeMirror instanceof DeclaredType dt) {
            for (TypeMirror arg : dt.getTypeArguments()) {
                checkTypeNotInScope(arg, forbiddenScopePrefix, errorAnchor, ownerClass,
                        selfScopeName, forbiddenScopeName, location + " 的泛型参数");
            }
        }
    }

    // ==================== 规则 3：共享作用域的字段收紧 ====================

    private void checkSharedFields(TypeElement typeElement, Scope selfScope) {
        // 跳过枚举、注解、record（record 组件由编译器保证 final）
        if (typeElement.getKind() == ElementKind.ENUM
                || typeElement.getKind() == ElementKind.ANNOTATION_TYPE
                || typeElement.getKind() == ElementKind.RECORD) {
            return;
        }
        // 跳过 @PerVerticleInstance 标记的类：类定义共用但实例不跨线程，
        // 由开发者自行保证不把实例传到其它 Verticle。
        if (hasPerVerticleInstanceAnnotation(typeElement)) {
            return;
        }
        for (Element member : typeElement.getEnclosedElements()) {
            if (member.getKind() != ElementKind.FIELD) {
                continue;
            }
            VariableElement field = (VariableElement) member;
            Set<Modifier> modifiers = field.getModifiers();
            boolean isFinal = modifiers.contains(Modifier.FINAL);

            // 规则 3a：必须 final
            if (!isFinal) {
                processingEnv.getMessager().printMessage(
                        Diagnostic.Kind.ERROR,
                        String.format(
                                "[作用域隔离-%s] 共享组件 '%s' 的字段 '%s' 不是 final。"
                                        + "shared 作用域下的类会被多个 Verticle 线程共享访问，"
                                        + "字段必须声明为 final 且使用线程安全类型。",
                                selfScope.name(), typeElement.getQualifiedName(), field.getSimpleName()
                        ),
                        field
                );
                continue;
            }

            TypeMirror fieldType = field.asType();
            // 规则 3b：不允许数组
            if (fieldType.getKind() == TypeKind.ARRAY) {
                processingEnv.getMessager().printMessage(
                        Diagnostic.Kind.ERROR,
                        String.format(
                                "[作用域隔离-%s] 共享组件 '%s' 的字段 '%s' 为数组类型（%s）。"
                                        + "数组内容始终可变，请改用不可变集合（List.of / Map.of）或并发容器。",
                                selfScope.name(), typeElement.getQualifiedName(),
                                field.getSimpleName(), fieldType
                        ),
                        field
                );
                continue;
            }

            // 基本类型直接放行
            if (fieldType.getKind().isPrimitive()) {
                continue;
            }

            // 规则 3c：声明类型必须通过安全判定
            String qn = getQualifiedTypeName(fieldType);
            // 3c-1：明确可变实现类 → 报错
            if (qn != null && SHARED_FORBIDDEN_IMPL_TYPES.contains(qn)) {
                processingEnv.getMessager().printMessage(
                        Diagnostic.Kind.ERROR,
                        String.format(
                                "[作用域隔离-%s] 共享组件 '%s' 的字段 '%s' 的声明类型为 '%s'，"
                                        + "这是明确的非线程安全可变实现类。"
                                        + "请改用 JUC 并发容器（如 ConcurrentHashMap / CopyOnWriteArrayList），"
                                        + "或使用集合接口（Set/List/Map）+ 线程安全工厂方法（如 ConcurrentHashMap.newKeySet()）。",
                                selfScope.name(), typeElement.getQualifiedName(),
                                field.getSimpleName(), qn
                        ),
                        field
                );
                continue;
            }
            // 3c-2：其他类型需通过安全判定
            if (!isSharedSafeType(fieldType)) {
                processingEnv.getMessager().printMessage(
                        Diagnostic.Kind.ERROR,
                        String.format(
                                "[作用域隔离-%s] 共享组件 '%s' 的字段 '%s'（类型: %s）不是线程安全类型。"
                                        + "shared 作用域下的字段只允许基本类型、String、枚举、Protobuf、不可变集合、"
                                        + "JUC 并发容器（ConcurrentHashMap、CopyOnWriteArrayList、Atomic* 等），"
                                        + "或通过线程安全工厂方法创建的集合接口（Set/List/Map）。"
                                        + "业务状态请放入对应的业务作用域内部管理。",
                                selfScope.name(), typeElement.getQualifiedName(),
                                field.getSimpleName(),
                                qn != null ? qn : fieldType
                        ),
                        field
                );
            }
        }
    }

    private boolean isSharedSafeType(TypeMirror typeMirror) {
        return isSharedSafeType(typeMirror, new java.util.HashSet<>());
    }

    /**
     * 判定给定类型是否允许出现在 shared 作用域类的字段声明位置。
     * <p>
     * 依次按以下规则放行（任一命中即通过）：
     * <ol>
     *   <li>基本类型（{@code int} / {@code long} 等）</li>
     *   <li>{@link #JAVA_LANG_BLACKLIST} 精确黑名单 → 拒绝（优先级最高，拦住 StringBuilder 等）</li>
     *   <li>集合接口（List/Set/Map 等）：编译期无法判断实现类线程安全性，信任开发者</li>
     *   <li>{@link #SHARED_ALLOWED_CONCURRENT_TYPES} 精确允许的 JUC 并发容器 / 原子类型</li>
     *   <li>枚举类型（枚举实例本身不可变、单例）</li>
     *   <li>{@link #SHARED_SAFE_PREFIXES} 前缀白名单（JDK 不可变值类 / Protobuf / 日志 SDK 等）</li>
     *   <li><b>深度不可变 {@code record}</b>：要求类为 record 且其所有 component 类型递归满足 1~7</li>
     * </ol>
     * <p>
     * 这等价于：<b>不开任何注解后门，只要结构上能被编译器证明不可变/线程安全的类型才放行</b>。
     *
     * @param visited 递归过程中已访问的类型全限定名集合，用于防止 record 自引用 / 循环引用时栈溢出
     */
    private boolean isSharedSafeType(TypeMirror typeMirror, Set<String> visited) {
        // 基本类型直接放行（用于 record component 的递归判定）
        if (typeMirror.getKind().isPrimitive()) {
            return true;
        }
        if (typeMirror.getKind() != TypeKind.DECLARED) {
            return false;
        }
        String qn = getQualifiedTypeName(typeMirror);
        if (qn == null) {
            return false;
        }

        // 1. 精确黑名单：java.lang 下的可变类型（优先级最高）
        for (String blk : JAVA_LANG_BLACKLIST) {
            if (qn.equals(blk)) {
                return false;
            }
        }
        // 2. 集合接口：编译期无法确定实现类线程安全性，信任开发者
        //    典型合法模式：private final Set<Long> s = ConcurrentHashMap.newKeySet();
        if (COLLECTION_INTERFACE_TYPES.contains(qn)) {
            return true;
        }
        // 3. 精确允许：JUC 并发容器 / 原子类型
        for (String allowed : SHARED_ALLOWED_CONCURRENT_TYPES) {
            if (qn.equals(allowed)) {
                return true;
            }
        }
        // 4. 枚举类型
        if (typeMirror instanceof DeclaredType dt
                && dt.asElement() instanceof TypeElement te
                && te.getKind() == ElementKind.ENUM) {
            return true;
        }
        // 5. 前缀白名单（JDK 不可变值类 / Protobuf 等）
        for (String prefix : SHARED_SAFE_PREFIXES) {
            if (qn.startsWith(prefix)) {
                return true;
            }
        }
        // 6. 深度不可变 record：要求类本身是 record，且所有 component 类型递归安全
        if (typeMirror instanceof DeclaredType dt2
                && dt2.asElement() instanceof TypeElement te2
                && te2.getKind() == ElementKind.RECORD) {
            // 环检测：正在判定中的类型视为"暂定通过"，避免 record A 内嵌 A 导致的无限递归
            if (!visited.add(qn)) {
                return true;
            }
            try {
                // 遍历 record 的所有 component
                for (Element enclosed : te2.getEnclosedElements()) {
                    if (enclosed.getKind() == ElementKind.RECORD_COMPONENT) {
                        TypeMirror compType = enclosed.asType();
                        // component 类型必须是基本类型、或递归安全的可共享类型
                        if (!isSharedSafeType(compType, visited)) {
                            return false;
                        }
                        // component 如果是泛型参数化类型，还需要泛型参数本身也安全
                        // （例如 record R(Map<String, Foo> m) {} 里的 Foo 也得安全）
                        if (compType instanceof DeclaredType compDt) {
                            for (TypeMirror typeArg : compDt.getTypeArguments()) {
                                if (!isSharedSafeType(typeArg, visited)) {
                                    return false;
                                }
                            }
                        }
                    }
                }
                return true;
            } finally {
                visited.remove(qn);
            }
        }
        return false;
    }

    // ==================== 工具方法 ====================

    /**
     * 判断给定类型是否标注了 {@code @PerVerticleInstance}，
     * 用于让"类定义共用但实例不跨线程"的类豁免共享作用域的字段检查。
     * <p>
     * 通过注解的全限定名匹配，避免 Processor 模块反向依赖 api 模块的具体类型。
     */
    private static boolean hasPerVerticleInstanceAnnotation(TypeElement typeElement) {
        for (javax.lang.model.element.AnnotationMirror am : typeElement.getAnnotationMirrors()) {
            Element annoEl = am.getAnnotationType().asElement();
            if (annoEl instanceof TypeElement te
                    && "org.playmore.api.annotation.PerVerticleInstance"
                            .equals(te.getQualifiedName().toString())) {
                return true;
            }
        }
        return false;
    }

    private static String getQualifiedTypeName(TypeMirror typeMirror) {
        if (typeMirror == null || typeMirror.getKind() != TypeKind.DECLARED) {
            return null;
        }
        DeclaredType dt = (DeclaredType) typeMirror;
        if (dt.asElement() instanceof TypeElement te) {
            return te.getQualifiedName().toString();
        }
        return null;
    }
}
