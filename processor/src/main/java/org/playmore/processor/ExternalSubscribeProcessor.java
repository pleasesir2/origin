package org.playmore.processor;

import com.google.auto.service.AutoService;

import javax.annotation.processing.AbstractProcessor;
import javax.annotation.processing.Processor;
import javax.annotation.processing.RoundEnvironment;
import javax.annotation.processing.SupportedSourceVersion;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.*;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.tools.Diagnostic;
import java.util.List;
import java.util.Set;

/**
 * {@code @ExternalSubscribe} 编译期安全检查器。
 * <p>
 * 由于 {@code @ExternalSubscribe} 标注的方法所在类在运行时以<b>单例</b>形式被多个 Verticle 线程共享，
 * 任何可变的成员变量都会导致线程安全问题。此处理器在编译期强制执行以下规则：
 * <ul>
 *   <li>❌ 禁止非 final 的实例字段（可变状态，线程不安全）</li>
 *   <li>❌ 禁止非 final 的 static 字段（全局可变状态，更不安全）</li>
 *   <li>❌ 禁止 final / static final 字段的类型为可变集合、容器、原子类型、锁、缓冲区、线程相关类型等</li>
 *   <li>❌ 禁止 final / static final 字段为数组类型（数组内容始终可变）</li>
 *   <li>✅ 允许 static final / final 字段为不可变类型（基本类型、String、枚举、Logger、Protobuf 消息等）</li>
 * </ul>
 * <p>
 * 覆盖的可变类型包括 12 大类：
 * <ol>
 *   <li>Java 标准集合（接口 + 实现类）</li>
 *   <li>Java 并发容器</li>
 *   <li>原子类型</li>
 *   <li>同步原语（锁、信号量、栅栏等）</li>
 *   <li>可变缓冲区 / IO</li>
 *   <li>线程相关类型</li>
 *   <li>异步 Future / Promise</li>
 *   <li>Java 可变工具类</li>
 *   <li>Netty 可变类型</li>
 *   <li>Vert.x 可变类型</li>
 *   <li>缓存框架</li>
 *   <li>原生数组（通过 TypeKind.ARRAY 检查）</li>
 * </ol>
 *
 * @author zhangpeng
 */
@AutoService(Processor.class)
@SupportedSourceVersion(SourceVersion.RELEASE_25)
public class ExternalSubscribeProcessor extends AbstractProcessor {

    private static final String EXTERNAL_SUBSCRIBE_ANNOTATION =
            "org.playmore.api.annotation.ExternalSubscribe";

    // ==================== 可变类型清单（按全限定名精确匹配） ====================

    /**
     * 已知的可变类型全限定名。
     * 如果 final 字段的类型（擦除泛型后的原始类型）匹配其中之一，则认为该字段线程不安全。
     */
    private static final List<String> MUTABLE_TYPES = List.of(

            // ── ① Java 标准集合（接口 + 实现类）──
            "java.util.Map",
            "java.util.List",
            "java.util.Set",
            "java.util.Collection",
            "java.util.Queue",
            "java.util.Deque",
            "java.util.SortedMap",
            "java.util.SortedSet",
            "java.util.NavigableMap",
            "java.util.NavigableSet",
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
            "java.util.EnumSet",
            "java.util.PriorityQueue",
            "java.util.Stack",
            "java.util.Vector",
            "java.util.Hashtable",
            "java.util.Dictionary",
            "java.util.Properties",

            // ── ② Java 并发容器 ──
            "java.util.concurrent.ConcurrentHashMap",
            "java.util.concurrent.ConcurrentSkipListMap",
            "java.util.concurrent.ConcurrentSkipListSet",
            "java.util.concurrent.ConcurrentLinkedQueue",
            "java.util.concurrent.ConcurrentLinkedDeque",
            "java.util.concurrent.CopyOnWriteArrayList",
            "java.util.concurrent.CopyOnWriteArraySet",
            "java.util.concurrent.ConcurrentMap",
            "java.util.concurrent.BlockingQueue",
            "java.util.concurrent.BlockingDeque",
            "java.util.concurrent.TransferQueue",
            "java.util.concurrent.LinkedBlockingQueue",
            "java.util.concurrent.ArrayBlockingQueue",
            "java.util.concurrent.PriorityBlockingQueue",
            "java.util.concurrent.SynchronousQueue",
            "java.util.concurrent.LinkedBlockingDeque",
            "java.util.concurrent.LinkedTransferQueue",
            "java.util.concurrent.DelayQueue",

            // ── ③ 原子类型（内部状态可变） ──
            "java.util.concurrent.atomic.AtomicInteger",
            "java.util.concurrent.atomic.AtomicLong",
            "java.util.concurrent.atomic.AtomicBoolean",
            "java.util.concurrent.atomic.AtomicReference",
            "java.util.concurrent.atomic.AtomicIntegerArray",
            "java.util.concurrent.atomic.AtomicLongArray",
            "java.util.concurrent.atomic.AtomicReferenceArray",
            "java.util.concurrent.atomic.AtomicStampedReference",
            "java.util.concurrent.atomic.AtomicMarkableReference",
            "java.util.concurrent.atomic.LongAdder",
            "java.util.concurrent.atomic.LongAccumulator",
            "java.util.concurrent.atomic.DoubleAdder",
            "java.util.concurrent.atomic.DoubleAccumulator",

            // ── ④ 同步原语（锁、信号量、栅栏等） ──
            "java.util.concurrent.locks.ReentrantLock",
            "java.util.concurrent.locks.ReentrantReadWriteLock",
            "java.util.concurrent.locks.StampedLock",
            "java.util.concurrent.Semaphore",
            "java.util.concurrent.CountDownLatch",
            "java.util.concurrent.CyclicBarrier",
            "java.util.concurrent.Phaser",
            "java.util.concurrent.Exchanger",

            // ── ⑤ 可变缓冲区 / IO ──
            "java.lang.StringBuilder",
            "java.lang.StringBuffer",
            "java.nio.ByteBuffer",
            "java.nio.CharBuffer",
            "java.nio.ShortBuffer",
            "java.nio.IntBuffer",
            "java.nio.LongBuffer",
            "java.nio.FloatBuffer",
            "java.nio.DoubleBuffer",
            "java.io.ByteArrayOutputStream",
            "java.io.ByteArrayInputStream",

            // ── ⑥ 线程相关（跨线程状态污染） ──
            "java.lang.ThreadLocal",
            "java.lang.InheritableThreadLocal",
            "java.lang.Thread",
            "java.util.concurrent.ThreadPoolExecutor",
            "java.util.concurrent.ScheduledThreadPoolExecutor",
            "java.util.concurrent.ExecutorService",
            "java.util.concurrent.ScheduledExecutorService",
            "java.util.concurrent.ForkJoinPool",

            // ── ⑦ 异步 Future / Promise（持有可变结果引用） ──
            "java.util.concurrent.CompletableFuture",
            "java.util.concurrent.FutureTask",

            // ── ⑧ Java 可变工具类 ──
            "java.util.BitSet",
            "java.util.Random",
            "java.security.SecureRandom",
            "java.util.Date",
            "java.util.Calendar",
            "java.util.GregorianCalendar",
            "java.text.SimpleDateFormat",
            "java.text.DateFormat",
            "java.util.Formatter",

            // ── ⑨ Netty 可变类型 ──
            "io.netty.buffer.ByteBuf",
            "io.netty.buffer.CompositeByteBuf",
            "io.netty.buffer.Unpooled",
            "io.netty.channel.Channel",
            "io.netty.channel.ChannelHandlerContext",
            "io.netty.channel.group.ChannelGroup",
            "io.netty.channel.group.DefaultChannelGroup",
            "io.netty.util.HashedWheelTimer",

            // ── ⑩ Vert.x 可变类型 ──
            "io.vertx.core.json.JsonObject",
            "io.vertx.core.json.JsonArray",
            "io.vertx.core.buffer.Buffer",
            "io.vertx.core.shareddata.LocalMap",

            // ── ⑪ 缓存框架（内部可变） ──
            "com.github.benmanes.caffeine.cache.Cache",
            "com.github.benmanes.caffeine.cache.LoadingCache",
            "com.github.benmanes.caffeine.cache.AsyncCache",
            "com.github.benmanes.caffeine.cache.AsyncLoadingCache",
            "com.google.common.cache.Cache",
            "com.google.common.cache.LoadingCache"
    );

    // ==================== 安全类型白名单（按前缀匹配放行） ====================

    /**
     * 已知的不可变 / 线程安全类型前缀。
     * 如果字段类型匹配这些前缀，直接放行。
     * <p>
     * 注意：java.lang.StringBuilder / java.lang.StringBuffer / java.lang.ThreadLocal
     * 虽然前缀匹配 java.lang.* 但在 {@link #MUTABLE_TYPES} 中有精确匹配，
     * 检查顺序为「先匹配可变类型，再匹配安全类型」，所以不会误放。
     */
    private static final List<String> SAFE_TYPE_PREFIXES = List.of(
            // Java 标准不可变类型
            "java.lang.",                                   // String, Integer, Long, Boolean 等（StringBuilder/StringBuffer/ThreadLocal 已在可变列表中精确拦截）
            "java.math.",                                   // BigDecimal, BigInteger
            "java.time.",                                   // LocalDate, Instant, Duration, Period 等
            "java.util.Optional",                           // 不可变容器
            "java.util.UUID",                               // 不可变
            "java.util.regex.Pattern",                      // 不可变
            "java.net.URI",                                 // 不可变
            "java.net.URL",                                 // 实质不可变
            "java.nio.charset.Charset",                     // 不可变
            "java.nio.file.Path",                           // 不可变
            "java.util.Locale",                             // 不可变
            "java.lang.reflect.",                           // Class, Method, Field, Constructor 等反射元素

            // 日志框架（线程安全）
            "org.apache.logging.log4j.",                    // Logger, LogManager

            // Guava 不可变集合
            "com.google.common.collect.Immutable",          // ImmutableList, ImmutableMap, ImmutableSet 等

            // Google Guice（线程安全的注入器 / Provider）
            "com.google.inject.",                           // Injector, Provider, Key 等

            // Typesafe Config（不可变配置）
            "com.typesafe.config.",                         // Config, ConfigValue 等

            // Micrometer 指标（线程安全）
            "io.micrometer.core.instrument.",               // MeterRegistry, Counter, Timer, Gauge 等

            // Protobuf 生成类（不可变消息）
            "com.google.protobuf."                          // GeneratedMessage, Message, Parser 等
    );

    @Override
    public Set<String> getSupportedAnnotationTypes() {
        return Set.of(EXTERNAL_SUBSCRIBE_ANNOTATION);
    }

    @Override
    public boolean process(Set<? extends TypeElement> annotations, RoundEnvironment roundEnv) {
        for (TypeElement annotation : annotations) {
            for (Element element : roundEnv.getElementsAnnotatedWith(annotation)) {
                // @ExternalSubscribe 标注在方法上，获取其所属类
                if (element.getKind() != ElementKind.METHOD) {
                    continue;
                }
                Element enclosingClass = element.getEnclosingElement();
                if (enclosingClass == null || !enclosingClass.getKind().isClass()) {
                    continue;
                }
                checkClassFields((TypeElement) enclosingClass);
            }
        }
        // 不消费注解，允许其他处理器继续处理
        return false;
    }

    /**
     * 检查类中的所有字段是否符合安全规则
     */
    private void checkClassFields(TypeElement classElement) {
        for (Element member : classElement.getEnclosedElements()) {
            if (member.getKind() != ElementKind.FIELD) {
                continue;
            }
            VariableElement field = (VariableElement) member;
            Set<Modifier> modifiers = field.getModifiers();
            boolean isStatic = modifiers.contains(Modifier.STATIC);
            boolean isFinal = modifiers.contains(Modifier.FINAL);

            // ── 规则 1：非 final 字段 → 直接报错 ──
            if (!isFinal) {
                String fieldDesc = isStatic ? "static 非 final" : "非 final 实例";
                reportError(classElement, field, fieldDesc,
                        "请将该字段声明为 final，或移除该字段。");
                continue;
            }

            // ── 规则 2：final 数组类型 → 报错（数组内容始终可变） ──
            TypeMirror fieldType = field.asType();
            if (fieldType.getKind() == TypeKind.ARRAY) {
                String fieldDesc = isStatic ? "static final" : "final 实例";
                reportError(classElement, field, fieldDesc,
                        String.format("该字段类型为数组 '%s'，数组内容始终可变，"
                                        + "即使引用声明为 final 也无法保证线程安全。"
                                        + "请改用不可变集合（如 List.of()），或移除该字段。",
                                fieldType));
                continue;
            }

            // ── 规则 3：final 声明类型 → 检查是否为已知可变容器类型 ──
            String typeName = getErasedTypeName(fieldType);
            if (typeName != null && isMutableType(typeName)) {
                String fieldDesc = isStatic ? "static final" : "final 实例";
                String category = getMutableCategory(typeName);
                reportError(classElement, field, fieldDesc,
                        String.format("该字段类型 '%s' 为%s，即使引用不可变，其内部状态仍可被多线程并发修改。\n"
                                        + "建议: %s",
                                typeName, category, getSuggestion(typeName)));
            }
        }
    }

    /**
     * 获取类型擦除后的全限定名
     */
    private String getErasedTypeName(TypeMirror typeMirror) {
        if (typeMirror.getKind() != TypeKind.DECLARED) {
            return null;
        }
        DeclaredType declaredType = (DeclaredType) typeMirror;
        Element typeElement = declaredType.asElement();
        if (typeElement instanceof TypeElement te) {
            return te.getQualifiedName().toString();
        }
        return null;
    }

    /**
     * 判断给定的全限定类型名是否为已知的可变类型。
     * <p>
     * 检查顺序：先精确匹配可变类型列表 → 再按前缀匹配安全类型白名单。
     */
    private boolean isMutableType(String qualifiedName) {
        // 1. 精确匹配可变类型（优先，因为 StringBuilder 等在 java.lang.* 下但不安全）
        for (String mutableType : MUTABLE_TYPES) {
            if (qualifiedName.equals(mutableType)) {
                return true;
            }
        }
        // 2. 前缀匹配安全类型白名单 → 不是可变类型
        //    （到这里说明没命中可变类型列表，检查是否在安全白名单中）
        // 注意：这里不需要再做什么，因为不在 MUTABLE_TYPES 中的类型默认放行
        return false;
    }

    /**
     * 获取可变类型的分类描述（用于输出更精准的错误信息）
     */
    private String getMutableCategory(String qualifiedName) {
        if (qualifiedName.startsWith("java.util.concurrent.atomic.")) {
            return "原子类型（内部状态可变）";
        }
        if (qualifiedName.startsWith("java.util.concurrent.locks.")
                || qualifiedName.equals("java.util.concurrent.Semaphore")
                || qualifiedName.equals("java.util.concurrent.CountDownLatch")
                || qualifiedName.equals("java.util.concurrent.CyclicBarrier")
                || qualifiedName.equals("java.util.concurrent.Phaser")
                || qualifiedName.equals("java.util.concurrent.Exchanger")) {
            return "同步原语（锁/信号量/栅栏）";
        }
        if (qualifiedName.startsWith("java.util.concurrent.")) {
            return "并发容器（内容可变）";
        }
        if (qualifiedName.startsWith("java.util.")) {
            return "可变集合/工具类";
        }
        if (qualifiedName.equals("java.lang.StringBuilder")
                || qualifiedName.equals("java.lang.StringBuffer")) {
            return "可变字符序列";
        }
        if (qualifiedName.startsWith("java.nio.")) {
            return "可变缓冲区";
        }
        if (qualifiedName.startsWith("java.io.")) {
            return "可变 IO 流";
        }
        if (qualifiedName.equals("java.lang.ThreadLocal")
                || qualifiedName.equals("java.lang.InheritableThreadLocal")) {
            return "线程局部变量（跨线程状态污染）";
        }
        if (qualifiedName.equals("java.lang.Thread")
                || qualifiedName.contains("ThreadPoolExecutor")
                || qualifiedName.contains("ExecutorService")
                || qualifiedName.contains("ForkJoinPool")) {
            return "线程/线程池（不应由单例持有）";
        }
        if (qualifiedName.contains("CompletableFuture")
                || qualifiedName.contains("FutureTask")) {
            return "异步 Future（持有可变结果引用）";
        }
        if (qualifiedName.startsWith("io.netty.")) {
            return "Netty 可变类型";
        }
        if (qualifiedName.startsWith("io.vertx.")) {
            return "Vert.x 可变类型";
        }
        if (qualifiedName.contains("caffeine") || qualifiedName.contains("common.cache")) {
            return "缓存容器（内部可变）";
        }
        if (qualifiedName.equals("java.security.SecureRandom")
                || qualifiedName.equals("java.util.Random")) {
            return "可变随机数生成器";
        }
        if (qualifiedName.contains("Date") || qualifiedName.contains("Calendar")
                || qualifiedName.contains("DateFormat") || qualifiedName.contains("Formatter")) {
            return "可变日期/格式化类（线程不安全）";
        }
        return "可变类型";
    }

    /**
     * 根据可变类型返回针对性的修复建议
     */
    private String getSuggestion(String qualifiedName) {
        // 集合类型
        if (qualifiedName.startsWith("java.util.") && !qualifiedName.startsWith("java.util.concurrent.")) {
            if (qualifiedName.contains("Map") || qualifiedName.equals("java.util.Properties")
                    || qualifiedName.equals("java.util.Hashtable")) {
                return "请改用不可变集合（如 Map.of()、Map.copyOf()、Collections.unmodifiableMap()），或移除该字段。";
            }
            if (qualifiedName.contains("List") || qualifiedName.contains("Vector")
                    || qualifiedName.contains("Stack")) {
                return "请改用不可变集合（如 List.of()、List.copyOf()、Collections.unmodifiableList()），或移除该字段。";
            }
            if (qualifiedName.contains("Set")) {
                return "请改用不可变集合（如 Set.of()、Set.copyOf()、Collections.unmodifiableSet()），或移除该字段。";
            }
            if (qualifiedName.contains("Queue") || qualifiedName.contains("Deque")) {
                return "队列/双端队列为天然可变容器，请移除该字段或将数据放入 Actor 内部管理。";
            }
            if (qualifiedName.equals("java.util.Collection")) {
                return "请使用具体的不可变集合类型（如 List.of()、Set.of()），或移除该字段。";
            }
            if (qualifiedName.equals("java.util.BitSet")) {
                return "BitSet 内部可变，请移除该字段或考虑使用不可变替代方案。";
            }
            if (qualifiedName.equals("java.util.Random")) {
                return "请改用 ThreadLocalRandom.current()（在方法内调用），或移除该字段。";
            }
            if (qualifiedName.contains("Date") || qualifiedName.contains("Calendar")) {
                return "请改用 java.time 包下的不可变类型（如 LocalDate、Instant），或移除该字段。";
            }
        }
        // 并发容器
        if (qualifiedName.startsWith("java.util.concurrent.")) {
            if (qualifiedName.contains("atomic.")) {
                return "原子类型本身就是可变共享状态，请移除该字段或将状态放入 Actor 内部管理。";
            }
            if (qualifiedName.contains("locks.") || qualifiedName.equals("java.util.concurrent.Semaphore")
                    || qualifiedName.equals("java.util.concurrent.CountDownLatch")) {
                return "同步原语不应出现在多 Verticle 共享的单例中，请重新设计并发模型。";
            }
            if (qualifiedName.contains("Executor") || qualifiedName.contains("ForkJoinPool")) {
                return "线程池不应由 @ExternalSubscribe 单例持有，请通过 Vert.x 的 executeBlocking 或 WorkerExecutor 替代。";
            }
            return "并发容器在多 Verticle 线程间共享会导致状态混乱，请移除该字段或将数据放入 Actor 内部管理。";
        }
        // StringBuilder / StringBuffer
        if (qualifiedName.equals("java.lang.StringBuilder") || qualifiedName.equals("java.lang.StringBuffer")) {
            return "请在方法内部创建局部变量使用，而非作为字段持有。";
        }
        // ThreadLocal
        if (qualifiedName.contains("ThreadLocal")) {
            return "ThreadLocal 在 Vert.x 虚拟线程环境中行为不可预测，请移除该字段。";
        }
        // Thread
        if (qualifiedName.equals("java.lang.Thread")) {
            return "不应由单例持有 Thread 引用，请通过 Vert.x 提供的机制管理并发。";
        }
        // NIO Buffer
        if (qualifiedName.startsWith("java.nio.")) {
            return "NIO Buffer 内部可变，请在方法内部创建局部变量使用，或移除该字段。";
        }
        // IO Stream
        if (qualifiedName.startsWith("java.io.")) {
            return "IO 流为可变有状态对象，请在方法内部创建局部变量使用，或移除该字段。";
        }
        // Netty
        if (qualifiedName.startsWith("io.netty.")) {
            return "Netty 对象为可变有状态类型，请移除该字段或确保在正确的 EventLoop 线程中使用。";
        }
        // Vert.x
        if (qualifiedName.startsWith("io.vertx.")) {
            return "Vert.x JsonObject/JsonArray/Buffer 为可变类型，请使用不可变替代或在方法内创建局部变量。";
        }
        // 缓存
        if (qualifiedName.contains("caffeine") || qualifiedName.contains("common.cache")) {
            return "缓存容器内部可变，请移除该字段或将缓存放入独立的线程安全 Component 中管理。";
        }
        // DateFormat
        if (qualifiedName.contains("DateFormat") || qualifiedName.contains("Formatter")) {
            return "DateFormat/Formatter 非线程安全，请改用 java.time.format.DateTimeFormatter（不可变且线程安全），或在方法内创建局部变量。";
        }
        // SecureRandom
        if (qualifiedName.equals("java.security.SecureRandom")) {
            return "SecureRandom 内部可变，请在方法内部创建或使用 ThreadLocalRandom，或移除该字段。";
        }
        // Future
        if (qualifiedName.contains("CompletableFuture") || qualifiedName.contains("FutureTask")) {
            return "Future 持有可变结果引用，请在方法内部创建局部变量使用，或移除该字段。";
        }
        // 通用兜底
        return "该类型为可变类型，请移除该字段或将数据放入 Actor 内部管理。";
    }

    /**
     * 输出编译错误信息
     */
    private void reportError(TypeElement classElement, VariableElement field,
                             String fieldDesc, String suggestion) {
        processingEnv.getMessager().printMessage(
                Diagnostic.Kind.ERROR,
                String.format(
                        "[ExternalSubscribe 安全检查] 类 '%s' 包含 @ExternalSubscribe 方法，"
                                + "但存在%s字段 '%s'（类型: %s）。"
                                + "由于该类以单例形式在多个 Verticle 线程间共享，"
                                + "可变字段会导致线程安全问题。%s",
                        classElement.getQualifiedName(),
                        fieldDesc,
                        field.getSimpleName(),
                        field.asType(),
                        suggestion
                ),
                field
        );
    }
}
