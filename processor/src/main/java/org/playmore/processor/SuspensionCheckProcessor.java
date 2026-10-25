package org.playmore.processor;

import com.google.auto.service.AutoService;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.Tree;
import com.sun.source.util.TreePath;
import com.sun.source.util.TreePathScanner;
import com.sun.source.util.Trees;

import javax.annotation.processing.AbstractProcessor;
import javax.annotation.processing.ProcessingEnvironment;
import javax.annotation.processing.Processor;
import javax.annotation.processing.RoundEnvironment;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.AnnotationMirror;
import javax.lang.model.element.AnnotationValue;
import javax.lang.model.element.Element;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeMirror;
import javax.tools.Diagnostic;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 阻塞调用静态检查器（双模式）。
 * <p>
 * 构建阶段检查方法入口的直接和间接调用链，识别已知阻塞 API。两套规则独立触发、
 * 独立定级、互不干扰（同一方法同时命中时按更严格的 {@code @NonSuspending} 规则检查，不重复报告）：
 * <ul>
 *   <li><b>{@code @NonSuspending} 模式（FR-011）</b>：禁止一切挂起（含 {@code PmFuture.await()}
 *       与 Vert.x {@code Future.await()}），默认 ERROR，severity 经 {@code -ASuspensionCheck.severity} 调整；</li>
 *   <li><b>EventBus 模式</b>（需求文档 eventbus-blocking-compile-check）：
 *       {@code @Subscribe} / {@code @ExternalSubscribe} handler 禁止非 {@code PmFuture.await} 的阻塞
 *       （并发原语 + 同步 IO + 直接的 Vert.x {@code Future.await}），{@code PmFuture.await} 是唯一合法等待
 *       （内部仍是 Vert.x 感知挂起、让出调度名额，并把 4.5 吞掉的超时重新抛出），
 *       默认 ERROR（存量已清零），severity 经 {@code -ASuspensionCheck.eventbus.severity} 调整。</li>
 * </ul>
 * 已知阻塞 API（owner FQN 或其父类型匹配）：
 * <ul>
 *   <li>{@code PmFuture.await()}、Vert.x {@code Future.await()}、JDK {@code Future.get()}、
 *       {@code CompletableFuture.join()}；</li>
 *   <li>{@code Thread.sleep()}、{@code Object.wait()}、{@code LockSupport.park*()}、{@code Thread.join()}；</li>
 *   <li>{@code Lock.lock()/lockInterruptibly()}、{@code Semaphore.acquire*()}、
 *       {@code CountDownLatch.await()}、{@code BlockingQueue.take()/put()}、
 *       {@code Condition.await*()}、{@code CyclicBarrier.await()} 等常见同步器；</li>
 *   <li>同步 IO：{@code InputStream.read()}、{@code Reader.read()}、{@code Process.waitFor()}；</li>
 *   <li>编译选项 {@code -ASuspensionCheck.blocking=owner#method,...} 追加的项目级黑名单（同时作用于两张表）。</li>
 * </ul>
 * <p>
 * 行为约定：
 * <ul>
 *   <li>支持直接调用检测；对项目内源码方法递归分析调用链（深度上限 8，输出完整调用链）；</li>
 *   <li>反射（Method.invoke / Constructor.newInstance）与动态代理（Proxy.newProxyInstance）
 *       无法静态分析，明确标记为「未知」告警；</li>
 *   <li>{@code @SuppressSuspensionCheck(reason="...")} 抑制检查，reason 必须非空，
 *       否则报编译错误；</li>
 *   <li>扫描统一延迟到注解处理末轮（{@code processingOver}）执行，且调用链递归不进入
 *       record 方法体，避开 Trees 归因与 lombok patched AST / JDK 25 record 成员处理的交互缺陷；</li>
 *   <li>按模块零依赖约定，通过字符串 FQN 匹配注解，不依赖 suspension-runtime / playmore_api。</li>
 * </ul>
 * <p>
 * 静态检查判断「可能挂起」，运行时 Agent 判断「本次执行实际发生挂起」，两者互补。
 *
 * @author playmore
 */
@AutoService(Processor.class)
public class SuspensionCheckProcessor extends AbstractProcessor {

    /** 匹配的业务注解（字符串 FQN，避免对 runtime 模块的物理依赖） */
    private static final String NON_SUSPENDING_FQN = "org.playmore.suspension.api.annotation.NonSuspending";
    private static final String SUPPRESS_FQN = "org.playmore.suspension.api.annotation.SuppressSuspensionCheck";
    /** EventBus handler 入口注解（按 FQN 匹配，业务方无需为检查加任何新注解） */
    private static final String SUBSCRIBE_FQN = "org.playmore.api.annotation.Subscribe";
    private static final String EXTERNAL_SUBSCRIBE_FQN = "org.playmore.api.annotation.ExternalSubscribe";
    /**
     * RPC Handler 基类（docs/refactor/52 P0）：{@code action()} / {@code response()} 由
     * {@code RpcCmdExecutor} 反射调用，没有 {@code @Subscribe}，必须作为第三套检查根。
     * 实际 FQN 为 {@code org.playmore.api.handler.BaseRpcHandler}（方案文档旧路径已过时）。
     */
    private static final String BASE_RPC_HANDLER_FQN = "org.playmore.api.handler.BaseRpcHandler";
    private static final String OPT_SEVERITY = "SuspensionCheck.severity";
    /** EventBus 模式专用 severity（默认 ERROR，存量已清零；摸底期可显式降为 WARNING） */
    private static final String OPT_EVENTBUS_SEVERITY = "SuspensionCheck.eventbus.severity";
    private static final String OPT_BLOCKING = "SuspensionCheck.blocking";

    /** 唯一合法的虚拟线程等待入口。EventBus 模式放行且不递归进实现体。 */
    private static final String PM_FUTURE_FQN = "org.playmore.common.util.PmFuture";

    /** EventBus 模式违规报告文案 */
    private static final String EVENTBUS_REASON =
            "EventBus handler 调用链内禁止非 PmFuture.await 的阻塞（占住 TaskQueue 调度名额，可致邮箱停滞/自死锁）";

    /** 跨方法调用链递归深度上限 */
    private static final int MAX_DEPTH = 8;

    /**
     * 表 A —— 已知阻塞并发原语（{@code @NonSuspending} 模式）：
     * owner FQN（声明类型或其父类型匹配） -> 阻塞方法名集合。
     * 名称匹配是保守近似（「可能挂起」），误报通过白名单抑制。
     */
    private static final Map<String, Set<String>> BLOCKING_APIS = new HashMap<>();

    static {
        BLOCKING_APIS.put("java.util.concurrent.Future", Set.of("get"));
        BLOCKING_APIS.put("io.vertx.core.Future", Set.of("await"));
        BLOCKING_APIS.put(PM_FUTURE_FQN, Set.of("await"));
        BLOCKING_APIS.put("java.util.concurrent.CompletableFuture", Set.of("join", "get"));
        BLOCKING_APIS.put("java.lang.Thread", Set.of("sleep", "join"));
        BLOCKING_APIS.put("java.lang.Object", Set.of("wait"));
        BLOCKING_APIS.put("java.util.concurrent.locks.LockSupport",
                Set.of("park", "parkNanos", "parkUntil"));
        BLOCKING_APIS.put("java.util.concurrent.locks.Lock",
                Set.of("lock", "lockInterruptibly"));
        BLOCKING_APIS.put("java.util.concurrent.Semaphore",
                Set.of("acquire", "acquireUninterruptibly"));
        BLOCKING_APIS.put("java.util.concurrent.CountDownLatch", Set.of("await"));
        BLOCKING_APIS.put("java.util.concurrent.CyclicBarrier", Set.of("await"));
        BLOCKING_APIS.put("java.util.concurrent.Exchanger", Set.of("exchange"));
        BLOCKING_APIS.put("java.util.concurrent.BlockingQueue", Set.of("take", "put"));
        BLOCKING_APIS.put("java.util.concurrent.locks.Condition",
                Set.of("await", "awaitNanos", "awaitUntil", "awaitUninterruptibly"));
    }

    /**
     * EventBus 模式黑名单（第二张表）= 表 A 全量（含直接的 Vert.x {@code Future.await}）。
     * {@code PmFuture.await} 在扫描时单独放行且不递归进实现体。
     * 另加表 B 同步 IO（经父类型匹配覆盖 FileInputStream / Socket 流等）。
     */
    private static final Map<String, Set<String>> EVENTBUS_BLOCKING_APIS = new HashMap<>();

    static {
        BLOCKING_APIS.forEach(EVENTBUS_BLOCKING_APIS::put);
        // PmFuture.await 是 EventBus 唯一合法等待，不进黑名单（扫描时直接放行，避免递归进实现体撞上 Future.await）
        EVENTBUS_BLOCKING_APIS.remove(PM_FUTURE_FQN);
        // 表 B：同步 IO（阻塞形态，父类型匹配覆盖子类流）
        EVENTBUS_BLOCKING_APIS.put("java.io.InputStream", Set.of("read"));
        EVENTBUS_BLOCKING_APIS.put("java.io.Reader", Set.of("read"));
        EVENTBUS_BLOCKING_APIS.put("java.lang.Process", Set.of("waitFor"));
    }

    /** 反射 / 动态代理等无法静态分析的调用 */
    private static final Map<String, Set<String>> UNKNOWN_APIS = new HashMap<>();

    static {
        UNKNOWN_APIS.put("java.lang.reflect.Method", Set.of("invoke"));
        UNKNOWN_APIS.put("java.lang.reflect.Constructor", Set.of("newInstance"));
        UNKNOWN_APIS.put("java.lang.reflect.Proxy", Set.of("newProxyInstance"));
    }

    private Trees trees;
    private Diagnostic.Kind severity;
    /** EventBus 模式 severity（独立于 {@code SuspensionCheck.severity}，互不影响） */
    private Diagnostic.Kind eventBusSeverity;
    /** 前几轮累积的源码根类型，末轮（processingOver）统一扫描 */
    private final List<TypeElement> deferredRoots = new ArrayList<>();
    private final Map<String, Set<String>> extraBlocking = new HashMap<>();

    @Override
    public Set<String> getSupportedOptions() {
        return Set.of(OPT_SEVERITY, OPT_EVENTBUS_SEVERITY, OPT_BLOCKING);
    }

    @Override
    public Set<String> getSupportedAnnotationTypes() {
        return Set.of("*");
    }

    @Override
    public SourceVersion getSupportedSourceVersion() {
        return SourceVersion.latestSupported();
    }

    @Override
    public synchronized void init(ProcessingEnvironment processingEnv) {
        super.init(processingEnv);
        try {
            this.trees = Trees.instance(processingEnv);
        } catch (IllegalArgumentException e) {
            this.trees = null;
        }
        this.severity = "WARNING".equalsIgnoreCase(processingEnv.getOptions().get(OPT_SEVERITY))
                ? Diagnostic.Kind.MANDATORY_WARNING
                : Diagnostic.Kind.ERROR;
        // EventBus 模式：默认 ERROR（存量已清零），显式指定 WARNING 才降级（摸底/回退通道）
        this.eventBusSeverity = "WARNING".equalsIgnoreCase(processingEnv.getOptions().get(OPT_EVENTBUS_SEVERITY))
                ? Diagnostic.Kind.MANDATORY_WARNING
                : Diagnostic.Kind.ERROR;
        String extra = processingEnv.getOptions().get(OPT_BLOCKING);
        if (extra != null && !extra.isBlank()) {
            for (String item : extra.split(",")) {
                String[] parts = item.trim().split("#");
                if (parts.length == 2 && !parts[0].isBlank() && !parts[1].isBlank()) {
                    extraBlocking.computeIfAbsent(parts[0].trim(), k -> new HashSet<>())
                            .add(parts[1].trim());
                }
            }
        }
    }

    @Override
    public boolean process(Set<? extends TypeElement> annotations, RoundEnvironment roundEnv) {
        if (trees == null) {
            return false;
        }
        // 延迟扫描：前几轮只累积源码根类型，末轮（processingOver）统一扫描。
        // 不能在注解处理轮次内立即扫描：递归分析跨文件调用链时 Trees 会触发懒归因，
        // 与 JDK 25 的 record 成员处理交互会把紧凑构造器误报为
        // 「规范构造器不得包含显式构造器调用」（规模阈值型触发，实测延迟到末轮即规避）。
        if (!roundEnv.processingOver()) {
            for (Element root : roundEnv.getRootElements()) {
                if (root instanceof TypeElement typeElement
                        && trees.getPath(typeElement) != null) {
                    deferredRoots.add(typeElement);
                }
            }
            return false;
        }
        CoroutineLockCheck lockCheck = new CoroutineLockCheck(trees, processingEnv.getMessager());
        for (TypeElement typeElement : deferredRoots) {
            TreePath typePath = trees.getPath(typeElement);
            if (typePath != null && typePath.getCompilationUnit() != null) {
                scanType(typeElement, typePath);
                lockCheck.scan(typeElement, typePath);
            }
        }
        deferredRoots.clear();
        return false;
    }

    // ==================== 类型扫描 ====================

    private void scanType(TypeElement type, TreePath typePath) {
        if (PM_FUTURE_FQN.equals(type.getQualifiedName().toString())) {
            return;
        }
        for (Element member : type.getEnclosedElements()) {
            if (member instanceof TypeElement nested) {
                TreePath nestedPath = findClassTree(typePath, nested);
                if (nestedPath != null) {
                    scanType(nested, nestedPath);
                }
                continue;
            }
            if (!(member instanceof ExecutableElement method)
                    || member.getKind() != javax.lang.model.element.ElementKind.METHOD) {
                continue;
            }
            if (findAnnotation(method, NON_SUSPENDING_FQN) == null) {
                // EventBus 模式入口：@Subscribe / @ExternalSubscribe handler。仅在未标
                // @NonSuspending 时生效；两者并存时走上面更严格的规则，不重复报告
                if (findAnnotation(method, SUBSCRIBE_FQN) != null
                        || findAnnotation(method, EXTERNAL_SUBSCRIBE_FQN) != null) {
                    checkEventBusMethod(type, method, typePath);
                } else if (isRpcHandlerEntry(type, method)) {
                    // 第三套根：BaseRpcHandler.action()/response()（docs/refactor/52 P0）
                    checkEventBusMethod(type, method, typePath);
                } else {
                    checkDirectVertxAwait(type, method, typePath);
                }
                continue;
            }
            checkNonSuspendingMethod(type, method, typePath);
        }
    }

    /**
     * {@code BaseRpcHandler} 子类中的 {@code action()} / {@code response()} 覆写方法。
     * 判定只走 FQN 字符串，不引入跨模块类型解析。
     */
    private boolean isRpcHandlerEntry(TypeElement owner, ExecutableElement method) {
        if (method.getModifiers().contains(Modifier.STATIC)
                || method.getModifiers().contains(Modifier.PRIVATE)) {
            return false;
        }
        String name = method.getSimpleName().toString();
        if (!"action".equals(name) && !"response".equals(name)) {
            return false;
        }
        return isSubtypeOf(owner, BASE_RPC_HANDLER_FQN);
    }

    private boolean isSubtypeOf(TypeElement type, String fqn) {
        TypeMirror cursor = type.asType();
        Set<String> visited = new HashSet<>();
        while (cursor instanceof DeclaredType declared) {
            TypeElement te = (TypeElement) declared.asElement();
            String name = te.getQualifiedName().toString();
            if (!visited.add(name)) {
                break;
            }
            if (fqn.equals(name)) {
                return true;
            }
            cursor = te.getSuperclass();
        }
        return false;
    }

    private void checkNonSuspendingMethod(TypeElement owner, ExecutableElement method, TreePath typePath) {
        // 白名单：方法或外层类标注 @SuppressSuspensionCheck
        AnnotationMirror suppress = findAnnotation(method, SUPPRESS_FQN);
        if (suppress == null) {
            suppress = findAnnotation(owner, SUPPRESS_FQN);
        }
        if (suppress != null) {
            String reason = annotationValue(suppress, "reason");
            if (reason == null || reason.isBlank()) {
                print(Diagnostic.Kind.ERROR, method,
                        "@SuppressSuspensionCheck 必须填写非空 reason（FR-011 白名单需带原因）");
            }
            return;
        }

        TreePath methodPath = findMethodTree(typePath, method);
        if (methodPath == null) {
            return;
        }
        MethodTree methodTree = (MethodTree) methodPath.getLeaf();
        if (methodTree.getBody() == null) {
            return; // 抽象/接口方法
        }

        String entrySignature = signatureOf(method);
        List<String> chain = new ArrayList<>();
        chain.add(entrySignature);
        Set<String> visited = new HashSet<>();
        visited.add(entrySignature);
        new BlockingCallScanner(method, chain, visited, 0).scan(methodPath, null);
    }

    /**
     * EventBus 模式检查：handler 调用链内禁止非 {@code PmFuture.await} 的阻塞。
     * 流程与 {@link #checkNonSuspendingMethod} 一致，仅阻塞表 / 定级 / 文案不同
     *（EVENTBUS_BLOCKING_APIS + {@code eventBusSeverity} + EVENTBUS_REASON）。
     */
    private void checkEventBusMethod(TypeElement owner, ExecutableElement method, TreePath typePath) {
        // 白名单：方法或外层类标注 @SuppressSuspensionCheck
        AnnotationMirror suppress = findAnnotation(method, SUPPRESS_FQN);
        if (suppress == null) {
            suppress = findAnnotation(owner, SUPPRESS_FQN);
        }
        if (suppress != null) {
            String reason = annotationValue(suppress, "reason");
            if (reason == null || reason.isBlank()) {
                print(Diagnostic.Kind.ERROR, method,
                        "@SuppressSuspensionCheck 必须填写非空 reason（EventBus handler 豁免需带原因）");
            }
            return;
        }

        TreePath methodPath = findMethodTree(typePath, method);
        if (methodPath == null) {
            return;
        }
        MethodTree methodTree = (MethodTree) methodPath.getLeaf();
        if (methodTree.getBody() == null) {
            return; // 抽象/接口方法
        }

        String entrySignature = signatureOf(method);
        List<String> chain = new ArrayList<>();
        chain.add(entrySignature);
        Set<String> visited = new HashSet<>();
        visited.add(entrySignature);
        new BlockingCallScanner(method, chain, visited, 0,
                EVENTBUS_BLOCKING_APIS, eventBusSeverity, EVENTBUS_REASON).scan(methodPath, null);
    }

    /**
     * 非 handler 方法里直接调用 Vert.x {@code Future.await} 也报错。
     * handler 入口由 {@link #checkEventBusMethod} 覆盖调用链，这里不重复扫，避免一条调用报两次。
     */
    private void checkDirectVertxAwait(TypeElement owner, ExecutableElement method, TreePath typePath) {
        if (isSuppressed(owner, method)) {
            return;
        }
        TreePath methodPath = findMethodTree(typePath, method);
        if (methodPath == null) {
            return;
        }
        MethodTree methodTree = (MethodTree) methodPath.getLeaf();
        if (methodTree.getBody() == null) {
            return;
        }
        new TreePathScanner<Void, Void>() {
            @Override
            public Void visitMethodInvocation(MethodInvocationTree node, Void unused) {
                // 不用 Trees.getElement：在 record 紧凑构造器上归因会触发 JDK 25
                // 「规范构造器无效」的误报（与 BlockingCallScanner 跳过 record 的原因相同）。
                if (isRawVertxAwait(node)) {
                    print(Diagnostic.Kind.ERROR, method, buildMessage(
                            "禁止直接调用 io.vertx.core.Future.await，请改用 PmFuture.await"
                                    + "（Vert.x 4.5 无超时 await 会吞掉 TimeoutException 并返回 null）",
                            List.of(signatureOf(method), "io.vertx.core.Future.await")));
                }
                return super.visitMethodInvocation(node, unused);
            }
        }.scan(methodPath, null);
    }

    /** 语法识别 {@code Future.await} / {@code io.vertx.core.Future.await}，不含 {@code PmFuture.await}。 */
    private static boolean isRawVertxAwait(MethodInvocationTree node) {
        if (!(node.getMethodSelect() instanceof com.sun.source.tree.MemberSelectTree select)
                || !"await".equals(select.getIdentifier().toString())) {
            return false;
        }
        String owner = select.getExpression().toString();
        return "Future".equals(owner) || "io.vertx.core.Future".equals(owner);
    }

    /** 方法或外层类标注了 {@code @SuppressSuspensionCheck}。reason 为空时记编译错误并视为已抑制。 */
    private boolean isSuppressed(TypeElement owner, ExecutableElement method) {
        AnnotationMirror suppress = findAnnotation(method, SUPPRESS_FQN);
        if (suppress == null) {
            suppress = findAnnotation(owner, SUPPRESS_FQN);
        }
        if (suppress == null) {
            return false;
        }
        String reason = annotationValue(suppress, "reason");
        if (reason == null || reason.isBlank()) {
            print(Diagnostic.Kind.ERROR, method,
                    "@SuppressSuspensionCheck 必须填写非空 reason（豁免需带原因）");
        }
        return true;
    }

    // ==================== 阻塞调用扫描 ====================

    /**
     * 扫描方法体中的方法调用，识别已知阻塞 API 并递归项目内调用链。
     * <p>
     * 模式参数化：阻塞表 + severity + 报告文案由构造器传入，递归子扫描器继承同一配置。
     * 原四参构造器保持 @NonSuspending 模式的既有行为（BLOCKING_APIS + severity + 原文案）。
     */
    private final class BlockingCallScanner extends TreePathScanner<Void, Void> {

        private final ExecutableElement reportTarget;
        private final List<String> chain;
        private final Set<String> visited;
        private final int depth;
        /** 当前模式使用的阻塞表 */
        private final Map<String, Set<String>> blockingApis;
        /** 当前模式的违规报告 severity */
        private final Diagnostic.Kind reportSeverity;
        /** 当前模式的违规报告文案 */
        private final String reason;

        /** @NonSuspending 模式原构造器：行为与既有实现完全一致 */
        BlockingCallScanner(ExecutableElement reportTarget, List<String> chain,
                            Set<String> visited, int depth) {
            this(reportTarget, chain, visited, depth,
                    BLOCKING_APIS, severity, "@NonSuspending 方法可能发生等待");
        }

        BlockingCallScanner(ExecutableElement reportTarget, List<String> chain,
                            Set<String> visited, int depth,
                            Map<String, Set<String>> blockingApis,
                            Diagnostic.Kind reportSeverity, String reason) {
            this.reportTarget = reportTarget;
            this.chain = chain;
            this.visited = visited;
            this.depth = depth;
            this.blockingApis = blockingApis;
            this.reportSeverity = reportSeverity;
            this.reason = reason;
        }

        @Override
        public Void visitMethodInvocation(MethodInvocationTree node, Void unused) {
            Element resolved = trees.getElement(getCurrentPath());
            if (resolved instanceof ExecutableElement callee) {
                handleInvocation(callee);
            }
            return super.visitMethodInvocation(node, unused);
        }

        private void handleInvocation(ExecutableElement callee) {
            Element enclosing = callee.getEnclosingElement();
            if (!(enclosing instanceof TypeElement ownerType)) {
                return;
            }
            String methodName = callee.getSimpleName().toString();
            String ownerName = ownerType.getQualifiedName().toString();

            // PmFuture.await 是 EventBus 唯一合法等待。停在这里，不递归进实现
            //（实现体调用 Vert.x Future.await，递归进去会被黑名单误报）。
            if (blockingApis == EVENTBUS_BLOCKING_APIS
                    && PM_FUTURE_FQN.equals(ownerName)
                    && "await".equals(methodName)) {
                return;
            }

            // 1) 反射 / 动态代理：无法分析，标记未知
            if (matches(UNKNOWN_APIS, ownerType, methodName)) {
                chain.add(ownerName + "." + methodName + " [unknown]");
                print(Diagnostic.Kind.MANDATORY_WARNING, reportTarget, buildMessage(
                        "反射/动态代理调用无法静态分析，按「未知」处理", chain));
                chain.removeLast();
                return;
            }

            // 2) 已知阻塞 API（按当前模式的阻塞表匹配）
            String blockingHit = blockingApiOf(blockingApis, ownerType, methodName);
            if (blockingHit != null) {
                chain.add(blockingHit);
                print(reportSeverity, reportTarget, buildMessage(reason, chain));
                chain.removeLast();
                return;
            }

            // 3) record 方法体不递归：lombok 修改过 javac 内部 AST 后，Trees 在
            // record 方法体上继续归因会触发 JDK 25 紧凑构造器误报（规模阈值型）。
            // record accessor/紧凑构造器是样板代码，阻塞风险近零；record 显式方法体
            // 内的间接阻塞检测让位于编译器兼容性（@NonSuspending 入口方法本身不受影响）
            if (ownerType.getKind() == javax.lang.model.element.ElementKind.RECORD) {
                return;
            }
            // 4) 项目内方法：递归分析调用链
            String calleeSignature = signatureOf(callee);
            if (depth >= MAX_DEPTH || callee.getModifiers().contains(Modifier.NATIVE)) {
                return;
            }
            if (!visited.add(calleeSignature)) {
                return;
            }
            TreePath calleePath = trees.getPath(callee);
            if (calleePath == null || !(calleePath.getLeaf() instanceof MethodTree calleeTree)
                    || calleeTree.getBody() == null) {
                return; // 非本项目源码（JDK / 第三方库）
            }
            chain.add(calleeSignature);
            new BlockingCallScanner(reportTarget, chain, visited, depth + 1,
                    blockingApis, reportSeverity, reason).scan(calleePath, null);
            chain.remove(chain.size() - 1);
        }
    }

    /**
     * 在 owner 类型及其父类型中匹配已知阻塞 API。
     *
     * @return 命中的人类可读签名（如 {@code CompletableFuture.join}），未命中为 null
     */
    private String blockingApiOf(TypeElement ownerType, String methodName) {
        return blockingApiOf(BLOCKING_APIS, ownerType, methodName);
    }

    /**
     * 在 owner 类型及其父类型中匹配指定阻塞表（模式参数化版本，
     * {@code -ASuspensionCheck.blocking} 追加项同时作用于所有模式的表）。
     */
    private String blockingApiOf(Map<String, Set<String>> table, TypeElement ownerType, String methodName) {
        String hit = matchBlocking(table, ownerType, methodName);
        if (hit != null) {
            return hit;
        }
        return matchBlocking(extraBlocking, ownerType, methodName);
    }

    private String matchBlocking(Map<String, Set<String>> table, TypeElement ownerType, String methodName) {
        String ownerName = ownerType.getQualifiedName().toString();
        Set<String> direct = table.get(ownerName);
        if (direct != null && direct.contains(methodName)) {
            return simpleName(ownerName) + "." + methodName;
        }
        // 父类型匹配（如 ReentrantLock -> Lock，CompletableFuture -> Future）
        String ownerHit = findInSupertypes(ownerType.asType(), table, methodName, new HashSet<>());
        if (ownerHit != null) {
            return ownerHit;
        }
        return null;
    }

    private String findInSupertypes(TypeMirror type, Map<String, Set<String>> table,
                                    String methodName, Set<String> visited) {
        if (!(type instanceof DeclaredType declared)) {
            return null;
        }
        String name = ((TypeElement) declared.asElement()).getQualifiedName().toString();
        if (!visited.add(name)) {
            return null;
        }
        Set<String> methods = table.get(name);
        if (methods != null && methods.contains(methodName)) {
            return simpleName(name) + "." + methodName;
        }
        for (TypeMirror parent : processingEnv.getTypeUtils().directSupertypes(type)) {
            String hit = findInSupertypes(parent, table, methodName, visited);
            if (hit != null) {
                return hit;
            }
        }
        return null;
    }

    private boolean matches(Map<String, Set<String>> table, TypeElement ownerType, String methodName) {
        Set<String> methods = table.get(ownerType.getQualifiedName().toString());
        return methods != null && methods.contains(methodName);
    }

    // ==================== 工具 ====================

    private String buildMessage(String reason, List<String> chain) {
        StringBuilder sb = new StringBuilder(256);
        sb.append("SuspensionCheckError:\n  method: ").append(chain.get(0)).append("\n  call chain:");
        for (int i = 0; i < chain.size(); i++) {
            sb.append("\n    ");
            sb.append("  ".repeat(i)).append(i == 0 ? "" : "-> ").append(chain.get(i));
        }
        sb.append("\n  reason: ").append(reason);
        return sb.toString();
    }

    private void print(Diagnostic.Kind kind, Element element, String message) {
        processingEnv.getMessager().printMessage(kind, message, element);
    }

    private static String signatureOf(ExecutableElement method) {
        Element owner = method.getEnclosingElement();
        String ownerName = owner instanceof TypeElement type
                ? type.getQualifiedName().toString() : "unknown";
        return ownerName + "." + method.getSimpleName();
    }

    private static String simpleName(String fqn) {
        int idx = fqn.lastIndexOf('.');
        return idx < 0 ? fqn : fqn.substring(idx + 1);
    }

    private static AnnotationMirror findAnnotation(Element element, String fqn) {
        for (AnnotationMirror mirror : element.getAnnotationMirrors()) {
            Element annotationType = mirror.getAnnotationType().asElement();
            if (annotationType instanceof TypeElement type
                    && type.getQualifiedName().contentEquals(fqn)) {
                return mirror;
            }
        }
        return null;
    }

    private static String annotationValue(AnnotationMirror mirror, String name) {
        for (Map.Entry<? extends ExecutableElement, ? extends AnnotationValue> entry
                : mirror.getElementValues().entrySet()) {
            if (entry.getKey().getSimpleName().contentEquals(name)) {
                Object value = entry.getValue().getValue();
                return value instanceof String s ? s : null;
            }
        }
        return null;
    }

    /**
     * 在类型 TreePath 中定位指定方法的 MethodTree 路径。
     */
    private TreePath findMethodTree(TreePath typePath, ExecutableElement method) {
        Tree typeTree = typePath.getLeaf();
        if (!(typeTree instanceof ClassTree classTree)) {
            return null;
        }
        for (Tree member : classTree.getMembers()) {
            if (member instanceof MethodTree methodTree
                    && methodTree.getName().contentEquals(method.getSimpleName())) {
                TreePath path = new TreePath(typePath, member);
                Element resolved = trees.getElement(path);
                if (resolved != null && resolved.equals(method)) {
                    return path;
                }
            }
        }
        return null;
    }

    private TreePath findClassTree(TreePath parentPath, TypeElement nested) {
        Tree parentTree = parentPath.getLeaf();
        if (!(parentTree instanceof ClassTree classTree)) {
            return null;
        }
        Deque<Tree> stack = new ArrayDeque<>(classTree.getMembers());
        TreePath path = parentPath;
        while (!stack.isEmpty()) {
            Tree member = stack.poll();
            if (member instanceof ClassTree) {
                TreePath childPath = new TreePath(path, member);
                Element resolved = trees.getElement(childPath);
                if (nested.equals(resolved)) {
                    return childPath;
                }
            }
        }
        return null;
    }
}
