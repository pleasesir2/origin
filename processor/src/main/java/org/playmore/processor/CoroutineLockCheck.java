package org.playmore.processor;

import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.BlockTree;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.ImportTree;
import com.sun.source.tree.IdentifierTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.ReturnTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.TryTree;
import com.sun.source.tree.VariableTree;
import com.sun.source.util.TreePath;
import com.sun.source.util.TreePathScanner;
import com.sun.source.util.Trees;

import javax.annotation.processing.Messager;
import javax.lang.model.element.AnnotationMirror;
import javax.lang.model.element.AnnotationValue;
import javax.lang.model.element.Element;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeMirror;
import javax.tools.Diagnostic;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * docs/refactor/53 §18.1：协程读写锁编译期规则 R1–R6。
 */
final class CoroutineLockCheck {

    static final String HOLD_FQN = "org.playmore.common.concurrent.lock.CoroutineLockHold";
    static final String VIEW_FQN = "org.playmore.common.concurrent.lock.CoroutineLockView";
    static final String KEYED_FQN = "org.playmore.common.concurrent.lock.CoroutineLock";
    static final String STRIPED_FQN = "org.playmore.common.concurrent.lock.StripedCoroutineLock";
    static final String REENTRANT_LOCK_FQN = "java.util.concurrent.locks.ReentrantLock";
    static final String HOLD_ESCAPE = "CoroutineLockHoldEscape";
    static final String SUBSCRIBE_FQN = "org.playmore.api.annotation.Subscribe";
    static final String EXTERNAL_SUBSCRIBE_FQN = "org.playmore.api.annotation.ExternalSubscribe";

    static final Set<String> EVENT_LOOP_ACTORS = Set.of("EventLoopFixture");

    private final Trees trees;
    private final Messager messager;

    CoroutineLockCheck(Trees trees, Messager messager) {
        this.trees = trees;
        this.messager = messager;
    }

    void scan(TypeElement type, TreePath typePath) {
        if (type.getKind() == javax.lang.model.element.ElementKind.RECORD) {
            return;
        }
        if (isTestType(type)) {
            return;
        }
        if (typePath == null || !(typePath.getLeaf() instanceof ClassTree classTree)) {
            return;
        }
        if (!isLockRelevant(type, typePath)) {
            return;
        }
        boolean eventLoop = EVENT_LOOP_ACTORS.contains(type.getSimpleName().toString());
        boolean striped = STRIPED_FQN.equals(type.getQualifiedName().toString());
        for (Tree member : classTree.getMembers()) {
            if (member instanceof BlockTree block && block.isStatic()) {
                TreePath blockPath = new TreePath(typePath, member);
                new Scanner(type, type, eventLoop, striped, true, false).scan(blockPath, null);
                continue;
            }
            if (!(member instanceof MethodTree methodTree)) {
                continue;
            }
            TreePath methodPath = new TreePath(typePath, member);
            Element resolved = trees.getElement(methodPath);
            if (!(resolved instanceof ExecutableElement method)) {
                continue;
            }
            boolean ctor = method.getKind() == javax.lang.model.element.ElementKind.CONSTRUCTOR;
            boolean subscribe = hasAnnotation(method, SUBSCRIBE_FQN)
                    || hasAnnotation(method, EXTERNAL_SUBSCRIBE_FQN);
            new Scanner(type, method, eventLoop, striped, ctor, subscribe).scan(methodPath, null);
        }
        for (Element nested : type.getEnclosedElements()) {
            if (nested instanceof TypeElement nestedType) {
                TreePath nestedPath = trees.getPath(nestedType);
                if (nestedPath != null) {
                    scan(nestedType, nestedPath);
                }
            }
        }
    }

    private static boolean isLockRelevant(TypeElement type, TreePath typePath) {
        String simple = type.getSimpleName().toString();
        if (EVENT_LOOP_ACTORS.contains(simple) || STRIPED_FQN.equals(type.getQualifiedName().toString())) {
            return true;
        }
        if (simple.contains("Lock") || simple.contains("Hold")) {
            return true;
        }
        CompilationUnitTree unit = typePath.getCompilationUnit();
        if (unit == null) {
            return false;
        }
        for (ImportTree imp : unit.getImports()) {
            String qn = String.valueOf(imp.getQualifiedIdentifier());
            if (qn.contains("concurrent.lock")
                    || qn.contains("lock.CoroutineLineage")
                    || qn.contains("lock.CoroutineLockHold")) {
                return true;
            }
        }
        return false;
    }

    private final class Scanner extends TreePathScanner<Void, Void> {

        private final TypeElement ownerType;
        private final Element reportTarget;
        private final boolean eventLoopActor;
        private final boolean stripedClass;
        private final boolean ctorOrStaticInit;
        private final boolean subscribeEntry;
        private int guardDepth;
        private final Set<String> holdLocals = new HashSet<>();
        private final Set<String> closedLocals = new HashSet<>();
        private final Set<String> tryResourceLocals = new HashSet<>();

        Scanner(TypeElement ownerType, Element reportTarget, boolean eventLoopActor, boolean stripedClass,
                boolean ctorOrStaticInit, boolean subscribeEntry) {
            this.ownerType = ownerType;
            this.reportTarget = reportTarget;
            this.eventLoopActor = eventLoopActor;
            this.stripedClass = stripedClass;
            this.ctorOrStaticInit = ctorOrStaticInit;
            this.subscribeEntry = subscribeEntry;
        }

        @Override
        public Void visitTry(TryTree node, Void unused) {
            boolean guard = false;
            for (Tree resource : node.getResources()) {
                if (resource instanceof VariableTree variable) {
                    tryResourceLocals.add(variable.getName().toString());
                    if (isGuardLockInitializer(variable.getInitializer())) {
                        guard = true;
                    }
                }
            }
            if (guard) {
                guardDepth++;
            }
            Void result = super.visitTry(node, unused);
            if (guard) {
                guardDepth--;
            }
            return result;
        }

        @Override
        public Void visitMethodInvocation(MethodInvocationTree node, Void unused) {
            Element resolved = trees.getElement(getCurrentPath());
            if (!(resolved instanceof ExecutableElement callee)) {
                return super.visitMethodInvocation(node, unused);
            }
            Element enclosing = callee.getEnclosingElement();
            if (!(enclosing instanceof TypeElement calleeOwner)) {
                return super.visitMethodInvocation(node, unused);
            }
            String methodName = callee.getSimpleName().toString();
            String ownerFqn = calleeOwner.getQualifiedName().toString();

            if (isGuardLockCall(node, methodName, ownerFqn) && !isTryResourceInitializer()) {
                guardDepth++;
            }
            if (isGuardUnlockCall(node, methodName)) {
                if (guardDepth > 0) {
                    guardDepth--;
                }
            }

            if (stripedClass && isSuspendingAwait(ownerFqn, methodName) && guardDepth > 0) {
                error(reportTarget, "R6: 条带 lock 临界区内禁止 PmFuture.await / Future.await（docs/53 §5.2 / §18.1）");
            }

            if (isSuspendingLockApi(ownerFqn, methodName, callee)) {
                if (eventLoopActor && (subscribeEntry || reachableFromSubscribe())) {
                    error(reportTarget,
                            "R2: EVENT_LOOP 不可挂起，请用 lockAsync()（docs/53 §18.1）");
                }
                if (ctorOrStaticInit) {
                    error(reportTarget, "R3: lock() 出现在 static 初始化 / 构造器，无 lineage 上下文（docs/53 §18.1）");
                }
            }

            if (isHoldType(callee.getReturnType()) && !holdSuppressed()
                    && !isTestType(ownerType)
                    && !isTryLockName(methodName)) {
                checkHoldConsumption(node, methodName);
            }

            if ("close".equals(methodName) && node.getMethodSelect() instanceof MemberSelectTree select
                    && select.getExpression() instanceof IdentifierTree id) {
                closedLocals.add(id.getName().toString());
            }

            // doc/54 §10.4：R54-4/R54-5 deadline 纪律
            checkDeadlineDiscipline(node, callee, methodName, ownerFqn);

            return super.visitMethodInvocation(node, unused);
        }

        /**
         * doc/54 §10.4：
         * <ul>
         *   <li>R54-4：禁止对 lock*Async 返回的锁 Future 外挂 {@code timeout()/withTimeout()}
         *       ——超时必须经 {@code LockAcquireDeadline} 进入锁状态机（T54-DL-01/02），
         *       外挂 timeout 会在锁获得后留下幽灵持有。检测方式：lock*Async 调用的
         *       最近外层调用是否为 timeout/withTimeout（receiver 链）；</li>
         *   <li>R54-5：lockWrite/lockRead/lock 等待型调用必须显式携带
         *       {@code LockAcquireDeadline}（D54-5——全局默认值会掩盖调用方未做预算设计）。
         *       锁框架自身与 {@code org.playmore.api.lock} / {@code org.playmore.common.lock} 域豁免。</li>
         * </ul>
         */
        private void checkDeadlineDiscipline(MethodInvocationTree node, ExecutableElement callee,
                                             String methodName, String ownerFqn) {
            if (!isLockAcquireOwner(ownerFqn)) {
                return;
            }
            // ---- R54-4：lock*Async 调用被 timeout/withTimeout 直接包裹 ----
            if (methodName.endsWith("Async")) {
                com.sun.source.util.TreePath p = getCurrentPath().getParentPath();
                while (p != null) {
                    if (p.getLeaf() instanceof MethodInvocationTree outer
                            && outer.getMethodSelect() instanceof MemberSelectTree ms) {
                        String outerName = ms.getIdentifier().toString();
                        if ("timeout".equals(outerName) || "withTimeout".equals(outerName)) {
                            error(reportTarget, "R54-4: 禁止对锁 acquire Future 外挂 " + outerName
                                    + "()（doc/54 §4.3/T54-DL-02）——超时必须经 LockAcquireDeadline 进入锁状态机，"
                                    + "外挂 timeout 在排队获得后留下幽灵持有");
                        }
                        return; // 最近外层调用即终止
                    }
                    p = p.getParentPath();
                }
                return;
            }
            // ---- R54-5 ----
            boolean waitingAcquire = methodName.startsWith("lockWrite")
                    || methodName.startsWith("lockRead")
                    || "lock".equals(methodName);
            if (!waitingAcquire) {
                return;
            }
            String callerFqn = ownerType.getQualifiedName().toString();
            if (callerFqn.startsWith("org.playmore.common.concurrent.lock")
                    || callerFqn.startsWith("org.playmore.common.lock")
                    || callerFqn.startsWith("org.playmore.api.lock")) {
                return;
            }
            boolean hasDeadline = callee.getParameters().stream()
                    .anyMatch(p -> p.asType().toString().endsWith("LockAcquireDeadline"));
            if (!hasDeadline) {
                error(reportTarget, "R54-5: 等待型锁 API " + methodName
                        + "(...) 未显式携带 LockAcquireDeadline（doc/54 §4.3/D54-5）——"
                        + "等待预算由业务逐次传入；无预算场景请改用 lock*Async(deadline) + compose");
            }
        }

        private boolean isLockAcquireOwner(String ownerFqn) {
            return "org.playmore.common.concurrent.lock.CoroutineLock".equals(ownerFqn)
                    || "org.playmore.common.concurrent.lock.StripedCoroutineLock".equals(ownerFqn)
                    || "org.playmore.common.concurrent.lock.CoroutineLockView".equals(ownerFqn);
        }

        @Override
        public Void visitAssignment(AssignmentTree node, Void unused) {
            if (isHoldExpression(node.getExpression()) && !holdSuppressed() && !isTestType(ownerType)) {
                if (assignsToField(node.getVariable())) {
                    error(reportTarget, "R5: CoroutineLockHold 不得赋给字段（docs/53 §18.1）");
                }
            }
            return super.visitAssignment(node, unused);
        }

        @Override
        public Void visitVariable(VariableTree node, Void unused) {
            if (isHoldExpression(node.getInitializer()) && !holdSuppressed() && !isTestType(ownerType)) {
                Element el = trees.getElement(getCurrentPath());
                if (el instanceof VariableElement ve && ve.getKind() == javax.lang.model.element.ElementKind.FIELD) {
                    error(reportTarget, "R5: CoroutineLockHold 不得赋给字段（docs/53 §18.1）");
                }
            }
            return super.visitVariable(node, unused);
        }

        @Override
        public Void visitReturn(ReturnTree node, Void unused) {
            if (isHoldExpression(node.getExpression()) && !holdSuppressed() && !isTestType(ownerType)) {
                error(reportTarget, "R5: CoroutineLockHold 不得作为返回值逃逸（docs/53 §18.1）");
            }
            return super.visitReturn(node, unused);
        }

        @Override
        public Void visitMethod(MethodTree node, Void unused) {
            Void result = super.visitMethod(node, unused);
            reportUnclosedLocals();
            return result;
        }

        void reportUnclosedLocals() {
            if (holdSuppressed() || isTestType(ownerType)) {
                return;
            }
            for (String name : holdLocals) {
                if (!tryResourceLocals.contains(name) && !closedLocals.contains(name)) {
                    error(reportTarget, "R4: CoroutineLockHold 必须用于 try-with-resources 或同方法 close()（docs/53 §18.1）");
                    return;
                }
            }
        }

        private void checkHoldConsumption(MethodInvocationTree node, String methodName) {
            if (isTryResourceInitializer()) {
                return;
            }
            TreePath parent = getCurrentPath().getParentPath();
            if (parent == null) {
                error(reportTarget, "R4: CoroutineLockHold 必须用于 try-with-resources 或同方法 close()（docs/53 §18.1）");
                return;
            }
            Tree parentLeaf = parent.getLeaf();
            if (parentLeaf instanceof VariableTree variable) {
                TreePath gp = parent.getParentPath();
                if (gp != null && gp.getLeaf() instanceof TryTree tryTree
                        && tryTree.getResources().contains(variable)) {
                    return;
                }
                if (gp != null && gp.getLeaf() instanceof ClassTree) {
                    return;
                }
                holdLocals.add(variable.getName().toString());
                return;
            }
            if (parentLeaf instanceof AssignmentTree assignment) {
                if (assignsToField(assignment.getVariable())) {
                    return;
                }
                return;
            }
            if (parentLeaf instanceof ReturnTree) {
                return;
            }
            if (parentLeaf instanceof MethodInvocationTree invoke) {
                error(reportTarget, "R5: CoroutineLockHold 不得传出方法（docs/53 §18.1）");
                return;
            }
            error(reportTarget, "R4: CoroutineLockHold 必须用于 try-with-resources 或同方法 close()（docs/53 §18.1）");
        }

        private boolean reachableFromSubscribe() {
            return subscribeEntry;
        }

        private boolean isTryResourceInitializer() {
            TreePath parent = getCurrentPath().getParentPath();
            if (parent == null || !(parent.getLeaf() instanceof VariableTree variable)) {
                return false;
            }
            TreePath gp = parent.getParentPath();
            return gp != null && gp.getLeaf() instanceof TryTree tryTree
                    && tryTree.getResources().contains(variable);
        }

        private boolean isSuspendingLockApi(String ownerFqn, String methodName, ExecutableElement callee) {
            if (VIEW_FQN.equals(ownerFqn)) {
                if ("lock".equals(methodName)) {
                    return true;
                }
                return "tryLock".equals(methodName) && !callee.getParameters().isEmpty();
            }
            return isKeyedBlockingAcquire(ownerFqn, methodName);
        }

        private boolean isKeyedBlockingAcquire(String ownerFqn, String methodName) {
            if (!KEYED_FQN.equals(ownerFqn) && !STRIPED_FQN.equals(ownerFqn)) {
                return false;
            }
            return "lockWrite".equals(methodName) || "lockRead".equals(methodName);
        }

        private boolean isSuspendingAwait(String ownerFqn, String methodName) {
            return "await".equals(methodName)
                    && ("io.vertx.core.Future".equals(ownerFqn)
                    || "org.playmore.common.util.PmFuture".equals(ownerFqn));
        }

        private boolean isGuardLockCall(MethodInvocationTree node, String methodName, String ownerFqn) {
            if (!"lock".equals(methodName) || !REENTRANT_LOCK_FQN.equals(ownerFqn)) {
                return false;
            }
            return selectEndsWithGuard(node.getMethodSelect());
        }

        private boolean isGuardUnlockCall(MethodInvocationTree node, String methodName) {
            return "unlock".equals(methodName) && selectEndsWithGuard(node.getMethodSelect());
        }

        private boolean isGuardLockInitializer(ExpressionTree initializer) {
            return initializer instanceof MethodInvocationTree invoke
                    && invoke.getMethodSelect() instanceof MemberSelectTree select
                    && "lock".equals(select.getIdentifier().toString())
                    && selectEndsWithGuard(select);
        }

        private boolean selectEndsWithGuard(ExpressionTree select) {
            if (!(select instanceof MemberSelectTree member)) {
                return false;
            }
            ExpressionTree expr = member.getExpression();
            if (expr instanceof IdentifierTree id) {
                return "guard".equals(id.getName().toString());
            }
            if (expr instanceof MemberSelectTree inner) {
                return "guard".equals(inner.getIdentifier().toString());
            }
            return false;
        }

        private boolean isHoldType(TypeMirror type) {
            if (!(type instanceof DeclaredType declared)) {
                return false;
            }
            Element el = declared.asElement();
            return el instanceof TypeElement te && HOLD_FQN.equals(te.getQualifiedName().toString());
        }

        private boolean isHoldExpression(ExpressionTree expression) {
            if (expression == null) {
                return false;
            }
            Element resolved = trees.getElement(new TreePath(getCurrentPath(), expression));
            if (resolved instanceof ExecutableElement exec) {
                return isHoldType(exec.getReturnType());
            }
            if (resolved instanceof VariableElement ve) {
                return isHoldType(ve.asType());
            }
            return false;
        }

        private boolean assignsToField(ExpressionTree lhs) {
            Element resolved = trees.getElement(new TreePath(getCurrentPath(), lhs));
            return resolved instanceof VariableElement ve
                    && ve.getKind() == javax.lang.model.element.ElementKind.FIELD;
        }

        private boolean holdSuppressed() {
            if (hasSuppressWarnings(reportTarget, HOLD_ESCAPE) || hasSuppressWarnings(ownerType, HOLD_ESCAPE)) {
                return true;
            }
            TreePath path = getCurrentPath();
            while (path != null) {
                Element el = trees.getElement(path);
                if (el instanceof ExecutableElement exec && hasSuppressWarnings(exec, HOLD_ESCAPE)) {
                    return true;
                }
                path = path.getParentPath();
            }
            return false;
        }
    }

    private static boolean isTestType(TypeElement type) {
        String name = type.getSimpleName().toString();
        return name.endsWith("Test") || name.endsWith("Tests") || name.endsWith("IT");
    }

    private static boolean isTryLockName(String methodName) {
        return "tryLock".equals(methodName)
                || "tryLockWrite".equals(methodName)
                || "tryLockRead".equals(methodName);
    }

    private void error(Element element, String message) {
        messager.printMessage(Diagnostic.Kind.ERROR, "SuspensionCheckError:\n  reason: " + message, element);
    }

    private static boolean hasAnnotation(Element element, String fqn) {
        for (AnnotationMirror mirror : element.getAnnotationMirrors()) {
            Element annotationType = mirror.getAnnotationType().asElement();
            if (annotationType instanceof TypeElement type
                    && type.getQualifiedName().contentEquals(fqn)) {
                return true;
            }
        }
        return false;
    }

    static boolean hasSuppressWarnings(Element element, String value) {
        for (AnnotationMirror mirror : element.getAnnotationMirrors()) {
            Element annotationType = mirror.getAnnotationType().asElement();
            if (!(annotationType instanceof TypeElement type)
                    || !type.getQualifiedName().contentEquals("java.lang.SuppressWarnings")) {
                continue;
            }
            for (Map.Entry<? extends ExecutableElement, ? extends AnnotationValue> entry
                    : mirror.getElementValues().entrySet()) {
                if (!entry.getKey().getSimpleName().contentEquals("value")) {
                    continue;
                }
                Object raw = entry.getValue().getValue();
                if (raw instanceof List<?> list) {
                    for (Object item : list) {
                        String s = unwrapAnnotationString(item);
                        if (value.equals(s)) {
                            return true;
                        }
                    }
                } else {
                    String s = unwrapAnnotationString(raw);
                    if (value.equals(s)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static String unwrapAnnotationString(Object item) {
        if (item instanceof AnnotationValue av) {
            Object v = av.getValue();
            return v instanceof String s ? s : String.valueOf(v);
        }
        return item instanceof String s ? s : String.valueOf(item);
    }
}
