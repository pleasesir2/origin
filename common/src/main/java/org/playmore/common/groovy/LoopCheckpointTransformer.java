package org.playmore.common.groovy;

import org.codehaus.groovy.ast.ClassCodeVisitorSupport;
import org.codehaus.groovy.ast.ClassHelper;
import org.codehaus.groovy.ast.ClassNode;
import org.codehaus.groovy.ast.expr.ArgumentListExpression;
import org.codehaus.groovy.ast.expr.MethodCallExpression;
import org.codehaus.groovy.ast.expr.ClassExpression;
import org.codehaus.groovy.ast.stmt.BlockStatement;
import org.codehaus.groovy.ast.stmt.DoWhileStatement;
import org.codehaus.groovy.ast.stmt.ExpressionStatement;
import org.codehaus.groovy.ast.stmt.ForStatement;
import org.codehaus.groovy.ast.stmt.Statement;
import org.codehaus.groovy.ast.stmt.WhileStatement;
import org.codehaus.groovy.control.CompilePhase;
import org.codehaus.groovy.control.SourceUnit;
import org.codehaus.groovy.transform.ASTTransformation;
import org.codehaus.groovy.transform.GroovyASTTransformation;

import java.util.ArrayList;
import java.util.List;

/**
 * 编译期 AST 变换：在 Groovy 脚本的<b>每个循环体首部</b>注入
 * {@link ScriptExecutionGuard#checkpoint()} 调用，使死循环脚本获得协作式退出点。
 * <p>
 * <b>变换效果</b>：
 * <pre>
 * // 脚本原文
 * while (true) {
 *     doSomething()
 * }
 *
 * // 编译后等价于
 * while (true) {
 *     org.playmore.common.groovy.ScriptExecutionGuard.checkpoint()   // ← 注入
 *     doSomething()
 * }
 * </pre>
 * 于是执行超过 deadline 时，{@code checkpoint()} 抛出
 * {@link ScriptTimeoutException}，循环被<b>真正终止</b>。
 * <p>
 * <b>为什么必须在编译期做</b>：运行时无法向已编译的循环插入检查点；
 * 而 {@code Thread.stop()} 在 JDK 20+ 已永久不可用、{@code interrupt()} 对
 * 不检查标志位的循环无效。编译期插桩是 JVM 上中止脚本死循环的<b>唯一可靠手段</b>。
 * <p>
 * <b>覆盖范围</b>：{@code while} / 经典 {@code for} / {@code for-in} / {@code do-while}。
 * 递归调用不在覆盖范围内（无循环结构），由 WORKER 线程超时与 JVM 栈深度兜底。
 * <p>
 * <b>能力边界</b>：只对<b>本次编译的 Groovy 源码</b>生效。脚本调用的 Java 方法内部
 * 若存在死循环，控制权已离开脚本，插桩无法覆盖（详见 {@link ScriptExecutionGuard}）。
 * <p>
 * <b>阶段选择</b>：{@link CompilePhase#SEMANTIC_ANALYSIS}——此时 AST 结构完整且尚未生成字节码，
 * 是插入语句的稳定时机。
 *
 * @author playmore
 */
@GroovyASTTransformation(phase = CompilePhase.SEMANTIC_ANALYSIS)
public class LoopCheckpointTransformer implements ASTTransformation {

    /** 守卫类的 ClassNode，用于构造静态方法调用。 */
    private static final ClassNode GUARD_TYPE = ClassHelper.make(ScriptExecutionGuard.class);

    /** 注入的方法名。 */
    private static final String CHECKPOINT_METHOD = "checkpoint";

    @Override
    public void visit(org.codehaus.groovy.ast.ASTNode[] nodes, SourceUnit source) {
        if (source == null || source.getAST() == null) {
            return;
        }
        LoopVisitor visitor = new LoopVisitor(source);
        // 脚本主体（run 方法）与所有声明的类都需处理
        List<ClassNode> classes = new ArrayList<>(source.getAST().getClasses());
        for (ClassNode classNode : classes) {
            visitor.visitClass(classNode);
        }
    }

    /**
     * 遍历 AST，为每个循环语句体注入 checkpoint。
     */
    private static final class LoopVisitor extends ClassCodeVisitorSupport {

        private final SourceUnit sourceUnit;

        private LoopVisitor(SourceUnit sourceUnit) {
            this.sourceUnit = sourceUnit;
        }

        @Override
        protected SourceUnit getSourceUnit() {
            return sourceUnit;
        }

        @Override
        public void visitWhileLoop(WhileStatement loop) {
            loop.setLoopBlock(inject(loop.getLoopBlock()));
            super.visitWhileLoop(loop);
        }

        @Override
        public void visitForLoop(ForStatement loop) {
            loop.setLoopBlock(inject(loop.getLoopBlock()));
            super.visitForLoop(loop);
        }

        @Override
        public void visitDoWhileLoop(DoWhileStatement loop) {
            loop.setLoopBlock(inject(loop.getLoopBlock()));
            super.visitDoWhileLoop(loop);
        }

        /**
         * 在循环体首部插入 {@code ScriptExecutionGuard.checkpoint()}。
         * <p>
         * 循环体若不是 {@link BlockStatement}（单语句循环体，如 {@code while(x) y++}），
         * 需先包装成块，否则无法插入第二条语句。
         */
        private Statement inject(Statement loopBlock) {
            ExpressionStatement checkpoint = new ExpressionStatement(
                    new MethodCallExpression(
                            new ClassExpression(GUARD_TYPE),
                            CHECKPOINT_METHOD,
                            new ArgumentListExpression()));

            if (loopBlock instanceof BlockStatement block) {
                block.getStatements().add(0, checkpoint);
                return block;
            }
            // 单语句循环体：包装为块后再注入
            BlockStatement wrapper = new BlockStatement();
            wrapper.addStatement(checkpoint);
            if (loopBlock != null) {
                wrapper.addStatement(loopBlock);
            }
            return wrapper;
        }
    }
}
