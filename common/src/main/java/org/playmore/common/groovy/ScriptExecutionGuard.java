package org.playmore.common.groovy;

/**
 * Groovy 脚本执行守卫：为脚本提供<b>协作式退出点</b>，使死循环脚本可被真正中止。
 * <p>
 * <b>为什么需要它</b>：JVM 层面没有任何外力可以中止一个不检查退出条件的循环。
 * {@code Thread.stop()} 在 JDK 20+ 永久抛 {@link UnsupportedOperationException}；
 * {@code Thread.interrupt()} 只置标志位，{@code while(true){}} 里无人读取它。
 * 因此唯一可靠的办法是<b>让循环自己检查</b>——
 * {@link LoopCheckpointTransformer} 在编译期把 {@link #checkpoint()} 注入到脚本的
 * 每个循环体首部，循环便获得了「每轮迭代自检一次」的能力。
 * <p>
 * <b>能力边界（务必明确）</b>：
 * <ul>
 *   <li>✅ 能中止 <b>Groovy 脚本</b>中的死循环（{@code while} / {@code for} / {@code do-while}）</li>
 *   <li>❌ <b>不能</b>中止 Java 业务代码中的死循环——Java 字节码由 javac 编译，
 *       Groovy 的 AST 变换碰不到它。Java 侧需要业务自己做预算检查或字节码增强，不在本类职责内</li>
 *   <li>❌ 不能中止脚本中调用的 Java 方法内部的死循环（同上，控制权已离开脚本）</li>
 * </ul>
 * <p>
 * <b>线程模型</b>：deadline 以 {@link ThreadLocal} 绑定在执行线程上。
 * Groovy 脚本在 {@code DoGroovyActor}（WORKER 线程）上同步执行，
 * 进入执行前 {@link #enter(long)}、结束后 {@link #exit()}，成对使用即可。
 * 未设置 deadline 时 {@link #checkpoint()} 是廉价空操作（一次 ThreadLocal 读 + 空判）。
 *
 * @author playmore
 */
public final class ScriptExecutionGuard {

    /**
     * 当前线程的执行截止时间（{@link System#nanoTime()} 基准）。
     * <p>null 表示未设限（例如未启用超时或非脚本线程）。
     */
    private static final ThreadLocal<Long> DEADLINE_NANOS = new ThreadLocal<>();

    /** 当前线程已执行的 checkpoint 次数，用于「无时间流逝的紧密循环」兜底。 */
    private static final ThreadLocal<long[]> CHECKPOINT_COUNT = new ThreadLocal<>();

    /**
     * checkpoint 调用次数硬上限。
     * <p>
     * 时间检查依赖 {@code nanoTime()}，而极紧密的空循环可能在极短时间内迭代千万次；
     * 次数上限提供与时间无关的第二道闸，避免脚本在 deadline 到达前就耗尽 CPU。
     * 取值需远大于正常脚本的迭代量（正常脚本通常远不足百万次迭代）。
     */
    private static final long MAX_CHECKPOINTS = 50_000_000L;

    private ScriptExecutionGuard() {
    }

    /**
     * 进入脚本执行：设置本线程的执行超时。
     *
     * @param timeoutMillis 超时毫秒数；&lt;= 0 表示不限制
     */
    public static void enter(long timeoutMillis) {
        if (timeoutMillis <= 0) {
            DEADLINE_NANOS.remove();
            CHECKPOINT_COUNT.remove();
            return;
        }
        DEADLINE_NANOS.set(System.nanoTime() + timeoutMillis * 1_000_000L);
        CHECKPOINT_COUNT.set(new long[]{0L});
    }

    /**
     * 退出脚本执行：清理 ThreadLocal，避免 WORKER 线程复用时状态泄漏。
     */
    public static void exit() {
        DEADLINE_NANOS.remove();
        CHECKPOINT_COUNT.remove();
    }

    /**
     * 协作式退出点。由 {@link LoopCheckpointTransformer} 在编译期注入到脚本循环体首部，
     * 也可在脚本中手动调用。
     * <p>
     * 超时或超次数时抛出 {@link ScriptTimeoutException}，
     * 该异常沿脚本调用栈向上传播，从而<b>真正终止</b>死循环。
     *
     * @throws ScriptTimeoutException 执行超时或迭代次数超限
     */
    public static void checkpoint() {
        Long deadline = DEADLINE_NANOS.get();
        if (deadline == null) {
            // 未设限：空操作（本地可信脚本或超时关闭时的零成本路径）
            return;
        }
        long[] counter = CHECKPOINT_COUNT.get();
        if (counter != null && ++counter[0] > MAX_CHECKPOINTS) {
            exit();
            throw new ScriptTimeoutException(
                    "Groovy 脚本迭代次数超过上限 " + MAX_CHECKPOINTS + " 次，疑似死循环，已强制中止");
        }
        if (System.nanoTime() - deadline > 0) {
            exit();
            throw new ScriptTimeoutException("Groovy 脚本执行超时，已强制中止（疑似死循环）");
        }
    }

    /**
     * 当前线程是否处于受限执行状态（测试/诊断用）。
     */
    public static boolean isGuarded() {
        return DEADLINE_NANOS.get() != null;
    }

    /**
     * 当前线程剩余可执行纳秒数；未设限时返回 {@link Long#MAX_VALUE}。
     */
    public static long remainingNanos() {
        Long deadline = DEADLINE_NANOS.get();
        return deadline == null ? Long.MAX_VALUE : deadline - System.nanoTime();
    }

    /**
     * 当前线程已执行的 checkpoint 次数（测试/诊断用）；未设限时返回 0。
     */
    public static long checkpointCount() {
        long[] counter = CHECKPOINT_COUNT.get();
        return counter == null ? 0L : counter[0];
    }

    /** checkpoint 次数上限（测试用）。 */
    public static long maxCheckpoints() {
        return MAX_CHECKPOINTS;
    }
}
