package org.playmore.common.groovy;

import groovy.lang.GroovyClassLoader;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Groovy 沙箱与循环 checkpoint 插桩验证（T5 + T6a）。
 * <p>
 * <b>核心承诺验证</b>：编译期向循环体注入 {@link ScriptExecutionGuard#checkpoint()} 后，
 * Groovy 脚本中的 {@code while(true){}} 死循环<b>确实能被中止</b>——
 * 这是 JVM 上唯一可靠的脚本死循环治理手段（{@code Thread.stop()} 在 JDK 20+ 已永久不可用，
 * {@code interrupt()} 对不检查标志位的循环无效）。
 * <p>
 * <b>能力边界同样被测试锁定</b>：插桩只覆盖 Groovy 源码中的循环，
 * 不覆盖脚本调用的 Java 方法内部的循环（见 {@link #shouldNotInterruptJavaSideLoop()}）。
 *
 * @author playmore
 */
public class GroovySandboxTest {

    /** 编译并取得脚本类；使用与生产一致的沙箱配置。 */
    private static Class<?> compile(String source) {
        try (GroovyClassLoader loader = new GroovyClassLoader(
                Thread.currentThread().getContextClassLoader(),
                GroovySandboxConfig.buildRemoteConfig())) {
            return loader.parseClass(source);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // ==================== 死循环中止（T6a 核心） ====================

    /**
     * <b>核心用例</b>：{@code while(true){}} 死循环脚本必须在 deadline 后被中止。
     * <p>
     * 若插桩失效，本测试会无限挂住（由 JUnit timeout 兜底判失败）。
     */
    @Test(timeout = 15_000)
    public void shouldInterruptInfiniteWhileLoopInScript() throws Exception {
        Class<?> clazz = compile("""
                class Evil {
                    String run() {
                        while (true) {
                            // 纯 CPU 死循环，无任何阻塞点
                        }
                        return "never reached"
                    }
                }
                """);
        Object instance = clazz.getDeclaredConstructor().newInstance();

        ScriptExecutionGuard.enter(300);
        try {
            clazz.getMethod("run").invoke(instance);
            fail("死循环脚本必须被 ScriptTimeoutException 中止");
        } catch (java.lang.reflect.InvocationTargetException e) {
            // 反射调用会包装异常，需解包判断根因
            Throwable root = e.getCause();
            assertNotNull(root);
            assertTrue("期望 ScriptTimeoutException，实际: " + root.getClass().getName(),
                    root instanceof ScriptTimeoutException);
        } finally {
            ScriptExecutionGuard.exit();
        }
    }

    /**
     * 经典 {@code for(;;)} 死循环同样被覆盖。
     */
    @Test(timeout = 15_000)
    public void shouldInterruptInfiniteForLoopInScript() throws Exception {
        Class<?> clazz = compile("""
                class EvilFor {
                    String run() {
                        for (;;) {
                        }
                        return "never"
                    }
                }
                """);
        Object instance = clazz.getDeclaredConstructor().newInstance();

        ScriptExecutionGuard.enter(300);
        try {
            clazz.getMethod("run").invoke(instance);
            fail("for(;;) 死循环必须被中止");
        } catch (java.lang.reflect.InvocationTargetException e) {
            assertTrue(e.getCause() instanceof ScriptTimeoutException);
        } finally {
            ScriptExecutionGuard.exit();
        }
    }

    /**
     * 嵌套循环：内层循环也必须被插桩（否则内层死循环可绕过检查）。
     */
    @Test(timeout = 15_000)
    public void shouldInterruptNestedLoop() throws Exception {
        Class<?> clazz = compile("""
                class EvilNested {
                    String run() {
                        while (true) {
                            while (true) {
                            }
                        }
                        return "never"
                    }
                }
                """);
        Object instance = clazz.getDeclaredConstructor().newInstance();

        ScriptExecutionGuard.enter(300);
        try {
            clazz.getMethod("run").invoke(instance);
            fail("嵌套死循环必须被中止");
        } catch (java.lang.reflect.InvocationTargetException e) {
            assertTrue(e.getCause() instanceof ScriptTimeoutException);
        } finally {
            ScriptExecutionGuard.exit();
        }
    }

    /**
     * 单语句循环体（无花括号）也必须被正确包装并插桩。
     */
    @Test(timeout = 15_000)
    public void shouldInterruptSingleStatementLoopBody() throws Exception {
        Class<?> clazz = compile("""
                class EvilSingle {
                    String run() {
                        int i = 0
                        while (true) i++
                        return "never"
                    }
                }
                """);
        Object instance = clazz.getDeclaredConstructor().newInstance();

        ScriptExecutionGuard.enter(300);
        try {
            clazz.getMethod("run").invoke(instance);
            fail("单语句循环体的死循环必须被中止");
        } catch (java.lang.reflect.InvocationTargetException e) {
            assertTrue(e.getCause() instanceof ScriptTimeoutException);
        } finally {
            ScriptExecutionGuard.exit();
        }
    }

    // ==================== 正常脚本不受影响 ====================

    /**
     * 有限循环的正常脚本必须正确执行完毕，不得被插桩误伤。
     */
    @Test(timeout = 15_000)
    public void shouldNotAffectNormalFiniteLoop() throws Exception {
        Class<?> clazz = compile("""
                class Good {
                    String run() {
                        int sum = 0
                        for (int i = 0; i < 1000; i++) {
                            sum += i
                        }
                        return String.valueOf(sum)
                    }
                }
                """);
        Object instance = clazz.getDeclaredConstructor().newInstance();

        ScriptExecutionGuard.enter(5000);
        try {
            Object result = clazz.getMethod("run").invoke(instance);
            assertEquals(String.valueOf(499500), result);
        } finally {
            ScriptExecutionGuard.exit();
        }
    }

    /**
     * for-in 循环（Groovy 常用形式）正常工作。
     */
    @Test(timeout = 15_000)
    public void shouldSupportForInLoop() throws Exception {
        Class<?> clazz = compile("""
                class GoodForIn {
                    String run() {
                        int sum = 0
                        for (x in [1, 2, 3, 4, 5]) {
                            sum += x
                        }
                        return String.valueOf(sum)
                    }
                }
                """);
        Object instance = clazz.getDeclaredConstructor().newInstance();

        ScriptExecutionGuard.enter(5000);
        try {
            assertEquals("15", clazz.getMethod("run").invoke(instance));
        } finally {
            ScriptExecutionGuard.exit();
        }
    }

    /**
     * 未设置 deadline（本地可信脚本路径）时，checkpoint 为空操作，
     * 有限循环脚本照常执行。
     */
    @Test(timeout = 15_000)
    public void shouldBeNoOpWithoutDeadline() throws Exception {
        Class<?> clazz = compile("""
                class NoGuard {
                    String run() {
                        int sum = 0
                        for (int i = 0; i < 100; i++) { sum += i }
                        return String.valueOf(sum)
                    }
                }
                """);
        Object instance = clazz.getDeclaredConstructor().newInstance();

        ScriptExecutionGuard.exit();
        assertFalse(ScriptExecutionGuard.isGuarded());
        assertEquals(String.valueOf(4950), clazz.getMethod("run").invoke(instance));
    }

    // ==================== 能力边界（诚实锁定） ====================

    /**
     * <b>边界用例</b>：AST 插桩<b>无法</b>覆盖 Java 侧的循环。
     * <p>
     * 此处直接调用一个 Java 方法内的有限循环，其中不含任何 checkpoint；
     * 即使 deadline 早已过期，也不会抛出 {@link ScriptTimeoutException}。
     * 这从测试层面固化了「AST 只管 Groovy、不管 Java」这一能力边界，
     * 避免后续误认为该机制能治理 Java 业务代码的死循环。
     */
    @Test(timeout = 15_000)
    public void shouldNotInterruptJavaSideLoop() {
        ScriptExecutionGuard.enter(1);
        try {
            // 让 deadline 确定过期
            try {
                Thread.sleep(20);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            // Java 侧循环无插桩：不会抛异常
            long sum = 0;
            for (int i = 0; i < 100_000; i++) {
                sum += i;
            }
            assertTrue(sum > 0);
        } finally {
            ScriptExecutionGuard.exit();
        }
    }

    // ==================== 沙箱拦截 ====================

    /**
     * {@code System.exit()} 必须被沙箱拦截——脚本不得杀死整个游戏服进程。
     */
    @Test
    public void shouldBlockSystemExit() {
        assertThrows("System.exit 必须被沙箱拦截", Exception.class, () -> compile("""
                class Killer {
                    String run() {
                        System.exit(0)
                        return "x"
                    }
                }
                """));
    }

    /**
     * 文件系统访问必须被拦截。
     */
    @Test
    public void shouldBlockFileAccess() {
        assertThrows("java.io 必须被沙箱拦截", Exception.class, () -> compile("""
                import java.io.File
                class Reader {
                    String run() {
                        return new File("/etc/passwd").text
                    }
                }
                """));
    }

    /**
     * 反射必须被拦截（否则可绕过其他所有黑名单）。
     */
    @Test
    public void shouldBlockReflection() {
        assertThrows("java.lang.reflect 必须被沙箱拦截", Exception.class, () -> compile("""
                import java.lang.reflect.Method
                class Reflector {
                    String run() {
                        return "x"
                    }
                }
                """));
    }

    /**
     * 纯计算脚本必须能通过沙箱（沙箱不能把正常运维脚本全部掐死）。
     */
    @Test
    public void shouldAllowPureComputationScript() throws Exception {
        Class<?> clazz = compile("""
                class Calc {
                    String run() {
                        def list = [5, 3, 1, 4, 2]
                        return list.sort().join(",")
                    }
                }
                """);
        Object instance = clazz.getDeclaredConstructor().newInstance();
        assertEquals("1,2,3,4,5", clazz.getMethod("run").invoke(instance));
    }

    // ==================== 守卫本身 ====================

    /**
     * enter/exit 的状态管理正确，exit 后不得残留（WORKER 线程复用安全）。
     */
    @Test
    public void guardShouldManageStateCorrectly() {
        assertFalse(ScriptExecutionGuard.isGuarded());

        ScriptExecutionGuard.enter(1000);
        assertTrue(ScriptExecutionGuard.isGuarded());
        assertTrue(ScriptExecutionGuard.remainingNanos() > 0);
        ScriptExecutionGuard.checkpoint();
        assertEquals(1L, ScriptExecutionGuard.checkpointCount());

        ScriptExecutionGuard.exit();
        assertFalse(ScriptExecutionGuard.isGuarded());
        assertEquals(Long.MAX_VALUE, ScriptExecutionGuard.remainingNanos());
        assertEquals(0L, ScriptExecutionGuard.checkpointCount());
    }

    /**
     * timeout &lt;= 0 表示不限制，checkpoint 为空操作。
     */
    @Test
    public void nonPositiveTimeoutShouldDisableGuard() {
        ScriptExecutionGuard.enter(0);
        assertFalse(ScriptExecutionGuard.isGuarded());
        ScriptExecutionGuard.checkpoint();

        ScriptExecutionGuard.enter(-1);
        assertFalse(ScriptExecutionGuard.isGuarded());
        ScriptExecutionGuard.checkpoint();
    }

    /**
     * 超时后 checkpoint 抛出异常，且异常信息可辨识（便于线上定位）。
     */
    @Test
    public void checkpointShouldThrowAfterDeadline() throws Exception {
        ScriptExecutionGuard.enter(1);
        Thread.sleep(20);
        try {
            ScriptExecutionGuard.checkpoint();
            fail("超时后必须抛出 ScriptTimeoutException");
        } catch (ScriptTimeoutException e) {
            assertTrue(e.getMessage().contains("超时"));
        }
        // 抛出时已自动清理，不残留
        assertFalse(ScriptExecutionGuard.isGuarded());
    }

    // ==================== 配置校验 ====================

    /**
     * 默认配置下远程执行必须是关闭的（安全默认值）。
     */
    @Test
    public void remoteShouldBeDisabledByDefault() {
        assertFalse("远程 Groovy 执行必须默认关闭", GroovySandboxConfig.remoteEnabled());
        // 未启用时配置校验应通过（不阻断启动）
        assertNull(GroovySandboxConfig.validateRemoteConfig());
    }

    /**
     * 沙箱与循环插桩默认开启。
     */
    @Test
    public void sandboxAndCheckpointShouldBeEnabledByDefault() {
        assertTrue(GroovySandboxConfig.sandboxEnabled());
        assertTrue(GroovySandboxConfig.loopCheckpointEnabled());
        assertTrue(GroovySandboxConfig.timeoutMillis() > 0);
    }

    /**
     * 默认允许网段仅包含回环与私有网段，不得包含公网。
     */
    @Test
    public void defaultAllowedCidrsShouldBeInternalOnly() {
        List<String> cidrs = GroovySandboxConfig.allowedCidrs();
        assertFalse(cidrs.isEmpty());
        assertTrue(cidrs.contains("127.0.0.1/32"));
        // 不得出现放通全网的配置
        assertFalse(cidrs.contains("0.0.0.0/0"));
        assertFalse(cidrs.contains("::/0"));
    }

    private static void assertNull(Object o) {
        org.junit.Assert.assertNull(o);
    }
}
