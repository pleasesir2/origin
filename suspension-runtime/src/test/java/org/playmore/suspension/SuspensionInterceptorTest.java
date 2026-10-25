package org.playmore.suspension;

import org.aopalliance.intercept.MethodInvocation;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.config.Property;
import org.junit.After;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.suspension.agent.SuspensionAgentBootstrap;
import org.playmore.suspension.api.SuspensionDetector;
import org.playmore.suspension.api.SuspensionViolationException;
import org.playmore.suspension.api.annotation.DetectSuspension;
import org.playmore.suspension.api.annotation.NonSuspending;
import org.playmore.suspension.bootstrap.ScopeRegistry;
import org.playmore.suspension.bootstrap.SuspendPoint;
import org.playmore.suspension.internal.DetectSuspensionInterceptor;
import org.playmore.suspension.internal.SuspensionReporter;

import java.lang.reflect.AccessibleObject;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * 注解接入层（框架内置 fail-fast）集成测试。
 * <p>
 * 直接用 MethodInvocation 桩驱动 {@link DetectSuspensionInterceptor}，
 * 验证 {@code @NonSuspending(failFast=true)} 的"业务执行完成后自动抛异常"语义；
 * Guice 绑定本身（{@code SuspensionGuiceModule}）为薄装配层，不在此重复验证。
 * <p>
 * 本类会初始化 {@link SuspensionDetector}（openStrict/openNonSuspending 依赖其激活），
 * 因此按字母序必须排在 SuspensionApiTest 之后运行（surefire 默认顺序满足）。
 *
 * @author playmore
 */
public class SuspensionInterceptorTest {

    private final DetectSuspensionInterceptor interceptor = new DetectSuspensionInterceptor();
    private final SampleBean bean = new SampleBean();

    @BeforeClass
    public static void loadAgentAndInit() {
        boolean loaded = SuspensionAgentBootstrap.ensureAgentLoaded();
        Assume.assumeTrue("Agent 自引导加载失败，跳过测试", loaded);
        String status = System.getProperty("suspension.agent.status", "not-loaded");
        Assume.assumeTrue("Agent 与当前 JDK 不兼容（fail-open），跳过测试: " + status,
                "compatible".equals(status));
        SuspensionDetector.init();
        Assume.assumeTrue("检测未激活", SuspensionDetector.isDetectionActive());
    }

    @After
    public void cleanup() {
        ScopeRegistry.set(null);
    }

    // ==================== 被注解的示例 Bean ====================

    public static class SampleBean {

        @NonSuspending(failFast = true)
        public String strictPark() {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
            return "done";
        }

        /**
         * 独立 logic 名：reporter 的违规告警按 logic 限频（默认 60s），
         * 其他用例已消耗 strictPark 的窗口，端到端日志断言必须用独占的 key
         */
        @NonSuspending(failFast = true, logic = "SampleBean.strictParkLogged")
        public String strictParkLogged() {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
            return "done";
        }

        @NonSuspending(failFast = true)
        public String strictClean() {
            return "done";
        }

        @NonSuspending
        public String observedPark() {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
            return "done";
        }

        @NonSuspending(failFast = true)
        public String strictParkThenThrowBiz() {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
            throw new IllegalStateException("biz-failure");
        }

        @DetectSuspension
        public String detectedPark() {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
            return "done";
        }
    }

    // ==================== 测试 ====================

    @Test
    public void failFastMethod_throwsAfterBusinessCompletes() throws Exception {
        runOnVirtualThread(() -> {
            AtomicReference<SuspensionViolationException> caught = new AtomicReference<>();
            try {
                invoke("strictPark");
            } catch (SuspensionViolationException e) {
                caught.set(e);
            }

            assertNotNull("failFast 方法挂起后必须自动抛出", caught.get());
            assertTrue(caught.get().summary().hasSuspended());
            assertEquals("SampleBean.strictPark", caught.get().summary().logicName());
            assertNull(ScopeRegistry.current());
            return null;
        });
    }

    @Test
    public void failFastMethod_exceptionCauseIsSuspendPointInsideBusinessMethod() throws Exception {
        runOnVirtualThread(() -> {
            AtomicReference<SuspensionViolationException> caught = new AtomicReference<>();
            try {
                invoke("strictPark");
            } catch (SuspensionViolationException e) {
                caught.set(e);
            }

            assertNotNull(caught.get());
            Throwable cause = caught.get().getCause();
            assertNotNull("违规异常必须携带挂起点堆栈作为 cause", cause);
            boolean pointsToBusinessMethod = false;
            for (StackTraceElement e : cause.getStackTrace()) {
                if ("strictPark".equals(e.getMethodName())) {
                    pointsToBusinessMethod = true;
                    break;
                }
            }
            assertTrue("挂起点堆栈必须能定位到业务方法 strictPark", pointsToBusinessMethod);
            return null;
        });
    }

    /**
     * 端到端：reporter 守护线程输出的违规 WARN 必须带挂起点堆栈（用户最初的诉求）。
     * 直接抓 log4j 的真实 LogEvent，断言 thrown 是 SuspendPoint 且栈里有业务方法。
     */
    @Test
    public void violationWarnLog_carriesSuspendPointStack() throws Exception {
        String reporterLogger = SuspensionReporter.class.getName();
        List<LogEvent> events = new CopyOnWriteArrayList<>();
        AbstractAppender appender = new AbstractAppender("suspension-test-capture", null, null, true,
                Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                events.add(event.toImmutable());
            }
        };
        appender.start();

        Level original = LogManager.getLogger(reporterLogger).getLevel();
        // 测试环境无 log4j2 配置时 root 级别是 ERROR，WARN 会在到达 appender 前被拦掉，需显式放开
        Configurator.setLevel(reporterLogger, Level.WARN);
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        LoggerConfig loggerConfig = context.getConfiguration().getLoggerConfig(reporterLogger);
        loggerConfig.addAppender(appender, Level.WARN, null);
        context.updateLoggers();
        try {
            runOnVirtualThread(() -> {
                try {
                    invoke("strictParkLogged");
                } catch (SuspensionViolationException expected) {
                    // fail-fast 按语义抛出；本用例只关心 reporter 的日志
                }
                return null;
            });

            LogEvent violation = awaitEvent(events, "SampleBean.strictParkLogged", 5000);
            assertNotNull("reporter 必须输出违规告警", violation);
            Throwable thrown = violation.getThrown();
            assertNotNull("违规告警必须带挂起点堆栈", thrown);
            assertTrue("堆栈载体应为 SuspendPoint", thrown instanceof SuspendPoint);
            boolean pointsToBusinessMethod = false;
            for (StackTraceElement e : thrown.getStackTrace()) {
                if ("strictParkLogged".equals(e.getMethodName())) {
                    pointsToBusinessMethod = true;
                    break;
                }
            }
            assertTrue("告警堆栈必须能定位到业务方法 strictParkLogged", pointsToBusinessMethod);
            assertTrue("有堆栈时不应再输出“无堆栈”提示",
                    !violation.getMessage().getFormattedMessage().contains("suspendStack=无"));
        } finally {
            loggerConfig.removeAppender(appender.getName());
            Configurator.setLevel(reporterLogger, original);
            context.updateLoggers();
            appender.stop();
        }
    }

    @Test
    public void failFastMethod_cleanExecutionReturnsNormally() throws Exception {
        runOnVirtualThread(() -> {
            assertEquals("done", invoke("strictClean"));
            return null;
        });
    }

    @Test
    public void nonFailFastMethod_onlyObservesWithoutThrowing() throws Exception {
        runOnVirtualThread(() -> {
            assertEquals("观测模式不得抛出异常", "done", invoke("observedPark"));
            return null;
        });
    }

    @Test
    public void businessExceptionTakesPriorityOverViolation() throws Exception {
        runOnVirtualThread(() -> {
            AtomicReference<IllegalStateException> caught = new AtomicReference<>();
            try {
                invoke("strictParkThenThrowBiz");
            } catch (IllegalStateException e) {
                caught.set(e);
            }

            assertNotNull("业务异常必须优先", caught.get());
            assertEquals("biz-failure", caught.get().getMessage());
            assertEquals(1, caught.get().getSuppressed().length);
            assertTrue(caught.get().getSuppressed()[0] instanceof SuspensionViolationException);
            return null;
        });
    }

    @Test
    public void detectSuspensionMethod_neverThrows() throws Exception {
        runOnVirtualThread(() -> {
            assertEquals("done", invoke("detectedPark"));
            return null;
        });
    }

    // ==================== 工具 ====================

    /**
     * 轮询等待包含指定文本的日志事件（reporter 异步消费，需要有界等待）。
     */
    private static LogEvent awaitEvent(List<LogEvent> events, String text, long timeoutMillis)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (System.nanoTime() < deadline) {
            for (LogEvent event : events) {
                if (event.getMessage().getFormattedMessage().contains(text)) {
                    return event;
                }
            }
            Thread.sleep(20);
        }
        return null;
    }

    private Object invoke(String methodName) throws Throwable {
        Method method = SampleBean.class.getMethod(methodName);
        return interceptor.invoke(new StubInvocation(bean, method));
    }

    @FunctionalInterface
    private interface VirtualTask<T> {
        T run() throws Throwable;
    }

    private static <T> T runOnVirtualThread(VirtualTask<T> task) throws Exception {
        AtomicReference<T> result = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread vt = Thread.startVirtualThread(() -> {
            try {
                result.set(task.run());
            } catch (Throwable t) {
                error.set(t);
            }
        });
        vt.join(10_000);
        if (vt.isAlive()) {
            vt.interrupt();
            throw new AssertionError("虚拟线程执行超时（10s）");
        }
        if (error.get() != null) {
            Throwable t = error.get();
            if (t instanceof Exception e) {
                throw e;
            }
            if (t instanceof Error err) {
                throw err;
            }
            throw new AssertionError(t);
        }
        return result.get();
    }

    /**
     * MethodInvocation 桩：proceed() 直接反射调用目标方法（业务异常按 AOP 语义还原抛出）。
     */
    private static final class StubInvocation implements MethodInvocation {
        private final Object target;
        private final Method method;

        StubInvocation(Object target, Method method) {
            this.target = target;
            this.method = method;
        }

        @Override
        public Object proceed() throws Throwable {
            try {
                return method.invoke(target);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }

        @Override
        public Method getMethod() {
            return method;
        }

        @Override
        public Object[] getArguments() {
            return new Object[0];
        }

        @Override
        public Object getThis() {
            return target;
        }

        @Override
        public AccessibleObject getStaticPart() {
            return method;
        }
    }
}
