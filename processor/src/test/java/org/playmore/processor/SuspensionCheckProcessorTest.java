package org.playmore.processor;

import org.junit.Test;

import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.ToolProvider;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * {@link SuspensionCheckProcessor} 双模式行为测试（需求文档 §6.1 用例集）。
 * <p>
 * 参考 codegen 模块做法：内存编译 + 断言 Diagnostic。注解 stub 与生产 FQN 完全一致
 *（处理器按字符串 FQN 匹配），{@code io.vertx.core.Future} 直接复用 classpath 上的
 * vertx-core 真实类，保证测试针对真实 API 形态。
 *
 * @author playmore
 */
public class SuspensionCheckProcessorTest {

    // ==================== 注解 stub（FQN 与生产一致，处理器按字符串匹配） ====================

    private static final String SUBSCRIBE_STUB = """
            package org.playmore.api.annotation;
            import java.lang.annotation.*;
            @Retention(RetentionPolicy.RUNTIME)
            @Target(ElementType.METHOD)
            public @interface Subscribe {
            }
            """;

    private static final String EXTERNAL_SUBSCRIBE_STUB = """
            package org.playmore.api.annotation;
            import java.lang.annotation.*;
            @Retention(RetentionPolicy.RUNTIME)
            @Target(ElementType.METHOD)
            public @interface ExternalSubscribe {
            }
            """;

    private static final String NON_SUSPENDING_STUB = """
            package org.playmore.suspension.api.annotation;
            import java.lang.annotation.*;
            @Retention(RetentionPolicy.RUNTIME)
            @Target(ElementType.METHOD)
            public @interface NonSuspending {
            }
            """;

    private static final String SUPPRESS_STUB = """
            package org.playmore.suspension.api.annotation;
            import java.lang.annotation.*;
            @Retention(RetentionPolicy.RUNTIME)
            @Target({ElementType.METHOD, ElementType.TYPE})
            public @interface SuppressSuspensionCheck {
                String reason();
            }
            """;

    private static final String PM_FUTURE_STUB = """
            package org.playmore.common.util;
            import io.vertx.core.Future;
            import java.util.concurrent.TimeUnit;
            public final class PmFuture {
                public static <T> T await(Future<T> future) {
                    return Future.await(future);
                }
                public static <T> T await(Future<T> future, long timeout, TimeUnit unit) {
                    return await(future.timeout(timeout, unit));
                }
            }
            """;

    // ==================== 合法用例（预期零诊断） ====================

    /** 用例 1：@Subscribe handler 直接 PmFuture.await —— 唯一合法等待，无诊断 */
    @Test
    public void legalDirectAwait() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.LegalAwaitHandler", """
                package fixture;
                import io.vertx.core.Future;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.common.util.PmFuture;
                public class LegalAwaitHandler {
                    @Subscribe
                    public void handle() {
                        Future<String> fut = Future.succeededFuture("ok");
                        String v = PmFuture.await(fut);
                    }
                }
                """));
        assertNoSuspensionDiagnostic(ds);
    }

    /** 直接 Future.await 不再合法：4.5 会吞掉 TimeoutException */
    @Test
    public void illegalDirectRawAwait() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.IllegalRawAwaitHandler", """
                package fixture;
                import io.vertx.core.Future;
                import org.playmore.api.annotation.Subscribe;
                public class IllegalRawAwaitHandler {
                    @Subscribe
                    public void handle() {
                        Future.await(Future.succeededFuture("ok"));
                    }
                }
                """));
        List<Diagnostic<? extends JavaFileObject>> hits = suspensionOf(ds);
        assertEquals(1, hits.size());
        assertEquals(Diagnostic.Kind.ERROR, hits.get(0).getKind());
        assertTrue(hits.get(0).getMessage(Locale.ROOT).contains("Future.await"));
        assertTrue(hits.get(0).getMessage(Locale.ROOT).contains("PmFuture.await"));
    }

    /** 用例 2：@Subscribe → 项目内工具方法 → PmFuture.await（间接链合法） */
    @Test
    public void legalIndirectAwait() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.LegalIndirectAwaitHandler", """
                package fixture;
                import io.vertx.core.Future;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.common.util.PmFuture;
                public class LegalIndirectAwaitHandler {
                    @Subscribe
                    public void handle() {
                        waitDone();
                    }
                    private void waitDone() {
                        PmFuture.await(Future.succeededFuture("x"));
                    }
                }
                """));
        assertNoSuspensionDiagnostic(ds);
    }

    /** 用例 3：PmFuture.await(vertx.timer(ms)) 睡眠形态合法 */
    @Test
    public void legalTimerSleep() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.LegalTimerHandler", """
                package fixture;
                import io.vertx.core.Vertx;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.common.util.PmFuture;
                public class LegalTimerHandler {
                    private Vertx vertx;
                    @Subscribe
                    public void handle() {
                        PmFuture.await(vertx.timer(100));
                    }
                }
                """));
        assertNoSuspensionDiagnostic(ds);
    }

    /** 用例 4：VertxUtil 式事件往返（工具方法本身不阻塞，handler await 应答 Future） */
    @Test
    public void legalEventRoundTrip() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.LegalEventRoundTripHandler", """
                package fixture;
                import io.vertx.core.Future;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.common.util.PmFuture;
                public class LegalEventRoundTripHandler {
                    @Subscribe
                    public String handle() {
                        return PmFuture.await(TestVertxUtil.requestEvent("addr", "payload"));
                    }
                }
                class TestVertxUtil {
                    static Future<String> requestEvent(String address, Object payload) {
                        return Future.succeededFuture(String.valueOf(payload));
                    }
                }
                """));
        assertNoSuspensionDiagnostic(ds);
    }

    // ==================== 违规用例（默认 ERROR，存量已清零） ====================

    /** 用例 5：@Subscribe handler 直接 Thread.sleep —— 默认 ERROR 报告 */
    @Test
    public void illegalDirectSleep() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.IllegalSleepHandler", """
                package fixture;
                import org.playmore.api.annotation.Subscribe;
                public class IllegalSleepHandler {
                    @Subscribe
                    public void handle() throws InterruptedException {
                        Thread.sleep(10);
                    }
                }
                """));
        List<Diagnostic<? extends JavaFileObject>> hits = suspensionOf(ds);
        assertEquals(1, hits.size());
        assertEquals(Diagnostic.Kind.ERROR, hits.get(0).getKind());
        String msg = hits.get(0).getMessage(Locale.ROOT);
        assertTrue(msg.contains("Thread.sleep"));
        assertTrue(msg.contains("EventBus handler 调用链内禁止非 PmFuture.await 的阻塞"));
    }

    /** 用例 6：间接 CompletableFuture.join（3 层项目内调用链），报告含完整调用链 */
    @Test
    public void illegalIndirectCompletableFuture() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.IllegalIndirectCfHandler", """
                package fixture;
                import java.util.concurrent.CompletableFuture;
                import org.playmore.api.annotation.Subscribe;
                public class IllegalIndirectCfHandler {
                    @Subscribe
                    public void handle() {
                        layer1();
                    }
                    private void layer1() {
                        layer2();
                    }
                    private void layer2() {
                        layer3();
                    }
                    private void layer3() {
                        CompletableFuture<String> cf = new CompletableFuture<>();
                        cf.join();
                    }
                }
                """));
        List<Diagnostic<? extends JavaFileObject>> hits = suspensionOf(ds);
        assertEquals(1, hits.size());
        String msg = hits.get(0).getMessage(Locale.ROOT);
        assertTrue(msg.contains("layer1"));
        assertTrue(msg.contains("layer2"));
        assertTrue(msg.contains("layer3"));
        assertTrue(msg.contains("CompletableFuture.join"));
    }

    /** 用例 7：同步 IO（FileInputStream.read，经父类型 InputStream 匹配） */
    @Test
    public void illegalSyncIo() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.IllegalIoHandler", """
                package fixture;
                import java.io.FileInputStream;
                import java.io.IOException;
                import org.playmore.api.annotation.Subscribe;
                public class IllegalIoHandler {
                    @Subscribe
                    public void handle() throws IOException {
                        try (FileInputStream in = new FileInputStream("x")) {
                            in.read();
                        }
                    }
                }
                """));
        List<Diagnostic<? extends JavaFileObject>> hits = suspensionOf(ds);
        assertEquals(1, hits.size());
        assertTrue(hits.get(0).getMessage(Locale.ROOT).contains("InputStream.read"));
    }

    /** @ExternalSubscribe 入口同样生效 */
    @Test
    public void illegalExternalSubscribeEntry() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.IllegalExternalHandler", """
                package fixture;
                import org.playmore.api.annotation.ExternalSubscribe;
                public class IllegalExternalHandler {
                    @ExternalSubscribe
                    public void handle() throws InterruptedException {
                        Thread.sleep(10);
                    }
                }
                """));
        assertEquals(1, suspensionOf(ds).size());
    }

    // ==================== 豁免通道 ====================

    /** 用例 8a：@SuppressSuspensionCheck(reason 非空) 抑制违规报告 */
    @Test
    public void suppressWithReason() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.SuppressedHandler", """
                package fixture;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.suspension.api.annotation.SuppressSuspensionCheck;
                public class SuppressedHandler {
                    @Subscribe
                    @SuppressSuspensionCheck(reason = "测试数据初始化路径，确认无并发")
                    public void handle() throws InterruptedException {
                        Thread.sleep(10);
                    }
                }
                """));
        assertNoSuspensionDiagnostic(ds);
    }

    /** 用例 8b：reason 为空 → 编译错误 */
    @Test
    public void suppressWithEmptyReasonFails() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.EmptyReasonHandler", """
                package fixture;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.suspension.api.annotation.SuppressSuspensionCheck;
                public class EmptyReasonHandler {
                    @Subscribe
                    @SuppressSuspensionCheck(reason = "")
                    public void handle() throws InterruptedException {
                        Thread.sleep(10);
                    }
                }
                """));
        assertTrue(ds.stream().anyMatch(d -> d.getKind() == Diagnostic.Kind.ERROR
                && d.getMessage(Locale.ROOT).contains("必须填写非空 reason")));
    }

    // ==================== @NonSuspending 模式不回归 ====================

    /** 用例 9：@NonSuspending 方法调 Future.await 仍报 ERROR（原语义不变） */
    @Test
    public void nonSuspendingRegression() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.NonSuspendingRegression", """
                package fixture;
                import io.vertx.core.Future;
                import org.playmore.suspension.api.annotation.NonSuspending;
                public class NonSuspendingRegression {
                    @NonSuspending
                    public void doWork() {
                        Future.await(Future.succeededFuture("x"));
                    }
                }
                """));
        List<Diagnostic<? extends JavaFileObject>> hits = suspensionOf(ds);
        assertEquals(1, hits.size());
        assertEquals(Diagnostic.Kind.ERROR, hits.get(0).getKind());
        assertTrue(hits.get(0).getMessage(Locale.ROOT).contains("@NonSuspending 方法可能发生等待"));
    }

    /** 双注解并存：按更严格的 @NonSuspending 检查（await 也禁），不重复报告 */
    @Test
    public void doubleAnnotationTakesStricter() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.DoubleAnnotatedHandler", """
                package fixture;
                import io.vertx.core.Future;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.suspension.api.annotation.NonSuspending;
                public class DoubleAnnotatedHandler {
                    @NonSuspending
                    @Subscribe
                    public void handle() {
                        Future.await(Future.succeededFuture("x"));
                    }
                }
                """));
        List<Diagnostic<? extends JavaFileObject>> hits = suspensionOf(ds);
        assertEquals(1, hits.size());
        assertEquals(Diagnostic.Kind.ERROR, hits.get(0).getKind());
        assertTrue(hits.get(0).getMessage(Locale.ROOT).contains("@NonSuspending 方法可能发生等待"));
    }

    // ==================== severity 选项 ====================

    // ==================== docs/refactor/53：CoroutineLock 编译期规则 ====================

    private static final String BASE_RPC_HANDLER_STUB = """
            package org.playmore.api.handler;
            public abstract class BaseRpcHandler {
                protected abstract void action() throws Throwable;
            }
            """;

    private static final String COROUTINE_LOCK_HOLD_STUB = """
            package org.playmore.common.concurrent.lock;
            public interface CoroutineLockHold extends AutoCloseable {
                void close();
            }
            """;

    private static final String COROUTINE_LOCK_VIEW_STUB = """
            package org.playmore.common.concurrent.lock;
            import java.util.concurrent.TimeUnit;
            public interface CoroutineLockView {
                CoroutineLockHold lock();
                CoroutineLockHold tryLock();
                CoroutineLockHold tryLock(long timeout, TimeUnit unit);
            }
            """;

    private static final String COROUTINE_LOCK_STUB = """
            package org.playmore.common.concurrent.lock;
            import io.vertx.core.Future;
            public interface CoroutineLock<K> {
                CoroutineLockHold lockWrite(Object ns, long identity);
                CoroutineLockHold lockWrite(Object ns, long identity, LockAcquireDeadline deadline);
                CoroutineLockHold lockRead(Object ns, long identity, LockAcquireDeadline deadline);
                Future<CoroutineLockHold> lockWriteAsync(Object ns, long identity, LockAcquireDeadline deadline);
            }
            """;

    private static final String LOCK_DEADLINE_STUB = """
            package org.playmore.common.concurrent.lock;
            public final class LockAcquireDeadline {
                public static LockAcquireDeadline after(java.time.Duration d) { return new LockAcquireDeadline(); }
                public static final LockAcquireDeadline UNBOUNDED = new LockAcquireDeadline();
            }
            """;

    private static final String STRIPED_LOCK_R6_STUB = """
            package org.playmore.common.concurrent.lock;
            import java.util.concurrent.locks.ReentrantLock;
            import io.vertx.core.Future;
            public final class StripedCoroutineLock {
                final Stripe stripe = new Stripe();
                static final class Stripe {
                    final ReentrantLock guard = new ReentrantLock();
                }
                public void awaitInsideGuard() {
                    stripe.guard.lock();
                    Future.await(Future.succeededFuture("x"));
                    stripe.guard.unlock();
                }
            }
            """;

    /** R2：EVENT_LOOP Actor 的 @Subscribe 调用 lock() */
    @Test
    public void r2_eventLoopActorSubscribeLock() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.EventLoopFixture", """
                package fixture;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.common.concurrent.lock.CoroutineLockView;
                public class EventLoopFixture {
                    private CoroutineLockView view;
                    @Subscribe
                    public void handle() {
                        view.lock();
                    }
                }
                """));
        assertTrue(suspensionOf(ds).stream().anyMatch(d -> d.getMessage(Locale.ROOT).contains("R2")));
    }

    /** R3：构造器里 lock() */
    @Test
    public void r3_lockInConstructor() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.R3Ctor", """
                package fixture;
                import org.playmore.common.concurrent.lock.CoroutineLockView;
                public class R3Ctor {
                    private final CoroutineLockView view;
                    public R3Ctor(CoroutineLockView view) {
                        this.view = view;
                        view.lock();
                    }
                }
                """));
        assertTrue(suspensionOf(ds).stream().anyMatch(d -> d.getMessage(Locale.ROOT).contains("R3")));
    }

    /** R4：句柄未 close / 未进 try-with-resources */
    @Test
    public void r4_holdNotClosed() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.R4Leak", """
                package fixture;
                import org.playmore.common.concurrent.lock.CoroutineLock;
                public class R4Leak {
                    private CoroutineLock<String> locks;
                    public void leak() {
                        locks.lockWrite("ns", 1L);
                    }
                }
                """));
        assertTrue(suspensionOf(ds).stream().anyMatch(d -> d.getMessage(Locale.ROOT).contains("R4")));
    }

    /** R4 正例：try-with-resources（带显式 deadline，doc/54 R54-5） */
    @Test
    public void r4_tryWithResourcesOk() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.R4Ok", """
                package fixture;
                import org.playmore.common.concurrent.lock.CoroutineLock;
                import org.playmore.common.concurrent.lock.CoroutineLockHold;
                import org.playmore.common.concurrent.lock.LockAcquireDeadline;
                public class R4Ok {
                    private CoroutineLock<String> locks;
                    public void ok() {
                        try (CoroutineLockHold h = locks.lockWrite("ns", 1L,
                                LockAcquireDeadline.after(java.time.Duration.ofMillis(100)))) {
                            h.close();
                        }
                    }
                }
                """));
        assertTrue("R4 正例不应报错: " + suspensionOf(ds),
                suspensionOf(ds).stream().noneMatch(d -> d.getMessage(Locale.ROOT).contains("R4")));
    }

    /** R5：句柄赋给字段 */
    @Test
    public void r5_holdAssignedToField() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.R5Field", """
                package fixture;
                import org.playmore.common.concurrent.lock.CoroutineLock;
                import org.playmore.common.concurrent.lock.CoroutineLockHold;
                public class R5Field {
                    private CoroutineLock<String> locks;
                    private CoroutineLockHold escaped;
                    public void escape() {
                        escaped = locks.lockWrite("ns", 1L);
                    }
                }
                """));
        assertTrue(suspensionOf(ds).stream().anyMatch(d -> d.getMessage(Locale.ROOT).contains("R5")));
    }

    /** R5 逃逸口（带显式 deadline，避免 R54-5 干扰） */
    @Test
    public void r5_suppressEscape() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.R5Suppress", """
                package fixture;
                import org.playmore.common.concurrent.lock.CoroutineLock;
                import org.playmore.common.concurrent.lock.CoroutineLockHold;
                import org.playmore.common.concurrent.lock.LockAcquireDeadline;
                public class R5Suppress {
                    private CoroutineLock<String> locks;
                    @SuppressWarnings("CoroutineLockHoldEscape")
                    public CoroutineLockHold escape() {
                        return locks.lockWrite("ns", 1L,
                                LockAcquireDeadline.after(java.time.Duration.ofMillis(100)));
                    }
                }
                """));
        assertTrue(suspensionOf(ds).stream().noneMatch(d -> d.getMessage(Locale.ROOT).contains("R5")));
    }

    /** R54-5：等待型锁 API 未显式携带 LockAcquireDeadline（doc/54 §10.4/D54-5） */
    @Test
    public void r54_5_blockingAcquireWithoutDeadlineRejected() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.R545NoDeadline", """
                package fixture;
                import org.playmore.common.concurrent.lock.CoroutineLock;
                import org.playmore.common.concurrent.lock.CoroutineLockHold;
                public class R545NoDeadline {
                    private CoroutineLock<String> locks;
                    public void bad() {
                        try (CoroutineLockHold h = locks.lockWrite("ns", 1L)) {
                        }
                    }
                }
                """));
        assertTrue(suspensionOf(ds).stream().anyMatch(d -> d.getMessage(Locale.ROOT).contains("R54-5")));
    }

    /** R54-4：对锁 acquire Future 外挂 timeout（幽灵持有，doc/54 §10.4/T54-DL-02） */
    @Test
    public void r54_4_timeoutOnLockAcquireFutureRejected() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(), src("fixture.R544FutureTimeout", """
                package fixture;
                import io.vertx.core.Future;
                import org.playmore.common.concurrent.lock.CoroutineLock;
                import org.playmore.common.concurrent.lock.CoroutineLockHold;
                import org.playmore.common.concurrent.lock.LockAcquireDeadline;
                public class R544FutureTimeout {
                    private CoroutineLock<String> locks;
                    public Future<CoroutineLockHold> bad() {
                        return locks.lockWriteAsync("ns", 1L,
                                LockAcquireDeadline.after(java.time.Duration.ofMillis(100)))
                                .timeout(50);
                    }
                }
                """));
        assertTrue(suspensionOf(ds).stream().anyMatch(d -> d.getMessage(Locale.ROOT).contains("R54-4")));
    }

    /** R6：条带 guard 内 Future.await */
    @Test
    public void r6_awaitInsideStripeGuard() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(List.of(),
                src("org.playmore.common.concurrent.lock.StripedCoroutineLock", STRIPED_LOCK_R6_STUB));
        assertTrue(suspensionOf(ds).stream().anyMatch(d -> d.getMessage(Locale.ROOT).contains("R6")));
    }

    /** 用例 10：-ASuspensionCheck.eventbus.severity=WARNING 时 EventBus 违规降级为 WARNING（摸底/回退通道） */
    @Test
    public void eventbusSeverityOption() throws IOException {
        List<Diagnostic<? extends JavaFileObject>> ds = compile(
                List.of("-ASuspensionCheck.eventbus.severity=WARNING"),
                src("fixture.IllegalSleepHandler", """
                        package fixture;
                        import org.playmore.api.annotation.Subscribe;
                        public class IllegalSleepHandler {
                            @Subscribe
                            public void handle() throws InterruptedException {
                                Thread.sleep(10);
                            }
                        }
                        """));
        List<Diagnostic<? extends JavaFileObject>> hits = suspensionOf(ds);
        assertEquals(1, hits.size());
        assertEquals(Diagnostic.Kind.MANDATORY_WARNING, hits.get(0).getKind());
    }

    // ==================== 编译 harness ====================

    /** 内存编译：stub 注解 + fixture 源码一起交给被测处理器，收集全部 Diagnostic */
    private static List<Diagnostic<? extends JavaFileObject>> compile(
            List<String> options, List<JavaFileObject> fixtures) throws IOException {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        DiagnosticCollector<JavaFileObject> collector = new DiagnosticCollector<>();
        List<JavaFileObject> units = new ArrayList<>();
        units.add(source("org.playmore.api.annotation.Subscribe", SUBSCRIBE_STUB));
        units.add(source("org.playmore.api.annotation.ExternalSubscribe", EXTERNAL_SUBSCRIBE_STUB));
        units.add(source("org.playmore.suspension.api.annotation.NonSuspending", NON_SUSPENDING_STUB));
        units.add(source("org.playmore.suspension.api.annotation.SuppressSuspensionCheck", SUPPRESS_STUB));
        units.add(source("org.playmore.api.handler.BaseRpcHandler", BASE_RPC_HANDLER_STUB));
        units.add(source("org.playmore.common.concurrent.lock.CoroutineLockHold", COROUTINE_LOCK_HOLD_STUB));
        units.add(source("org.playmore.common.concurrent.lock.CoroutineLockView", COROUTINE_LOCK_VIEW_STUB));
        units.add(source("org.playmore.common.concurrent.lock.CoroutineLock", COROUTINE_LOCK_STUB));
        units.add(source("org.playmore.common.concurrent.lock.LockAcquireDeadline", LOCK_DEADLINE_STUB));
        units.add(source("org.playmore.common.util.PmFuture", PM_FUTURE_STUB));
        units.addAll(fixtures);

        List<String> opts = new ArrayList<>();
        opts.add("-implicit:none");
        // 产物落临时目录，避免污染模块目录
        opts.add("-d");
        opts.add(Files.createTempDirectory("suspension-check-test").toString());
        opts.addAll(options);

        JavaCompiler.CompilationTask task = compiler.getTask(null, null, collector, opts, null, units);
        task.setProcessors(List.of(new SuspensionCheckProcessor()));
        task.call();
        return collector.getDiagnostics();
    }

    private static List<JavaFileObject> src(String binaryName, String content) {
        return List.of(source(binaryName, content));
    }

    private static JavaFileObject source(String binaryName, String content) {
        URI uri = URI.create("string:///" + binaryName.replace('.', '/') + ".java");
        return new SimpleJavaFileObject(uri, JavaFileObject.Kind.SOURCE) {
            @Override
            public CharSequence getCharContent(boolean ignoreEncodingErrors) {
                return content;
            }
        };
    }

    /** 断言零挂起检查诊断，且无编译错误（stub/fixture 自身必须编译通过） */
    private static void assertNoSuspensionDiagnostic(List<Diagnostic<? extends JavaFileObject>> ds) {
        assertTrue("存在编译错误: " + ds,
                ds.stream().noneMatch(d -> d.getKind() == Diagnostic.Kind.ERROR));
        assertTrue("存在挂起检查诊断: " + suspensionOf(ds), suspensionOf(ds).isEmpty());
    }

    /** 过滤出 SuspensionCheckProcessor 的阻塞报告 */
    private static List<Diagnostic<? extends JavaFileObject>> suspensionOf(
            List<Diagnostic<? extends JavaFileObject>> ds) {
        return ds.stream()
                .filter(d -> d.getMessage(Locale.ROOT).contains("SuspensionCheckError"))
                .toList();
    }
}
