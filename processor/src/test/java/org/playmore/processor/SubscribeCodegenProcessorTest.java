package org.playmore.processor;

import org.junit.Before;
import org.junit.Test;

import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.FileObject;
import javax.tools.ForwardingJavaFileManager;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileManager;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.ToolProvider;
import java.io.ByteArrayOutputStream;
import java.io.FilterWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.StringWriter;
import java.io.Writer;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link SubscribeCodegenProcessor} 载荷白名单编译测试（doc/50 §4.4 用例矩阵）。
 * <p>
 * 用内存 javac 编译锁定 AGENTS.md §1.3 的 EventBus 载荷白名单：
 * <ul>
 *   <li>正例：RpcCmdEnvelope（唯一 record 豁免）/ JsonObject / JsonArray /
 *       protobuf MessageLite 子类 / 基础类型与包装类 / String / void</li>
 *   <li>反例：同结构但不同 FQCN 的 record / Object / List / Map / 数组 / 普通 POJO /
 *       多参数 / 任何形态的 Future 返回（裸 / 泛型 / 实现类，doc/54 §5.6 同步订阅契约）</li>
 * </ul>
 * 载荷类型的 stub 全部以内存源码声明、FQN 与 api/vertx/protobuf 真实类对齐，
 * processor 模块不物理依赖 playmore_api。
 * <p>
 * 使用 in-memory javac 编译范式。
 *
 * @author playmore
 */
public class SubscribeCodegenProcessorTest {

    // ==================== 编译基建 ====================

    private final Map<String, String> generated = new LinkedHashMap<>();
    private List<Diagnostic<? extends JavaFileObject>> diagnostics = List.of();

    @Before
    public void setUp() {
        generated.clear();
        diagnostics = List.of();
    }

    private void compile(Map<String, String> sources, String... options) {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        DiagnosticCollector<JavaFileObject> collector = new DiagnosticCollector<>();
        CapturingFileManager fileManager = new CapturingFileManager(
                compiler.getStandardFileManager(collector, null, StandardCharsets.UTF_8));
        List<JavaFileObject> units = new ArrayList<>();
        for (Map.Entry<String, String> e : sources.entrySet()) {
            units.add(unit(e.getKey(), e.getValue()));
        }
        List<String> opts = new ArrayList<>(Arrays.asList(options));
        // class 输出经 CapturingFileManager 丢弃，无磁盘落盘
        opts.add("-nowarn");
        JavaCompiler.CompilationTask task =
                compiler.getTask(null, fileManager, collector, opts, null, units);
        task.setProcessors(List.of(new SubscribeCodegenProcessor()));
        task.call();
        this.diagnostics = collector.getDiagnostics();
    }

    private static JavaFileObject unit(String fqn, String source) {
        return new SimpleJavaFileObject(URI.create("mem:///" + fqn.replace('.', '/') + ".java"),
                JavaFileObject.Kind.SOURCE) {
            @Override
            public CharSequence getCharContent(boolean ignoreEncodingErrors) {
                return source;
            }
        };
    }

    /** 拦截 Filer 生成的源码（SOURCE_OUTPUT）并丢弃 class 输出，全程零磁盘 IO。 */
    private final class CapturingFileManager extends ForwardingJavaFileManager<JavaFileManager> {

        CapturingFileManager(JavaFileManager delegate) {
            super(delegate);
        }

        @Override
        public JavaFileObject getJavaFileForOutput(Location location, String className,
                                                   JavaFileObject.Kind kind, FileObject sibling) {
            if (kind == JavaFileObject.Kind.SOURCE) {
                return new SimpleJavaFileObject(
                        URI.create("mem:///" + className.replace('.', '/') + ".java"), kind) {
                    private volatile String content;

                    @Override
                    public Writer openWriter() {
                        StringWriter sw = new StringWriter();
                        return new FilterWriter(sw) {
                            @Override
                            public void close() throws IOException {
                                super.close();
                                content = sw.toString();
                                generated.put(className, content);
                            }
                        };
                    }

                    @Override
                    public OutputStream openOutputStream() {
                        ByteArrayOutputStream bos = new ByteArrayOutputStream();
                        return new java.io.FilterOutputStream(bos) {
                            @Override
                            public void close() throws IOException {
                                super.close();
                                content = bos.toString(StandardCharsets.UTF_8);
                                generated.put(className, content);
                            }
                        };
                    }

                    /** javac 下一轮会重新解析生成文件（Round.next → parseFiles），必须可读。 */
                    @Override
                    public CharSequence getCharContent(boolean ignoreEncodingErrors) {
                        String c = content;
                        if (c == null) {
                            throw new IllegalStateException("生成文件尚未写入完成: " + className);
                        }
                        return c;
                    }
                };
            }
            return new SimpleJavaFileObject(
                    URI.create("mem:///" + className.replace('.', '/') + ".class"),
                    JavaFileObject.Kind.CLASS) {
                @Override
                public OutputStream openOutputStream() {
                    return new ByteArrayOutputStream();
                }
            };
        }
    }

    // ==================== 断言工具 ====================

    private String generatedSource(String fqn) {
        String src = generated.get(fqn);
        assertNotNull("应生成 " + fqn + "，实际生成: " + generated.keySet(), src);
        return src;
    }

    private String errors() {
        StringBuilder sb = new StringBuilder();
        for (Diagnostic<? extends JavaFileObject> d : diagnostics) {
            if (d.getKind() == Diagnostic.Kind.ERROR) {
                sb.append(d.getMessage(null)).append('\n');
            }
        }
        return sb.toString();
    }

    private void assertNoError() {
        assertEquals("不应有编译错误: " + errors(), 0, errors().length());
    }

    private void assertErrorContains(String expected) {
        String all = errors();
        assertTrue("错误信息应包含 [" + expected + "]，实际: " + all, all.contains(expected));
    }

    // ==================== 桩（FQN 与 api / vertx / protobuf 真实类对齐） ====================

    private static final String STUB_ADDRESS = """
            package org.playmore.api.verticle.eventbus.event;
            public interface Address {
                String name();
            }
            """;

    private static final String STUB_INTERNAL_ADDRESS = """
            package org.playmore.api.verticle.eventbus.event;
            public interface InternalAddress extends Address {
                Address internalEventAddress();
            }
            """;

    private static final String STUB_BROADCAST_ADDRESS = """
            package org.playmore.api.verticle.eventbus.event;
            public interface BroadcastAddress extends Address {
            }
            """;

    private static final String STUB_INTERNAL_ENTRY = """
            package org.playmore.api.verticle.eventbus.event;
            import java.lang.annotation.*;
            @Retention(RetentionPolicy.CLASS)
            @Target(ElementType.TYPE)
            public @interface InternalEntry {
                String value();
            }
            """;

    private static final String STUB_EVENT_BUS_ENTRY = """
            package org.playmore.api.verticle.eventbus.event.impl;
            import org.playmore.api.verticle.eventbus.event.Address;
            import org.playmore.api.verticle.eventbus.event.InternalAddress;
            public enum EventBusEntry implements InternalAddress {
                FIXTURE_INTERNAL_EVENT;
                @Override
                public Address internalEventAddress() {
                    return this;
                }
            }
            """;

    private static final String STUB_FIXTURE_EVENT = """
            package org.playmore.api.verticle.eventbus.event.impl;
            import org.playmore.api.verticle.eventbus.event.Address;
            import org.playmore.api.verticle.eventbus.event.InternalAddress;
            import org.playmore.api.verticle.eventbus.event.InternalEntry;
            @InternalEntry("FIXTURE_INTERNAL_EVENT")
            public enum FixtureEvent implements InternalAddress {
                TEST, ENVELOPE, JSON_OBJECT, JSON_ARRAY, PROTO, PRIMITIVE, WRAPPER, STRING,
                ZERO_PARAM;
                @Override
                public Address internalEventAddress() {
                    return EventBusEntry.FIXTURE_INTERNAL_EVENT;
                }
            }
            """;

    private static final String STUB_BROADCAST_FIXTURE_EVENT = """
            package org.playmore.api.verticle.eventbus.event.impl;
            import org.playmore.api.verticle.eventbus.event.BroadcastAddress;
            public enum BroadcastFixtureEvent implements BroadcastAddress {
                TEST
            }
            """;

    /** 故意不标注 @InternalEntry（负例：编译期应报「未标注 @InternalEntry」）。 */
    private static final String STUB_NO_ENTRY_EVENT = """
            package org.playmore.api.verticle.eventbus.event.impl;
            import org.playmore.api.verticle.eventbus.event.Address;
            import org.playmore.api.verticle.eventbus.event.InternalAddress;
            public enum NoEntryEvent implements InternalAddress {
                TEST;
                @Override
                public Address internalEventAddress() {
                    return EventBusEntry.FIXTURE_INTERNAL_EVENT;
                }
            }
            """;

    private static final String STUB_SUBSCRIBE = """
            package org.playmore.api.annotation;
            import org.playmore.api.verticle.eventbus.event.impl.BroadcastFixtureEvent;
            import org.playmore.api.verticle.eventbus.event.impl.FixtureEvent;
            import org.playmore.api.verticle.eventbus.event.impl.NoEntryEvent;
            import java.lang.annotation.*;
            @Documented
            @Retention(RetentionPolicy.RUNTIME)
            @Target(ElementType.METHOD)
            public @interface Subscribe {
                FixtureEvent[] fixtureEvent() default {};
                BroadcastFixtureEvent[] broadcastFixtureEvent() default {};
                NoEntryEvent[] noEntryEvent() default {};
            }
            """;

    private static final String STUB_EXTERNAL_SUBSCRIBE = """
            package org.playmore.api.annotation;
            import org.playmore.api.verticle.BaseVerticle;
            import java.lang.annotation.*;
            @Documented
            @Retention(RetentionPolicy.RUNTIME)
            @Target(ElementType.METHOD)
            public @interface ExternalSubscribe {
                Class<? extends BaseVerticle> verticle();
                Subscribe subscribe() default @Subscribe;
            }
            """;

    private static final String STUB_BASE_VERTICLE = """
            package org.playmore.api.verticle;
            public class BaseVerticle {
                public enum RouteMiss { MISSING }
                public void register(Object address, String name, java.util.function.Consumer<Object> consumer) { }
                public void register(Object address, String name, java.util.function.Function<Object, Object> function) { }
            }
            """;

    private static final String STUB_SUBSCRIBE_DISPATCHER = """
            package org.playmore.api.verticle.eventbus;
            import org.playmore.api.verticle.eventbus.event.Address;
            import org.playmore.api.verticle.manager.ExternalEventManager;
            public interface SubscribeDispatcher {
                Object dispatch(Object self, Address address, Object payload);
                void registerBroadcast(Object self);
                default void registerExternal(Object self, ExternalEventManager manager) { }
                default Address internalEventAddress() { return null; }
                default java.util.List<Address> handledAddresses() { return java.util.List.of(); }
            }
            """;

    private static final String STUB_APP_CONTEXT = """
            package org.playmore.api.config;
            public final class AppContext {
                public static <T> T getBean(Class<T> cls) {
                    return null;
                }
            }
            """;

    private static final String STUB_EXTERNAL_EVENT_MANAGER = """
            package org.playmore.api.verticle.manager;
            public class ExternalEventManager {
                public boolean markExternalInitialized(Class<?> cls) { return true; }
                public void registerDispatcherSetter(Class<?> service, Class<?> dispatcher, String setter) { }
            }
            """;

    private static final String STUB_LOCK_TASK_BOUNDARY = """
            package org.playmore.api.lock;
            import java.util.function.Supplier;
            public final class CoroutineLockTaskBoundary {
                public static void run(Runnable task) { task.run(); }
                public static <T> T call(Supplier<T> task) { return task.get(); }
            }
            """;

    /** 唯一 record 豁免：内存源码声明同 FQCN，processor 模块不物理依赖 playmore_api（doc/50 §4.4）。 */
    private static final String STUB_RPC_CMD_ENVELOPE = """
            package org.playmore.api.rpc;
            public record RpcCmdEnvelope(int rqCmd, int rsCmd, Object request) {
            }
            """;

    private static final String STUB_JSON_OBJECT = """
            package io.vertx.core.json;
            public class JsonObject { }
            """;

    private static final String STUB_JSON_ARRAY = """
            package io.vertx.core.json;
            public class JsonArray { }
            """;

    private static final String STUB_FUTURE = """
            package io.vertx.core;
            public interface Future<T> {
            }
            """;

    private static final String STUB_MESSAGE_LITE = """
            package com.google.protobuf;
            public interface MessageLite { }
            """;

    /** 基础桩集合（框架类型 + 事件枚举 + 载荷类型 stub）。 */
    private static Map<String, String> baseStubs() {
        Map<String, String> stubs = new LinkedHashMap<>();
        stubs.put("org.playmore.api.verticle.eventbus.event.Address", STUB_ADDRESS);
        stubs.put("org.playmore.api.verticle.eventbus.event.InternalAddress", STUB_INTERNAL_ADDRESS);
        stubs.put("org.playmore.api.verticle.eventbus.event.BroadcastAddress", STUB_BROADCAST_ADDRESS);
        stubs.put("org.playmore.api.verticle.eventbus.event.InternalEntry", STUB_INTERNAL_ENTRY);
        stubs.put("org.playmore.api.verticle.eventbus.event.impl.EventBusEntry", STUB_EVENT_BUS_ENTRY);
        stubs.put("org.playmore.api.verticle.eventbus.event.impl.FixtureEvent", STUB_FIXTURE_EVENT);
        stubs.put("org.playmore.api.verticle.eventbus.event.impl.BroadcastFixtureEvent", STUB_BROADCAST_FIXTURE_EVENT);
        stubs.put("org.playmore.api.verticle.eventbus.event.impl.NoEntryEvent", STUB_NO_ENTRY_EVENT);
        stubs.put("org.playmore.api.annotation.Subscribe", STUB_SUBSCRIBE);
        stubs.put("org.playmore.api.annotation.ExternalSubscribe", STUB_EXTERNAL_SUBSCRIBE);
        stubs.put("org.playmore.api.verticle.BaseVerticle", STUB_BASE_VERTICLE);
        stubs.put("org.playmore.api.verticle.eventbus.SubscribeDispatcher", STUB_SUBSCRIBE_DISPATCHER);
        stubs.put("org.playmore.api.config.AppContext", STUB_APP_CONTEXT);
        stubs.put("org.playmore.api.lock.CoroutineLockTaskBoundary", STUB_LOCK_TASK_BOUNDARY);
        stubs.put("org.playmore.api.verticle.manager.ExternalEventManager", STUB_EXTERNAL_EVENT_MANAGER);
        stubs.put("org.playmore.api.rpc.RpcCmdEnvelope", STUB_RPC_CMD_ENVELOPE);
        stubs.put("io.vertx.core.json.JsonObject", STUB_JSON_OBJECT);
        stubs.put("io.vertx.core.json.JsonArray", STUB_JSON_ARRAY);
        stubs.put("io.vertx.core.Future", STUB_FUTURE);
        stubs.put("com.google.protobuf.MessageLite", STUB_MESSAGE_LITE);
        return stubs;
    }

    // ==================== 正向 fixture ====================

    private static final String FIXTURE_PROTO_MSG = """
            package fixture;
            public final class FakeProtoMsg implements com.google.protobuf.MessageLite { }
            """;

    /** 白名单正例全集：record 豁免 / JSON / proto / 基础类型 / 包装类 / String / void / 广播。 */
    private static final String FIXTURE_GOOD_VERTICLE = """
            package fixture;

            import io.vertx.core.json.JsonArray;
            import io.vertx.core.json.JsonObject;
            import org.playmore.api.annotation.Subscribe;
            import org.playmore.api.rpc.RpcCmdEnvelope;
            import org.playmore.api.verticle.BaseVerticle;
            import org.playmore.api.verticle.eventbus.event.impl.BroadcastFixtureEvent;
            import org.playmore.api.verticle.eventbus.event.impl.FixtureEvent;

            public class GoodVerticle extends BaseVerticle {

                @Subscribe(fixtureEvent = FixtureEvent.ENVELOPE)
                public String onEnvelope(RpcCmdEnvelope env) {
                    return "ok";
                }

                @Subscribe(fixtureEvent = FixtureEvent.JSON_OBJECT)
                public void onJsonObject(JsonObject obj) { }

                @Subscribe(fixtureEvent = FixtureEvent.JSON_ARRAY)
                public JsonArray onJsonArray(JsonArray arr) {
                    return arr;
                }

                @Subscribe(fixtureEvent = FixtureEvent.PROTO)
                public void onProto(FakeProtoMsg msg) { }

                @Subscribe(fixtureEvent = FixtureEvent.PRIMITIVE)
                public void onPrimitive(long count) { }

                @Subscribe(fixtureEvent = FixtureEvent.WRAPPER)
                public void onWrapper(Integer v) { }

                @Subscribe(fixtureEvent = FixtureEvent.STRING)
                public void onString(String s) { }

                @Subscribe(fixtureEvent = FixtureEvent.ZERO_PARAM)
                public void onZeroParam() { }

                @Subscribe(broadcastFixtureEvent = BroadcastFixtureEvent.TEST)
                public void onBroadcast(String s) { }
            }
            """;

    private Map<String, String> goodSources() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.FakeProtoMsg", FIXTURE_PROTO_MSG);
        sources.put("fixture.GoodVerticle", FIXTURE_GOOD_VERTICLE);
        return sources;
    }

    /** 单个 @Subscribe 方法的 Verticle 源码（负例构造器）。 */
    private static String verticleWithMethod(String methodDecl) {
        return """
                package fixture;

                import org.playmore.api.annotation.Subscribe;
                import org.playmore.api.verticle.BaseVerticle;
                import org.playmore.api.verticle.eventbus.event.impl.FixtureEvent;

                public class BadVerticle extends BaseVerticle {
                    @Subscribe(fixtureEvent = FixtureEvent.TEST)
                    """ + methodDecl + """
                }
                """;
    }

    // ==================== 正向用例 ====================

    @Test
    public void whitelistPositiveCases_compileAndGenerateDispatcher() {
        compile(goodSources());

        assertNoError();
        String src = generatedSource("fixture.GoodVerticle$$SubscribeDispatcher");

        // dispatch：类型固化直调（record 豁免 RpcCmdEnvelope 以 FQN cast 传递）
        assertTrue(src.contains(
                "case ENVELOPE -> ((GoodVerticle) self).onEnvelope((org.playmore.api.rpc.RpcCmdEnvelope) payload);"));
        // void 方法生成块式 case（{ 调用; yield null; }），断言块内调用表达式
        assertTrue(src.contains(
                "((GoodVerticle) self).onJsonObject((io.vertx.core.json.JsonObject) payload);"));
        assertTrue(src.contains(
                "((GoodVerticle) self).onProto((fixture.FakeProtoMsg) payload);"));
        assertTrue(src.contains(
                "((GoodVerticle) self).onZeroParam();"));

        // 归并入口：@InternalEntry → EventBusEntry 常量
        assertTrue(src.contains("return EventBusEntry.FIXTURE_INTERNAL_EVENT;"));

        // handledAddresses：本 Verticle 处理的全部地址（内部 + 广播）
        assertTrue(src.contains("return java.util.List.of(FixtureEvent.ENVELOPE, FixtureEvent.JSON_OBJECT,"
                + " FixtureEvent.JSON_ARRAY, FixtureEvent.PROTO, FixtureEvent.PRIMITIVE, FixtureEvent.WRAPPER,"
                + " FixtureEvent.STRING, FixtureEvent.ZERO_PARAM, BroadcastFixtureEvent.TEST);"));

        // 广播注册：Consumer 形态 + 类型固化实参；任务边界包住持锁泄漏（docs/53 A7）
        assertTrue(src.contains("CoroutineLockTaskBoundary.call"));
        assertTrue(src.contains("\"broadcast_onBroadcast\""));
        assertTrue(src.contains("CoroutineLockTaskBoundary.run(() -> verticle.onBroadcast((java.lang.String) __p))"));
    }

    @Test
    public void externalSubscribe_withRpcCmdEnvelope_generatesDispatcherOnTargetVerticle() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.HostVerticle", """
                package fixture;
                import org.playmore.api.verticle.BaseVerticle;
                public class HostVerticle extends BaseVerticle { }
                """);
        sources.put("fixture.ExternalService", """
                package fixture;

                import org.playmore.api.annotation.ExternalSubscribe;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.api.rpc.RpcCmdEnvelope;
                import org.playmore.api.verticle.eventbus.event.impl.FixtureEvent;

                public class ExternalService {

                    @ExternalSubscribe(verticle = HostVerticle.class,
                            subscribe = @Subscribe(fixtureEvent = FixtureEvent.TEST))
                    public String onEnvelope(RpcCmdEnvelope env) {
                        return "ok";
                    }
                }
                """);
        compile(sources);

        assertNoError();
        String src = generatedSource("fixture.HostVerticle$$SubscribeDispatcher");

        // Service 字段 + 热更 setter + 直调分发
        assertTrue(src.contains("private static volatile ExternalService _ExternalService_instance;"));
        assertTrue(src.contains("public static void setExternalService(ExternalService instance)"));
        assertTrue(src.contains("case TEST -> getExternalService().onEnvelope((org.playmore.api.rpc.RpcCmdEnvelope) payload);"));
        assertTrue(src.contains("manager.registerDispatcherSetter(ExternalService.class, HostVerticle$$SubscribeDispatcher.class, \"setExternalService\");"));
    }

    // ==================== 载荷白名单反例 ====================

    @Test
    public void recordWithDifferentFqn_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.OtherRecord", """
                package fixture;
                public record OtherRecord(int a) { }
                """);
        sources.put("fixture.BadVerticle", verticleWithMethod("public void handle(OtherRecord r) { }"));
        compile(sources);
        assertErrorContains("record 类型");
        assertErrorContains("org.playmore.api.rpc.RpcCmdEnvelope");
    }

    @Test
    public void objectParam_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.BadVerticle", verticleWithMethod("public void handle(Object p) { }"));
        compile(sources);
        assertErrorContains("java.lang.Object 不在白名单内");
    }

    @Test
    public void listParam_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.BadVerticle", verticleWithMethod(
                "public void handle(java.util.List<String> list) { }"));
        compile(sources);
        assertErrorContains("java.util.List 不在白名单内");
    }

    @Test
    public void mapParam_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.BadVerticle", verticleWithMethod(
                "public void handle(java.util.Map<String, String> map) { }"));
        compile(sources);
        assertErrorContains("java.util.Map 不在白名单内");
    }

    @Test
    public void arrayParam_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.BadVerticle", verticleWithMethod(
                "public void handle(String[] arr) { }"));
        compile(sources);
        assertErrorContains("数组类型");
    }

    @Test
    public void pojoParam_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.MutablePojo", """
                package fixture;
                public class MutablePojo {
                    public int field;
                }
                """);
        sources.put("fixture.BadVerticle", verticleWithMethod("public void handle(MutablePojo p) { }"));
        compile(sources);
        assertErrorContains("fixture.MutablePojo 不在白名单内");
    }

    @Test
    public void multiParams_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.BadVerticle", verticleWithMethod(
                "public void handle(String a, String b) { }"));
        compile(sources);
        assertErrorContains("参数个数 2 超过 1 个");
    }

    @Test
    public void bareFutureReturn_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.BadVerticle", verticleWithMethod(
                "public io.vertx.core.Future handle(String s) { return null; }"));
        compile(sources);
        assertErrorContains("禁止返回 io.vertx.core.Future");
    }

    @Test
    public void futureOfNonWhitelistedType_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.MutablePojo", """
                package fixture;
                public class MutablePojo {
                    public int field;
                }
                """);
        sources.put("fixture.BadVerticle", verticleWithMethod(
                "public io.vertx.core.Future<MutablePojo> handle(String s) { return null; }"));
        compile(sources);
        assertErrorContains("禁止返回 io.vertx.core.Future");
    }

    @Test
    public void futureOfWhitelistedType_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.BadVerticle", verticleWithMethod(
                "public io.vertx.core.Future<String> handle(String s) { return null; }"));
        compile(sources);
        assertErrorContains("禁止返回 io.vertx.core.Future");
    }

    @Test
    public void futureImplementationClassReturn_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.FutureImpl", """
                package fixture;
                public class FutureImpl implements io.vertx.core.Future<String> {
                }
                """);
        sources.put("fixture.BadVerticle", verticleWithMethod(
                "public FutureImpl handle(String s) { return null; }"));
        compile(sources);
        assertErrorContains("禁止返回 io.vertx.core.Future");
    }

    @Test
    public void broadcastMethodReturningFuture_rejected() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.BadVerticle", """
                package fixture;

                import io.vertx.core.Future;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.api.verticle.BaseVerticle;
                import org.playmore.api.verticle.eventbus.event.impl.BroadcastFixtureEvent;

                public class BadVerticle extends BaseVerticle {
                    @Subscribe(broadcastFixtureEvent = BroadcastFixtureEvent.TEST)
                    public Future<String> handle(String s) {
                        return null;
                    }
                }
                """);
        compile(sources);
        assertErrorContains("禁止返回 io.vertx.core.Future");
    }

    // ==================== 归并入口校验 ====================

    @Test
    public void internalEventWithoutInternalEntry_reportsError() {
        Map<String, String> sources = baseStubs();
        sources.put("fixture.BadVerticle", """
                package fixture;

                import org.playmore.api.annotation.Subscribe;
                import org.playmore.api.verticle.BaseVerticle;
                import org.playmore.api.verticle.eventbus.event.impl.NoEntryEvent;

                public class BadVerticle extends BaseVerticle {
                    @Subscribe(noEntryEvent = NoEntryEvent.TEST)
                    public void handle(String s) { }
                }
                """);
        compile(sources);
        assertErrorContains("未标注 @InternalEntry");
    }
}
