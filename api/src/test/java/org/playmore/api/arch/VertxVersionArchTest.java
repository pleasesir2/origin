package org.playmore.api.arch;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Vert.x 4.5 LTS 版本防回流浪潮闸（四层上锁，见 docs/vertx45-migration.md §9）。
 * <p>
 * 回 5.x 的唯一合法动作是修改根 pom 的 {@code vert.x.version} 属性，
 * 本测试随之整体失败并精确指向每一处 5.x-only 决策点：
 * <ol>
 *   <li><b>依赖坐标层</b>：classpath 上所有 io.vertx 构件必须同版本（4.5 LTS 线），
 *       且不得出现任何 5.x 构件；</li>
 *   <li><b>类型层</b>：5.x-only 类型必须不存在（{@code Class.forName} 失败）；</li>
 *   <li><b>方法层</b>：5.x-only 方法签名必须不存在（反射枚举方法名）；</li>
 *   <li><b>引用层（ArchUnit）</b>：业务代码禁止引用 5.x-only 类型与已退役的
 *       {@code *GrpcClientImpl} 嵌套类。</li>
 * </ol>
 * 注意：{@code MessageConsumerOptions} / {@code executeBlocking(Callable)} /
 * {@code io.vertx.core.spi.context.storage.ContextLocal} 在 4.5.32 已回移支持
 * （P0 探针实证），属于双版本兼容 API，<b>不在</b>禁止清单。
 *
 * @author playmore
 */
public class VertxVersionArchTest {

    /** 钉死的目标大版本线（回 5.x 时改根 pom 后同步改这里） */
    private static final String EXPECTED_VERTX_VERSION = "4.5.36";

    /** 5.x-only 类型：迁移后必须不再出现在 classpath。
     * 注意：{@code io.vertx.core.http.PoolOptions} 与
     * {@code io.vertx.micrometer.backends.BackendRegistries} 在 4.5.32 已回移存在
     * （4.5 线的兼容层），不属于 5.x-only，不在禁表。 */
    private static final List<String> BANNED_TYPE_NAMES = List.of(
            "io.vertx.core.internal.ContextInternal",
            "io.vertx.core.internal.VertxInternal",
            "io.vertx.core.Completable",
            "io.vertx.grpc.server.Service",
            "io.vertx.grpc.server.StatusException",
            "io.vertx.grpc.client.InvalidStatusException");

    /** 5.x-only 方法（按「类名 → 禁止的方法名」枚举，避免加载不存在的参数类型） */
    private static final List<String[]> BANNED_METHODS = List.of(
            new String[]{"io.vertx.grpc.client.GrpcClientRequest", "timeout"},
            new String[]{"io.vertx.grpc.client.GrpcClientRequest", "format"},
            new String[]{"io.vertx.grpc.server.GrpcServer", "addService"},
            new String[]{"io.vertx.grpc.server.GrpcServerResponse", "fail"}
    );

    private static JavaClasses playmoreClasses;

    @BeforeClass
    public static void importPlaymoreClasses() {
        // 从测试 classpath 导入全部 org.playmore 类（api + transport + common 等）
        playmoreClasses = new ClassFileImporter().importPackages("org.playmore");
        assertTrue("org.playmore 编译产物为空，架构规则会被空跑", playmoreClasses.size() > 0);
    }

    // ======================== 第 1 层：依赖坐标 ========================

    @Test
    public void layer1_all_vertx_artifacts_are_on_the_lts_line() {
        Pattern vertxJar = Pattern.compile("vertx-[a-z0-9-]+-(\\d+\\.\\d+\\.\\d+)(-[^/\\\\]*)?\\.jar$");
        List<String> wrongVersion = new ArrayList<>();
        boolean anchorFound = false;
        for (String entry : System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator))) {
            String name = new File(entry).getName();
            Matcher matcher = vertxJar.matcher(name);
            if (!matcher.matches()) {
                continue;
            }
            String version = matcher.group(1);
            if (name.startsWith("vertx-core-")) {
                anchorFound = true;
                assertEquals("vertx-core 版本锚点必须是 " + EXPECTED_VERTX_VERSION,
                        EXPECTED_VERTX_VERSION, version);
            }
            if (!EXPECTED_VERTX_VERSION.equals(version)) {
                wrongVersion.add(name);
            }
        }
        assertTrue("classpath 上未找到 vertx-core（测试 classpath 异常）", anchorFound);
        assertTrue("发现偏离 4.5 LTS 线的 io.vertx 构件（疑似 5.x 回流）: " + wrongVersion,
                wrongVersion.isEmpty());
    }

    // ======================== 第 2 层：5.x-only 类型不得存在 ========================

    @Test
    public void layer2_vertx5_only_types_must_not_exist() {
        List<String> leaked = new ArrayList<>();
        for (String typeName : BANNED_TYPE_NAMES) {
            try {
                Class.forName(typeName, false, VertxVersionArchTest.class.getClassLoader());
                leaked.add(typeName);
            } catch (ClassNotFoundException expected) {
                // 期望：5.x-only 类型在 4.5 classpath 上不存在
            }
        }
        assertTrue("5.x-only 类型回流到 classpath: " + leaked, leaked.isEmpty());
    }

    // ======================== 第 3 层：5.x-only 方法不得存在 ========================

    @Test
    public void layer3_vertx5_only_methods_must_not_exist() {
        List<String> leaked = new ArrayList<>();
        for (String[] banned : BANNED_METHODS) {
            String className = banned[0];
            String methodName = banned[1];
            Class<?> type;
            try {
                type = Class.forName(className);
            } catch (ClassNotFoundException e) {
                fail("4.5 必须存在的类型缺失: " + className);
                return;
            }
            for (Method method : type.getMethods()) {
                if (method.getName().equals(methodName)) {
                    leaked.add(className + "#" + methodName);
                }
            }
        }
        assertTrue("5.x-only 方法回流: " + leaked, leaked.isEmpty());
    }

    @Test
    public void layer3_static_await_is_the_only_await_form() {
        // 4.5 的阻塞等待唯一形态：Future.await(future[, timeout, unit]) 静态方法；
        // 5.x 的实例 await()（Completable 接口默认方法）必须不存在
        boolean hasStaticAwait = false;
        boolean hasInstanceAwait = false;
        for (Method method : io.vertx.core.Future.class.getMethods()) {
            if (method.getName().equals("await")) {
                if (java.lang.reflect.Modifier.isStatic(method.getModifiers())) {
                    hasStaticAwait = true;
                } else {
                    hasInstanceAwait = true;
                }
            }
        }
        assertTrue("Future.await 静态方法（4.5 阻塞等待形态）必须存在", hasStaticAwait);
        assertFalse("5.x 实例 await() 回流到 Future", hasInstanceAwait);
    }

    @Test
    public void business_code_must_await_through_pm_future() {
        com.tngtech.archunit.base.DescribedPredicate<com.tngtech.archunit.core.domain.JavaMethodCall> vertxAwait =
                com.tngtech.archunit.base.DescribedPredicate.describe(
                        "io.vertx.core.Future.await",
                        call -> call.getTarget().getOwner().isEquivalentTo(io.vertx.core.Future.class)
                                && "await".equals(call.getTarget().getName()));
        ArchRule rule = noClasses()
                .that().resideInAnyPackage("org.playmore..")
                .and().haveNameNotMatching(
                        "org\\.playmore\\.common\\.util\\.PmFuture"
                                + "|org\\.playmore\\.api\\.concurrent\\.FutureAwaitTimeoutDemoTest")
                .should().callMethodWhere(vertxAwait)
                .because("业务等待走 PmFuture.await；直接 Future.await 会在 4.5 把 TimeoutException 吞成 null");
        rule.check(playmoreClasses);
    }

    // ======================== 第 4 层：业务代码禁止引用 5.x-only 名字 ========================

    @Test
    public void layer4_no_reference_to_vertx5_only_types() {
        Set<String> banned = Set.copyOf(BANNED_TYPE_NAMES);
        ArchRule rule = noClasses()
                .that().resideInAnyPackage("org.playmore..")
                .should().dependOnClassesThat(
                        com.tngtech.archunit.base.DescribedPredicate.describe(
                                "5.x-only 类型", javaClass -> banned.contains(javaClass.getName())))
                .because("业务代码禁止引用 5.x-only 类型（见 docs/vertx45-migration.md §9）；"
                        + "MessageConsumerOptions / executeBlocking(Callable) / ContextLocal "
                        + "在 4.5.32 已回移，属双版本兼容 API，不在禁止清单");
        rule.check(playmoreClasses);
    }

    @Test
    public void layer4_no_reference_to_retired_grpc_client_impl() {
        ArchRule rule = noClasses()
                .that().resideInAnyPackage("org.playmore..")
                .should().dependOnClassesThat(
                        com.tngtech.archunit.base.DescribedPredicate.describe(
                                "已退役的 *GrpcClientImpl 嵌套类",
                                javaClass -> javaClass.getPackageName()
                                        .equals("org.playmore.common.transport.proto")
                                        && javaClass.getName().endsWith("GrpcClientImpl")))
                .because("5.x 插件的 *GrpcClientImpl 嵌套类已随自持生成器退役（RpcVertxStubGenerator 不再产出），"
                        + "任何引用即漂移");
        rule.check(playmoreClasses);
    }

    @Test
    public void layer4_no_instance_await_call_in_business_code() {
        // 4.5 的 Future 没有实例 await()，任何实例调用在编译期就会被拦下；
        // 这里再加一道「禁止依赖 5.x Completable」的保险（实例 await 的载体接口）
        ArchRule rule = noClasses()
                .that().resideInAnyPackage("org.playmore..")
                .should().dependOnClassesThat()
                .haveFullyQualifiedName("io.vertx.core.Completable")
                .because("实例 await() 的载体接口 Completable 是 5.x 形态；"
                        + "4.5 阻塞等待一律 Future.await(future) 静态形态");
        rule.check(playmoreClasses);
    }
}
