package org.playmore.game.arch;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaCall;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.api.cache.multilevel.MultiLevelCache;
import org.playmore.common.concurrent.lock.CoroutineLock;
import org.playmore.common.concurrent.lock.CoroutineLockHold;
import org.playmore.common.concurrent.lock.CoroutineLockView;
import org.playmore.common.concurrent.lock.LockNamespace;
import org.playmore.common.concurrent.lock.StripedCoroutineLock;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.transport.lock.LockContextHeaders;
import org.playmore.game.domain.logic.shared.PlayerManagerComponent;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 锁子系统边界（docs/refactor/52 P8）。放 game 模块以看到 core/transport/api/game 产物。
 */
public class LockSubsystemArchTest {

    private static JavaClasses playmoreClasses;

    @BeforeClass
    public static void importClasses() {
        playmoreClasses = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackages("org.playmore");
        assertTrue("org.playmore 编译产物为空", playmoreClasses.size() > 0);
    }

    @Test
    public void lock_namespace_enums_live_in_lock_packages() {
        ArchRule rule = classes()
                .that().areTopLevelClasses()
                .and().areEnums()
                .and().implement(LockNamespace.class)
                .should().resideInAPackage("..lock")
                .because("LockNamespace 实现只能位于各模块 *.lock 包");
        rule.check(playmoreClasses);
    }

    @Test
    public void business_must_not_depend_on_lock_context_headers() {
        ArchRule rule = noClasses()
                .that().resideOutsideOfPackages(
                        "org.playmore.common.transport.lock",
                        "org.playmore.api.lock",
                        "org.playmore.common.transport.grpc.tracing")
                .should().dependOnClassesThat().areAssignableTo(LockContextHeaders.class)
                .because("业务禁止直接读写 x-lock-*；走 LockContextRuntime / LockHeaderCodec");
        rule.check(playmoreClasses);
    }

    /**
     * doc/54 收口：capability HMAC 签发验签机制删除——玩家数据写永远在归属节点（§1.3），
     * transport 仅保留 hint 传播。签名机制类不得回流。
     */
    @Test
    public void capability_signing_mechanism_must_not_exist() {
        String[] bannedFqns = {
                "org.playmore.common.transport.lock.LockCapabilityCodec",
                "org.playmore.common.transport.lock.CapabilitySigner",
                "org.playmore.common.transport.lock.HmacSha256CapabilitySigner",
                "org.playmore.common.transport.lock.NoopCapabilitySigner",
                "org.playmore.common.transport.lock.LockCapabilityException",
                "org.playmore.common.lock.LockOwnerDrain"
        };
        Set<String> present = new HashSet<>();
        for (JavaClass clazz : playmoreClasses) {
            present.add(clazz.getName());
        }
        StringBuilder found = new StringBuilder();
        for (String fqn : bannedFqns) {
            if (present.contains(fqn)) {
                found.append(fqn).append(' ');
            }
        }
        assertTrue("capability 签名机制必须保持删除（doc/54：写永远在归属节点）: " + found, found.isEmpty());
    }

    @Test
    public void a8_game_must_not_construct_striped_lock() {
        DescribedPredicate<JavaCall> stripedCtor = DescribedPredicate.describe(
                "StripedCoroutineLock constructor",
                call -> "<init>".equals(call.getTarget().getName())
                        && call.getTargetOwner().isEquivalentTo(StripedCoroutineLock.class));
        ArchRule rule = noClasses()
                .that().resideInAnyPackage("org.playmore.game..")
                .should().callConstructorWhere(stripedCtor)
                .because("业务禁止 new CoroutineLock 实现，必须经 LockSubsystem / Guice 注入（docs/53 A8）");
        rule.check(playmoreClasses);
    }

    @Test
    public void a9_no_public_static_lock_singleton_outside_factory() {
        ArchRule rule = noClasses()
                .that().resideOutsideOfPackages(
                        "org.playmore.common.concurrent.lock",
                        "org.playmore.api.lock")
                .should().dependOnClassesThat().haveSimpleName("StripedCoroutineLock")
                .because("进程级锁单例只允许工厂 / LockSubsystem 持有（docs/53 A9）");
        rule.check(playmoreClasses);
    }

    /**
     * doc/54 D54-2/D54-3：fence/owner 域整体删除——LockCoordinatorRouter/
     * StaticLockOwnerDirectory/ShardEpochStore/PlayerEpochRegistry 不得回流。
     * （按全限定名匹配，避免误伤 hotfix 等无关域的同名嵌套类型）
     */
    @Test
    public void a10_owner_fence_domain_must_not_exist() {
        String[] bannedFqns = {
                "org.playmore.api.lock.coordinator.LockCoordinatorRouter",
                "org.playmore.api.lock.coordinator.LockCoordinatorComponent",
                "org.playmore.api.lock.coordinator.LockCoordinatorRegistry",
                "org.playmore.api.lock.coordinator.StaticLockOwnerDirectory",
                "org.playmore.api.lock.coordinator.LockOwnerDirectory",
                "org.playmore.api.lock.coordinator.LockOwnerRecord",
                "org.playmore.api.lock.coordinator.ShardEpochStore",
                "org.playmore.api.lock.coordinator.ShardEpochRegistry",
                "org.playmore.api.lock.PlayerEpochRegistry",
                "org.playmore.api.lock.coordinator.RouterOwnerDiscipline",
                "org.playmore.common.concurrent.lock.LockOwnerDiscipline",
                "org.playmore.common.concurrent.lock.FencePolicy",
                "org.playmore.common.concurrent.lock.OwnerKind",
                "org.playmore.common.concurrent.lock.FencingEpochResolver",
                "org.playmore.common.concurrent.lock.FencingEpochResolvers"
        };
        Set<String> present = new HashSet<>();
        for (JavaClass clazz : playmoreClasses) {
            present.add(clazz.getName());
        }
        StringBuilder found = new StringBuilder();
        for (String fqn : bannedFqns) {
            if (present.contains(fqn)) {
                found.append(fqn).append(' ');
            }
        }
        assertTrue("fence/owner 域必须保持删除（doc/54 D54-2/D54-3）: " + found, found.isEmpty());
    }

    @Test
    public void a11_coroutine_lock_facade_lives_in_lock_package() {
        assertTrue("门面 CoroutineLock 必须在 lock 包（docs/53 R7）",
                playmoreClasses.contain(CoroutineLock.class));
        assertTrue("旧阻塞式 org.playmore.common.concurrent.CoroutineLock 已删除",
                playmoreClasses.stream().noneMatch(c ->
                        "org.playmore.common.concurrent.CoroutineLock".equals(c.getName())));
        assertTrue("CoroutineSync 已删除",
                playmoreClasses.stream().noneMatch(c ->
                        "org.playmore.common.concurrent.CoroutineSync".equals(c.getName())));
    }

    @Test
    public void a1_business_must_not_depend_on_lock_internals() {
        ArchRule rule = noClasses()
                .that().resideOutsideOfPackage("org.playmore.common.concurrent.lock")
                .should().dependOnClassesThat().haveSimpleName("LockEntry")
                .orShould().dependOnClassesThat().haveSimpleName("LockWaiter")
                .orShould().dependOnClassesThat().haveSimpleName("LongOpenTable")
                .orShould().dependOnClassesThat().haveSimpleName("NamespaceSlot")
                .because("包私有实现细节不得被业务引用（docs/53 A1）");
        rule.check(playmoreClasses);
    }

    @Test
    public void a2_business_must_not_construct_lock_holds() {
        DescribedPredicate<JavaCall> holdCtor = DescribedPredicate.describe(
                "CoroutineLockHold implementation constructor",
                call -> "<init>".equals(call.getTarget().getName())
                        && call.getTargetOwner().isAssignableTo(CoroutineLockHold.class));
        ArchRule rule = noClasses()
                .that().resideOutsideOfPackage("org.playmore.common.concurrent.lock")
                .should().callConstructorWhere(holdCtor)
                .because("禁止业务直接 new CoroutineLockHold 实现（docs/53 A2）");
        rule.check(playmoreClasses);
    }

    @Test
    public void a3_public_lock_namespaces_are_in_lock_conf() throws Exception {
        Path conf = Path.of("src/main/resources/lock.conf");
        assertTrue("game lock.conf 缺失", Files.isRegularFile(conf));
        Set<String> allowed = allowlistOf(Files.readString(conf));
        assertFalse("lock.conf namespaces 为空", allowed.isEmpty());
        StringBuilder missing = new StringBuilder();
        for (JavaClass clazz : playmoreClasses) {
            if (!clazz.isEnum() || !clazz.getAllRawInterfaces().stream()
                    .anyMatch(i -> i.isEquivalentTo(LockNamespace.class))) {
                continue;
            }
            if (!clazz.getModifiers().contains(com.tngtech.archunit.core.domain.JavaModifier.PUBLIC)) {
                continue;
            }
            if (!clazz.getPackageName().endsWith(".lock")) {
                continue;
            }
            Class<?> reflected = clazz.reflect();
            Object[] constants = reflected.getEnumConstants();
            if (constants == null) {
                continue;
            }
            for (Object constant : constants) {
                String name = ((Enum<?>) constant).name();
                if (!allowed.contains(name)) {
                    missing.append(clazz.getName()).append('.').append(name).append(' ');
                }
            }
        }
        assertTrue("LockNamespace 未在 lock.conf allowlist: " + missing, missing.isEmpty());
    }

    @Test
    public void a4_async_keyed_lock_family_must_not_exist() {
        String[] banned = {
                "AsyncKeyedLock", "AsyncKeyedLockAdapter", "AbstractAsyncKeyedLock",
                "ActorLocalKeyedLock", "ConcurrentKeyedLock", "AsyncLockCell",
                "AsyncLockWaiter", "AsyncLockReentryException", "AsyncKeyedLocks",
                "LockDiagnostics", "AsyncLockMode", "AsyncLockLane", "AsyncLockOptions",
                "AsyncLockLimits", "AsyncLockKey"
        };
        StringBuilder found = new StringBuilder();
        for (JavaClass clazz : playmoreClasses) {
            for (String name : banned) {
                if (name.equals(clazz.getSimpleName())) {
                    found.append(clazz.getName()).append(' ');
                }
            }
        }
        assertTrue("dying Async* lock family must not exist (docs/53 A4): " + found, found.isEmpty());
    }

    @Test
    public void a5_lock_metrics_must_use_lock_metric_enum() {
        DescribedPredicate<JavaCall> bareLockName = DescribedPredicate.describe(
                "MetricsManager string name starting with lock.",
                call -> call.getTargetOwner().isEquivalentTo(MetricsManager.class)
                        && call.getDescription().contains("\"lock."));
        ArchRule rule = noClasses()
                .should().callMethodWhere(bareLockName)
                .because("锁指标名必须来自 LockMetric（docs/53 A5 / AGENTS.md §2）");
        rule.check(playmoreClasses);
    }

    @Test
    public void a6_event_loop_actors_must_not_call_blocking_lock() {
        DescribedPredicate<JavaCall> blockingView = DescribedPredicate.describe(
                "CoroutineLockView.lock / tryLock(deadline)",
                call -> call.getTargetOwner().isAssignableTo(CoroutineLockView.class)
                        && ("lock".equals(call.getTarget().getName())
                        || (call.getTarget().getName().equals("tryLock")
                        && call.getTarget().getFullName().contains("LockAcquireDeadline"))));
        ArchRule rule = noClasses()
                .that().haveSimpleName("EventLoopFixture")
                .or().haveSimpleName("EventLoopFixture")
                .should().callMethodWhere(blockingView)
                .because("EVENT_LOOP Actor 禁止 CoroutineLockView.lock()/tryLock(deadline)（docs/53 A6，doc/54 §4.3）");
        rule.check(playmoreClasses);
    }

    @Test
    public void a7_subscribe_dispatchers_do_not_wrap_task_boundary() throws Exception {
        Path annotations = Path.of("target/generated-sources/annotations");
        assertTrue("未找到 generated-sources/annotations", Files.isDirectory(annotations));
        List<Path> files;
        try (var stream = Files.walk(annotations)) {
            files = stream.filter(p -> p.getFileName().toString().endsWith("SubscribeDispatcher.java")).toList();
        }
        assertFalse("未生成 $$SubscribeDispatcher，A7 会空跑", files.isEmpty());
        for (Path file : files) {
            String src = Files.readString(file);
            assertFalse(file + " 不得再包 CoroutineLockTaskBoundary（锁释放靠 try-with-resources）",
                    src.contains("CoroutineLockTaskBoundary"));
        }
    }

    @Test
    public void cache_pin_unpin_only_from_player_manager() {
        DescribedPredicate<JavaCall> pinCall = DescribedPredicate.describe(
                "MultiLevelCache.pin/unpin",
                call -> ("pin".equals(call.getTarget().getName()) || "unpin".equals(call.getTarget().getName()))
                        && call.getTargetOwner().isEquivalentTo(MultiLevelCache.class));
        ArchRule rule = noClasses()
                .that().resideOutsideOfPackage("org.playmore.api.cache.multilevel..")
                .and().doNotHaveFullyQualifiedName(PlayerManagerComponent.class.getName())
                .should().callMethodWhere(pinCall)
                .because("在线保活 pin/unpin 只允许 PlayerManagerComponent");
        rule.check(playmoreClasses);
    }

    private static Set<String> allowlistOf(String conf) {
        Set<String> ids = new HashSet<>();
        Matcher matcher = Pattern.compile("(?m)^\\s*([A-Z][A-Z0-9_]+)\\s*\\{").matcher(conf);
        while (matcher.find()) {
            ids.add(matcher.group(1));
        }
        return ids;
    }
}
