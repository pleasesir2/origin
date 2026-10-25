package org.playmore.api.arch;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaCall;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.BeforeClass;
import org.junit.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.Assert.assertTrue;

/**
 * 异步加载缓存使用规范上锁（doc/refactor/43 §10，AGENTS.md §3 风格）：
 * <ul>
 *   <li><b>R1</b>：除 {@code AsyncLoadCache} 自身外，任何类不得调用
 *       {@code Cache.get(Object, Function)} / {@code LoadingCache.get(Object)}
 *       —— 同步加载路径内部会对同 key 并发调用者 park（占 TaskQueue 名额，doc §3.4），
 *       查库回填一律走 {@code AsyncLoadCache}（只用无锁的 getIfPresent/put）。</li>
 *   <li><b>R2</b>：{@code org.playmore.api.cache} 包内不得出现
 *       {@code CompletableFuture} / {@code CountDownLatch} / {@code Thread.sleep} 引用
 *       —— 非感知阻塞回流（loader 内禁止阻塞无法完全静态证明，R2 守设施包自身，
 *       业务 loader 合规靠 Code Review + 单测）。</li>
 * </ul>
 * 两条规则均带「扫到 0 个类即失败」的非空断言兜底（ArchUnit 空跑假绿防线）。
 *
 * @author playmore
 */
public class CacheUsageArchTest {

    private static JavaClasses playmoreClasses;

    @BeforeClass
    public static void importPlaymoreClasses() {
        // 从测试 classpath 导入全部 org.playmore 类（api + transport + common/core 等）
        playmoreClasses = new ClassFileImporter().importPackages("org.playmore");
        assertTrue("org.playmore 编译产物为空，架构规则会被空跑", playmoreClasses.size() > 0);
        assertTrue("org.playmore.api.cache 包为空，R2 规则会被空跑",
                playmoreClasses.stream().anyMatch(c -> c.getPackageName().equals("org.playmore.api.cache")));
    }

    // ======================== R1：同步加载锁 park 回流 ========================

    @Test
    public void r1_no_caffeine_sync_loading_outside_async_load_cache() {
        DescribedPredicate<JavaCall> syncLoadCall = DescribedPredicate.describe(
                "Caffeine 同步加载 API（Cache.get(key, loader) / LoadingCache.get(key)）",
                call -> (call.getTargetOwner().isEquivalentTo(Cache.class)
                        || call.getTargetOwner().isEquivalentTo(LoadingCache.class))
                        && call.getTarget().getName().equals("get"));
        ArchRule rule = noClasses()
                .that().resideInAnyPackage("org.playmore..")
                .and().doNotHaveFullyQualifiedName("org.playmore.api.cache.AsyncLoadCache")
                .should().callMethodWhere(syncLoadCall)
                .because("Caffeine 同步加载会对同 key 并发调用者 park（非感知阻塞，占 TaskQueue 名额，"
                        + "doc/refactor/43 §3.4）；查库回填一律走 AsyncLoadCache（只用无锁 getIfPresent/put）");
        rule.check(playmoreClasses);
    }

    // ======================== R2：非感知阻塞回流 ========================

    @Test
    public void r2_no_unaware_blocking_in_cache_package() {
        // 排除 *Test：测试代码允许用 CountDownLatch 等做同步断言，R2 只守设施主代码
        DescribedPredicate<JavaClass> cacheMainCode = DescribedPredicate.describe(
                "org.playmore.api.cache 主代码（排除 *Test）",
                jc -> jc.getPackageName().startsWith("org.playmore.api.cache")
                        && !jc.getSimpleName().endsWith("Test"));
        DescribedPredicate<JavaCall> threadSleepCall = DescribedPredicate.describe("Thread.sleep",
                call -> call.getTargetOwner().isEquivalentTo(Thread.class)
                        && call.getTarget().getName().equals("sleep"));
        ArchRule rule = noClasses()
                .that(cacheMainCode)
                .should().dependOnClassesThat().haveFullyQualifiedName("java.util.concurrent.CompletableFuture")
                .orShould().dependOnClassesThat().haveFullyQualifiedName("java.util.concurrent.CountDownLatch")
                .orShould().callMethodWhere(threadSleepCall)
                .because("异步加载设施包内禁止非感知阻塞（doc/refactor/43 §3.3 loader 硬契约）："
                        + "CompletableFuture.get / CountDownLatch.await / Thread.sleep 会占住 TaskQueue 名额");
        rule.check(playmoreClasses);
    }
}
