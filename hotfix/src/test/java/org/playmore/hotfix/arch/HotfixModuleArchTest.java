package org.playmore.hotfix.arch;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.BeforeClass;
import org.junit.Test;

import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.Assert.assertTrue;

/**
 * hotfix 模块的架构上锁测试。
 * <p>
 * hotfix 是被热更类加载器加载的旁路模块，只依赖 core。
 * 它必须保持极薄依赖：一旦把 transport / api 拉进来，热更 classpath 会连带
 * 引入 gRPC / etcd / OTel 整条重型链，破坏热更隔离性。
 *
 * @author playmore
 */
public class HotfixModuleArchTest {

    private static JavaClasses hotfixClasses;

    @BeforeClass
    public static void importHotfixClasses() throws URISyntaxException {
        Path testClassesDir = Path.of(
                HotfixModuleArchTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path mainClassesDir = testClassesDir.resolveSibling("classes");
        assertTrue("未找到编译产物目录: " + mainClassesDir, Files.isDirectory(mainClassesDir));

        hotfixClasses = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPath(mainClassesDir);
        assertTrue("hotfix 编译产物为空，架构规则会被空跑: " + mainClassesDir, hotfixClasses.size() > 0);
    }

    /** hotfix 只依赖 core，禁止触碰 transport / api */
    @Test
    public void hotfix_must_only_depend_on_core() {
        ArchRule rule = noClasses()
                .should().dependOnClassesThat()
                .resideInAnyPackage(
                        "org.playmore.api..",
                        "org.playmore.common.transport..",
                        "org.playmore.common.protocol..")
                .because("hotfix 单向依赖 core；引入 transport/api "
                        + "会把 gRPC/etcd/OTel 整条链拉进热更 classpath（见 AGENTS.md 上锁规则）");
        rule.check(hotfixClasses);
    }

    /** hotfix 禁止直接依赖重型基础设施 */
    @Test
    public void hotfix_must_not_depend_on_heavy_infrastructure() {
        ArchRule rule = noClasses()
                .should().dependOnClassesThat()
                .resideInAnyPackage(
                        "io.vertx.grpc..",
                        "io.grpc..",
                        "io.etcd..",
                        "io.opentelemetry..")
                .because("hotfix 必须保持极薄依赖以维持热更隔离性（见 AGENTS.md 上锁规则）");
        rule.check(hotfixClasses);
    }
}
