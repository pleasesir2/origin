package org.playmore.common.arch;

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
 * playmore-core 模块的架构上锁测试。
 * <p>
 * 把 {@code AGENTS.md} 的「core 只放契约 + 无状态工具」约束变成编译产物上的可执行断言：
 * 一旦有人在 core 里 import 重型基础设施或反向依赖上层模块，本测试立刻变红，
 * 早于「跑起来才发现依赖成环 / jar 体积暴涨」。
 * <p>
 * 与 {@code maven-enforcer-plugin} 的 {@code bannedDependencies} 互补：
 * enforcer 守 Maven 依赖坐标（构建期，更早），ArchUnit 守实际 import（测试期，更准 ——
 * 能抓到"依赖已存在但本不该用"的情况）。
 *
 * @author playmore
 */
public class CoreModuleArchTest {

    /** 只导入本模块自己的编译产物，避免把依赖 jar 里的类也扫进来 */
    private static JavaClasses coreClasses;

    @BeforeClass
    public static void importCoreClasses() throws URISyntaxException {
        // 由测试类自身的产物位置（target/test-classes）反推 target/classes，
        // 不依赖 surefire 的工作目录，避免规则因扫到 0 个类而"空跑假绿"
        Path testClassesDir = Path.of(
                CoreModuleArchTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path mainClassesDir = testClassesDir.resolveSibling("classes");
        assertTrue("未找到编译产物目录: " + mainClassesDir, Files.isDirectory(mainClassesDir));

        coreClasses = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPath(mainClassesDir);
        assertTrue("core 编译产物为空，架构规则会被空跑: " + mainClassesDir, coreClasses.size() > 0);
    }

    /**
     * core 禁止依赖的重型基础设施。
     * <p>
     * 这些能力全部归 playmore-transport（gRPC / etcd / OTel）或 playmore-api
     * （Redis / Mongo 客户端组件）；core 保持"薄"是三分模块的核心价值。
     */
    @Test
    public void core_must_not_depend_on_heavy_infrastructure() {
        ArchRule rule = noClasses()
                .should().dependOnClassesThat()
                .resideInAnyPackage(
                        "io.vertx.grpc..",
                        "io.grpc..",
                        "io.etcd..",
                        "io.opentelemetry..",
                        "io.vertx.redis..",
                        "io.vertx.ext.mongo..")
                .because("playmore-core 只放契约与无状态工具；gRPC/etcd/OTel 归 transport，"
                        + "Redis/Mongo 客户端归 api（见 AGENTS.md 上锁规则）");
        rule.check(coreClasses);
    }

    /**
     * core 禁止反向依赖上层模块。
     * <p>
     * 依赖方向必须是 core ← transport ← api 单向；反向依赖会直接造成 Maven 循环。
     * {@code org.playmore.common.protocol}（{@code ProtocolMessages}）虽然包名在 common 下，
     * 但物理上位于 transport 模块，同样属于上层。
     */
    @Test
    public void core_must_not_depend_on_upper_modules() {
        ArchRule rule = noClasses()
                .should().dependOnClassesThat()
                .resideInAnyPackage(
                        "org.playmore.api..",
                        "org.playmore.common.transport..",
                        "org.playmore.common.protocol..")
                .because("依赖方向必须为 core ← transport ← api 单向（见 AGENTS.md 上锁规则）");
        rule.check(coreClasses);
    }
}
