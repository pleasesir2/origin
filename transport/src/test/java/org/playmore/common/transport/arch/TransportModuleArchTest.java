package org.playmore.common.transport.arch;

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
 * playmore-transport 模块的架构上锁测试。
 * <p>
 * transport 位于 core 之上、api 之下。历史上曾出现过
 * {@code transport → api → transport} 的循环风险（{@code MetricsManager} 归属问题），
 * 本测试把「transport 禁止 import api」钉死在测试期。
 *
 * @author playmore
 */
public class TransportModuleArchTest {

    private static JavaClasses transportClasses;

    @BeforeClass
    public static void importTransportClasses() throws URISyntaxException {
        Path testClassesDir = Path.of(
                TransportModuleArchTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path mainClassesDir = testClassesDir.resolveSibling("classes");
        assertTrue("未找到编译产物目录: " + mainClassesDir, Files.isDirectory(mainClassesDir));

        transportClasses = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPath(mainClassesDir);
        assertTrue("transport 编译产物为空，架构规则会被空跑: " + mainClassesDir,
                transportClasses.size() > 0);
    }

    /**
     * transport 禁止依赖 api。
     * <p>
     * api 是顶层框架层（Actor / 组件 / 生命周期），依赖 transport；
     * 反向 import 会造成 Maven 模块循环，直接编译失败 —— 本测试让它在写下时就红。
     */
    @Test
    public void transport_must_not_depend_on_api() {
        ArchRule rule = noClasses()
                .should().dependOnClassesThat()
                .resideInAPackage("org.playmore.api..")
                .because("依赖方向必须为 core ← transport ← api 单向；"
                        + "transport → api 会造成模块循环（见 AGENTS.md 上锁规则）");
        rule.check(transportClasses);
    }
}
