package org.playmore.api.arch;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.BeforeClass;
import org.junit.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.Assert.assertTrue;

/**
 * 锁子系统零 etcd（docs/refactor/52 P4 / P8）。
 */
public class LockCoordinatorArchTest {

    private static JavaClasses lockClasses;

    @BeforeClass
    public static void importClasses() {
        lockClasses = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackages("org.playmore.api.lock");
        assertTrue("org.playmore.api.lock 为空，规则会被空跑", lockClasses.size() > 0);
    }

    @Test
    public void lock_package_must_not_depend_on_etcd() {
        ArchRule rule = noClasses()
                .that().resideInAPackage("org.playmore.api.lock..")
                .should().dependOnClassesThat().resideInAnyPackage("io.etcd..")
                .because("锁子系统零 etcd；分片 Owner 用静态表 + Mongo lockshard 代际");
        rule.check(lockClasses);
    }
}
