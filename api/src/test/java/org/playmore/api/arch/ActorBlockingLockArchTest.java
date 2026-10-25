package org.playmore.api.arch;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaCall;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.api.handler.BaseRpcHandler;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.common.concurrent.lock.CoroutineLockView;
import org.playmore.common.concurrent.lock.LockNamespace;

import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.Assert.assertTrue;

/**
 * Actor / RPC Handler 路径禁止阻塞式 JDK 锁等待（docs/refactor/52 P0 / docs/53 A6）。
 */
public class ActorBlockingLockArchTest {

    private static JavaClasses playmoreClasses;

    @BeforeClass
    public static void importPlaymoreClasses() {
        playmoreClasses = new ClassFileImporter().importPackages("org.playmore");
        assertTrue("org.playmore 编译产物为空，架构规则会被空跑", playmoreClasses.size() > 0);
        assertTrue("未扫到 BaseVerticle，规则会被空跑",
                playmoreClasses.stream().anyMatch(c -> c.getName().equals(BaseVerticle.class.getName())));
    }

    @Test
    public void actor_must_not_call_jdk_lock_lock() {
        DescribedPredicate<JavaCall> jdkLock = DescribedPredicate.describe(
                "Lock.lock / ReentrantLock.lock",
                call -> (call.getTargetOwner().isEquivalentTo(Lock.class)
                        || call.getTargetOwner().isEquivalentTo(ReentrantLock.class)
                        || call.getTargetOwner().isAssignableTo(Lock.class))
                        && (call.getTarget().getName().equals("lock")
                        || call.getTarget().getName().equals("lockInterruptibly")));
        ArchRule rule = noClasses()
                .that().areAssignableTo(BaseVerticle.class)
                .or().areAssignableTo(BaseRpcHandler.class)
                .should().callMethodWhere(jdkLock)
                .because("Actor/Handler 禁止 JDK 阻塞锁等待；业务锁走 CoroutineLock.lockWrite/lockWriteAsync");
        rule.check(playmoreClasses);
    }

    @Test
    public void a6_base_verticle_must_not_call_blocking_view_lock() {
        DescribedPredicate<JavaCall> blockingView = DescribedPredicate.describe(
                "CoroutineLockView.lock / tryLock(timeout)",
                call -> call.getTargetOwner().isAssignableTo(CoroutineLockView.class)
                        && ("lock".equals(call.getTarget().getName())
                        || (call.getTarget().getName().equals("tryLock")
                        && call.getTarget().getFullName().contains("TimeUnit"))));
        ArchRule rule = noClasses()
                .that().areAssignableTo(BaseVerticle.class)
                .should().callMethodWhere(blockingView)
                .because("EVENT_LOOP / Actor 路径禁止 CoroutineLockView.lock()/tryLock(timeout)（docs/53 A6）");
        rule.check(playmoreClasses);
    }

    @Test
    public void lock_namespace_top_level_enums_in_lock_package() {
        ArchRule rule = classes()
                .that().areTopLevelClasses()
                .and().areEnums()
                .and().implement(LockNamespace.class)
                .should().resideInAPackage("..lock")
                .because("LockNamespace 实现只能位于 *.lock 包");
        rule.check(playmoreClasses);
    }
}
