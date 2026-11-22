package org.playmore.api.component;

import io.vertx.core.Future;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.verticle.hotfix.HotfixActor;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.util.VertxHolder;
import org.playmore.api.verticle.DeployVerticleOptions;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Java 热更平台公共组件（供 game / chat / gateway 复用）。
 * <p>
 * 职责：部署 {@link HotfixActor} 虚拟线程 Verticle（单实例——引擎内部有全局串行锁，
 * 多实例只会争抢同一把锁）。
 * <p>
 * <b>部署模型</b>：热更编译和应用需要跨 Actor 等待应答，
 * WORKER 执行域禁止等待（阻塞等应答会自死锁，Future.await 被 Vert.x 禁止），
 * 因此迁移到虚拟线程执行域：handler 内 {@code PmFuture.await(...)} 后同步返回
 * （保留 EventBus 逐条串行；消息返回时由 {@code BaseVerticle} 清掉任务 lineage）。
 * <p>
 * <b>存在性探测</b>：hotswap 是 api 的 optional 依赖，由各服务打包时自行引入；
 * 未引入热更模块的进程（或 hotfix.enabled=false 导致 Agent 未加载）跳过部署，
 * 此时 RpcHotfixService 调用会在 Provider 侧返回「Agent 未加载」错误。
 *
 * @author playmore
 */
@Log4j2
@AutoBind
public class HotfixComponent implements ComponentLifecycle {

    private static final String ENGINE_CLASS = "org.playmore.hotfix.api.HotfixEngine";

    @Override
    public String name() {
        return "hotfix-component";
    }

    @Override
    public void start() {
        if (!enginePresent()) {
            log.info("热更引擎类不存在（未引入 hotswap 依赖），跳过 HotfixActor 部署");
            return;
        }
        try {
            Future<String> future = VertxHolder.vertx.deployVerticle(
                    HotfixActor::new,
                    new DeployVerticleOptions().setInstances(1));
            future.toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
            log.info("HotfixActor 部署完成（虚拟线程, 单实例，doc/54 D54-8）");
        } catch (TimeoutException e) {
            log.error("HotfixActor 部署超时: ", e);
            throw new RuntimeException(e);
        } catch (ExecutionException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    private static boolean enginePresent() {
        try {
            Class.forName(ENGINE_CLASS);
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    @Override
    public void stop() {
        // Verticle 由 Vert.x.close() 统一 undeploy
    }
}
