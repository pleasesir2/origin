package org.playmore.account.component;

import lombok.extern.log4j.Log4j2;
import org.playmore.account.verticle.AccountHttpActor;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.JvmUtil;
import org.playmore.common.util.VertxHolder;
import org.playmore.api.verticle.DeployVerticleOptions;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * 账号服 HTTP 接入组件。
 * <p>
 * 负责部署 {@link AccountHttpActor}，将 HTTP Verticle 的启停纳入
 * {@link ComponentLifecycle} 统一管理。
 *
 * @author playmore
 */
@Log4j2
@AutoBind
public class AccountHttpComponent implements ComponentLifecycle {

    private final List<String> deploymentIds = new ArrayList<>();

    @Override
    public String name() {
        return "account-http";
    }

    @Override
    public void start() {
        int httpInstances = AppConfig.getInt("account.http.instances", JvmUtil.CPU_NUM * 8);

        CountDownLatch latch = new CountDownLatch(httpInstances);

        VertxHolder.vertx.deployVerticle(AccountHttpActor.class,
                new DeployVerticleOptions().setInstances(httpInstances)).onComplete(ar -> {
            if (ar.succeeded()) {
                deploymentIds.add(ar.result());
                log.info("[{}] AccountHttpActor 部署成功, instances: {}", name(), httpInstances);
            } else {
                log.error("[{}] AccountHttpActor 部署失败", name(), ar.cause());
            }
            latch.countDown();
        });

        try {
            if (!latch.await(15, TimeUnit.SECONDS)) {
                log.warn("[{}] HTTP Verticle 部署超时", name());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("[start] ==================== {} 组件启动完成====================", name());
    }

    @Override
    public void stop() {
        if (deploymentIds.isEmpty()) {
            return;
        }
        CountDownLatch latch = new CountDownLatch(deploymentIds.size());
        for (String id : deploymentIds) {
            VertxHolder.vertx.undeploy(id).onComplete(ar -> {
                if (ar.succeeded()) {
                    log.info("[{}] Verticle undeploy 成功: {}", name(), id);
                } else {
                    log.error("[{}] Verticle undeploy 失败: {}", name(), id, ar.cause());
                }
                latch.countDown();
            });
        }
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                log.warn("[{}] undeploy 超时", name());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        deploymentIds.clear();
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }
}
