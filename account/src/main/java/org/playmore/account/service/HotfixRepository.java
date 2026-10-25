package org.playmore.account.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.config.HotfixRemoteConfig;
import org.playmore.account.constant.AccountConst;
import org.playmore.api.db.MongoManagerComponent;

import java.util.List;

/**
 * 热更补丁仓库（account MongoDB，重放数据源）。
 * <p>
 * 仓库存<b>源码</b>而非字节码：节点补齐时在本地重新编译再 apply，
 * 新 build 上的节点用新 classpath 重编，编不过就明确报「补丁已过期」
 * 而不是静默打错字节码。
 * <p>
 * 文档结构：
 * <pre>
 * { _id: patchId, serverType, status, buildId, contentSha256, createTime,
 *   sources: [{ fqcn, source }], classes: [{ fqcn, baselineSha256 }] }
 * </pre>
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class HotfixRepository {

    /** 补丁状态：已生效（对账补齐的对象） */
    public static final String STATUS_ACTIVE = "ACTIVE";
    /** 补丁状态：已撤销（对账清理的对象） */
    public static final String STATUS_REVERTED = "REVERTED";
    /** 补丁状态：待确认（基线指纹漂移，不自动重放） */
    public static final String STATUS_PENDING_CONFIRM = "PENDING_CONFIRM";

    private final MongoManagerComponent mongoManager;

    @Inject
    public HotfixRepository(MongoManagerComponent mongoManager) {
        this.mongoManager = mongoManager;
    }

    private MongoClient client() {
        return mongoManager.getClient(AccountConst.ACCOUNT_DB);
    }

    private String collection() {
        return HotfixRemoteConfig.repositoryCollection();
    }

    /**
     * 保存补丁（重复 patchId 覆盖）。
     *
     * @param patchId       补丁 id
     * @param serverType    目标服务类型
     * @param buildId       编译节点 build 指纹
     * @param contentSha256 源码内容指纹（重放时校验，防仓库被篡改）
     * @param sources       [{fqcn, source}]
     * @param classes       [{fqcn, baselineSha256}]
     */
    public void savePatch(String patchId, String serverType, String buildId, String contentSha256,
                          JsonArray sources, JsonArray classes) {
        JsonObject doc = new JsonObject()
                .put("_id", patchId)
                .put("serverType", serverType)
                .put("status", STATUS_ACTIVE)
                .put("buildId", buildId)
                .put("contentSha256", contentSha256)
                .put("createTime", System.currentTimeMillis())
                .put("sources", sources)
                .put("classes", classes);
        PmFuture.await(client().save(collection(), doc));
        log.info("热更补丁已入库: patchId={}, serverType={}, buildId={}, 类数={}",
                patchId, serverType, buildId, classes.size());
    }

    /** 查询补丁（不存在返回 null） */
    public JsonObject findPatch(String patchId) {
        return PmFuture.await(client().findOne(collection(), new JsonObject().put("_id", patchId), null));
    }

    /** 更新补丁状态 */
    public void updateStatus(String patchId, String status) {
        JsonObject query = new JsonObject().put("_id", patchId);
        JsonObject update = new JsonObject().put("$set", new JsonObject()
                .put("status", status)
                .put("statusTime", System.currentTimeMillis()));
        PmFuture.await(client().updateCollection(collection(), query, update));
        log.info("热更补丁状态更新: patchId={} -> {}", patchId, status);
    }

    /** 查询指定服务类型全部指定状态的补丁（对账循环用） */
    public List<JsonObject> findByStatus(String serverType, String status) {
        JsonObject query = new JsonObject().put("serverType", serverType).put("status", status);
        return PmFuture.await(client().find(collection(), query));
    }

    /** 查询全部指定状态的补丁（跨服务类型） */
    public List<JsonObject> findAllByStatus(String status) {
        return PmFuture.await(client().find(collection(), new JsonObject().put("status", status)));
    }

    /**
     * 人工确认后：用新基线 + 新 buildId 写回并恢复 ACTIVE。
     */
    public void confirmPatch(String patchId, String buildId, JsonArray classes) {
        JsonObject query = new JsonObject().put("_id", patchId);
        JsonObject set = new JsonObject()
                .put("status", STATUS_ACTIVE)
                .put("buildId", buildId)
                .put("classes", classes)
                .put("confirmTime", System.currentTimeMillis())
                .put("statusTime", System.currentTimeMillis());
        PmFuture.await(client().updateCollection(collection(), query, new JsonObject().put("$set", set)));
        log.info("热更补丁已确认恢复 ACTIVE: patchId={}, buildId={}", patchId, buildId);
    }

    /** 统计待确认补丁数（指标用） */
    public long countPendingConfirm() {
        JsonObject query = new JsonObject().put("status", STATUS_PENDING_CONFIRM);
        Long n = PmFuture.await(client().count(collection(), query));
        return n == null ? 0L : n;
    }

    /**
     * 从补丁文档提取 sources map（fqcn → source）。
     */
    public static java.util.Map<String, String> sourcesOf(JsonObject patch) {
        java.util.Map<String, String> sources = new java.util.LinkedHashMap<>();
        JsonArray arr = patch.getJsonArray("sources");
        if (arr == null) {
            return sources;
        }
        for (int i = 0; i < arr.size(); i++) {
            JsonObject s = arr.getJsonObject(i);
            sources.put(s.getString("fqcn"), s.getString("source"));
        }
        return sources;
    }
}
