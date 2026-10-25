package org.playmore.account.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.transport.discovery.ServerTypes;
import org.playmore.common.transport.grpc.GrpcTransportLauncher;
import org.playmore.common.transport.grpc.proxy.RpcFanOut;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.HotfixApplyRequest;
import org.playmore.common.transport.proto.HotfixApplyResponse;
import org.playmore.common.transport.proto.HotfixArtifact;
import org.playmore.common.transport.proto.HotfixCompileRequest;
import org.playmore.common.transport.proto.HotfixCompileResponse;
import org.playmore.common.transport.proto.HotfixQueryRequest;
import org.playmore.common.transport.proto.HotfixQueryResponse;
import org.playmore.common.transport.proto.HotfixRevertRequest;
import org.playmore.common.transport.proto.RpcHotfixServiceClient;
import org.playmore.common.transport.proto.ServerType;
import org.playmore.hotfix.api.HotfixEngine;
import org.playmore.hotfix.version.ClassFingerprint;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Java 热更编排服务（account）。
 * <p>
 * 流程（沿用 {@code GroovyScriptService} 的 {@code RpcRoutes.direct/any/all} + {@code RpcFanOut} 模式）：
 * <ol>
 *   <li><b>选编译节点</b>：{@code scope=one} 用指定 serverId，{@code scope=all} 用
 *       {@code RpcRoutes.any(type)} 选一台，进程内编译一次（Arthas mc 原理）</li>
 *   <li><b>预检</b>：{@code Apply(dry_run=true)} fan-out 到目标范围，校验各节点 build 指纹
 *       与基线指纹；任一节点 build 不一致 → 整体拒绝并明确列出被拒节点</li>
 *   <li><b>Apply</b>：{@code RpcFanOut} 并发下发，逐节点聚合结果</li>
 *   <li><b>入库</b>：源码 + 基线指纹 + buildId 写 MongoDB（重放数据源）</li>
 * </ol>
 * <p>
 * <b>目标为 account 时</b>：account 不是 gRPC Provider，直接调进程内 {@link HotfixEngine}，
 * 跳过 RPC，其余（指纹校验、入库）流程完全一致。
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class HotfixService {

    /** 单节点 RPC 等待上限（秒）。须小于 consumer 配置 timeout(65s) */
    private static final long CALL_TIMEOUT_SECONDS = 60;

    private final RpcHotfixServiceClient hotfixClient;
    private final HotfixRepository repository;

    @Inject
    public HotfixService(RpcHotfixServiceClient hotfixClient, HotfixRepository repository) {
        this.hotfixClient = hotfixClient;
        this.repository = repository;
    }

    // ======================== 推送（灰度 / 全量共用一条链路） ========================

    /**
     * 推送补丁：Compile → Apply(dry_run) 预检 → Apply → 入库。
     *
     * @param serverType 目标服务类型（game / gateway / chat / account）
     * @param scope      "one"（灰度单节点）/ "all"（全量）
     * @param serverId   目标节点（scope=one 定向时必填）
     * @param patchId    补丁 id（空则自动生成）
     * @param sources    fqcn → 源码
     * @return HTTP 友好的 JSON 结果
     */
    public JsonObject push(String serverType, String scope, Integer serverId,
                           String patchId, Map<String, String> sources) {
        ServerType type;
        try {
            type = ServerTypes.fromConfig(serverType);
        } catch (IllegalArgumentException e) {
            return error(serverType, "serverType 非法: " + serverType + "，合法值: " + ServerTypes.validValues());
        }
        if (sources == null || sources.isEmpty()) {
            return error(serverType, "补丁源码为空");
        }
        if (patchId == null || patchId.isBlank()) {
            patchId = "HF" + System.currentTimeMillis();
        }
        final String finalPatchId = patchId;

        // ===== 目标 = account：进程内直调，不走 RPC =====
        if (type == ServerType.ACCOUNT) {
            return pushLocal(finalPatchId, sources);
        }

        // ===== Step 1: 选一台节点编译（灰度=指定节点，全量=类型内任选一台） =====
        HotfixCompileRequest compileReq = HotfixCompileRequest.newBuilder()
                .addAllSources(sources.entrySet().stream()
                        .map(e -> org.playmore.common.transport.proto.HotfixSource.newBuilder()
                                .setFqcn(e.getKey()).setSource(e.getValue()).build())
                        .toList())
                .setRouteMeta((serverId != null ? RpcRoutes.direct(type, serverId) : RpcRoutes.any(type)).toProto())
                .build();
        HotfixCompileResponse compileResp;
        try {
            compileResp = PmFuture.await(hotfixClient.compile(compileReq)
                    .timeout(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } catch (Exception e) {
            return error(serverType, "Compile 调用异常: " + unwrap(e).getMessage());
        }
        if (compileResp.getCode() != 0) {
            return new JsonObject()
                    .put("code", -1)
                    .put("serverType", serverType)
                    .put("stage", "compile")
                    .put("message", compileResp.getMessage())
                    .put("diagnostics", compileResp.getDiagnostics());
        }
        String buildId = compileResp.getBuildId();
        int compileNode = compileResp.getServerId();
        log.info("热更补丁编译完成: patchId={}, serverType={}, 编译节点={}, buildId={}, 类数={}",
                finalPatchId, type, compileNode, buildId, compileResp.getArtifactsCount());

        // ===== Step 2: dry-run 预检（版本守卫：任一节点 build 不一致整体拒绝） =====
        HotfixApplyRequest.Builder applyBuilder = HotfixApplyRequest.newBuilder()
                .setPatchId(finalPatchId)
                .setExpectBuildId(buildId)
                .addAllArtifacts(compileResp.getArtifactsList());
        JsonObject dryRunResult = applyToScope(type, scope, serverId, applyBuilder.setDryRun(true).build());
        if (dryRunResult.getInteger("code") != 0) {
            return dryRunResult.copy()
                    .put("stage", "verify_reject")
                    .put("message", "预检失败（版本守卫拦截），未生效: " + dryRunResult.getString("message"));
        }

        // ===== Step 3: 正式 Apply =====
        JsonObject applyResult = applyToScope(type, scope, serverId, applyBuilder.setDryRun(false).build());
        if (applyResult.getInteger("code") != 0) {
            return applyResult.copy().put("stage", "apply");
        }

        // ===== Step 4: 入库（源码 + 基线指纹，重放数据源） =====
        try {
            JsonArray sourceDocs = new JsonArray();
            sources.forEach((fqcn, src) -> sourceDocs.add(new JsonObject().put("fqcn", fqcn).put("source", src)));
            JsonArray classDocs = new JsonArray();
            for (HotfixArtifact a : compileResp.getArtifactsList()) {
                classDocs.add(new JsonObject().put("fqcn", a.getFqcn()).put("baselineSha256", a.getBaselineSha256()));
            }
            repository.savePatch(finalPatchId, ServerTypes.toEtcdName(type), buildId,
                    contentSha256(sources), sourceDocs, classDocs);
        } catch (Exception e) {
            log.error("热更补丁入库失败（补丁已在节点生效，需人工核对）: patchId={}", finalPatchId, e);
            return applyResult.copy().put("stage", "persist")
                    .put("message", "补丁已生效但入库失败: " + e.getMessage());
        }

        return applyResult.copy()
                .put("patchId", finalPatchId)
                .put("buildId", buildId)
                .put("compileNode", compileNode)
                .put("message", "热更完成并已入库");
    }

    // ======================== 撤销 ========================

    /**
     * 一键撤销：fan-out Revert 到目标范围，各节点从登记表移除并恢复原始字节码。
     */
    public JsonObject revert(String serverType, String scope, Integer serverId, String patchId) {
        if (patchId == null || patchId.isBlank()) {
            return error(serverType, "缺少 patchId");
        }
        ServerType type;
        try {
            type = ServerTypes.fromConfig(serverType);
        } catch (IllegalArgumentException e) {
            return error(serverType, "serverType 非法: " + serverType);
        }

        if (type == ServerType.ACCOUNT) {
            HotfixEngine.ApplyResult result = HotfixEngine.revert(patchId);
            if (result.success()) {
                try {
                    repository.updateStatus(patchId, HotfixRepository.STATUS_REVERTED);
                } catch (Exception e) {
                    log.warn("撤销状态回写失败: patchId={}", patchId, e);
                }
            }
            return applyResultToJson(result, ServerType.ACCOUNT);
        }

        HotfixRevertRequest.Builder reqBuilder = HotfixRevertRequest.newBuilder().setPatchId(patchId);
        JsonObject result;
        if ("all".equals(scope)) {
            result = fanOutRevert(type, reqBuilder);
        } else {
            reqBuilder.setRouteMeta((serverId != null ? RpcRoutes.direct(type, serverId)
                    : RpcRoutes.any(type)).toProto());
            try {
                HotfixApplyResponse resp = PmFuture.await(hotfixClient.revert(reqBuilder.build())
                        .timeout(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS));
                result = applyResponseToJson(resp);
            } catch (Exception e) {
                return error(serverType, "Revert 调用异常: " + unwrap(e).getMessage());
            }
        }

        if (result.getInteger("code") == 0) {
            try {
                repository.updateStatus(patchId, HotfixRepository.STATUS_REVERTED);
            } catch (Exception e) {
                log.warn("撤销状态回写失败: patchId={}", patchId, e);
            }
        }
        return result;
    }

    // ======================== 确认 / 列表 ========================

    /**
     * 人工确认 PENDING_CONFIRM 补丁：重新 Compile → 更新基线 → 全量 Apply → 恢复 ACTIVE。
     */
    public JsonObject confirm(String patchId) {
        if (patchId == null || patchId.isBlank()) {
            return error("", "缺少 patchId");
        }
        JsonObject patch = repository.findPatch(patchId);
        if (patch == null) {
            return error("", "补丁不存在: " + patchId);
        }
        String serverType = patch.getString("serverType");
        Map<String, String> sources = HotfixRepository.sourcesOf(patch);
        // 用全量推送链路重新生效（会重算基线并覆盖入库）
        JsonObject result = push(serverType, "all", null, patchId, sources);
        if (result.getInteger("code") == 0) {
            try {
                JsonArray classDocs = new JsonArray();
                // push 成功后 Mongo 已是 ACTIVE；此处再显式 confirm 确保状态
                JsonObject refreshed = repository.findPatch(patchId);
                if (refreshed != null && refreshed.getJsonArray("classes") != null) {
                    classDocs = refreshed.getJsonArray("classes");
                }
                repository.confirmPatch(patchId, result.getString("buildId", ""), classDocs);
            } catch (Exception e) {
                log.warn("确认状态回写失败: patchId={}", patchId, e);
            }
        }
        return result.copy().put("stage", "confirm");
    }

    /**
     * 列出 Mongo 仓库中的补丁（可按 serverType / status 过滤）。
     */
    public JsonObject listPatches(String serverType, String status) {
        List<JsonObject> patches;
        if (status != null && !status.isBlank() && serverType != null && !serverType.isBlank()) {
            patches = repository.findByStatus(serverType, status);
        } else if (status != null && !status.isBlank()) {
            patches = repository.findAllByStatus(status);
        } else if (serverType != null && !serverType.isBlank()) {
            // 无 status：拉 ACTIVE + PENDING_CONFIRM + REVERTED
            patches = new java.util.ArrayList<>();
            patches.addAll(repository.findByStatus(serverType, HotfixRepository.STATUS_ACTIVE));
            patches.addAll(repository.findByStatus(serverType, HotfixRepository.STATUS_PENDING_CONFIRM));
            patches.addAll(repository.findByStatus(serverType, HotfixRepository.STATUS_REVERTED));
        } else {
            patches = new java.util.ArrayList<>();
            patches.addAll(repository.findAllByStatus(HotfixRepository.STATUS_ACTIVE));
            patches.addAll(repository.findAllByStatus(HotfixRepository.STATUS_PENDING_CONFIRM));
            patches.addAll(repository.findAllByStatus(HotfixRepository.STATUS_REVERTED));
        }
        JsonArray arr = new JsonArray();
        for (JsonObject p : patches) {
            // 列表不回传完整源码（体积大），只回传 fqcn 清单
            JsonArray classNames = new JsonArray();
            JsonArray sources = p.getJsonArray("sources");
            if (sources != null) {
                for (int i = 0; i < sources.size(); i++) {
                    classNames.add(sources.getJsonObject(i).getString("fqcn"));
                }
            }
            arr.add(new JsonObject()
                    .put("patchId", p.getString("_id"))
                    .put("serverType", p.getString("serverType"))
                    .put("status", p.getString("status"))
                    .put("buildId", p.getString("buildId"))
                    .put("createTime", p.getLong("createTime"))
                    .put("classes", classNames));
        }
        return new JsonObject().put("code", 0).put("patches", arr).put("count", arr.size());
    }

    // ======================== 查询 ========================

    /**
     * 查询该类型全部节点的 build 指纹与已生效补丁（节点列表 + 版本展示）。
     */
    public JsonObject queryNodes(String serverType) {
        ServerType type;
        try {
            type = ServerTypes.fromConfig(serverType);
        } catch (IllegalArgumentException e) {
            return error(serverType, "serverType 非法: " + serverType);
        }
        if (type == ServerType.ACCOUNT) {
            return new JsonObject()
                    .put("code", 0)
                    .put("serverType", "account")
                    .put("results", new JsonObject().put(String.valueOf(GrpcTransportLauncher.selfServerId()),
                            new JsonObject()
                                    .put("code", 0)
                                    .put("buildId", HotfixEngine.buildId())
                                    .put("activePatchIds", new JsonArray(
                                            List.copyOf(HotfixEngine.listActivePatchIds())))));
        }

        HotfixQueryRequest routed = HotfixQueryRequest.newBuilder()
                .setRouteMeta(RpcRoutes.all(type).toProto())
                .build();
        try {
            Map<Integer, HotfixQueryResponse> results = PmFuture.await(RpcFanOut
                    .call(hotfixClient::query, routed, CALL_TIMEOUT_SECONDS,
                            error -> HotfixQueryResponse.newBuilder().setCode(-1).setBuildId("").build())
                    .timeout(CALL_TIMEOUT_SECONDS + 5, TimeUnit.SECONDS));
            JsonObject nodeResults = new JsonObject();
            results.forEach((sid, resp) -> nodeResults.put(String.valueOf(sid), new JsonObject()
                    .put("code", resp.getCode())
                    .put("buildId", resp.getBuildId())
                    .put("activePatchIds", new JsonArray(resp.getActivePatchIdsList()))));
            JsonObject json = new JsonObject()
                    .put("code", results.isEmpty() ? -1 : 0)
                    .put("serverType", ServerTypes.toEtcdName(type))
                    .put("nodeCount", results.size())
                    .put("results", nodeResults);
            if (results.isEmpty()) {
                json.put("message", "未发现 " + ServerTypes.toEtcdName(type)
                        + " 在线节点：请确认目标服已启动，且与 account 注册到同一 etcd（同 namespace/group）；"
                        + "若节点在跑，可能是 fan-out 超时（见 account 日志）");
            }
            return json;
        } catch (Exception e) {
            return error(serverType, "Query 调用异常: " + unwrap(e).getMessage());
        }
    }

    // ======================== 内部：apply 分发 ========================

    /** 按 scope 分发 Apply（one=direct/any 单节点，all=fan-out 聚合） */
    private JsonObject applyToScope(ServerType type, String scope, Integer serverId, HotfixApplyRequest request) {
        if ("all".equals(scope)) {
            return fanOutApply(type, request);
        }
        HotfixApplyRequest routed = request.toBuilder()
                .setRouteMeta((serverId != null ? RpcRoutes.direct(type, serverId)
                        : RpcRoutes.any(type)).toProto())
                .build();
        try {
            HotfixApplyResponse resp = PmFuture.await(hotfixClient.apply(routed)
                    .timeout(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            return applyResponseToJson(resp);
        } catch (Exception e) {
            return error(ServerTypes.toEtcdName(type), "Apply 调用异常: " + unwrap(e).getMessage());
        }
    }

    private JsonObject fanOutApply(ServerType type, HotfixApplyRequest request) {
        HotfixApplyRequest routed = request.toBuilder()
                .setRouteMeta(RpcRoutes.all(type).toProto())
                .build();
        try {
            Map<Integer, HotfixApplyResponse> results = PmFuture.await(RpcFanOut
                    .call(hotfixClient::apply, routed, CALL_TIMEOUT_SECONDS,
                            error -> HotfixApplyResponse.newBuilder()
                                    .setCode(-1).setMessage(error.toString()).build())
                    .timeout(CALL_TIMEOUT_SECONDS + 5, TimeUnit.SECONDS));
            return aggregateApply(type, results);
        } catch (Exception e) {
            return error(ServerTypes.toEtcdName(type), "Apply 全量执行异常: " + unwrap(e).getMessage());
        }
    }

    private JsonObject fanOutRevert(ServerType type, HotfixRevertRequest.Builder reqBuilder) {
        HotfixRevertRequest routed = reqBuilder.setRouteMeta(RpcRoutes.all(type).toProto()).build();
        try {
            Map<Integer, HotfixApplyResponse> results = PmFuture.await(RpcFanOut
                    .call(hotfixClient::revert, routed, CALL_TIMEOUT_SECONDS,
                            error -> HotfixApplyResponse.newBuilder()
                                    .setCode(-1).setMessage(error.toString()).build())
                    .timeout(CALL_TIMEOUT_SECONDS + 5, TimeUnit.SECONDS));
            return aggregateApply(type, results);
        } catch (Exception e) {
            return error(ServerTypes.toEtcdName(type), "Revert 全量执行异常: " + unwrap(e).getMessage());
        }
    }

    /** 逐节点聚合：任一节点失败则整体 code=-1，并明确列出失败节点 */
    private JsonObject aggregateApply(ServerType type, Map<Integer, HotfixApplyResponse> results) {
        JsonObject nodeResults = new JsonObject();
        List<Integer> failedNodes = new ArrayList<>();
        for (Map.Entry<Integer, HotfixApplyResponse> entry : results.entrySet()) {
            HotfixApplyResponse nodeResp = entry.getValue();
            if (nodeResp.getCode() != 0) {
                failedNodes.add(entry.getKey());
            }
            nodeResults.put(String.valueOf(entry.getKey()), applyResponseToJson(nodeResp));
        }
        boolean allSuccess = failedNodes.isEmpty();
        // 空结果不是成功：无可用节点或 fan-out 超时（见 RpcFanOut 超时 ERROR 日志）
        if (results.isEmpty()) {
            allSuccess = false;
        }
        return new JsonObject()
                .put("code", allSuccess ? 0 : -1)
                .put("serverType", ServerTypes.toEtcdName(type))
                .put("scope", "all")
                .put("nodeCount", results.size())
                .put("failedNodes", new JsonArray(failedNodes))
                .put("message", results.isEmpty()
                        ? "无任何节点返回结果：请确认 " + ServerTypes.toEtcdName(type)
                                + " 节点已启动并注册到同一 etcd，或查看 account 日志中的 fan-out 超时记录"
                        : (allSuccess ? "全部节点成功" : "失败节点: " + failedNodes))
                .put("results", nodeResults);
    }

    // ======================== 内部：account 本地热更 ========================

    /**
     * account 自身热更（不走 RPC）：本地编译 + 指纹校验 + apply + 入库。
     * <p>
     * 注意（已知限制）：account 多节点部署时 HTTP 只打到其中一台，自身热更只对该台生效。
     */
    private JsonObject pushLocal(String patchId, Map<String, String> sources) {
        if (!HotfixEngine.available()) {
            return error("account", "本节点 HotfixAgent 未加载（hotfix.enabled=false 或 Attach 失败）");
        }
        HotfixEngine.CompileResult compileResult = HotfixEngine.compile(sources);
        if (!compileResult.success()) {
            return new JsonObject()
                    .put("code", -1)
                    .put("serverType", "account")
                    .put("stage", "compile")
                    .put("message", "编译失败")
                    .put("diagnostics", compileResult.diagnostics());
        }
        HotfixEngine.ApplyResult applyResult = HotfixEngine.apply(
                patchId, compileResult.artifacts(), compileResult.buildId(), false);
        if (applyResult.success()) {
            try {
                JsonArray sourceDocs = new JsonArray();
                sources.forEach((fqcn, src) -> sourceDocs.add(new JsonObject().put("fqcn", fqcn).put("source", src)));
                JsonArray classDocs = new JsonArray();
                compileResult.artifacts().forEach(a -> classDocs.add(
                        new JsonObject().put("fqcn", a.fqcn()).put("baselineSha256", a.baselineSha256())));
                repository.savePatch(patchId, "account", compileResult.buildId(),
                        contentSha256(sources), sourceDocs, classDocs);
            } catch (Exception e) {
                log.error("热更补丁入库失败（补丁已在本节点生效）: patchId={}", patchId, e);
            }
        }
        return applyResultToJson(applyResult, ServerType.ACCOUNT)
                .put("patchId", patchId)
                .put("buildId", compileResult.buildId());
    }

    // ======================== 编解码 / 工具 ========================

    private static JsonObject applyResultToJson(HotfixEngine.ApplyResult result, ServerType type) {
        JsonObject resp = new JsonObject()
                .put("code", result.success() ? 0 : -1)
                .put("serverType", ServerTypes.toEtcdName(type))
                .put("message", result.message())
                .put("buildId", result.buildId());
        JsonArray classResults = new JsonArray();
        result.results().forEach(r -> classResults.add(new JsonObject()
                .put("fqcn", r.fqcn()).put("mode", r.mode().name()).put("message", r.message())));
        return resp.put("classResults", classResults);
    }

    private static JsonObject applyResponseToJson(HotfixApplyResponse resp) {
        JsonObject json = new JsonObject()
                .put("code", resp.getCode())
                .put("message", resp.getMessage())
                .put("serverId", resp.getServerId())
                .put("buildId", resp.getBuildId());
        JsonArray classResults = new JsonArray();
        resp.getResultsList().forEach(r -> classResults.add(new JsonObject()
                .put("fqcn", r.getFqcn()).put("mode", r.getMode().name()).put("message", r.getMessage())));
        return json.put("classResults", classResults);
    }

    /** 补丁内容指纹：fqcn+source 拼接的 SHA-256（重放时校验，防仓库被篡改） */
    private static String contentSha256(Map<String, String> sources) {
        StringBuilder sb = new StringBuilder();
        sources.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(e ->
                sb.append(e.getKey()).append('{').append(e.getValue()).append('}'));
        return ClassFingerprint.sha256Bytes(sb.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static JsonObject error(String serverType, String message) {
        return new JsonObject().put("code", -1).put("serverType", serverType).put("message", message);
    }

    private static Throwable unwrap(Throwable error) {
        Throwable cause = error;
        while ((cause instanceof CompletionException || cause instanceof ExecutionException)
                && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }
}
