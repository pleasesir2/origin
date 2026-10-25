package org.playmore.account.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.HotfixMetric;
import org.playmore.common.transport.discovery.ServerTypes;
import org.playmore.common.transport.discovery.ServiceInstance;
import org.playmore.common.transport.grpc.EtcdServiceRegistry;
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
import org.playmore.common.transport.proto.HotfixSource;
import org.playmore.common.transport.proto.RpcHotfixServiceClient;
import org.playmore.common.transport.proto.ServerType;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.hotfix.api.HotfixEngine;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * 热更补丁对账循环（account 侧）。
 * <p>
 * 「重启/扩容不回退」的落地机制：watch etcd 节点上线 + 定时全量对账，
 * 缺失走与正常推送完全相同的 {@code Compile → 指纹校验 → Apply} 链路补齐；
 * 多余（已 REVERTED 但仍在节点上）调 Revert 清除；基线指纹不一致则标记
 * {@link HotfixRepository#STATUS_PENDING_CONFIRM} 不自动重放。
 * <p>
 * 节点侧零改动、零反向依赖。
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class HotfixReconciler {

    private static final long CALL_TIMEOUT_SECONDS = 60;

    /** 对账覆盖的远程服务类型（account 自身由 HotfixReplayComponent 处理） */
    private static final List<ServerType> REMOTE_TYPES = List.of(
            ServerType.GAME, ServerType.GATEWAY, ServerType.CHAT);

    /**
     * 对账专用虚拟线程执行器。
     * <p>
     * etcd watch 回调与 Vert.x 定时器回调都运行在 event-loop 上，而链路内部的
     * {@code PmFuture.await()} / {@code CompletableFuture.get()} 在 Vert.x 5 中禁止在
     * event-loop 调用（IllegalStateException: Cannot be called on a Vert.x event-loop thread）。
     * 因此两个入口只负责提交任务，实际对账在本执行器上阻塞执行；
     * 单串行执行器同时保证多次对账不重叠（与定时全量对账语义一致）。
     */
    private final ExecutorService reconcileExecutor = Executors.newSingleThreadExecutor(
            Thread.ofVirtual().name("hotfix-reconcile-", 0).factory());

    private final RpcHotfixServiceClient hotfixClient;
    private final HotfixRepository repository;
    private final GrpcTransportLauncher transportLauncher;

    @Inject
    public HotfixReconciler(RpcHotfixServiceClient hotfixClient,
                             HotfixRepository repository,
                             TransportLauncherHolder launcherHolder) {
        this.hotfixClient = hotfixClient;
        this.repository = repository;
        this.transportLauncher = launcherHolder.launcher();
    }

    /**
     * Guice 注入桥：AccountModule 绑定 {@link GrpcTransportLauncher} 实例。
     */
    public record TransportLauncherHolder(GrpcTransportLauncher launcher) {
    }

    /**
     * 启动 etcd watch（各远程服务类型节点上线时触发增量对账）。
     */
    public void startWatch() {
        EtcdServiceRegistry registry = transportLauncher.getRegistry();
        for (ServerType type : REMOTE_TYPES) {
            String typeName = ServerTypes.toEtcdName(type);
            registry.watch(typeName, new EtcdServiceRegistry.NodeChangeListener() {
                @Override
                public void onNodeAdded(ServiceInstance instance) {
                    log.info("热更对账：感知节点上线 serverType={}, serverId={}",
                            typeName, instance.getServerId());
                    // watch 回调运行在 event-loop 上，不可阻塞，提交到对账执行器
//                    reconcileExecutor.execute(() -> {
//                        try {
//                            reconcileNode(type, instance.getServerId());
//                        } catch (Exception e) {
//                            log.warn("热更对账（上线触发）失败: serverType={}, serverId={}",
//                                    typeName, instance.getServerId(), e);
//                        }
//                    });
                }

                @Override
                public void onNodeRemoved(NodeKey nodeKey) {
                    // 节点下线无需动作
                }
            });
            log.info("热更对账 etcd watch 已启动: serverType={}", typeName);
        }
    }

    /**
     * 全量对账（异步提交）：定时入口运行在 event-loop 上，不可阻塞，
     * 实际对账提交到对账专用执行器执行。
     */
    public void reconcileAll() {
        reconcileExecutor.execute(this::doReconcileAll);
    }

    private void doReconcileAll() {
        log.debug("热更全量对账开始");
        for (ServerType type : REMOTE_TYPES) {
            try {
                reconcileType(type);
            } catch (Exception e) {
                log.warn("热更全量对账失败: serverType={}", ServerTypes.toEtcdName(type), e);
            }
        }
        try {
            MetricsManager.gauge(HotfixMetric.PENDING_CONFIRM,
                    repository, r -> (double) r.countPendingConfirm());
        } catch (Exception ignored) {
            // gauge 重复注册可忽略
        }
        log.debug("热更全量对账结束");
    }

    private void reconcileType(ServerType type) {
        String typeName = ServerTypes.toEtcdName(type);
        Map<Integer, HotfixQueryResponse> nodes = queryAllNodes(type);
        if (nodes.isEmpty()) {
            return;
        }

        List<JsonObject> active = repository.findByStatus(typeName, HotfixRepository.STATUS_ACTIVE);
        List<JsonObject> reverted = repository.findByStatus(typeName, HotfixRepository.STATUS_REVERTED);

        for (Map.Entry<Integer, HotfixQueryResponse> entry : nodes.entrySet()) {
            int serverId = entry.getKey();
            HotfixQueryResponse query = entry.getValue();
            if (query.getCode() != 0) {
                continue;
            }
            Set<String> activeOnNode = new HashSet<>(query.getActivePatchIdsList());

            // 缺失 → 补齐
            for (JsonObject patch : active) {
                String patchId = patch.getString("_id");
                if (!activeOnNode.contains(patchId)) {
                    applyMissing(type, serverId, patch);
                }
            }
            // 多余（已撤销仍在）→ 清除
            for (JsonObject patch : reverted) {
                String patchId = patch.getString("_id");
                if (activeOnNode.contains(patchId)) {
                    revertExtra(type, serverId, patchId);
                }
            }
        }
    }

    /** 单节点对账（上线事件触发） */
    private void reconcileNode(ServerType type, int serverId) {
        String typeName = ServerTypes.toEtcdName(type);
        HotfixQueryResponse query = queryNode(type, serverId);
        if (query == null || query.getCode() != 0) {
            return;
        }
        Set<String> activeOnNode = new HashSet<>(query.getActivePatchIdsList());
        for (JsonObject patch : repository.findByStatus(typeName, HotfixRepository.STATUS_ACTIVE)) {
            String patchId = patch.getString("_id");
            if (!activeOnNode.contains(patchId)) {
                applyMissing(type, serverId, patch);
            }
        }
        for (JsonObject patch : repository.findByStatus(typeName, HotfixRepository.STATUS_REVERTED)) {
            String patchId = patch.getString("_id");
            if (activeOnNode.contains(patchId)) {
                revertExtra(type, serverId, patchId);
            }
        }
    }

    /**
     * 补齐缺失补丁：在该节点本地 Compile(源码) → Apply。
     * 基线不一致 → PENDING_CONFIRM。
     */
    private void applyMissing(ServerType type, int serverId, JsonObject patch) {
        String patchId = patch.getString("_id");
        Map<String, String> sources = HotfixRepository.sourcesOf(patch);
        if (sources.isEmpty()) {
            log.warn("对账跳过（无源码）: patchId={}, serverId={}", patchId, serverId);
            return;
        }

        // 1. 在目标节点本地编译（新 classpath）
        HotfixCompileRequest compileReq = HotfixCompileRequest.newBuilder()
                .addAllSources(sources.entrySet().stream()
                        .map(e -> HotfixSource.newBuilder().setFqcn(e.getKey()).setSource(e.getValue()).build())
                        .toList())
                .setRouteMeta(RpcRoutes.direct(type, serverId).toProto())
                .build();
        HotfixCompileResponse compileResp;
        try {
            compileResp = PmFuture.await(hotfixClient.compile(compileReq)
                    .timeout(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } catch (Exception e) {
            log.warn("对账 Compile 失败: patchId={}, serverId={}, err={}", patchId, serverId, e.toString());
            MetricsManager.increment(HotfixMetric.RECONCILE, "action", "skip");
            return;
        }
        if (compileResp.getCode() != 0) {
            // 编不过 → 补丁已过期，转待确认
            log.warn("对账编译失败（补丁可能已过期）: patchId={}, serverId={}, diagnostics={}",
                    patchId, serverId, compileResp.getDiagnostics());
            repository.updateStatus(patchId, HotfixRepository.STATUS_PENDING_CONFIRM);
            MetricsManager.increment(HotfixMetric.RECONCILE, "action", "pending_confirm");
            return;
        }

        // 2. 与仓库基线比对：任一 fqcn 不一致 → PENDING_CONFIRM（新 build 已改动该类）
        if (baselineDrifted(patch, compileResp.getArtifactsList())) {
            log.warn("对账基线漂移，标记 PENDING_CONFIRM: patchId={}, serverId={}", patchId, serverId);
            repository.updateStatus(patchId, HotfixRepository.STATUS_PENDING_CONFIRM);
            MetricsManager.increment(HotfixMetric.RECONCILE, "action", "pending_confirm");
            return;
        }

        // 3. Apply（使用编译节点产出的字节码，expectBuildId=该节点当前 build）
        HotfixApplyRequest applyReq = HotfixApplyRequest.newBuilder()
                .setPatchId(patchId)
                .setExpectBuildId(compileResp.getBuildId())
                .addAllArtifacts(compileResp.getArtifactsList())
                .setDryRun(false)
                .setRouteMeta(RpcRoutes.direct(type, serverId).toProto())
                .build();
        try {
            HotfixApplyResponse applyResp = PmFuture.await(hotfixClient.apply(applyReq)
                    .timeout(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            if (applyResp.getCode() == 0) {
                log.info("对账补齐成功: patchId={}, serverId={}", patchId, serverId);
                MetricsManager.increment(HotfixMetric.RECONCILE, "action", "apply");
            } else {
                log.warn("对账 Apply 失败: patchId={}, serverId={}, msg={}",
                        patchId, serverId, applyResp.getMessage());
                MetricsManager.increment(HotfixMetric.RECONCILE, "action", "skip");
            }
        } catch (Exception e) {
            log.warn("对账 Apply 异常: patchId={}, serverId={}", patchId, serverId, e);
            MetricsManager.increment(HotfixMetric.RECONCILE, "action", "skip");
        }
    }

    private void revertExtra(ServerType type, int serverId, String patchId) {
        HotfixRevertRequest req = HotfixRevertRequest.newBuilder()
                .setPatchId(patchId)
                .setRouteMeta(RpcRoutes.direct(type, serverId).toProto())
                .build();
        try {
            HotfixApplyResponse resp = PmFuture.await(hotfixClient.revert(req)
                    .timeout(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            log.info("对账清除残留补丁: patchId={}, serverId={}, code={}", patchId, serverId, resp.getCode());
            MetricsManager.increment(HotfixMetric.RECONCILE, "action", "revert");
        } catch (Exception e) {
            log.warn("对账 Revert 失败: patchId={}, serverId={}", patchId, serverId, e);
        }
    }

    /**
     * 仓库记录的基线与编译节点重算基线是否漂移。
     * 编译节点产物里的 baselineSha256 就是该节点 jar 的当前原始指纹。
     */
    private static boolean baselineDrifted(JsonObject patch, List<HotfixArtifact> artifacts) {
        JsonArray classes = patch.getJsonArray("classes");
        if (classes == null) {
            return false;
        }
        Map<String, String> expected = new java.util.HashMap<>();
        for (int i = 0; i < classes.size(); i++) {
            JsonObject c = classes.getJsonObject(i);
            expected.put(c.getString("fqcn"), c.getString("baselineSha256", ""));
        }
        for (HotfixArtifact a : artifacts) {
            String expect = expected.get(a.getFqcn());
            if (expect == null) {
                continue; // 内部类等额外产物忽略
            }
            if (a.getBaselineMissing()) {
                // 仓库有基线但节点 jar 已无此类 → 漂移
                if (!expect.isBlank()) {
                    return true;
                }
            } else if (!expect.equals(a.getBaselineSha256())) {
                return true;
            }
        }
        return false;
    }

    private Map<Integer, HotfixQueryResponse> queryAllNodes(ServerType type) {
        HotfixQueryRequest routed = HotfixQueryRequest.newBuilder()
                .setRouteMeta(RpcRoutes.all(type).toProto())
                .build();
        try {
            return PmFuture.await(RpcFanOut.call(hotfixClient::query, routed, CALL_TIMEOUT_SECONDS,
                            error -> HotfixQueryResponse.newBuilder().setCode(-1).setBuildId("").build())
                    .timeout(CALL_TIMEOUT_SECONDS + 5, TimeUnit.SECONDS));
        } catch (Exception e) {
            log.warn("对账 Query 全量失败: serverType={}", ServerTypes.toEtcdName(type), e);
            return Map.of();
        }
    }

    private HotfixQueryResponse queryNode(ServerType type, int serverId) {
        HotfixQueryRequest req = HotfixQueryRequest.newBuilder()
                .setRouteMeta(RpcRoutes.direct(type, serverId).toProto())
                .build();
        try {
            return PmFuture.await(hotfixClient.query(req).timeout(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } catch (Exception e) {
            log.warn("对账 Query 单节点失败: serverType={}, serverId={}",
                    ServerTypes.toEtcdName(type), serverId, e);
            return null;
        }
    }

    /**
     * account 自身补丁重放（两阶段由 HotfixReplayComponent 调用）。
     *
     * @param subclassOnly true=只处理需要子类降级的（晚装）；false=全部尝试（早装，结构变更失败留给晚装）
     */
    public void replayLocal(boolean subclassOnly) {
        if (!HotfixEngine.available()) {
            return;
        }
        List<JsonObject> active = repository.findByStatus("account", HotfixRepository.STATUS_ACTIVE);
        for (JsonObject patch : active) {
            String patchId = patch.getString("_id");
            if (HotfixEngine.listActivePatchIds().contains(patchId)) {
                continue;
            }
            Map<String, String> sources = HotfixRepository.sourcesOf(patch);
            if (sources.isEmpty()) {
                continue;
            }
            HotfixEngine.CompileResult compile = HotfixEngine.compile(sources);
            if (!compile.success()) {
                log.warn("account 重放编译失败，标记 PENDING_CONFIRM: patchId={}", patchId);
                repository.updateStatus(patchId, HotfixRepository.STATUS_PENDING_CONFIRM);
                continue;
            }
            if (baselineDrifted(patch, toProtoArtifacts(compile.artifacts()))) {
                log.warn("account 重放基线漂移，标记 PENDING_CONFIRM: patchId={}", patchId);
                repository.updateStatus(patchId, HotfixRepository.STATUS_PENDING_CONFIRM);
                continue;
            }
            // 早装阶段：只登记 retransform；若结果含 SUBCLASS 且 subclassOnly=false 则跳过留给晚装
            HotfixEngine.ApplyResult apply = HotfixEngine.apply(
                    patchId, compile.artifacts(), compile.buildId(), false);
            boolean hasSubclass = apply.results().stream()
                    .anyMatch(r -> r.mode() == HotfixEngine.ApplyMode.SUBCLASS);
            if (!subclassOnly && hasSubclass) {
                // 早装时子类降级可能因 AppContext 未就绪失败；标记留给晚装再试
                log.info("account 早装遇到子类降级类，留给 postStart 晚装: patchId={}", patchId);
            }
            log.info("account 重放完成: patchId={}, success={}, subclassOnly={}",
                    patchId, apply.success(), subclassOnly);
        }
    }

    private static List<HotfixArtifact> toProtoArtifacts(List<HotfixEngine.Artifact> artifacts) {
        return artifacts.stream().map(a -> HotfixArtifact.newBuilder()
                .setFqcn(a.fqcn())
                .setBytecode(com.google.protobuf.ByteString.copyFrom(a.bytecode()))
                .setBaselineSha256(a.baselineSha256() == null ? "" : a.baselineSha256())
                .setBaselineMissing(a.baselineMissing())
                .build()).toList();
    }
}
