package org.playmore.api.verticle.hotfix;

import com.google.protobuf.ByteString;
import org.playmore.common.util.PmFuture;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.Subscribe;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.HotfixMetric;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.api.verticle.eventbus.event.impl.HotfixEvent;
import org.playmore.common.transport.grpc.GrpcTransportLauncher;
import org.playmore.common.transport.proto.HotfixApplyRequest;
import org.playmore.common.transport.proto.HotfixApplyResponse;
import org.playmore.common.transport.proto.HotfixClassResult;
import org.playmore.common.transport.proto.HotfixCompileRequest;
import org.playmore.common.transport.proto.HotfixCompileResponse;
import org.playmore.common.transport.proto.HotfixMode;
import org.playmore.common.transport.proto.HotfixQueryRequest;
import org.playmore.common.transport.proto.HotfixQueryResponse;
import org.playmore.common.transport.proto.HotfixRevertRequest;
import org.playmore.common.transport.proto.HotfixSource;
import org.playmore.hotfix.api.HotfixEngine;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Java 热更平台 Actor（虚拟线程部署，单实例，doc/54 D54-8）。
 * <p>
 * EventBus 载荷直接走 gRPC proto 消息（不可变对象，经 {@code InJvmMessageCodec} 零拷贝直传，
 * 无 JSON 序列化/反序列化与 Base64 开销），委托 {@link HotfixEngine} 执行。
 * 引擎内部有全局串行锁，本 Actor 单实例部署即可。
 * <p>
 * 订阅契约（入参/应答均为 {@code org.playmore.common.transport.proto} 生成类型）：
 * <ul>
 *   <li>COMPILE → {@link HotfixCompileRequest} / {@link HotfixCompileResponse}</li>
 *   <li>APPLY → {@link HotfixApplyRequest} / {@link HotfixApplyResponse}</li>
 *   <li>REVERT → {@link HotfixRevertRequest} / {@link HotfixApplyResponse}</li>
 *   <li>QUERY → {@link HotfixQueryRequest} / {@link HotfixQueryResponse}</li>
 * </ul>
 *
 * @author playmore
 */
@Log4j2
public class HotfixActor extends BaseVerticle {

    @Override
    public void start() throws Exception {
        // 必须先调 super.start()：注册归并入口 consumer（eventbusentry_hotfix_internal_event）等，
        // 否则 @Subscribe 方法的 EventBus 路由完全不生效（NO_HANDLERS）
        super.start();
    }

    /**
     * 进程内编译源码（Arthas mc 原理：classpath 天然正确）。
     */
    @Subscribe(hotfixEvent = HotfixEvent.COMPILE)
    public HotfixCompileResponse compile(HotfixCompileRequest req) {
        long start = System.currentTimeMillis();
        try {
            if (req.getSourcesCount() == 0) {
                return HotfixCompileResponse.newBuilder()
                        .setCode(-1).setMessage("参数错误: 缺少 sources").build();
            }
            Map<String, String> sources = new LinkedHashMap<>();
            for (HotfixSource s : req.getSourcesList()) {
                sources.put(s.getFqcn(), s.getSource());
            }

            HotfixEngine.CompileResult result = PmFuture.await(vertx.executeBlocking(() -> HotfixEngine.compile(sources), false));
            MetricsManager.timer(HotfixMetric.COMPILE_DURATION)
                    .record(java.time.Duration.ofMillis(System.currentTimeMillis() - start));
            if (!result.success()) {
                MetricsManager.increment(HotfixMetric.COMPILE_FAILED);
            }

            HotfixCompileResponse.Builder resp = HotfixCompileResponse.newBuilder()
                    .setCode(result.success() ? 0 : -1)
                    .setMessage(result.success() ? "" : "编译失败")
                    .setBuildId(result.buildId() == null ? "" : result.buildId())
                    .setServerId(GrpcTransportLauncher.selfServerId())
                    .setDiagnostics(result.diagnostics() == null ? "" : result.diagnostics());
            for (HotfixEngine.Artifact a : result.artifacts()) {
                resp.addArtifacts(toProtoArtifact(a));
            }
            return resp.build();
        } catch (Exception e) {
            log.error("热更编译异常", e);
            return HotfixCompileResponse.newBuilder()
                    .setCode(-1).setMessage("编译异常: " + e.getMessage()).build();
        }
    }

    /**
     * 应用补丁（版本守卫在引擎内：expectBuildId 不一致直接拒绝）。
     */
    @Subscribe(hotfixEvent = HotfixEvent.APPLY)
    public HotfixApplyResponse apply(HotfixApplyRequest req) {
        long start = System.currentTimeMillis();
        try {
            if (req.getPatchId().isBlank()) {
                return HotfixApplyResponse.newBuilder()
                        .setCode(-1).setMessage("参数错误: 缺少 patchId").build();
            }
            if (req.getArtifactsCount() == 0) {
                return HotfixApplyResponse.newBuilder()
                        .setCode(-1).setMessage("参数错误: 缺少 artifacts").build();
            }
            List<HotfixEngine.Artifact> artifacts = new ArrayList<>(req.getArtifactsCount());
            for (org.playmore.common.transport.proto.HotfixArtifact a : req.getArtifactsList()) {
                artifacts.add(new HotfixEngine.Artifact(
                        a.getFqcn(), a.getBytecode().toByteArray(),
                        a.getBaselineSha256(), a.getBaselineMissing()));
            }
            String expectBuildId = req.getExpectBuildId();

            HotfixEngine.ApplyResult result = HotfixEngine.apply(
                    req.getPatchId(), artifacts,
                    expectBuildId.isBlank() ? null : expectBuildId,
                    req.getDryRun());
            MetricsManager.timer(HotfixMetric.APPLY_DURATION)
                    .record(java.time.Duration.ofMillis(System.currentTimeMillis() - start));
            for (HotfixEngine.ClassResult r : result.results()) {
                MetricsManager.increment(HotfixMetric.CLASS_APPLY, "mode", r.mode().name().toLowerCase());
            }
            return toApplyResponse(result);
        } catch (Exception e) {
            log.error("热更 apply 异常", e);
            return HotfixApplyResponse.newBuilder()
                    .setCode(-1).setMessage("apply 异常: " + e.getMessage()).build();
        }
    }

    /**
     * 撤销补丁。
     */
    @Subscribe(hotfixEvent = HotfixEvent.REVERT)
    public HotfixApplyResponse revert(HotfixRevertRequest req) {
        long start = System.currentTimeMillis();
        try {
            if (req.getPatchId().isBlank()) {
                return HotfixApplyResponse.newBuilder()
                        .setCode(-1).setMessage("参数错误: 缺少 patchId").build();
            }
            HotfixEngine.ApplyResult result = HotfixEngine.revert(req.getPatchId());
            MetricsManager.timer(HotfixMetric.REVERT_DURATION)
                    .record(java.time.Duration.ofMillis(System.currentTimeMillis() - start));
            return toApplyResponse(result);
        } catch (Exception e) {
            log.error("热更 revert 异常", e);
            return HotfixApplyResponse.newBuilder()
                    .setCode(-1).setMessage("revert 异常: " + e.getMessage()).build();
        }
    }

    /**
     * 查询节点 build 指纹与已生效补丁。
     */
    @Subscribe(hotfixEvent = HotfixEvent.QUERY)
    public HotfixQueryResponse query(HotfixQueryRequest req) {
        try {
            HotfixQueryResponse.Builder resp = HotfixQueryResponse.newBuilder()
                    .setCode(0)
                    .setServerId(GrpcTransportLauncher.selfServerId())
                    .setBuildId(HotfixEngine.buildId())
                    .addAllActivePatchIds(List.copyOf(HotfixEngine.listActivePatchIds()));
            return resp.build();
        } catch (Exception e) {
            log.error("热更 query 异常", e);
            return HotfixQueryResponse.newBuilder()
                    .setCode(-1).setBuildId("").build();
        }
    }

    // ======================== 编解码（引擎 record ↔ proto） ========================

    private static org.playmore.common.transport.proto.HotfixArtifact toProtoArtifact(HotfixEngine.Artifact a) {
        return org.playmore.common.transport.proto.HotfixArtifact.newBuilder()
                .setFqcn(a.fqcn())
                .setBytecode(ByteString.copyFrom(a.bytecode()))
                .setBaselineSha256(a.baselineSha256() == null ? "" : a.baselineSha256())
                .setBaselineMissing(a.baselineMissing())
                .build();
    }

    private static HotfixApplyResponse toApplyResponse(HotfixEngine.ApplyResult result) {
        HotfixApplyResponse.Builder resp = HotfixApplyResponse.newBuilder()
                .setCode(result.success() ? 0 : -1)
                .setMessage(result.message() == null ? "" : result.message())
                .setServerId(GrpcTransportLauncher.selfServerId())
                .setBuildId(result.buildId() == null ? "" : result.buildId());
        for (HotfixEngine.ClassResult r : result.results()) {
            resp.addResults(HotfixClassResult.newBuilder()
                    .setFqcn(r.fqcn())
                    .setMode(toProtoMode(r.mode()))
                    .setMessage(r.message() == null ? "" : r.message())
                    .build());
        }
        return resp.build();
    }

    private static HotfixMode toProtoMode(HotfixEngine.ApplyMode mode) {
        return switch (mode.name()) {
            case "RETRANSFORM" -> HotfixMode.RETRANSFORM;
            case "SUBCLASS" -> HotfixMode.SUBCLASS;
            default -> HotfixMode.FAILED;
        };
    }
}
