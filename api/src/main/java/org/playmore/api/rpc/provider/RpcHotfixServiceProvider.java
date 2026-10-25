package org.playmore.api.rpc.provider;

import io.vertx.core.Future;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.event.impl.HotfixEvent;
import org.playmore.common.transport.proto.HotfixApplyRequest;
import org.playmore.common.transport.proto.HotfixApplyResponse;
import org.playmore.common.transport.proto.HotfixCompileRequest;
import org.playmore.common.transport.proto.HotfixCompileResponse;
import org.playmore.common.transport.proto.HotfixQueryRequest;
import org.playmore.common.transport.proto.HotfixQueryResponse;
import org.playmore.common.transport.proto.HotfixRevertRequest;
import org.playmore.common.transport.proto.RpcHotfixService;

/**
 * {@code RpcHotfixService} 的 Provider 端实现 —— game / gateway / chat 共用（接口 1:N）。
 * <p>
 * {@code RpcHotfixService} 的方法全为 {@code dispatch = none}，没有生成的 Provider 骨架，
 * 因此本类直接 {@code implements} 契约接口，并在 {@code playmore.rpc} 的
 * {@code provider.impl} 中声明 FQCN；启动期由 {@code ProviderFutureProxyFactory} 校验并绑定。
 * <p>
 * <b>线程模型（关键）</b>：gRPC provider 回调运行在 Vert.x <b>event-loop</b> 线程上，
 * 禁止阻塞等待（编译可能数秒）。本实现收到请求后立即通过 {@code futureRequestEvent}
 * 异步转发到 {@code HotfixActor}（WORKER 部署），返回未完成的 {@link Future} ——
 * 代理（{@code ProviderFutureProxyFactory}）在 Future 完成时回包，业务不写回包代码。
 * <p>
 * <b>零转换</b>：EventBus 载荷直传 gRPC proto 消息（{@code InJvmMessageCodec} 零拷贝），
 * 本类不再做任何 JSON / Base64 编解码；失败/超时统一映射为 {@code code = -1} 的响应
 * （不 fail 调用本身），逐类失败明细在 {@code results} 中回传。
 *
 * @author playmore
 */
@Log4j2
public class RpcHotfixServiceProvider implements RpcHotfixService {

    @Override
    public Future<HotfixCompileResponse> compile(HotfixCompileRequest request) {
        if (request.getSourcesCount() == 0) {
            return Future.succeededFuture(HotfixCompileResponse.newBuilder()
                    .setCode(-1).setMessage("参数错误: 缺少 sources").build());
        }
        return VertxUtil.<Object>futureRequestEvent(HotfixEvent.COMPILE, request)
                .map(body -> {
                    if (body instanceof HotfixCompileResponse resp) {
                        return resp;
                    }
                    return HotfixCompileResponse.newBuilder()
                            .setCode(-1).setMessage("Compile 执行异常: " + describe(body)).build();
                })
                .otherwise(error -> {
                    log.error("热更 Compile 调度失败: {}", error.toString());
                    return HotfixCompileResponse.newBuilder()
                            .setCode(-1).setMessage("Compile 调度失败: " + error.getMessage()).build();
                });
    }

    @Override
    public Future<HotfixApplyResponse> apply(HotfixApplyRequest request) {
        if (request.getPatchId().isBlank() || request.getArtifactsCount() == 0) {
            return Future.succeededFuture(HotfixApplyResponse.newBuilder()
                    .setCode(-1).setMessage("参数错误: 缺少 patchId 或 artifacts").build());
        }
        return doApplyLike(HotfixEvent.APPLY, request, "Apply");
    }

    @Override
    public Future<HotfixApplyResponse> revert(HotfixRevertRequest request) {
        if (request.getPatchId().isBlank()) {
            return Future.succeededFuture(HotfixApplyResponse.newBuilder()
                    .setCode(-1).setMessage("参数错误: 缺少 patchId").build());
        }
        return doApplyLike(HotfixEvent.REVERT, request, "Revert");
    }

    @Override
    public Future<HotfixQueryResponse> query(HotfixQueryRequest request) {
        return VertxUtil.<Object>futureRequestEvent(HotfixEvent.QUERY, request)
                .map(body -> {
                    if (body instanceof HotfixQueryResponse resp) {
                        return resp;
                    }
                    return HotfixQueryResponse.newBuilder()
                            .setCode(-1).setBuildId("").build();
                })
                .otherwise(error -> {
                    log.error("热更 Query 调度失败: {}", error.toString());
                    return HotfixQueryResponse.newBuilder()
                            .setCode(-1).setBuildId("").build();
                });
    }

    // ======================== 内部 ========================

    /** Apply / Revert 共用：proto 直传 HotfixActor，应答原样透传 */
    private Future<HotfixApplyResponse> doApplyLike(HotfixEvent event, com.google.protobuf.MessageLite request, String action) {
        return VertxUtil.<Object>futureRequestEvent(event, request)
                .map(body -> {
                    if (body instanceof HotfixApplyResponse resp) {
                        return resp;
                    }
                    return HotfixApplyResponse.newBuilder()
                            .setCode(-1).setMessage(action + " 执行异常: " + describe(body)).build();
                })
                .otherwise(error -> {
                    log.error("热更 {} 调度失败: {}", action, error.toString());
                    return HotfixApplyResponse.newBuilder()
                            .setCode(-1).setMessage(action + " 调度失败: " + error.getMessage()).build();
                });
    }

    /** 非预期应答描述（EventBus 归并分发约定：被调方抛异常时 reply body 为 Throwable） */
    private static String describe(Object body) {
        if (body == null) {
            return "空响应";
        }
        if (body instanceof Throwable t) {
            return t.getMessage() != null ? t.getMessage() : t.getClass().getName();
        }
        return "未知应答类型: " + body.getClass().getName();
    }
}
