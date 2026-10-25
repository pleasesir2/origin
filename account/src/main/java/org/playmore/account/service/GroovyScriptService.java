package org.playmore.account.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonObject;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.transport.discovery.ServerTypes;
import org.playmore.common.transport.grpc.proxy.RpcFanOut;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.GroovyExecuteRequest;
import org.playmore.common.transport.proto.GroovyExecuteResponse;
import org.playmore.common.transport.proto.RpcGroovyServiceClient;
import org.playmore.common.transport.proto.ServerType;

import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * 远程 Groovy 脚本执行服务。
 * <p>
 * 接收 HTTP 请求中的脚本参数，通过 {@code RpcGroovyService.ExecuteGroovy} RPC
 * 转发到目标服务（game / chat）的 {@code DoGroovyActor} 执行，返回执行结果。
 * <p>
 * 路由语义（见 {@code docs/refactor/38-unified-routing-plan.md}）：
 * <ul>
 *   <li>{@code scope=one + serverId} → 定向指定节点执行</li>
 *   <li>{@code scope=one（无 serverId）} → 该类型内负载均衡选一台执行</li>
 *   <li>{@code scope=all} → 该类型所有节点各执行一次，逐台聚合结果</li>
 * </ul>
 * 脚本双模式：{@code scriptContent} 非空走远程源码编译，否则走 {@code groovyPath} 本地文件加载。
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class GroovyScriptService {

    /**
     * 分发范围：仅一台（定向或负载均衡）
     */
    public static final String SCOPE_ONE = "one";

    /**
     * 分发范围：该类型全部节点
     */
    public static final String SCOPE_ALL = "all";

    /**
     * 单节点结果等待上限（秒）。Provider 侧 EventBus 默认 sendTimeout 30s 会先触发
     */
    private static final long CALL_TIMEOUT_SECONDS = 30;

    private final RpcGroovyServiceClient groovyService;

    @Inject
    public GroovyScriptService(RpcGroovyServiceClient groovyService) {
        this.groovyService = groovyService;
    }

    /**
     * 远程执行 Groovy 脚本
     *
     * @param serverType    目标服务类型字符串（如 "game" / "chat"，大小写不敏感；在 HTTP 边界解析为 {@link ServerType} 枚举）
     * @param scope         分发范围（{@link #SCOPE_ONE} / {@link #SCOPE_ALL}）
     * @param serverId      目标节点 serverId（仅 scope=one 定向时使用，可为 null → 负载均衡）
     * @param groovyPath    脚本路径/名称（本地模式，可为 null）
     * @param scriptContent 脚本源码内容（远程模式，可为 null）
     * @param methodName    执行的方法名
     * @param inputs        方法入参（空格分隔）
     * @return HTTP 友好的 JSON 结果（scope=one 为单节点结构，scope=all 含逐节点 results）
     */
    public JsonObject executeScript(String serverType, String scope, Integer serverId,
                                    String groovyPath, String scriptContent, String methodName, String inputs) {
        // 字符串仅存在于 HTTP 边界：进入 RPC 体系前解析为 proto 枚举，非法值直接返回错误
        ServerType type;
        try {
            type = ServerTypes.fromConfig(serverType);
        } catch (IllegalArgumentException e) {
            log.warn("Groovy 脚本请求 serverType 非法: serverType={}", serverType);
            return new JsonObject()
                    .put("code", -1)
                    .put("serverType", serverType)
                    .put("message", "serverType 非法: " + serverType + "，合法值: " + ServerTypes.validValues());
        }

        GroovyExecuteRequest request = GroovyExecuteRequest.newBuilder()
                .setScriptContent(scriptContent == null ? "" : scriptContent)
                .setGroovyPath(groovyPath == null ? "" : groovyPath)
                .setMethodName(methodName)
                .setInputs(inputs == null ? "" : inputs)
                .build();

        boolean remoteMode = scriptContent != null && !scriptContent.isBlank();
        log.info("远程执行 Groovy 脚本: serverType={}, scope={}, serverId={}, mode={}, groovyPath={}, methodName={}",
                type, scope, serverId, remoteMode ? "远程源码" : "本地文件", groovyPath, methodName);

        if (SCOPE_ALL.equals(scope)) {
            return fanOutToAllNodes(type, request);
        }

        // scope=one：serverId 定向 / 无 serverId 由配置的负载均衡选择
        request = request.toBuilder()
                .setRouteMeta((serverId != null
                        ? RpcRoutes.direct(type, serverId)
                        : RpcRoutes.any(type)).toProto())
                .build();
        GroovyExecuteResponse response;
        try {
            // Future 契约：虚拟线程中 park 等待，不占用 OS 线程
            response = PmFuture.await(groovyService.executeGroovy(request)
                    .timeout(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } catch (Exception error) {
            // Vert.x await() 抛 CompletionException/ExecutionException，解包后日志与回包展示真实失败原因
            Throwable cause = error;
            while ((cause instanceof CompletionException || cause instanceof ExecutionException)
                    && cause.getCause() != null) {
                cause = cause.getCause();
            }
            log.error("Groovy 脚本单节点执行异常: serverType={}, serverId={}", type, serverId, cause);
            return new JsonObject()
                    .put("code", -1)
                    .put("serverType", ServerTypes.toEtcdName(type))
                    .put("scope", SCOPE_ONE)
                    .put("message", cause.getMessage() == null ? cause.toString() : cause.getMessage());
        }

        JsonObject resp = nodeResultToJson(response)
                .put("serverType", ServerTypes.toEtcdName(type))
                .put("scope", SCOPE_ONE);
        if (serverId != null) {
            resp.put("serverId", serverId);
        }
        log.info("Groovy 脚本执行完成: serverType={}, serverId={}, code={}", type, serverId, response.getCode());
        return resp;
    }

    /**
     * fan-out 到该类型全部节点并聚合逐台结果。
     * <p>
     * 必须用 {@code await} 等待而非 {@code CompletableFuture.get()}：本方法跑在
     * {@code AccountHttpActor} 的虚拟线程上下文里，只有 await 会交还 Vert.x 上下文的调度名额，
     * 逐节点 gRPC 响应回调（投递到同一上下文）才有机会执行（见 {@link RpcFanOut#call}）。
     */
    private JsonObject fanOutToAllNodes(ServerType serverType, GroovyExecuteRequest request) {
        try {
            GroovyExecuteRequest routed = request.toBuilder()
                    .setRouteMeta(RpcRoutes.all(serverType).toProto())
                    .build();
            Map<Integer, GroovyExecuteResponse> results = PmFuture.await(RpcFanOut
                    .call(groovyService::executeGroovy, routed, CALL_TIMEOUT_SECONDS,
                            error -> GroovyExecuteResponse.newBuilder()
                                    .setCode(-1).setMessage(error.toString()).build())
                    .timeout(CALL_TIMEOUT_SECONDS + 5, TimeUnit.SECONDS));

            JsonObject nodeResults = new JsonObject();
            boolean allSuccess = true;
            for (Map.Entry<Integer, GroovyExecuteResponse> entry : results.entrySet()) {
                GroovyExecuteResponse nodeResp = entry.getValue();
                if (nodeResp.getCode() != 0) {
                    allSuccess = false;
                }
                nodeResults.put(String.valueOf(entry.getKey()), nodeResultToJson(nodeResp));
            }
            // 空结果不是成功：要么该类型无可用节点（etcd 未注册/目录为空），
            // 要么 fan-out 超时且无任何节点回报（见 RpcFanOut 超时 ERROR 日志）
            if (results.isEmpty()) {
                log.warn("Groovy 脚本全量执行未获得任何节点结果: serverType={}", serverType);
                return new JsonObject()
                        .put("code", -1)
                        .put("serverType", ServerTypes.toEtcdName(serverType))
                        .put("scope", SCOPE_ALL)
                        .put("nodeCount", 0)
                        .put("results", nodeResults)
                        .put("message", "无任何节点返回结果：请确认 " + ServerTypes.toEtcdName(serverType)
                                + " 节点已启动并注册到同一 etcd（同 namespace/group），或查看 account 日志中的 fan-out 超时/无可用节点记录");
            }
            log.info("Groovy 脚本全量执行完成: serverType={}, 节点数={}, allSuccess={}", serverType, results.size(), allSuccess);
            return new JsonObject()
                    .put("code", allSuccess ? 0 : -1)
                    .put("serverType", ServerTypes.toEtcdName(serverType))
                    .put("scope", SCOPE_ALL)
                    .put("nodeCount", results.size())
                    .put("results", nodeResults);
        } catch (Exception e) {
            log.error("Groovy 脚本全量执行异常: serverType={}", serverType, e);
            return new JsonObject()
                    .put("code", -1)
                    .put("serverType", ServerTypes.toEtcdName(serverType))
                    .put("scope", SCOPE_ALL)
                    .put("message", "全量执行异常: " + e.getMessage());
        }
    }

    private JsonObject nodeResultToJson(GroovyExecuteResponse response) {
        return new JsonObject()
                .put("code", response.getCode())
                .put("message", response.getMessage())
                .put("result", response.getResult());
    }
}
