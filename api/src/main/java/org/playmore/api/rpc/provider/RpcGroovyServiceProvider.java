package org.playmore.api.rpc.provider;

import io.vertx.core.Future;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.event.impl.GroovyEvent;
import org.playmore.common.transport.proto.GroovyExecuteRequest;
import org.playmore.common.transport.proto.GroovyExecuteResponse;

/**
 * {@code RpcGroovyService} 的 Provider 端实现 —— 透传 gRPC 请求到 DoGroovyActor（EventBus 直传 proto，零转换）。
 * <p>
 * {@code RpcGroovyService} 的方法全为 {@code dispatch = none}，没有生成的 Provider 骨架，
 * 因此本类直接 {@code implements} 契约接口，并在 {@code playmore.rpc} 的
 * {@code provider.impl} 中声明 FQCN；启动期由 {@code ProviderFutureProxyFactory} 校验并绑定。
 * <p>
 * 应答契约：code=0 成功且 result 为脚本返回值, code=-1 失败且 message 为原因。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class RpcGroovyServiceProvider implements org.playmore.common.transport.proto.RpcGroovyService {

    @Inject
    public RpcGroovyServiceProvider() {
    }

    @Override
    public Future<GroovyExecuteResponse> executeGroovy(GroovyExecuteRequest request) {
        if (request.getGroovyPath().isBlank() && request.getScriptContent().isBlank()) {
            return Future.succeededFuture(GroovyExecuteResponse.newBuilder()
                    .setCode(-1).setMessage("参数错误: groovyPath 与 scriptContent 不能同时为空").build());
        }
        return VertxUtil.<Object>futureRequestEvent(
                        GroovyEvent.EXECUTE_GROOVY_SCRIPTS, request)
                .map(body -> {
                    // EventBus 归并分发约定：被调方抛异常时 reply body 为 Throwable
                    if (body instanceof GroovyExecuteResponse resp) {
                        return resp;
                    }
                    String reason = body instanceof Throwable t
                            ? (t.getMessage() != null ? t.getMessage() : t.getClass().getName())
                            : (body == null ? "DoGroovyActor 空响应" : "未知应答类型: " + body.getClass().getName());
                    return GroovyExecuteResponse.newBuilder().setCode(-1).setMessage(reason).build();
                })
                .otherwise(err -> GroovyExecuteResponse.newBuilder()
                        .setCode(-1).setMessage("执行失败: " + err.getMessage()).build());
    }
}
