package org.playmore.common.transport.grpc.proxy;

import com.google.protobuf.MessageLite;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * ALL 请求的逐节点结果聚合工具；路由意图必须已经写入请求 `route_meta`。
 */
public final class RpcFanOut {
    private static final Logger log = LogManager.getLogger(RpcFanOut.class);

    private RpcFanOut() {
    }

    /**
     * Future 风格调用（Vert.x Client 契约，{@code Future<Resp> method(Req)}）
     */
    @FunctionalInterface
    public interface FutureInvoker<Req, Resp> {
        Future<Resp> invoke(Req request);
    }

    /**
     * fan-out 聚合调用：配合 Vert.x Client 静态代理（{@link RpcCallRuntime}）使用
     * <p>
     * 聚合协议：代理在 invoke 内同步读取 {@link FanOutScope} 中的聚合器，
     * 逐节点回报结果/错误，全部落定后完成聚合。
     * <p>
     * 返回 Vert.x {@link Future}：调用方几乎都在 {@code ThreadingModel.VIRTUAL_THREAD}
     * 上下文里等结果，这类上下文由 {@code TaskQueue} 串行调度。VertxUtil.await
     * 会调 {@code Execution.trySuspend()} 交还调度名额，逐节点 gRPC 响应回调（投递到同一
     * 上下文）才有机会执行。{@code CompletableFuture.get()} 只 park 虚拟线程、不交还名额，
     * 必然零回报超时。调用方用 {@code PmFuture.await(future.timeout(超时, 单位))}：
     * 超时由 Future 失败触发 continuation 恢复，TaskQueue 调度名额才能归还。
     *
     * @param timeoutSeconds 聚合窗口（秒）；&le;0 表示不设窗口，等到全部节点落定为止
     */
    public static <Req extends MessageLite, Resp> Future<Map<Integer, Resp>> call(
            FutureInvoker<Req, Resp> invoker, Req request, long timeoutSeconds) {
        return call(invoker, request, timeoutSeconds, null);
    }

    /**
     * @param errorMapper 单节点失败 → 占位响应；为 null 时失败节点不进结果 Map
     */
    public static <Req extends MessageLite, Resp> Future<Map<Integer, Resp>> call(
            FutureInvoker<Req, Resp> invoker, Req request, long timeoutSeconds,
            Function<Throwable, Resp> errorMapper) {
        Map<Integer, Resp> collected = new ConcurrentSkipListMap<>();
        Promise<Map<Integer, Resp>> promise = Promise.promise();
        long deadlineNanos = timeoutSeconds > 0
                ? System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds) : -1;
        FanOutResultObserver<Resp> observer = new FanOutResultObserver<>() {
            @Override
            public void onNodeResult(int serverId, Resp value) {
                collected.put(serverId, value);
            }

            @Override
            public void onNodeError(int serverId, Throwable error) {
                // 无论有无 errorMapper 都必须留痕：传输层失败被映射进结果 Map 后
                // 若再无日志，故障将完全不可见（排查零回报超时的最大阻力）
                log.warn("RPC fan-out 节点失败: serverId={}, error={}", serverId, error.toString());
                if (errorMapper != null) {
                    collected.put(serverId, errorMapper.apply(error));
                }
            }

            @Override
            public void onCompleted() {
                promise.tryComplete(new LinkedHashMap<>(collected));
            }

            @Override
            public long remainingTimeoutMillis() {
                if (deadlineNanos < 0) {
                    return -1;
                }
                return Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
            }
        };
        FanOutScope.set(observer);
        try {
            invoker.invoke(request);
        } catch (Throwable error) {
            return Future.failedFuture(error);
        } finally {
            FanOutScope.clear();
        }
        Future<Map<Integer, Resp>> future = promise.future();
        if (timeoutSeconds <= 0) {
            return future;
        }
        // 超时不失败：返回已收集的部分结果（可能为空），与原先 orTimeout + handle 语义一致
        return future.timeout(timeoutSeconds, TimeUnit.SECONDS)
                .otherwise(error -> {
                    MetricsManager.increment("rpc.fanout.timeout");
                    log.error("RPC fan-out 超时（{}s），返回已收集的部分结果: 已回报节点数={}",
                            timeoutSeconds, collected.size());
                    return new LinkedHashMap<>(collected);
                });
    }

}
