package org.playmore.common.transport.grpc.cluster;

import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import io.vertx.core.Vertx;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.transport.grpc.provider.RpcStatusException;
import org.playmore.common.transport.util.TimerDefine;
import org.playmore.common.transport.util.TracedTimer;
import org.playmore.common.util.VertxHolder;

import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * 统一异步集群容错执行器。
 */
public final class ClusterInvoker {

    private static final Logger log = LogManager.getLogger(ClusterInvoker.class);
    private static final Set<Long> FAILBACK_TIMERS = ConcurrentHashMap.newKeySet();

    private ClusterInvoker() {
    }

    public static int allowedRetries(ClusterStrategy strategy, int configuredRetries, boolean idempotent) {
        return strategy == ClusterStrategy.FAILOVER && idempotent ? Math.max(0, configuredRetries) : 0;
    }

    public static CompletableFuture<Void> invokeAsync(ClusterStrategy strategy,
                                                       Supplier<CompletableFuture<Void>> attempt,
                                                       int retries,
                                                       long failbackRetryIntervalMs,
                                                       int failbackMaxRetries,
                                                       String description) {
        return switch (strategy) {
            case FAILFAST -> invokeAttempt(attempt);
            case FAILOVER -> invokeFailover(attempt, Math.max(0, retries), description, 0);
            case FAILSAFE -> invokeFailsafe(attempt, description);
            case FAILBACK -> invokeFailback(attempt, failbackRetryIntervalMs,
                    failbackMaxRetries, description);
        };
    }

    private static CompletableFuture<Void> invokeFailover(Supplier<CompletableFuture<Void>> attempt,
                                                          int retries,
                                                          String description,
                                                          int attemptIndex) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        invokeAttempt(attempt).whenComplete((ignored, error) -> {
            if (error == null) {
                if (attemptIndex > 0) {
                    MetricsManager.increment("rpc.retry.success", "attempt", String.valueOf(attemptIndex + 1));
                }
                result.complete(null);
                return;
            }
            Throwable cause = unwrap(error);
            FailureKind kind = classify(cause);
            if (!kind.retryable() || attemptIndex >= retries) {
                MetricsManager.increment("rpc.retry.final_failure", "kind", kind.name());
                log.error("RPC Failover 终止: attempts={}, kind={}, description={}",
                        attemptIndex + 1, kind, description, cause);
                result.completeExceptionally(cause);
                return;
            }
            int nextAttempt = attemptIndex + 1;
            MetricsManager.increment("rpc.retry.attempt", "kind", kind.name());
            log.warn("RPC 异步失败，执行 Failover 重试 {}/{}, kind={}, description={}",
                    nextAttempt, retries, kind, description);
            invokeFailover(attempt, retries, description, nextAttempt)
                    .whenComplete((values, retryError) -> completeFrom(result, values, retryError));
        });
        return result;
    }

    private static CompletableFuture<Void> invokeFailsafe(Supplier<CompletableFuture<Void>> attempt,
                                                          String description) {
        return invokeAttempt(attempt).handle((ignored, error) -> {
            if (error != null) {
                log.warn("RPC 异步失败已忽略 (failsafe): {}, kind={}, error={}",
                        description, classify(unwrap(error)), unwrap(error).toString());
            }
            return null;
        });
    }

    private static CompletableFuture<Void> invokeFailback(Supplier<CompletableFuture<Void>> attempt,
                                                          long retryIntervalMs,
                                                          int maxRetries,
                                                          String description) {
        if (retryIntervalMs <= 0 || maxRetries < 0) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(
                    "非法 Failback 配置: interval=" + retryIntervalMs + ", maxRetries=" + maxRetries));
        }
        return invokeAttempt(attempt).handle((ignored, error) -> {
            if (error != null && maxRetries > 0) {
                log.warn("RPC 异步失败，按接口计划加入 Failback: {}, error={}",
                        description, unwrap(error).toString());
                scheduleFailback(new RetryTask(attempt, description, retryIntervalMs, maxRetries, 0));
            }
            return null;
        });
    }

    private static void scheduleFailback(RetryTask task) {
        // 入口级追踪统一由 TracedTimer 包装（每次重试触发一条 root trace）
        long timerId = TracedTimer.setDelay(task.retryIntervalMs(), TimerDefine.RpcFailbackRetry, id -> {
            FAILBACK_TIMERS.remove(id);
            invokeAttempt(task.attempt()).whenComplete((ignored, error) -> {
                if (error == null) {
                    log.info("RPC Failback 异步重试成功: {}", task.description());
                    return;
                }
                int nextRetry = task.retryCount() + 1;
                if (nextRetry < task.maxRetries()) {
                    log.warn("RPC Failback 异步重试失败 ({}/{}): {}, error={}", nextRetry,
                            task.maxRetries(), task.description(), unwrap(error).toString());
                    scheduleFailback(new RetryTask(task.attempt(), task.description(),
                            task.retryIntervalMs(), task.maxRetries(), nextRetry));
                } else {
                    log.error("RPC Failback 异步重试 {} 次后放弃: {}", task.maxRetries(),
                            task.description(), unwrap(error));
                }
            });
        });
        FAILBACK_TIMERS.add(timerId);
    }

    private static CompletableFuture<Void> invokeAttempt(Supplier<CompletableFuture<Void>> attempt) {
        try {
            CompletableFuture<Void> future = attempt.get();
            return future != null ? future
                    : CompletableFuture.failedFuture(new IllegalStateException("RPC attempt 返回 null Future"));
        } catch (Throwable error) {
            return CompletableFuture.failedFuture(unwrap(error));
        }
    }

    public static FailureKind classify(Throwable error) {
        Throwable cause = unwrap(error);
        // 4.5 主路径：客户端代理把 Vert.x gRPC 失败统一包装为 RpcStatusException
        // （携带 GrpcStatus），按状态码分级（等价旧 grpc-java 分支的语义表）
        if (cause instanceof RpcStatusException statusError) {
            return switch (statusError.status()) {
                case UNAVAILABLE -> FailureKind.UNAVAILABLE;
                case DEADLINE_EXCEEDED -> FailureKind.DEADLINE;
                case CANCELLED -> FailureKind.CANCELLED;
                case INTERNAL, RESOURCE_EXHAUSTED, ABORTED -> FailureKind.TRANSIENT;
                default -> FailureKind.BUSINESS;
            };
        }
        // grpc-java 旁路（jetcd keepAlive/watch 等直传 StatusRuntimeException 的场景）
        Status.Code code = null;
        if (cause instanceof StatusRuntimeException statusError) {
            code = statusError.getStatus().getCode();
        } else if (cause instanceof StatusException statusError) {
            code = statusError.getStatus().getCode();
        }
        if (code == null) {
            return cause instanceof java.net.ConnectException
                    ? FailureKind.CONNECTION : FailureKind.BUSINESS;
        }
        return switch (code) {
            case UNAVAILABLE -> FailureKind.UNAVAILABLE;
            case DEADLINE_EXCEEDED -> FailureKind.DEADLINE;
            case CANCELLED -> FailureKind.CANCELLED;
            case INTERNAL, RESOURCE_EXHAUSTED, ABORTED -> FailureKind.TRANSIENT;
            default -> FailureKind.BUSINESS;
        };
    }

    private static <T> void completeFrom(CompletableFuture<T> target, T value, Throwable error) {
        if (error == null) {
            target.complete(value);
        } else {
            target.completeExceptionally(unwrap(error));
        }
    }

    private static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof java.util.concurrent.ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    public static void shutdown() {
        Vertx vertx = VertxHolder.vertx;
        if (vertx != null) {
            FAILBACK_TIMERS.forEach(vertx::cancelTimer);
        }
        FAILBACK_TIMERS.clear();
        log.info("RPC Failback 定时任务已关闭");
    }

    public enum FailureKind {
        CONNECTION(true),
        UNAVAILABLE(true),
        DEADLINE(true),
        TRANSIENT(true),
        CANCELLED(false),
        BUSINESS(false);

        private final boolean retryable;

        FailureKind(boolean retryable) {
            this.retryable = retryable;
        }

        public boolean retryable() {
            return retryable;
        }
    }

    private record RetryTask(Supplier<CompletableFuture<Void>> attempt,
                             String description,
                             long retryIntervalMs,
                             int maxRetries,
                             int retryCount) {
    }
}
