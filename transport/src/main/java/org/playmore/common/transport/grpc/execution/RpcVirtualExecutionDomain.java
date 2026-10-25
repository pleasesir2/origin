package org.playmore.common.transport.grpc.execution;

import io.opentelemetry.context.Scope;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.RpcMetric;
import org.playmore.common.transport.grpc.tracing.ContextSnapshot;
import org.playmore.common.util.MdcUtil;
import org.playmore.common.util.ThreadUtil;
import org.playmore.common.util.VertxHolder;

import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * RPC Provider 虚拟线程执行域（doc/refactor/47）
 * <p>
 * 「网络 EventLoop + 业务虚拟线程」两层结构的第二层。<b>跳转决策在业务 Provider</b>
 * （Sink 实现层），不在框架代理层 —— 代理层契约方法在 EventLoop 直调（game 的
 * PlayerEvent 分发等既有路径零额外跳转）；需要 {@code PmFuture.await()} 顺序编排的
 * Provider（如 chat）在方法入口把任务提交到本域。
 * <p>
 * 实现：<b>thread-per-task 虚拟线程池</b>（{@code Thread.ofVirtual()}），
 * 每个任务一条新虚拟线程（无 Verticle 载体、无有序 Context 约束）；
 * {@code PmFuture.await()} 在虚拟线程上 park 挂起，I/O 完成即唤醒。
 * <ul>
 *   <li><b>准入</b>：两级全局有界容量 {@code max-active} / {@code max-queued}；
 *       未拿到 active permit 的任务停留在显式有界队列，<b>不投递</b>进 executor
 *       内部队列（避免不可观测的第三层无界队列）；</li>
 *   <li><b>完成</b>：active permit 在任务体返回（编排层 Future 最终完成）后才释放，
 *       释放后一次唤醒一个排队任务（防惊群）；</li>
 *   <li><b>超时</b>：排队超过 {@code max-queue-wait} 的任务在开始执行前拒绝；</li>
 *   <li><b>停机</b>：draining → 拒绝排队 → 宽限等待 active 归零 →
 *       {@code shutdownNow} 中断挂起的 await。</li>
 * </ul>
 * <p>
 * 本域<b>不提供</b>本地 affinity / ordered —— 单节点亲和不等于集群有序，
 * 业务顺序语义由数据层原子协议保证（doc/refactor/47 §2）。
 * <p>
 * 线程安全：submit 由调用线程（通常 gRPC EventLoop）调用；任务体在虚拟线程；
 * queue-wait timer 回调在 EventLoop。全部状态经 CAS / 并发队列推进，无锁。
 *
 * @author zhangpeng
 */
public final class RpcVirtualExecutionDomain {

    private static final Logger log = LogManager.getLogger(RpcVirtualExecutionDomain.class);

    private final RpcExecutionSettings settings;

    /** thread-per-task 虚拟线程池（每任务一条新虚拟线程；daemon，不阻塞 JVM 退出） */
    private final ExecutorService executor = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("rpc-exec-", 0).factory());

    /** 已进入虚拟线程（含执行中与 await I/O 挂起）的请求数 */
    private final AtomicInteger active = new AtomicInteger();
    /** 显式有界队列中的请求数 */
    private final AtomicInteger queued = new AtomicInteger();
    /** 显式有界队列（容量由 queued 计数约束） */
    private final ConcurrentLinkedQueue<RpcExecutionTask> queue = new ConcurrentLinkedQueue<>();

    /** 停机 draining 标记（置位后新请求立即拒绝） */
    private volatile boolean draining;
    private volatile boolean shutdown;
    /** queue-wait 超时 timer 用（延迟初始化：start(vertx) 未调用时兜底 VertxHolder） */
    private volatile Vertx vertx;

    public RpcVirtualExecutionDomain(RpcExecutionSettings settings) {
        this.settings = settings;
    }

    // ======================== 生命周期 ========================

    /**
     * 就绪（绑定 vertx 供 queue-wait timer 使用；无阻塞、无部署）。
     * <p>
     * 未显式调用时首个 submit 兜底取 {@link VertxHolder#vertx}。
     */
    public void start(Vertx vertx) {
        this.vertx = vertx;
        log.info("[start] RPC 虚拟执行域就绪: maxActive={}, maxQueued={}, maxQueueWait={}ms",
                settings.maxActive(), settings.maxQueued(), settings.maxQueueWaitMs());
    }

    /**
     * 停机（阻塞至多 shutdown-grace）：draining → 拒绝排队任务 →
     * 宽限等待 active 归零 → {@code shutdownNow} 中断挂起的 await。
     */
    public synchronized void shutdown() {
        if (shutdown) {
            return;
        }
        shutdown = true;
        draining = true;
        // 拒绝全部排队任务
        RpcExecutionTask task;
        int rejected = 0;
        while ((task = queue.poll()) != null) {
            if (task.tryReject()) {
                queued.decrementAndGet();
                safeReject(task, "shutdown");
                rejected++;
            }
        }
        // 宽限等待 active 归零
        long deadline = System.currentTimeMillis() + settings.shutdownGraceMs();
        while (active.get() > 0 && System.currentTimeMillis() < deadline) {
            log.info("[shutdown] 等待 active 归零: active={}, queued={}, deadline={}",
                    active.get(), queued.get(), deadline);
            ThreadUtil.sleep(10);
        }
        if (active.get() > 0) {
            log.warn("[shutdown] 执行域停机超时（{}ms）: 剩余 active={}, 已拒绝排队={}（运行中任务 await 被中断，回包可能丢弃）",
                    settings.shutdownGraceMs(), active.get(), rejected);
        }
        // 中断仍在挂起（await I/O）的虚拟线程：await 抛 InterruptedException →
        // 任务体 catch/finally 释放 permit（permit 归零由宽限等待兜底观测）
        executor.shutdownNow();
        log.info("[shutdown] RPC 虚拟执行域已停止（active={}, queued={}）", active.get(), queued.get());
    }

    // ======================== 高层 API（业务 Provider 入口） ========================

    /**
     * 提交业务任务到虚拟线程执行域（Provider Sink 方法入口调用，通常在 EventLoop 上）。
     * <p>
     * 捕获调用现场上下文快照（OTel Context + MDC 的 traceId/roleId），任务体在虚拟线程上
     * 恢复（activate + RpcExecutionContext）后执行；返回的 {@link Future} 完成（成功/异常/拒绝）
     * 时回调<b>派发回本方法调用线程的 Vert.x Context</b>（Vert.x 4.5 的 Promise 不绑定
     * context，完成回调默认在 complete 调用线程即虚拟线程上执行 —— 回包写响应必须回
     * EventLoop，Provider 代理层的 {@code onComplete} 路径照常工作）。
     *
     * @param service      服务名（指标低基数标签）
     * @param method       方法名（指标低基数标签）
     * @param task         业务任务（虚拟线程执行；可安全使用 {@code PmFuture.await()}）
     * @param busyResponse 超载 / 排队超时 / draining 时的替代结果
     *                     （业务侧预构造，如 {@code code = SERVER_IS_BUSY}）
     * @return 与任务体结果同步的 Future（拒绝时完成 busyResponse）
     */
    public <T> Future<T> execute(String service, String method, Callable<T> task, Supplier<T> busyResponse) {
        io.vertx.core.Context callerContext = Vertx.currentContext();
        Promise<T> promise = Promise.promise();
        // 统一经 ContextSnapshot 捕获（ThreadLocal → Vert.x context local → MDC 兜底）
        ContextSnapshot snapshot = ContextSnapshot.capture();
        RpcRequestContextSnapshot requestSnapshot = new RpcRequestContextSnapshot(
                snapshot.otelContext(), snapshot.traceId(), MdcUtil.getRoleId());
        // 准入结果经内部复用（execute 语义：拒绝时完成 busyResponse，不向调用方同步抛出）
        submit(service, method, () -> {
            T result;
            try (Scope ignored = snapshot.activate()) {
                // 业务元数据：roleId 不属追踪协议，快照激活后单独补入（日志关联用）
                if (requestSnapshot.roleId() != null) {
                    MdcUtil.putRoleId(requestSnapshot.roleId());
                }
                RpcExecutionContext.enter(requestSnapshot, service + "/" + method);
                result = task.call();
            } catch (Throwable t) {
                completeOnContext(callerContext, () -> promise.fail(t));
                return;
            } finally {
                RpcExecutionContext.exit();
            }
            completeOnContext(callerContext, () -> promise.complete(result));
        }, () -> {
            try {
                T busy = busyResponse.get();
                completeOnContext(callerContext, () -> promise.complete(busy));
            } catch (Throwable t) {
                completeOnContext(callerContext, () -> promise.fail(t));
            }
        });
        return promise.future();
    }

    /** 把 Future 完成派发回调用线程的 Vert.x Context（无 context 时原地完成） */
    private static void completeOnContext(io.vertx.core.Context context, Runnable completion) {
        if (context != null) {
            context.runOnContext(v -> completion.run());
        } else {
            completion.run();
        }
    }

    // ======================== 准入与调度 ========================

    /**
     * 提交一个任务体到执行域（调用线程通常为 gRPC EventLoop）。
     * <p>
     * 返回 {@link RpcSubmission} 准入结果（enum 常量，零分配）：立即拒绝
     * （overload / draining）在返回前确定，提交方可据此同步表达失败
     * （如 cast 的 {@code RpcDispatchRejectedException}）；queue-timeout 仍经
     * rejectCallback 异步通知。
     *
     * @param service        服务名（指标低基数标签）
     * @param method         方法名（指标低基数标签）
     * @param body           虚拟线程体（自行处理异常路径）
     * @param rejectCallback 拒绝回调（在调用线程 / timer 线程上执行，禁止阻塞）
     * @return 准入结果（STARTED / QUEUED / REJECTED_*）
     */
    public RpcSubmission submit(String service, String method, Runnable body, Runnable rejectCallback) {
        RpcExecutionTask task = new RpcExecutionTask(body, t -> rejectCallback.run(), service, method);
        if (draining) {
            if (task.tryReject()) {
                reject(task, "draining");
            }
            return RpcSubmission.REJECTED_DRAINING;
        }
        if (tryAcquire()) {
            dispatch(task);
            return RpcSubmission.STARTED;
        }
        // active 已满 → 显式有界队列
        if (!tryEnqueue()) {
            if (task.tryReject()) {
                reject(task, "overload");
            }
            return RpcSubmission.REJECTED_OVERLOAD;
        }
        queue.offer(task);
        // queue-wait 超时 timer（超时任务在开始执行前拒绝）
        if (settings.maxQueueWaitMs() > 0) {
            task.timerId(timerVertx().setTimer(settings.maxQueueWaitMs(), id -> onQueueWaitTimeout(task)));
        }
        // 补偿唤醒：offer 瞬间可能恰有 permit 释放且 drainQueue 已 poll 空（唤醒丢失）
        drainQueue();
        return RpcSubmission.QUEUED;
    }

    private Vertx timerVertx() {
        Vertx v = vertx;
        if (v != null) {
            return v;
        }
        // 兜底：未显式 start 时取全局 vertx（生产组件路径总会先 start）
        v = VertxHolder.vertx;
        if (v == null) {
            throw new IllegalStateException("执行域未就绪：必须先 start(vertx) 或初始化 VertxHolder");
        }
        return v;
    }

    /** CAS 获取 active permit（active < max-active） */
    private boolean tryAcquire() {
        for (; ; ) {
            int a = active.get();
            if (a >= settings.maxActive()) {
                return false;
            }
            if (active.compareAndSet(a, a + 1)) {
                recordActive();
                return true;
            }
        }
    }

    /** CAS 进入有界队列（queued < max-queued） */
    private boolean tryEnqueue() {
        for (; ; ) {
            int q = queued.get();
            if (q >= settings.maxQueued()) {
                return false;
            }
            if (queued.compareAndSet(q, q + 1)) {
                recordQueued();
                return true;
            }
        }
    }

    /** queue-wait 超时：任务开始执行前拒绝（与调度线程经状态机 CAS 裁决，不泄漏计数） */
    private void onQueueWaitTimeout(RpcExecutionTask task) {
        if (task.tryReject()) {
            queued.decrementAndGet();
            recordQueued();
            safeReject(task, "queue-timeout");
        }
    }

    /**
     * 唤醒排队任务（释放 permit 后调用；一次唤醒一个，防惊群）。
     * <p>
     * 先 acquire 再 poll：permit 被并发 submit 抢走时直接返回（公平——
     * 抢到 permit 的 submit 任务占用了这次唤醒），不会出现任务被 poll 出队却无 permit 执行。
     * <p>
     * 计数归属约定：<b>谁把任务从 QUEUED 状态迁移走，谁负责扣减 queued 计数</b>——
     * queue-wait timer 拒绝时已扣减，此处 poll 出已 REJECTED 的任务只做跳过，不得重复扣减。
     */
    private void drainQueue() {
        while (!draining) {
            if (!tryAcquire()) {
                return;
            }
            RpcExecutionTask task = queue.poll();
            if (task == null) {
                // 空队列：归还 permit 直接返回（后续 submit 自带 dispatch 路径）
                releasePermit();
                return;
            }
            if (task.tryStart()) {
                queued.decrementAndGet();
                recordQueued();
                dispatch(task);
                return;
            }
            // 已被 queue-wait timer 拒绝（timer 侧已扣减 queued 计数）：归还 permit，继续尝试下一个
            releasePermit();
        }
    }

    /**
     * 调度到虚拟线程池执行（每任务一条新虚拟线程）。
     * <p>
     * permit 在 body 返回（编排层 Future 最终完成）后释放。
     */
    private void dispatch(RpcExecutionTask task) {
        // 取消 queue-wait timer（已触发/正在触发时由状态机幂等吸收）
        long timerId = task.timerId();
        if (timerId >= 0) {
            timerVertx().cancelTimer(timerId);
        }
        long queueWaitMs = task.queueWaitMs();
        if (queueWaitMs > 0) {
            MetricsManager.record(RpcMetric.EXECUTION_QUEUE_WAIT, Duration.ofMillis(queueWaitMs),
                    "service", task.service(), "method", task.method());
        }
        executor.execute(() -> {
            long startNanos = System.nanoTime();
            try {
                task.run();
            } catch (Throwable t) {
                // body 契约：自行处理全部异常路径（回包 + span）；此处仅兜底记日志
                log.error("[execution] 虚拟线程业务体抛出未捕获异常: service={}, method={}",
                        task.service(), task.method(), t);
            } finally {
                MetricsManager.record(RpcMetric.EXECUTION_DURATION,
                        Duration.ofNanos(System.nanoTime() - startNanos),
                        "service", task.service(), "method", task.method());
                releasePermit();
                // 释放后一次唤醒一个排队任务（防惊群）
                drainQueue();
            }
        });
    }

    private void releasePermit() {
        active.decrementAndGet();
        recordActive();
    }

    /**
     * 拒绝并记指标（回调异常不得打穿调用栈 —— 拒绝回调运行在调用线程 / timer 线程上，
     * 异常外溢会冲击 gRPC 收包路径；同时保证计数已先于回调扣减，回调失败不泄漏）。
     */
    private void reject(RpcExecutionTask task, String reason) {
        safeReject(task, reason);
    }

    private void safeReject(RpcExecutionTask task, String reason) {
        try {
            task.reject();
        } catch (Throwable t) {
            log.error("[execution] 拒绝回调执行异常（忽略，计数已扣减）: service={}, method={}, reason={}",
                    task.service(), task.method(), reason, t);
        }
        MetricsManager.increment(RpcMetric.EXECUTION_REJECTED,
                "service", task.service(), "method", task.method(), "reason", reason);
    }

    // ======================== 观测 ========================

    private void recordActive() {
        MetricsManager.record(RpcMetric.EXECUTION_ACTIVE, active.get());
    }

    private void recordQueued() {
        MetricsManager.record(RpcMetric.EXECUTION_QUEUED, queued.get());
    }

    /** 供测试与诊断：当前 active 数 */
    public int activeCount() {
        return active.get();
    }

    /** 供测试与诊断：当前排队数 */
    public int queuedCount() {
        return queued.get();
    }
}
