package org.playmore.common.transport.grpc.execution;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * 执行域任务（doc/refactor/47 §3.1）
 * <p>
 * 请求级不可变快照 + 调度状态机。生命周期：
 * <pre>
 * QUEUED ──tryStart()──▶ STARTED（进入虚拟线程执行）
 *    └────tryReject()──▶ REJECTED（queued 满 / 排队超时 / draining，EventLoop 上回包拒绝）
 * </pre>
 * {@code tryStart/tryReject} 的 CAS 保证同一任务只会被执行或拒绝一次，
 * 排队超时 timer 与调度线程的竞争由状态机裁决，不泄漏计数。
 *
 * @author zhangpeng
 */
final class RpcExecutionTask implements Runnable {

    enum State {QUEUED, STARTED, REJECTED}

    private final Runnable body;
    private final Consumer<RpcExecutionTask> rejectHandler;
    private final String service;
    private final String method;
    private final long enqueueNanos;
    private final AtomicReference<State> state = new AtomicReference<>(State.QUEUED);
    /** queue-wait 超时 timer id（-1 = 未设置；>=0 时由 timer 线程取消判定） */
    private final AtomicLong timerId = new AtomicLong(-1);

    RpcExecutionTask(Runnable body, Consumer<RpcExecutionTask> rejectHandler,
                     String service, String method) {
        this.body = body;
        this.rejectHandler = rejectHandler;
        this.service = service;
        this.method = method;
        this.enqueueNanos = System.nanoTime();
    }

    String service() {
        return service;
    }

    String method() {
        return method;
    }

    /** CAS：QUEUED → STARTED（调度线程赢得该任务） */
    boolean tryStart() {
        return state.compareAndSet(State.QUEUED, State.STARTED);
    }

    /** CAS：QUEUED → REJECTED（timer / 停机 / 队列满赢得该任务） */
    boolean tryReject() {
        return state.compareAndSet(State.QUEUED, State.REJECTED);
    }

    boolean started() {
        return state.get() == State.STARTED;
    }

    /** 记录 queue-wait timer id（提交线程设置；timer 触发前任务被调度则由 domain 取消） */
    void timerId(long id) {
        timerId.set(id);
    }

    long timerId() {
        return timerId.get();
    }

    /** 已排队时长（毫秒） */
    long queueWaitMs() {
        return java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - enqueueNanos);
    }

    /** 拒绝回包（EventLoop / timer 线程上执行；由提交侧注入） */
    void reject() {
        rejectHandler.accept(this);
    }

    @Override
    public void run() {
        body.run();
    }
}
