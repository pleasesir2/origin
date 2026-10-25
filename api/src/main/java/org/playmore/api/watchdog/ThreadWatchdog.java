package org.playmore.api.watchdog;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import org.playmore.api.circuit.CircuitBreaker;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.config.AppConfig;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 线程看门狗（Watchdog）—— 独立平台线程，定期检测死循环/线程卡死
 * <p>
 * <b>检测原理</b>：
 * <ul>
 *   <li>定期采样所有线程的堆栈信息</li>
 *   <li>如果某个线程连续 N 次采样都在执行相同的代码位置 → 疑似死循环</li>
 *   <li>触发告警日志 + Prometheus 指标 + 完整线程堆栈 dump</li>
 * </ul>
 * <p>
 * <b>检测目标</b>：
 * <ul>
 *   <li>ForkJoinPool carrier 线程（虚拟线程调度器）</li>
 *   <li>Disruptor 消费线程</li>
 *   <li>Vert.x EventLoop 线程</li>
 * </ul>
 * <p>
 * <b>配置</b>（application.conf）：
 * <pre>
 * watchdog {
 *   enabled = true
 *   check-interval-ms = 5000       # 采样间隔（毫秒）
 *   stuck-threshold = 6            # 连续相同堆栈次数阈值（6次 × 5s = 30s 判定卡死）
 *   dump-on-stuck = true           # 卡死时是否 dump 全部线程堆栈
 * }
 * </pre>
 * <p>
 * <b>线程安全</b>：本类运行在独立的守护线程上，不与业务线程共享可变状态。
 *
 * @author playmore
 */
public final class ThreadWatchdog {

    private static final Logger log = LogManager.getLogger(ThreadWatchdog.class);

    /**
     * 看门狗指标名称
     */
    public static final String METRIC_THREAD_STUCK = "watchdog.thread.stuck";

    /**
     * 采样间隔（毫秒）
     */
    private final long checkIntervalMs;

    /**
     * 连续相同堆栈次数阈值
     */
    private final int stuckThreshold;

    /**
     * 卡死时是否 dump 全部线程堆栈
     */
    private final boolean dumpOnStuck;

    /**
     * 线程采样快照：threadId → StackSnapshot
     */
    private final ConcurrentHashMap<Long, StackSnapshot> snapshots = new ConcurrentHashMap<>();

    /**
     * 已告警的线程集合（避免重复告警）
     */
    private final ConcurrentHashMap<Long, Boolean> alerted = new ConcurrentHashMap<>();

    /**
     * 运行标志
     */
    private final AtomicBoolean running = new AtomicBoolean(false);

    /**
     * 看门狗线程
     */
    private Thread watchdogThread;

    /**
     * 需要监控的线程名称前缀
     */
    private static final String[] MONITORED_THREAD_PREFIXES = {
            "ForkJoinPool",      // 虚拟线程 carrier 线程
            "vert.x-eventloop",  // Vert.x EventLoop 线程
            "vert.x-virtual",    // Vert.x 虚拟线程（P1 补齐：此前缺失导致虚拟线程死循环漏报）
            "vert.x-worker",     // Vert.x Worker 线程（Groovy 等阻塞型 Verticle 运行其上）
            "disruptor-",        // Disruptor 消费线程
    };

    public ThreadWatchdog() {
        this.checkIntervalMs = AppConfig.getLong("watchdog.check-interval-ms", 5000);
        this.stuckThreshold = AppConfig.getInt("watchdog.stuck-threshold", 6);
        this.dumpOnStuck = AppConfig.getBoolean("watchdog.dump-on-stuck", true);
    }

    /**
     * 启动看门狗
     */
    public void start() {
        if (!running.compareAndSet(false, true)) {
            log.warn("ThreadWatchdog 已经在运行中");
            return;
        }

        watchdogThread = new Thread(this::watchLoop, "ThreadWatchdog");
        watchdogThread.setDaemon(true);
        watchdogThread.setPriority(Thread.MAX_PRIORITY); // 高优先级，确保死循环时仍能执行
        watchdogThread.start();

        log.info("[start] ThreadWatchdog 已启动, 采样间隔: {}ms, 卡死阈值: {}次, dumpOnStuck: {}",
                checkIntervalMs, stuckThreshold, dumpOnStuck);
    }

    /**
     * 停止看门狗
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            if (watchdogThread != null) {
                watchdogThread.interrupt();
            }
            log.info("ThreadWatchdog 已停止");
        }
    }

    /**
     * 看门狗主循环
     */
    private void watchLoop() {
        while (running.get()) {
            try {
                Thread.sleep(checkIntervalMs);
                checkThreads();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Throwable t) {
                log.error("ThreadWatchdog 检测异常", t);
            }
        }
    }

    /**
     * 执行一次线程检测
     */
    private void checkThreads() {
        ThreadMXBean threadMxBean = ManagementFactory.getThreadMXBean();
        long[] threadIds = threadMxBean.getAllThreadIds();
        ThreadInfo[] threadInfos = threadMxBean.getThreadInfo(threadIds, 16); // 获取前16帧堆栈

        for (ThreadInfo info : threadInfos) {
            if (info == null) {
                continue;
            }

            // 只监控目标线程
            if (!isMonitoredThread(info.getThreadName())) {
                continue;
            }

            long tid = info.getThreadId();
            String stackFingerprint = buildStackFingerprint(info);

            if (stackFingerprint.isEmpty()) {
                // 线程空闲（无堆栈），清除快照
                snapshots.remove(tid);
                alerted.remove(tid);
                continue;
            }

            StackSnapshot snapshot = snapshots.get(tid);
            if (snapshot == null) {
                // 首次采样
                snapshots.put(tid, new StackSnapshot(stackFingerprint, 1));
            } else if (snapshot.fingerprint.equals(stackFingerprint)) {
                // 堆栈未变化，递增计数
                snapshot.count++;

                if (snapshot.count >= stuckThreshold && !alerted.containsKey(tid)) {
                    // 达到阈值，触发告警
                    onThreadStuck(info, snapshot.count);
                    alerted.put(tid, Boolean.TRUE);
                }
            } else {
                // 堆栈变化，重置
                snapshots.put(tid, new StackSnapshot(stackFingerprint, 1));
                alerted.remove(tid);
            }
        }

        // 清理已不存在的线程
        snapshots.keySet().removeIf(tid -> {
            ThreadInfo info = threadMxBean.getThreadInfo(tid);
            return info == null;
        });
    }

    /**
     * 线程卡死告警处理
     */
    private void onThreadStuck(ThreadInfo info, int count) {
        long stuckDurationSec = (count * checkIntervalMs) / 1000;

        log.error("═══════════════════════════════════════════════════════════════");
        log.error("⚠️ [ThreadWatchdog] 检测到线程疑似死循环!");
        log.error("  线程名称: {}", info.getThreadName());
        log.error("  线程ID: {}", info.getThreadId());
        log.error("  卡死时长: ~{}s (连续 {} 次采样堆栈相同)", stuckDurationSec, count);
        log.error("  线程状态: {}", info.getThreadState());
        log.error("  堆栈信息:");
        for (StackTraceElement ste : info.getStackTrace()) {
            log.error("    at {}", ste);
        }
        log.error("═══════════════════════════════════════════════════════════════");

        // Prometheus 指标
        MetricsManager.increment(METRIC_THREAD_STUCK, "thread_name", info.getThreadName());

        // L1（发现）→ L3（处置）联动：此前检出卡死后无任何处置动作，
        // 现置位过载保护以收缩爆炸半径（注意：无法中止已死循环的线程，
        // 但可阻止上游继续排队、避免雪崩，并使故障可观测、可告警）
        CircuitBreaker.onThreadStuck(info.getThreadName(), stuckDurationSec);

        // 全量线程 dump
        if (dumpOnStuck) {
            dumpAllThreads();
        }
    }

    /**
     * Dump 全部线程堆栈（用于死循环排查）
     */
    private void dumpAllThreads() {
        log.error("══════════ 全量线程 Dump 开始 ══════════");
        Map<Thread, StackTraceElement[]> allStacks = Thread.getAllStackTraces();
        for (Map.Entry<Thread, StackTraceElement[]> entry : allStacks.entrySet()) {
            Thread t = entry.getKey();
            StackTraceElement[] stack = entry.getValue();
            if (stack.length == 0) {
                continue;
            }
            log.error("线程: {} (id={}, state={}, daemon={})",
                    t.getName(), t.threadId(), t.getState(), t.isDaemon());
            for (StackTraceElement ste : stack) {
                log.error("    at {}", ste);
            }
            log.error("---");
        }
        log.error("══════════ 全量线程 Dump 结束 ══════════");
    }

    /**
     * 判断是否为需要监控的线程
     */
    private boolean isMonitoredThread(String threadName) {
        for (String prefix : MONITORED_THREAD_PREFIXES) {
            if (threadName.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 构建堆栈指纹（用于判断堆栈是否变化）
     * <p>
     * 取前 8 帧拼接为字符串作为指纹，忽略 park/wait 等阻塞帧
     */
    private String buildStackFingerprint(ThreadInfo info) {
        StackTraceElement[] stack = info.getStackTrace();
        if (stack.length == 0) {
            return "";
        }

        // 如果线程处于 WAITING/TIMED_WAITING/BLOCKED 状态，说明不是死循环
        Thread.State state = info.getThreadState();
        if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING || state == Thread.State.BLOCKED) {
            return "";
        }

        // 过滤掉 park/wait 相关的帧（这些是正常的阻塞等待）
        StringBuilder sb = new StringBuilder();
        int frameCount = 0;
        for (StackTraceElement ste : stack) {
            String methodName = ste.getMethodName();
            // 跳过 park/wait/sleep 等正常阻塞方法
            if ("park".equals(methodName) || "wait".equals(methodName)
                    || "sleep".equals(methodName) || "poll".equals(methodName)
                    || "take".equals(methodName) || "await".equals(methodName)) {
                return ""; // 正常阻塞，不是死循环
            }
            sb.append(ste.getClassName()).append('#').append(methodName)
                    .append(':').append(ste.getLineNumber()).append('|');
            if (++frameCount >= 8) {
                break;
            }
        }
        return sb.toString();
    }

    /**
     * 堆栈快照
     */
    private static class StackSnapshot {
        final String fingerprint;
        int count;

        StackSnapshot(String fingerprint, int count) {
            this.fingerprint = fingerprint;
            this.count = count;
        }
    }
}
