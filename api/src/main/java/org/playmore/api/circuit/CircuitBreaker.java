package org.playmore.api.circuit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.config.AppConfig;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 过载保护开关（俗称"熔断"）——<b>收缩故障爆炸半径</b>，而非中止死循环。
 * <p>
 * <b>⚠️ 能力边界（必须准确理解，勿夸大）</b>：
 * <p>
 * 本类<b>不能</b>、也<b>不可能</b>中止一个已经陷入死循环的线程。JVM 上没有任何外力
 * 能打断不检查退出条件的循环：{@code Thread.stop()} 在 JDK 20+ 永久抛
 * {@link UnsupportedOperationException}；{@code Thread.interrupt()} 只置标志位，
 * {@code while(true){}} 里无人读取它；杀虚拟线程载体会导致 ForkJoinPool worker
 * 不补充、WorkQueue 丢失，反而拖死其他虚拟线程。
 * <p>
 * 那它到底解决什么问题？<b>救其余玩家</b>。当某个 Verticle 烧穿载体线程时：
 * <ol>
 *   <li><b>防雪崩排队</b>：故障 Verticle 的邮箱（{@code maxBufferedMessages=256}）迅速塞满
 *       → 上游投递失败/阻塞 → 上游邮箱也堆积 → 玩家请求全线超时 → 客户端重试
 *       → 请求量翻倍 → <b>整服假死</b>。置位过载标志后，各入口立即丢弃可丢消息并回错误码，
 *       不再无限排队，故障被限制在局部；</li>
 *   <li><b>把无声死亡变有声降级</b>：现状是 Watchdog 打一行 ERROR 日志就结束，
 *       凌晨三点只能等玩家投诉。置位后有明确的服务状态迁移，可挂告警、可被 GM 后台观测；</li>
 *   <li><b>给运维手动开关</b>：真实运营中手工降级比自动触发用得更多——
 *       活动导致压力异常时，先关掉非核心功能保命，而不是被动等崩。</li>
 * </ol>
 * <p>
 * <b>真正能"断掉"死循环的手段</b>在别处：Groovy 脚本靠编译期 AST 注入 checkpoint
 * （{@code ScriptExecutionGuard}）。本类是这套分层防御中的 <b>L3 层</b>，
 * 与 L1（Watchdog 发现）、L2（协作退出）配合。
 * <p>
 * <b>降级作用点</b>（调用方显式询问，不依赖协议改造）：
 * <ul>
 *   <li>可丢弃操作：DEGRADED 起 {@link #shouldShed(String)} 返回 true</li>
 *   <li>新玩家登录准入：CRITICAL 起拒绝新登录，保护已在线玩家</li>
 *   <li><b>存档 / 登出：永不降级</b>（这些路径不调用 {@link #shouldShed(String)}）</li>
 * </ul>
 * <p>
 * <b>线程安全</b>：状态为 {@code volatile} 单字段，读路径是一次普通字段读（无锁、无竞争），
 * 可安全放在每消息热路径上；写路径（翻转）频率极低。
 * <p>
 * <b>配置</b>：
 * <pre>
 * circuit-breaker {
 *   enabled = true                 # 总开关
 *   auto-trip-on-thread-stuck = true   # Watchdog 检出线程卡死时自动置位
 *   auto-recover-ms = 60000        # 自动置位后多久尝试自动恢复（0=不自动恢复，需人工）
 * }
 * </pre>
 *
 * @author playmore
 */
public final class CircuitBreaker {

    private static final Logger log = LogManager.getLogger(CircuitBreaker.class);

    // ==================== 指标 ====================

    /** 当前过载等级（Gauge，0=NORMAL / 1=DEGRADED / 2=CRITICAL）。 */
    public static final String METRIC_LEVEL = "circuit.breaker.level";

    /** 状态翻转次数（Counter，标签 from / to / source）。 */
    public static final String METRIC_TRIP = "circuit.breaker.trip";

    /** 因降级被丢弃的操作数（Counter，标签 point=降级点名）。 */
    public static final String METRIC_SHED = "circuit.breaker.shed";

    /**
     * 当前过载等级。
     * <p>volatile：热路径只读一次字段，无锁；写入极低频。
     */
    private static volatile OverloadLevel level = OverloadLevel.NORMAL;

    /** 最近一次翻转的原因（供 GM 查询与日志）。 */
    private static volatile String reason = "";

    /** 最近一次翻转时间（毫秒）。 */
    private static volatile long lastTripMillis;

    /** 累计翻转次数（观测用）。 */
    private static final AtomicLong TRIP_COUNT = new AtomicLong();

    /** 过载等级 Gauge 是否已注册（幂等保护）。 */
    private static volatile boolean LEVEL_GAUGE_REGISTERED;

    private CircuitBreaker() {
    }

    // ==================== 读路径（热路径） ====================

    /**
     * 当前过载等级。
     */
    public static OverloadLevel level() {
        return level;
    }

    /**
     * 是否处于任意降级状态（最常用的热路径判断）。
     */
    public static boolean isDegraded() {
        return level.isDegraded();
    }

    /**
     * 是否达到严重过载（拒绝新玩家进入的判据）。
     */
    public static boolean isCritical() {
        return level == OverloadLevel.CRITICAL;
    }

    /**
     * 是否应放弃一次「可丢弃」的操作。
     * <p>
     * 仅用于可丢弃的操作；
     * <b>禁止</b>用于存档、交易、登录/登出等关键链路。
     *
     * @param point 降级点名称（用于指标标签，需为低基数常量）
     * @return true 表示应丢弃本次操作
     */
    public static boolean shouldShed(String point) {
        if (!level.isDegraded()) {
            return false;
        }
        MetricsManager.increment(METRIC_SHED, "point", point);
        return true;
    }

    /**
     * 是否应拒绝新玩家进入（保护已在线玩家）。
     */
    public static boolean shouldRejectNewPlayer() {
        if (!isCritical()) {
            return false;
        }
        MetricsManager.increment(METRIC_SHED, "point", "login.admission");
        return true;
    }

    // ==================== 写路径（低频） ====================

    /**
     * 置位过载等级。
     *
     * @param target 目标等级
     * @param why    原因（记入日志与 GM 查询）
     * @param source 触发来源（watchdog / gm / metrics 等，作为指标标签）
     * @return 是否发生了状态变化
     */
    public static boolean trip(OverloadLevel target, String why, String source) {
        if (!enabled()) {
            log.warn("过载保护已禁用，忽略 trip 请求: target={}, why={}", target, why);
            return false;
        }
        OverloadLevel from = level;
        if (from == target) {
            return false;
        }
        level = target;
        reason = why == null ? "" : why;
        lastTripMillis = System.currentTimeMillis();
        TRIP_COUNT.incrementAndGet();

        MetricsManager.increment(METRIC_TRIP,
                "from", from.name(), "to", target.name(), "source", source == null ? "unknown" : source);
        ensureLevelGauge();

        if (target.isDegraded()) {
            log.error("⚠️ 过载保护已置位: {} → {}, 来源={}, 原因={}；"
                            + "注意：本机制收缩故障影响面，不能中止已在死循环的线程",
                    from, target, source, reason);
        } else {
            log.warn("过载保护已解除: {} → {}, 来源={}, 原因={}", from, target, source, reason);
        }
        return true;
    }

    /**
     * 解除过载状态（恢复正常）。
     *
     * @param why    原因
     * @param source 触发来源
     * @return 是否发生了状态变化
     */
    public static boolean reset(String why, String source) {
        return trip(OverloadLevel.NORMAL, why, source);
    }

    /**
     * 应用来自 account 的跨进程同步状态（RPC 广播，newest-wins 幂等）。
     * <p>
     * 与 {@link #trip} 的区别：
     * <ul>
     *   <li><b>保留远端时间戳</b>：{@code lastTripMillis} 用作逻辑时钟，
     *       只有不旧于本地状态的同步才会被应用——本地（如 watchdog / 本机 GM）更新的置位
     *       不会被过期的周期性重广播覆盖；</li>
     *   <li><b>完全重复时静默</b>：等级与时间戳均一致（周期性对账的常见情况）时不重复
     *       计数、不打日志，保证任意多次重放结果一致。</li>
     * </ul>
     *
     * @param target           远端过载等级
     * @param why              远端记录的原因
     * @param remoteTripMillis 远端最近一次翻转时间（毫秒，0 表示远端从未翻转）
     * @param source           指标来源标签（如 gm-sync）
     * @return 是否发生了本地状态变化
     */
    public static boolean syncFrom(OverloadLevel target, String why, long remoteTripMillis, String source) {
        if (!enabled()) {
            log.warn("过载保护已禁用，忽略同步请求: target={}, why={}", target, why);
            return false;
        }
        OverloadLevel from = level;
        if (remoteTripMillis < lastTripMillis) {
            // 过期同步：本地有更新的状态（如 watchdog 刚自动置位），拒绝被旧广播回滚
            log.warn("忽略过期的熔断状态同步: remote={}@{}ms, local={}@{}ms",
                    target, remoteTripMillis, from, lastTripMillis);
            return false;
        }
        if (from == target && remoteTripMillis == lastTripMillis) {
            return false; // 完全重复（周期对账），幂等跳过
        }
        level = target;
        reason = why == null ? "" : why;
        lastTripMillis = remoteTripMillis;
        TRIP_COUNT.incrementAndGet();

        MetricsManager.increment(METRIC_TRIP,
                "from", from.name(), "to", target.name(), "source", source == null ? "unknown" : source);
        ensureLevelGauge();

        if (target.isDegraded()) {
            log.error("⚠️ 过载保护已同步置位: {} → {}, 来源={}, 原因={}", from, target, source, reason);
        } else {
            log.warn("过载保护已同步解除: {} → {}, 来源={}, 原因={}", from, target, source, reason);
        }
        return true;
    }

    /**
     * 幂等注册过载等级 Gauge（持续观测 volatile 字段，无需每次翻转重新注册）。
     * <p>注册失败（如 Metrics 未初始化）不得影响熔断主流程。
     */
    private static void ensureLevelGauge() {
        if (LEVEL_GAUGE_REGISTERED) {
            return;
        }
        synchronized (CircuitBreaker.class) {
            if (LEVEL_GAUGE_REGISTERED) {
                return;
            }
            try {
                MetricsManager.gauge(METRIC_LEVEL, CircuitBreaker.class,
                        ignored -> CircuitBreaker.level.level());
                LEVEL_GAUGE_REGISTERED = true;
            } catch (Throwable t) {
                // Metrics 未初始化（单测/未开启监控）：跳过，不影响熔断能力
                log.debug("注册过载等级 Gauge 失败，跳过: {}", t.getMessage());
            }
        }
    }

    /**
     * Watchdog 检出线程卡死时的联动入口。
     * <p>
     * 这是 L1（发现）→ L3（处置）的连接点：此前 {@code ThreadWatchdog} 只打日志 + 计数，
     * 检出卡死后无任何处置动作；现在可自动置位 CRITICAL，
     * 使系统在无人值守时也能收缩影响面。
     *
     * @param threadName 卡死线程名
     * @param stuckSec   已卡死秒数
     */
    public static void onThreadStuck(String threadName, long stuckSec) {
        if (!autoTripOnThreadStuck()) {
            log.warn("检出线程卡死但自动置位已关闭: thread={}, stuckSec={}", threadName, stuckSec);
            return;
        }
        trip(OverloadLevel.CRITICAL,
                "线程疑似死循环: " + threadName + " (卡死约 " + stuckSec + "s)",
                "watchdog");
    }

    // ==================== 观测 ====================

    /** 最近一次翻转原因。 */
    public static String reason() {
        return reason;
    }

    /** 最近一次翻转时间（毫秒，0 表示从未翻转）。 */
    public static long lastTripMillis() {
        return lastTripMillis;
    }

    /** 累计翻转次数。 */
    public static long tripCount() {
        return TRIP_COUNT.get();
    }

    /**
     * 当前状态快照（供 GM HTTP 接口返回）。
     */
    public static String snapshot() {
        return "{\"level\":\"" + level.name()
                + "\",\"degraded\":" + level.isDegraded()
                + ",\"reason\":\"" + reason.replace("\"", "'")
                + "\",\"lastTripMillis\":" + lastTripMillis
                + ",\"tripCount\":" + TRIP_COUNT.get()
                + ",\"enabled\":" + enabled() + "}";
    }

    /** 仅供测试重置全部状态。 */
    public static void resetForTest() {
        level = OverloadLevel.NORMAL;
        reason = "";
        lastTripMillis = 0L;
        TRIP_COUNT.set(0L);
    }

    // ==================== 配置 ====================

    /** 过载保护总开关。 */
    public static boolean enabled() {
        return getBoolean("circuit-breaker.enabled", true);
    }

    /** Watchdog 检出线程卡死时是否自动置位。 */
    public static boolean autoTripOnThreadStuck() {
        return getBoolean("circuit-breaker.auto-trip-on-thread-stuck", true);
    }

    /** 自动置位后尝试自动恢复的间隔（毫秒）；&lt;=0 表示不自动恢复。 */
    public static long autoRecoverMillis() {
        return getLong("circuit-breaker.auto-recover-ms", 60_000L);
    }

    private static boolean getBoolean(String key, boolean def) {
        try {
            return AppConfig.getBoolean(key, def);
        } catch (Throwable t) {
            return def;
        }
    }

    private static long getLong(String key, long def) {
        try {
            return AppConfig.getLong(key, def);
        } catch (Throwable t) {
            return def;
        }
    }
}
