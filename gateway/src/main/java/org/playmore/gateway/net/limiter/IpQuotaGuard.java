package org.playmore.gateway.net.limiter;

import io.vertx.core.Vertx;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.config.AppConfig;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 每 IP 握手速率与连接数配额守卫（安全审计 issue 2：防单 IP 连接风暴）。
 * <p>
 * 两道独立配额：
 * <ul>
 *   <li><b>握手速率</b>——滑动窗口内每 IP 新建连接尝试次数（含被拒的），
 *       防「无限建连 + 任意发一帧就走」的握手风暴（每次握手都消耗 checkTimer/idleTimer）；</li>
 *   <li><b>连接数</b>——每 IP 同时存活的连接上限，防单 IP 占满全局 {@code MAX_CONNECT} 挤掉真实玩家。</li>
 * </ul>
 * <p>
 * <b>配置</b>（application.conf）：
 * <pre>
 * gateway.ip-quota {
 *   enabled                   = true    # 总开关；false 时全部放行（本地调试）
 *   max-connections-per-ip    = 50      # 每 IP 同时存活连接上限（NAT 大局域网可调高）
 *   max-handshakes-per-window = 20      # 窗口内每 IP 握手尝试上限
 *   window-ms                 = 10000   # 握手窗口长度
 *   buckets                   = 10      # 窗口分桶数
 *   cleanup-interval-seconds  = 300     # 空闲条目清理周期
 * }
 * </pre>
 * <p>
 * <b>线程安全</b>：条目级 {@link AtomicInteger} + {@link SlidingWindowCounter} 非线程安全，
 * 但本守卫的握手计数来自多个 EventLoop 线程的并发 {@code webSocketHandler}——分桶计数在并发下
 * 最坏丢失个别计数，配额判定是数量级防护，该误差可接受（无需加锁放大临界区）。
 * <p>
 * fail-open：配置关闭 / IP 不可知（null）时放行——配额是保护手段，不应成为正常连接的故障点。
 *
 * @author playmore
 */
public final class IpQuotaGuard {

    private static final Logger log = LogManager.getLogger(IpQuotaGuard.class);

    /** 默认：每 IP 50 条并存连接（家庭 NAT 正常场景富余，单 IP 连接风暴被压制 200 倍） */
    static final int DEFAULT_MAX_CONNECTIONS_PER_IP = 50;
    /** 默认：10 秒窗口内每 IP 至多 20 次握手尝试 */
    static final int DEFAULT_MAX_HANDSHAKES_PER_WINDOW = 20;
    static final long DEFAULT_WINDOW_MS = 10_000L;
    static final int DEFAULT_BUCKETS = 10;
    static final long DEFAULT_CLEANUP_INTERVAL_SECONDS = 300L;

    /** 握手准入结果 */
    public record HandshakeVerdict(boolean allowed, String reason) {
        static final HandshakeVerdict OK = new HandshakeVerdict(true, null);
    }

    /** 每 IP 计数条目 */
    private static final class IpEntry {
        final AtomicInteger liveConns = new AtomicInteger();
        final SlidingWindowCounter handshakes;
        volatile long lastTouchMs;

        IpEntry(int buckets, long bucketSpanMs) {
            this.handshakes = new SlidingWindowCounter(buckets, bucketSpanMs);
        }
    }

    private final boolean enabled;
    private final int maxConnsPerIp;
    private final int maxHandshakesPerWindow;
    private final int buckets;
    private final long bucketSpanMs;
    private final long cleanupIntervalMs;

    private final ConcurrentMap<String, IpEntry> entries = new ConcurrentHashMap<>();
    private volatile Long cleanupTimerId;

    public IpQuotaGuard() {
        this.enabled = AppConfig.getBoolean("gateway.ip-quota.enabled", true);
        this.maxConnsPerIp = positive(AppConfig.getInt("gateway.ip-quota.max-connections-per-ip",
                DEFAULT_MAX_CONNECTIONS_PER_IP), DEFAULT_MAX_CONNECTIONS_PER_IP);
        this.maxHandshakesPerWindow = positive(AppConfig.getInt("gateway.ip-quota.max-handshakes-per-window",
                DEFAULT_MAX_HANDSHAKES_PER_WINDOW), DEFAULT_MAX_HANDSHAKES_PER_WINDOW);
        long windowMs = positiveL(AppConfig.getLong("gateway.ip-quota.window-ms", DEFAULT_WINDOW_MS), DEFAULT_WINDOW_MS);
        this.buckets = Math.min(100, positive(AppConfig.getInt("gateway.ip-quota.buckets", DEFAULT_BUCKETS), DEFAULT_BUCKETS));
        this.bucketSpanMs = Math.max(1L, (windowMs + buckets - 1) / buckets);
        long cleanupSeconds = positiveL(AppConfig.getLong("gateway.ip-quota.cleanup-interval-seconds",
                DEFAULT_CLEANUP_INTERVAL_SECONDS), DEFAULT_CLEANUP_INTERVAL_SECONDS);
        this.cleanupIntervalMs = cleanupSeconds * 1000L;
    }

    private static int positive(int v, int fallback) {
        return v > 0 ? v : fallback;
    }

    private static long positiveL(long v, long fallback) {
        return v > 0 ? v : fallback;
    }

    /**
     * 启动空闲条目清理定时器（由服务器组件 start 调用）。
     */
    public void start(Vertx vertx) {
        if (!enabled || vertx == null) {
            return;
        }
        cleanupTimerId = vertx.setPeriodic(cleanupIntervalMs, id -> cleanup());
    }

    /**
     * 停止清理定时器（由服务器组件 stop 调用）。
     */
    public void stop(Vertx vertx) {
        Long timerId = cleanupTimerId;
        if (timerId != null && vertx != null) {
            vertx.cancelTimer(timerId);
        }
        entries.clear();
    }

    /**
     * 握手准入检查（新建 WebSocket 连接时调用，只计握手不占连接配额）。
     *
     * @param ip    远端 IP（null 时 fail-open 放行）
     * @param nowMs 当前时间（毫秒）
     * @return 准许/拒绝及原因
     */
    public HandshakeVerdict tryAcquireHandshake(String ip, long nowMs) {
        if (!enabled || ip == null) {
            return HandshakeVerdict.OK;
        }
        IpEntry entry = entries.computeIfAbsent(ip, k -> new IpEntry(buckets, bucketSpanMs));
        entry.lastTouchMs = nowMs;

        int liveConns = entry.liveConns.get();
        if (liveConns >= maxConnsPerIp) {
            return new HandshakeVerdict(false, "connections=" + liveConns + ">=" + maxConnsPerIp);
        }
        int handshakes = entry.handshakes.recordAndGet(nowMs);
        if (handshakes > maxHandshakesPerWindow) {
            return new HandshakeVerdict(false, "handshakes=" + handshakes + ">" + maxHandshakesPerWindow);
        }
        return HandshakeVerdict.OK;
    }

    /**
     * 连接确立（握手通过、连接计数成功后调用）。
     */
    public void onConnected(String ip) {
        if (!enabled || ip == null) {
            return;
        }
        IpEntry entry = entries.computeIfAbsent(ip, k -> new IpEntry(buckets, bucketSpanMs));
        entry.liveConns.incrementAndGet();
        entry.lastTouchMs = System.currentTimeMillis();
    }

    /**
     * 连接断开（handleDisconnect 统一清理路径调用，幂等安全）。
     */
    public void onDisconnected(String ip) {
        if (!enabled || ip == null) {
            return;
        }
        entries.computeIfPresent(ip, (k, e) -> {
            e.liveConns.decrementAndGet();
            e.lastTouchMs = System.currentTimeMillis();
            return e;
        });
    }

    /**
     * 清理空闲条目：无存活连接且超过 2 个握手窗口未活跃的 IP 移除，防 map 无限膨胀。
     */
    private void cleanup() {
        long staleBefore = System.currentTimeMillis() - 2 * bucketSpanMs * buckets;
        entries.entrySet().removeIf(e -> e.getValue().liveConns.get() <= 0
                && e.getValue().lastTouchMs < staleBefore);
        if (log.isDebugEnabled()) {
            log.debug("IP 配额条目清理完成, 剩余条目: {}", entries.size());
        }
    }
}
