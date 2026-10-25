package org.playmore.gateway.net;

import io.vertx.core.http.ServerWebSocket;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;
import org.playmore.common.msg.ChannelId;
import org.playmore.gateway.net.limiter.RateLimitConfig;
import org.playmore.gateway.net.limiter.SlidingWindowCounter;

import javax.crypto.spec.SecretKeySpec;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * WebSocket 连接上下文（替代 Netty ChannelHandlerContext + ChannelAttr）
 * <p>
 * 封装单个 WebSocket 连接的所有状态信息：
 * <ul>
 *   <li>Vertx {@link ServerWebSocket} 实例（替代 Netty {@code ChannelHandlerContext}）</li>
 *   <li>连接属性（替代 Netty {@code AttributeKey}）</li>
 *   <li>定时器 ID（替代 Netty {@code IdleStateHandler}）</li>
 * </ul>
 *
 * @author zhangpeng
 */
@Getter
@Setter
public class ConnectionContext {

    /**
     * 连接关闭发起方
     */
    public enum CloseInitiator {
        /**
         * 客户端自发断开（close 帧/网络异常）
         */
        CLIENT,
        /**
         * 服务端主动关闭（慢玩家 kick、限流、确认超时、游戏服下线等）
         */
        SERVER
    }

    /**
     * Vert.x WebSocket 连接实例
     */
    private final ServerWebSocket webSocket;

    /**
     * 玩家角色ID
     */
    private volatile Long roleId;

    /**
     * 账号唯一ID（连接确认阶段校验 token 后写入，来自账号服）
     */
    private volatile Long accountId;

    /**
     * 客户端唯一连接标识
     */
    private volatile ChannelId channelId;

    /**
     * 绑定的游戏服ID
     */
    private volatile Integer gameServerId;

    /**
     * AES 会话密钥（连接确认后设置）。
     * <p>不可变密钥对象，上行解密与下行加密两个 event-loop 线程可安全并发读取；
     * 加解密的 nonce/状态均为方法局部量（见 {@code CodecUtil}），无需实例级加锁。
     */
    private volatile SecretKeySpec aesKey;

    /**
     * 最后一次请求时间（用于防快速重复请求）
     */
    private volatile Long rqTime;

    /**
     * 游戏服是否已同步下线（避免重复通知）
     */
    private volatile boolean gameServerSyncOffline = false;

    /**
     * 心跳空闲检测定时器 ID
     */
    private volatile Long idleTimerId;

    /**
     * 上一次重置空闲定时器的时间（毫秒，节流用）。
     * <p>
     * 高频上行场景下避免每消息 cancel+setTimer 的定时器翻动（见
     * {@code VertxWebSocketServerComponent.resetIdleTimer}）。
     * 仅本连接对应的 EventLoop 线程读写（二进制消息与 pong 回调同 event-loop），
     * 无需 volatile/锁。
     */
    private long lastIdleResetMs;

    /**
     * 连接确认检查定时器 ID
     */
    private volatile Long checkTimerId;

    /**
     * 出向合帧器（{@code gateway.outbound.coalesce.enabled=true} 时非 null）。
     * <p>引用者均为本连接的写路径与清理路径；内部自带同步（跨 event-loop offer 安全）。</p>
     */
    private volatile OutboundCoalescer outboundCoalescer;

    /**
     * 是否已关闭（防止重复处理断开逻辑）
     */
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * 是否已完成 CONFIRM 握手（CAS 防重复确认，安全审计 issue 2）。
     * <p>
     * 连接状态机只允许一次 CONFIRM：EventLoop 侧快速检查 + ConfirmTask 侧 CAS 权威判定。
     */
    private final AtomicBoolean confirmed = new AtomicBoolean(false);

    /**
     * 上行防重放序号（方案 A，安全审计 issue 5）：AES 会话建立后，上行业务帧携带
     * 严格递增 seq（明文传输但作为 GCM AAD 参与认证）。本字段记录已通过校验的最末 seq，
     * 下一条合法帧必须等于 {@code lastRecvSeq + 1}（WebSocket 有序可靠传输，无合法乱序）。
     * <p>
     * 仅本连接对应的 EventLoop 线程读写（Vert.x 每连接消息串行），无需 volatile/锁。
     */
    private long lastRecvSeq;

    /**
     * 远端 IP（构造时缓存：断开后 {@code remoteAddress()} 可能不可用；每 IP 配额用）
     */
    private final String remoteIp;

    /**
     * 关闭发起方（首写获胜，见 {@link #markCloseInitiator}）
     */
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    private final AtomicReference<CloseInitiator> closeInitiatorRef = new AtomicReference<>();

    /**
     * 关闭原因（与 closeInitiator 一同写入，仅用于日志/观测）
     */
    @Setter(AccessLevel.NONE)
    private volatile String closeReason;

    // ====== 限流状态（毫秒精度分桶滑动窗口）======
    /**
     * 滑动窗口计数器（懒初始化：仅在首次限流检查时创建，避免为未发消息的连接分配数组）。
     * <p>
     * 单连接私有且非线程安全，依赖「同一连接的消息在同一 EventLoop 线程串行处理」。
     */
    SlidingWindowCounter rateLimitCounter;
    /**
     * 连续超限次数（达到阈值判定为恶意连接）
     */
    int rateLimitViolationCount;

    // ====== 出站背压状态（慢客户端保护）======
    /**
     * 出站写队列首次变满的时间戳（毫秒），0 表示当前不处于背压状态。
     * <p>
     * 单连接私有且非线程安全，依赖「同一连接的写操作在同一 EventLoop 线程串行执行」。
     */
    private long writeQueueFullSinceMs;

    /**
     * 背压期间被丢弃的消息数（观测用）。
     */
    private long droppedMsgCount;

    public ConnectionContext(ServerWebSocket webSocket) {
        this.webSocket = webSocket;
        this.remoteIp = safeHost(webSocket);
    }

    /** 构造期安全取远端 host（连接建立时一定可达；失败仅返回 null，配额侧 fail-open） */
    private static String safeHost(ServerWebSocket ws) {
        try {
            return ws.remoteAddress() == null ? null : ws.remoteAddress().host();
        } catch (Exception e) {
            return null;
        }
    }

    // ======================== Getters & Setters ========================

    /**
     * 标记完成 CONFIRM（CAS）：true=首次（可继续握手），false=已确认过（重复确认，调用方应关闭连接）
     */
    public boolean markConfirmed() {
        return confirmed.compareAndSet(false, true);
    }

    public boolean isConfirmed() {
        return confirmed.get();
    }

    /**
     * 标记连接已关闭
     *
     * @return true=首次标记（需执行清理），false=已被标记过（跳过）
     */
    public boolean markClosed() {
        return closed.compareAndSet(false, true);
    }

    public boolean isClosed() {
        return closed.get();
    }

    /**
     * 标记关闭发起方（首写获胜）。
     * <p>
     * 服务端主动关闭（kick/限流/游戏服下线）由 {@code closeConnection} 在发起 close 前标记
     * {@link CloseInitiator#SERVER}；客户端自发断开/网络异常由 close 回调补标
     * {@link CloseInitiator#CLIENT}。先发生者胜出，保证回传 {@code CLIENT_CLOSING}
     * 到 Game 时可在日志/指标中区分"服务端主动 kick"与"客户端自发断开"。
     *
     * @return true=本次标记生效，false=已有更早的来源标记
     */
    public boolean markCloseInitiator(CloseInitiator initiator, String reason) {
        if (closeInitiatorRef.compareAndSet(null, initiator)) {
            this.closeReason = reason;
            return true;
        }
        return false;
    }

    /**
     * 关闭发起方（可能为 null：尚未走到任何关闭路径）
     */
    public CloseInitiator getCloseInitiator() {
        return closeInitiatorRef.get();
    }

    /**
     * 获取远程地址
     */
    public String getRemoteAddress() {
        try {
            return webSocket.remoteAddress().toString();
        } catch (Exception e) {
            return "unknown";
        }
    }

    /**
     * 获取远程 IP
     */
    public String getIp() {
        try {
            return webSocket.remoteAddress().host();
        } catch (Exception e) {
            return null;
        }
    }

    // ======================== 限流方法 ========================

    /**
     * 消息频率限流检查（毫秒精度分桶滑动窗口）。
     * <p>
     * 阈值与窗口参数由 {@link RateLimitConfig} 外部化配置提供，
     * 入参 {@code maxMsgPerSecond} 仅在配置缺省时作为兜底上限，保持与旧调用方的签名兼容。
     *
     * @param maxMsgPerSecond 调用方给出的兜底阈值（配置存在时以配置为准）
     * @return true=通过, false=被限流
     */
    public boolean tryAcquireRateLimit(int maxMsgPerSecond) {
        return tryAcquireRateLimit(RateLimitConfig.get(), System.currentTimeMillis());
    }

    /**
     * 限流检查（可注入配置与时间，供单元测试精确控制窗口边界）。
     *
     * @param config 限流配置
     * @param nowMs  当前时间（毫秒）
     * @return true=通过, false=被限流
     */
    public boolean tryAcquireRateLimit(RateLimitConfig config, long nowMs) {
        if (!config.enabled()) {
            return true;
        }
        if (rateLimitCounter == null) {
            rateLimitCounter = new SlidingWindowCounter(config.buckets(), config.bucketSpanMs());
        }
        int total = rateLimitCounter.recordAndGet(nowMs);
        if (total > config.maxMsgPerWindow()) {
            rateLimitViolationCount++;
            return false;
        }
        // 正常通过时清零连续超限计数（只惩罚「持续」超限，容忍偶发抖动）
        rateLimitViolationCount = 0;
        return true;
    }

    /**
     * 检查是否为恶意连接（连续多次超限）。
     * <p>
     * 阈值优先取 {@link RateLimitConfig}，入参为兜底以兼容旧签名。
     */
    public boolean isMalicious(int maxViolationCount) {
        return rateLimitViolationCount >= RateLimitConfig.get().maxViolationCount();
    }

    /**
     * 恶意连接判定（可注入配置，供测试使用）。
     */
    public boolean isMalicious(RateLimitConfig config) {
        return rateLimitViolationCount >= config.maxViolationCount();
    }

    /** 当前连续超限次数（观测/测试用）。 */
    public int rateLimitViolationCount() {
        return rateLimitViolationCount;
    }

    // ======================== 出站背压方法 ========================

    /**
     * 记录出站写队列已满，并返回本连接持续处于背压状态的时长。
     * <p>
     * 首次调用记录起始时间并返回 0；后续调用返回距首次的间隔。
     *
     * @param nowMs 当前时间（毫秒）
     * @return 持续背压时长（毫秒）
     */
    public long recordWriteQueueFull(long nowMs) {
        if (writeQueueFullSinceMs == 0) {
            writeQueueFullSinceMs = nowMs;
            return 0;
        }
        droppedMsgCount++;
        return nowMs - writeQueueFullSinceMs;
    }

    /**
     * 出站写队列恢复可写，清除背压状态。
     */
    public void clearWriteQueueFull() {
        writeQueueFullSinceMs = 0;
    }

    /** 背压期间累计丢弃的消息数（观测用）。 */
    public long droppedMsgCount() {
        return droppedMsgCount;
    }

    /**
     * 请求间隔是否过快（用于检测登录消息发送过快）
     */
    public boolean isRqTooFast(long intervalMs) {
        if (rqTime == null) {
            return false;
        }
        return System.currentTimeMillis() - rqTime <= intervalMs;
    }

    @Override
    public String toString() {
        return "ConnectionContext{" +
                "roleId=" + roleId +
                ", channelId=" + channelId +
                ", gameServerId=" + gameServerId +
                ", remote=" + getRemoteAddress() +
                '}';
    }
}
