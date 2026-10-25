package org.playmore.gateway.net.limiter;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import io.netty.channel.ChannelHandlerContext;
import io.netty.util.AttributeKey;

/**
 * 客户端消息频率限流器（Netty Channel 版）。
 * <p>
 * <b>算法</b>：毫秒精度分桶滑动窗口（见 {@link SlidingWindowCounter}），
 * 阈值与窗口参数全部来自外部化配置 {@link RateLimitConfig}。
 * 状态存放在 Netty Channel Attribute 中，每连接私有、零 GC。
 * <p>
 * <b>相较旧实现的修正</b>：旧版以 {@code currentTimeMillis()/1000} 取整秒为窗口，
 * 秒边界整体清零，可被「第 999ms 打满 + 第 1001ms 再打满」穿透 2 倍配额；
 * 现改为逐桶老化，任意连续窗口区间的总量均受约束（默认 10 桶，残留误差 ≤ 100ms）。
 * <p>
 * <b>与 {@code ConnectionContext} 的关系</b>：当前网关主链路走 Vert.x
 * {@code ServerWebSocket}，限流由 {@code ConnectionContext#tryAcquireRateLimit} 承担；
 * 本类保留用于仍基于 Netty {@code ChannelHandlerContext} 的接入路径，
 * 两者共用同一套配置与同一套滑窗算法，避免出现两种限流口径。
 * <p>
 * <b>线程安全</b>：单连接状态由该连接所属 EventLoop 线程串行访问，无需加锁。
 *
 * @author zhangpeng
 */
public class MessageRateLimiter {

    private static final Logger log = LogManager.getLogger(MessageRateLimiter.class);

    /**
     * 限流状态（存储在 Channel Attribute 中）
     */
    private static final AttributeKey<RateLimitState> RATE_LIMIT_STATE =
            AttributeKey.valueOf("rate_limit_state");

    /**
     * 限流状态：滑动窗口计数器 + 连续超限次数
     */
    private static final class RateLimitState {
        final SlidingWindowCounter counter;
        int violationCount;

        RateLimitState(RateLimitConfig config) {
            this.counter = new SlidingWindowCounter(config.buckets(), config.bucketSpanMs());
        }
    }

    /**
     * 检查消息是否被限流。
     *
     * @param ctx Netty Channel 上下文
     * @return true=通过（允许处理），false=被限流（应丢弃或关闭连接）
     */
    public static boolean tryAcquire(ChannelHandlerContext ctx) {
        return tryAcquire(ctx, RateLimitConfig.get(), System.currentTimeMillis());
    }

    /**
     * 检查消息是否被限流（可注入配置与时间，供测试使用）。
     *
     * @param ctx    Netty Channel 上下文
     * @param config 限流配置
     * @param nowMs  当前时间（毫秒）
     * @return true=通过，false=被限流
     */
    public static boolean tryAcquire(ChannelHandlerContext ctx, RateLimitConfig config, long nowMs) {
        if (!config.enabled()) {
            return true;
        }
        RateLimitState state = ctx.channel().attr(RATE_LIMIT_STATE).get();
        if (state == null) {
            state = new RateLimitState(config);
            ctx.channel().attr(RATE_LIMIT_STATE).set(state);
        }

        int total = state.counter.recordAndGet(nowMs);
        if (total > config.maxMsgPerWindow()) {
            state.violationCount++;
            log.warn("客户端消息限流, channel: {}, count/window: {}, windowMs: {}, violationCount: {}",
                    ctx.channel().remoteAddress(), total, config.windowMs(), state.violationCount);
            return false;
        }

        // 正常通过时重置违规计数（只惩罚持续超限，容忍偶发抖动）
        state.violationCount = 0;
        return true;
    }

    /**
     * 检查是否为恶意连接（连续多次超限）。
     *
     * @param ctx Netty Channel 上下文
     * @return true=恶意连接，应关闭
     */
    public static boolean isMalicious(ChannelHandlerContext ctx) {
        return isMalicious(ctx, RateLimitConfig.get());
    }

    /**
     * 检查是否为恶意连接（可注入配置，供测试使用）。
     */
    public static boolean isMalicious(ChannelHandlerContext ctx, RateLimitConfig config) {
        RateLimitState state = ctx.channel().attr(RATE_LIMIT_STATE).get();
        return state != null && state.violationCount >= config.maxViolationCount();
    }
}
