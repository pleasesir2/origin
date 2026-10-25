package org.playmore.chat.pipeline;

import io.vertx.core.Future;
import org.playmore.api.exception.GameError;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.common.transport.proto.ChatSenderContext;

/**
 * 发言守卫（doc/refactor/44 §7.1-pipeline / §4.3-Q5）。
 * <p>
 * 每个守卫只做一件事，返回 {@link Verdict}；全部通过才进入定序。
 * 守卫可并查（Redis 类）或纯内存（内容类）——由 {@link ChatPipeline} 编排。
 *
 * @author playmore
 */
public interface PublishGuard {

    /**
     * 校验一次发言。
     *
     * @param ck      频道 key（已按 kind + 权威 scopeId 计算）
     * @param sender  发送者上下文（game 权威填充 / GM 自带系统身份）
     * @param content 消息内容
     * @param msgType 消息类型
     */
    Future<Verdict> check(ChannelKey ck, ChatSenderContext sender, String content, int msgType);

    /** 守卫名（日志 / 指标 tag） */
    String name();

    /**
     * 裁决结果。
     *
     * @param allowed 是否放行
     * @param error   拒绝错误码（allowed=false 时必填；{@link GameError} 统一错误码，
     *                出协议时直接取 {@link GameError#getCode()}）
     * @param cdMs    限流冷却剩余毫秒（仅 {@link GameError#CHAT_COOLDOWN} 类拒绝有效）
     */
    record Verdict(boolean allowed, GameError error, long cdMs) {

        public static final Verdict ALLOW = new Verdict(true, null, 0);

        public static Verdict reject(GameError error) {
            return new Verdict(false, error, 0);
        }

        public static Verdict rateLimited(long cdMs) {
            return new Verdict(false, GameError.CHAT_COOLDOWN, cdMs);
        }
    }
}
