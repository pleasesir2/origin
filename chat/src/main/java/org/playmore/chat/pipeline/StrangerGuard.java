package org.playmore.chat.pipeline;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.api.exception.GameError;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.chat.channel.ChannelKind;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.proto.ChatSenderContext;

import java.util.List;

/**
 * 陌生人守卫（1 次 Redis INCR，§4.3-Q5）—— 私聊专用。
 * <p>
 * 规则：陌生人（有来有往之前的单向发起方）N 分钟内最多向 M 个不同对象发起私聊。
 * 窗口 key：{@code chat:stranger:{roleId}:{window}}（INCR + EXPIRE NX），
 * 成员 key：{@code chat:stranger:seen:{roleId}:{peer}}（SET NX）。
 * 双向通信后解除限制（收到回信即视为已建立会话——本守卫只防骚扰首触达，不做完整状态机）。
 * <p>
 * 拒绝码：{@code STRANGER_LIMIT}。
 *
 * @author playmore
 */
@Singleton
public class StrangerGuard implements PublishGuard {

    /** 窗口（秒） */
    private final int windowSeconds;
    /** 窗口内最多触达陌生人数量 */
    private final int maxStrangers;

    private final RedisManagerComponent redis;

    @Inject
    public StrangerGuard(RedisManagerComponent redis) {
        this.redis = redis;
        this.windowSeconds = AppConfig.getInt("chat.stranger.window-seconds", 600);
        this.maxStrangers = AppConfig.getInt("chat.stranger.max-targets", 5);
    }

    @Override
    public String name() {
        return "stranger";
    }

    @Override
    public Future<Verdict> check(ChannelKey ck, ChatSenderContext sender, String content, int msgType) {
        if (ck.kind() != ChannelKind.PRIVATE || maxStrangers <= 0) {
            return Future.succeededFuture(Verdict.ALLOW);
        }
        long roleId = sender.getRoleId();
        long peer = ck.peerOf(roleId);
        String seenKey = "chat:stranger:seen:" + roleId + ":" + peer;
        // SET NX：已触达过（或对方先发过）直接放行
        return redis.getApi().set(List.of(seenKey, "1", "NX", "EX", String.valueOf(windowSeconds)))
                .compose(setResult -> {
                    if (setResult != null) {
                        // 首次触达该对象：窗口计数 +1（INCR + EXPIRE）
                        String windowKey = "chat:stranger:" + roleId + ":" + (System.currentTimeMillis() / 1000 / windowSeconds);
                        return redis.getApi().incr(windowKey)
                                .compose(cnt -> redis.getApi().expire(List.of(windowKey, String.valueOf(windowSeconds)))
                                        .map(v -> cnt.toLong()))
                                .map(count -> {
                                    if (count > maxStrangers) {
                                        MetricsManager.increment(ChatMetric.PUBLISH_REJECTED, "reason", GameError.CHAT_STRANGER_LIMIT.name(), "side", "chat");
                                        return Verdict.reject(GameError.CHAT_STRANGER_LIMIT);
                                    }
                                    return Verdict.ALLOW;
                                });
                    }
                    return Future.succeededFuture(Verdict.ALLOW);
                })
                .recover(t -> {
                    // Redis 异常：放行（可用性优先）
                    return Future.succeededFuture(Verdict.ALLOW);
                });
    }
}
