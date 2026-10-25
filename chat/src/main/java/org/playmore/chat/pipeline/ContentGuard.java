package org.playmore.chat.pipeline;

import io.vertx.core.Future;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import org.playmore.api.exception.GameError;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.proto.ChatSenderContext;

/**
 * 内容守卫（纯内存，零 IO）—— 长度 / 空内容 / 消息类型白名单。
 * <p>
 * 上限取自配置 {@code chat.content.max-length}（默认 120，双字算 1）。
 * 拒绝码：{@link GameError#CHAT_CONTENT_EMPTY} / {@link GameError#CHAT_CONTENT_TOO_LONG} /
 * {@link GameError#CHAT_MSG_TYPE_INVALID}。
 *
 * @author playmore
 */
@Singleton
public class ContentGuard implements PublishGuard {

    private final int maxLength;

    @Inject
    public ContentGuard() {
        this.maxLength = AppConfig.getInt("chat.content.max-length", 120);
    }

    @Override
    public String name() {
        return "content";
    }

    @Override
    public Future<Verdict> check(ChannelKey ck, ChatSenderContext sender, String content, int msgType) {
        // 系统频道消息（模板）不受内容长度约束
        if (ck.kind() == org.playmore.chat.channel.ChannelKind.SYSTEM) {
            return Future.succeededFuture(Verdict.ALLOW);
        }
        if (content == null || content.isBlank()) {
            return rejected(GameError.CHAT_CONTENT_EMPTY);
        }
        if (content.length() > maxLength) {
            return rejected(GameError.CHAT_CONTENT_TOO_LONG);
        }
        // 1文本 2表情 3图片 4语音 5模板 6系统（§2.5）；客户端只能发 1/2/3
        if (msgType != 1 && msgType != 2 && msgType != 3) {
            return rejected(GameError.CHAT_MSG_TYPE_INVALID);
        }
        return Future.succeededFuture(Verdict.ALLOW);
    }

    private Future<Verdict> rejected(GameError error) {
        MetricsManager.increment(ChatMetric.PUBLISH_REJECTED, "reason", error.name(), "side", "chat");
        return Future.succeededFuture(Verdict.reject(error));
    }
}
