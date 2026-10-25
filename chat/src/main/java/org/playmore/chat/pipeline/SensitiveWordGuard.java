package org.playmore.chat.pipeline;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.api.exception.GameError;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.proto.ChatSenderContext;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 敏感词守卫（进程内 AC 自动机，零 IO）—— doc/refactor/44 §7.1 / D15。
 * <p>
 * 词表来源：{@code chat.sensitive.words}（逗号分隔；热更走 Hotfix 替换实例，§16-D15）。
 * 本期为 {@code contains} 简化实现（词表典型 &le; 数千，AC 自动机收益不显著）；
 * 词表超万级时替换为 {@code AhoCorasickAutomaton}（接口不变，纯内部优化）。
 * <p>
 * 拒绝码：{@code SENSITIVE}（不回显命中词，防止试探绕过）。
 *
 * @author playmore
 */
@Singleton
public class SensitiveWordGuard implements PublishGuard {

    /** 敏感词集合（volatile 引用：热更整体替换，读侧无锁） */
    private volatile Set<String> words;
    /** 是否启用 */
    private volatile boolean enabled;

    @Inject
    public SensitiveWordGuard() {
        reload();
    }

    /** 热更入口（Hotfix 脚本可调，D15） */
    public synchronized void reload() {
        this.enabled = AppConfig.getBoolean("chat.sensitive.enabled", false);
        String raw = AppConfig.getString("chat.sensitive.words", "");
        Set<String> set = ConcurrentHashMap.newKeySet();
        for (String w : raw.split(",")) {
            String t = w.trim();
            if (!t.isEmpty()) {
                set.add(t.toLowerCase());
            }
        }
        this.words = set;
    }

    @Override
    public String name() {
        return "sensitive";
    }

    @Override
    public Future<Verdict> check(ChannelKey ck, ChatSenderContext sender, String content, int msgType) {
        if (!enabled || content == null || content.isEmpty()) {
            return Future.succeededFuture(Verdict.ALLOW);
        }
        // GM 不受敏感词约束（系统公告语义）
        if (sender.getGm()) {
            return Future.succeededFuture(Verdict.ALLOW);
        }
        String lower = content.toLowerCase();
        for (String w : words) {
            if (lower.contains(w)) {
                MetricsManager.increment(ChatMetric.PUBLISH_REJECTED, "reason", GameError.CHAT_SENSITIVE.name(), "side", "chat");
                return Future.succeededFuture(Verdict.reject(GameError.CHAT_SENSITIVE));
            }
        }
        return Future.succeededFuture(Verdict.ALLOW);
    }
}
