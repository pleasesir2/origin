package org.playmore.chat.pipeline;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.api.exception.GameError;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.chat.channel.ChannelKind;
import org.playmore.chat.store.ChatBlockStore;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.proto.ChatSenderContext;

/**
 * 拉黑守卫（docs/refactor/45 §7.4）—— 私聊专用，唯一拦截点。
 * <p>
 * 数据源 {@link ChatBlockStore}：Redis Hash {@code chat:blk:{blocker}}（版本化 + 墓碑），
 * 冷 miss 回源 Mongo 权威。判定发生在写入之前（不占 mid 水位、不进 Stream、不扇出）。
 * 只有私聊检查（世界频道不存在拉黑语义，热路径零新增 IO）；
 * game 已校验过的发言（preValidated）仍复查拉黑——拉黑关系变更不走 game 内存，
 * 是最典型的"game 校验不了"的项。
 * <p>
 * 拒绝码：{@code BLOCKED}（对发送方模糊化，防试探）。
 *
 * @author playmore
 */
@Singleton
public class BlockGuard implements PublishGuard {

    private final ChatBlockStore blockStore;

    @Inject
    public BlockGuard(ChatBlockStore blockStore) {
        this.blockStore = blockStore;
    }

    @Override
    public String name() {
        return "block";
    }

    @Override
    public Future<Verdict> check(ChannelKey ck, ChatSenderContext sender, String content, int msgType) {
        // 仅私聊有拉黑语义（世界/联盟/系统频道不过滤，docs/refactor/45 §D1）
        if (ck.kind() != ChannelKind.PRIVATE) {
            return Future.succeededFuture(Verdict.ALLOW);
        }
        if (!AppConfig.getBoolean("chat.block.enabled", true)) {
            return Future.succeededFuture(Verdict.ALLOW);
        }
        // 方向语义（单向拉黑，微信式）：「A 拉黑 B ⇒ B 无法给 A 发消息」。
        // 此处 sender = 发送者 B，blocker = peerOf(B) = 接收方 A（拉黑发起人）——
        // 查"接收方 A 是否拉黑了发送者 B"。单向：A 拉黑 B 不影响 A 主动给 B 发
        //（那时查的是 B 的名单，§4.3-Q5）。
        long blocker = ck.peerOf(sender.getRoleId());
        return blockStore.isBlocked(blocker, sender.getRoleId())
                .map(blocked -> {
                    if (blocked) {
                        MetricsManager.increment(ChatMetric.PUBLISH_REJECTED,
                                "reason", GameError.CHAT_BLOCKED.name(), "side", "chat");
                        return Verdict.reject(GameError.CHAT_BLOCKED);   // 模糊化，防试探
                    }
                    return Verdict.ALLOW;
                })
                .recover(t -> {
                    // 存储层全部异常已在 Store 内计指标；此处只决定放行/拦截策略
                    boolean failOpen = AppConfig.getBoolean("chat.block.fail-open", true);
                    MetricsManager.increment(ChatMetric.BLOCK_OP, "op", "check",
                            "result", failOpen ? "fail_open" : "fail_closed", "side", "chat");
                    return Future.succeededFuture(failOpen ? Verdict.ALLOW : Verdict.reject(GameError.CHAT_BLOCKED));
                });
    }
}
