package org.playmore.chat.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.exception.GameError;
import org.playmore.chat.store.ChatBlockStore;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.proto.*;

import java.util.List;

/**
 * 私聊黑名单服务（docs/refactor/45 §7.3）。
 * <p>
 * 职责：功能开关 → 参数校验 → 昵称消毒 → 委托 {@link ChatBlockStore} → 审计日志 + 指标 → proto 组装。
 * <b>无本地状态</b>（任意 chat 实例可服务任意请求）。
 * <p>
 * await 顺序编排（doc/refactor/47 §5.1）：运行在 Provider 虚拟线程执行域；
 * 黑名单并发正确性由 Mongo 版本号 + Redis Lua 版本检查保证（docs/refactor/45），
 * 不依赖本地执行顺序（doc/refactor/47 §2.2）。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatBlockService {

    /**
     * op 常量（与客户端协议一致）
     */
    public static final int OP_ADD = 1;
    public static final int OP_REMOVE = 2;
    public static final int OP_CLEAR = 3;

    private final ChatBlockStore store;

    @Inject
    public ChatBlockService(ChatBlockStore store) {
        this.store = store;
    }

    public Future<ChatBlockRs> block(ChatBlockRq rq) {
        int limit = ChatBlockStore.maxSize();
        if (!AppConfig.getBoolean("chat.block.enabled", true)) {
            return Future.succeededFuture(rs(GameError.CHAT_BLOCK_DISABLED, rq, 0, limit));
        }
        long owner = rq.getRoleId();
        long target = rq.getTargetRoleId();
        int op = rq.getOp();
        if (owner <= 0 || op < OP_ADD || op > OP_CLEAR
                || (op != OP_CLEAR && (target <= 0 || target == owner))) {
            MetricsManager.increment(ChatMetric.BLOCK_OP, "op", String.valueOf(op),
                    "result", "bad_param", "side", rq.getByGm() ? "gm" : "player");
            return Future.succeededFuture(rs(GameError.CHAT_BLOCK_TARGET_INVALID, rq, 0, limit));
        }
        String name = sanitizeName(rq.getTargetName());
        Future<ChatBlockStore.MutateResult> action = switch (op) {
            case OP_ADD -> store.add(owner, target, name, rq.getByGm());
            case OP_REMOVE -> store.remove(owner, target, rq.getByGm());
            default -> store.clear(owner, rq.getByGm());
        };
        try {
            ChatBlockStore.MutateResult r = PmFuture.await(action);
            String result = r.ok() ? "ok" : r.reason().toLowerCase();
            MetricsManager.increment(ChatMetric.BLOCK_OP, "op", String.valueOf(op),
                    "result", result, "side", rq.getByGm() ? "gm" : "player");
            // 审计（结构化；GM 操作必留痕）
            log.info("[block] op={} owner={} target={} byGm={} operator={} result={} total={}",
                    op, owner, target, rq.getByGm(),
                    rq.getOperator().isEmpty() ? "player" : rq.getOperator(), result, r.total());
            if (r.ok()) {
                return Future.succeededFuture(rs(GameError.OK, rq, r.total(), limit));
            }
            GameError code = switch (r.reason()) {
                case "LIMIT" -> GameError.CHAT_BLOCK_FULL;
                case "NOT_FOUND" -> GameError.CHAT_BLOCK_NOT_FOUND;
                case "CONFLICT" -> GameError.SERVER_IS_BUSY;        // doc/49 D12：条件更新竞态耗尽重试（可重试语义）
                default -> GameError.SERVER_EXCEPTION;
            };
            return Future.succeededFuture(rs(code, rq, r.total(), limit));
        } catch (Throwable t) {
            log.error("[block] 异常 owner={} target={} op={}", owner, target, op, t);
            return Future.succeededFuture(rs(GameError.SERVER_EXCEPTION, rq, 0, limit));
        }
    }

    public Future<ChatBlockListRs> blockList(ChatBlockListRq rq) {
        int limit = Math.clamp(rq.getLimit() <= 0 ? ChatBlockStore.maxSize() : rq.getLimit(), 1,
                ChatBlockStore.maxSize());
        try {
            List<ChatBlockStore.BlockEntry> entries =
                    PmFuture.await(store.list(rq.getRoleId(), limit));
            ChatBlockListRs.Builder b = ChatBlockListRs.newBuilder()
                    .setCode(GameError.OK.getCode())
                    .setLimit(ChatBlockStore.maxSize());
            for (ChatBlockStore.BlockEntry e : entries) {
                b.addEntries(ChatBlockEntryView.newBuilder()
                        .setRoleId(e.roleId())
                        .setName(e.name())
                        .setBlockTime(e.blockTime())
                        .build());
            }
            return Future.succeededFuture(b.build());
        } catch (Throwable t) {
            log.error("[blockList] 读取失败 roleId={}", rq.getRoleId(), t);
            return Future.succeededFuture(ChatBlockListRs.newBuilder()
                    .setCode(GameError.SERVER_EXCEPTION.getCode())
                    .setLimit(ChatBlockStore.maxSize()).build());
        }
    }

    /**
     * 昵称消毒（D7）：剔除控制字符 → trim → 截断。
     * <b>只用于展示</b>，任何判定都不看它。
     */
    private static String sanitizeName(String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        String s = raw.replaceAll("\\p{Cntrl}", "").trim();
        int max = AppConfig.getInt("chat.block.name-max-len", 24);
        return s.length() > max ? s.substring(0, max) : s;
    }

    private static ChatBlockRs rs(GameError code, ChatBlockRq rq, int total, int limit) {
        return ChatBlockRs.newBuilder()
                .setCode(code.getCode())
                .setTargetRoleId(rq.getTargetRoleId())
                .setOp(rq.getOp())
                .setTotal(total)
                .setLimit(limit)
                .build();
    }
}
