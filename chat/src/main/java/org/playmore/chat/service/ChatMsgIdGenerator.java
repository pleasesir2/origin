package org.playmore.chat.service;

import com.google.inject.Singleton;
import org.playmore.api.transport.ServerIdAllocator;

/**
 * 聊天消息全局唯一 id 生成器（Snowflake 变体，doc/refactor/44 §7.1-②）。
 * <p>
 * 64 bit 布局：1 符号位 + 41 时间戳（毫秒，约 69 年）+ 6 节点 + 16 序列。
 * <ul>
 *   <li>节点位取 {@code transport.server-id}（P0 多实例地基：实例间唯一即 uid 全局唯一）</li>
 *   <li>序列 16 bit：单实例单毫秒 65536 个，聊天场景余量充足</li>
 * </ul>
 * uid 唯一性仅用于幂等占位 / 观测对账；消息顺序由频道内 mid 保证（C6/C7），
 * uid <b>不承担排序语义</b>。
 *
 * @author playmore
 */
@Singleton
public final class ChatMsgIdGenerator {

    /** 纪元（2026-01-01T00:00:00Z，聊天服务上线纪元） */
    private static final long EPOCH = 1767225600000L;

    private static final int NODE_BITS = 6;
    private static final int SEQ_BITS = 16;
    private static final long MAX_SEQ = (1L << SEQ_BITS) - 1;

    private final long nodeId;

    private long lastTs = -1L;
    private long seq = 0L;

    public ChatMsgIdGenerator() {
        // serverId 经 ServerIdAllocator 解析（显式配置 / Redis 自动分配，多实例天然不冲突）；
        // 超出 64 范围取模（uid 冲突概率可忽略：同一毫秒 + 同节点号 + 同序列才碰撞，
        // 且幂等占位已有 clientMsgId 兜底）
        this.nodeId = Math.floorMod(ServerIdAllocator.serverId(), 1 << NODE_BITS);
    }

    /**
     * 生成下一个 uid（线程安全）。
     */
    public synchronized long next() {
        long now = System.currentTimeMillis();
        if (now < lastTs) {
            // 时钟回拨（NTP 校正）：借下一毫秒（消息顺序本就由 mid 保证，uid 无排序语义）
            now = lastTs;
        }
        if (now == lastTs) {
            seq = (seq + 1) & MAX_SEQ;
            if (seq == 0) {
                now = ++lastTs;   // 本毫秒序列耗尽：顺延
            }
        } else {
            seq = 0;
        }
        lastTs = now;
        return ((now - EPOCH) << (NODE_BITS + SEQ_BITS))
                | (nodeId << SEQ_BITS)
                | seq;
    }
}
