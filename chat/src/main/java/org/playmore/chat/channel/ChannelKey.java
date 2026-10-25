package org.playmore.chat.channel;

import org.jetbrains.annotations.NotNull;
import org.playmore.common.chat.ChatKeys;

import java.util.regex.Pattern;

/**
 * 统一频道寻址模型（doc/refactor/44 §6）。
 * <p>
 * {@code ChannelKey = (kind, scopeId)} —— <b>会话身份是纯计算结果，不是存出来的</b>：
 * 双方任意一侧、任意 chat 实例对同样的参数算出<b>同一个 key</b>（零 IO 定位、天然幂等、
 * 消灭"并发建房"，§4.3-Q1）。
 * <p>
 * Redis key 布局（doc/refactor/49 D6）：key 生成统一委托 {@link ChatKeys}（唯一真相源）——
 * cell 布局（默认）下频道域 key 带 cell hash tag {@code {cN}}（发布 Lua 4 KEYS 同 slot，
 * Cluster 兼容 + per-cell 归档）；legacy 布局（{@code chat.cell.enabled=false}）与 doc/44 等价。
 * <pre>
 *   meta   : chat:{cN}:ch:<ck>:m    Hash（mid 水位 / lts / cts / lease / lc / 私聊双方昵称快照）
 *   stream : chat:{cN}:ch:<ck>:s    Stream（最近 N 条热态消息）
 * </pre>
 * Mongo 冷态（统一集合 chat_msg，ck 字段区分频道）。
 *
 * @author playmore
 */
public record ChannelKey(ChannelKind kind, String scopeId) {

    /**
     * scopeId 白名单正则（防 key 注入，§15-N1；parse 仅内部/GM 使用）
     */
    private static final Pattern SCOPE_PATTERN = Pattern.compile("^[0-9A-Za-z_-]{1,48}$");

    private String tag() {
        return kind.code() + ":" + scopeId;
    }

    /**
     * Redis meta Hash key（水位 / 定序点 / 租约 / 会话快照）—— 布局委托 ChatKeys（doc/49 D6）
     */
    public String metaKey() {
        return ChatKeys.channelMeta(canonical(), ChatCellConfig.cells(), ChatCellConfig.enabled());
    }

    /**
     * Redis Stream key（热态最近消息）—— 布局委托 ChatKeys（doc/49 D6）
     */
    public String streamKey() {
        return ChatKeys.channelStream(canonical(), ChatCellConfig.cells(), ChatCellConfig.enabled());
    }

    /**
     * 归档 Stream key（per-cell，D6：ChatArchiveActor 按 cell 轮询）
     */
    public String archiveKey() {
        return ChatKeys.archiveStreamOf(canonical(), ChatCellConfig.cells(), ChatCellConfig.enabled());
    }

    /**
     * mid 重建单飞锁 key（D7：ChatMidRepairService 持锁重建）
     */
    public String rebuildKey() {
        return ChatKeys.rebuildLock(canonical(), ChatCellConfig.cells(), ChatCellConfig.enabled());
    }

    /**
     * 热窗口恢复单飞锁 key（doc/50 §10.2：与 mid 重建锁不同后缀、同一 {cN} slot）
     */
    public String hotWindowRebuildKey() {
        return ChatKeys.hotWindowRebuildLock(canonical(), ChatCellConfig.cells(), ChatCellConfig.enabled());
    }

    /**
     * 空频道负缓存标记 key（doc/50 §10.5：短 TTL「Mongo 确认无历史」标记，同 slot）
     */
    public String hotWindowEmptyMarkKey() {
        return ChatKeys.hotWindowEmptyMark(canonical(), ChatCellConfig.cells(), ChatCellConfig.enabled());
    }

    /**
     * 幂等占位 key（D6：与频道同 slot，发布 Lua 内原子判定）
     */
    public String idemKey(long roleId, String clientMsgId) {
        return ChatKeys.idem(canonical(), roleId, clientMsgId, ChatCellConfig.cells(), ChatCellConfig.enabled());
    }

    /**
     * 规范名（Mongo ck 字段 / 网关订阅表 key / 归档队列载荷）
     */
    public String canonical() {
        return tag();
    }

    @NotNull
    @Override
    public String toString() {
        return canonical();
    }

    // ======================== 频道工厂（纯计算，零 IO） ========================

    public static ChannelKey world(int zoneId) {
        return new ChannelKey(ChannelKind.WORLD, String.valueOf(zoneId));
    }

    public static ChannelKey alliance(long allianceId) {
        return new ChannelKey(ChannelKind.ALLIANCE, String.valueOf(allianceId));
    }

    public static ChannelKey system(int zoneId) {
        return new ChannelKey(ChannelKind.SYSTEM, String.valueOf(zoneId));
    }

    public static ChannelKey region(int zoneId, int regionId) {
        return new ChannelKey(ChannelKind.REGION, zoneId + "-" + regionId);
    }

    /**
     * 私聊：确定性寻址（小 id 在前），双方任意一侧计算结果相同（§4.3-Q1）。
     */
    public static ChannelKey privateChat(long a, long b) {
        long lo = Math.min(a, b), hi = Math.max(a, b);
        if (lo == hi) {
            throw new IllegalArgumentException("不能与自己私聊: " + a);
        }
        if (lo <= 0) {
            throw new IllegalArgumentException("私聊双方 roleId 必须为正: " + a + ", " + b);
        }
        return new ChannelKey(ChannelKind.PRIVATE, lo + "-" + hi);
    }

    // ======================== 私聊辅助（meta 昵称快照 / 扩散目标） ========================

    /**
     * 私聊：发送者在 min/max 的哪一侧 —— 决定昵称快照写 n1 还是 n2（§5.6.1-b）
     */
    public int sideOf(long roleId) {
        requirePrivate();
        int dash = scopeId.indexOf('-');
        return scopeId.regionMatches(0, String.valueOf(roleId), 0, dash) ? 1 : 2;
    }

    /**
     * 私聊：取对方 roleId（会话列表 / 单播扩散用）
     */
    public long peerOf(long roleId) {
        requirePrivate();
        int dash = scopeId.indexOf('-');
        long lo = Long.parseLong(scopeId.substring(0, dash));
        long hi = Long.parseLong(scopeId.substring(dash + 1));
        return roleId == lo ? hi : lo;
    }

    /**
     * 私聊：取 min 侧 roleId
     */
    public long minRole() {
        requirePrivate();
        return Long.parseLong(scopeId.substring(0, scopeId.indexOf('-')));
    }

    /**
     * 私聊：取 max 侧 roleId
     */
    public long maxRole() {
        requirePrivate();
        return Long.parseLong(scopeId.substring(scopeId.indexOf('-') + 1));
    }

    private void requirePrivate() {
        if (kind != ChannelKind.PRIVATE) {
            throw new IllegalStateException("仅私聊频道支持该操作, kind=" + kind);
        }
    }

    // ======================== 反解（仅内部 / GM，防 key 注入） ========================

    /**
     * 反解规范名为 {@link ChannelKey}（仅内部/GM 使用；客户端永不传 key，§15-N1）。
     *
     * @param canonical 形如 {@code wd:1001} / {@code pm:1001-2002}
     * @return 解析结果；code 未知或 scopeId 不在白名单时抛 {@link IllegalArgumentException}
     */
    public static ChannelKey parse(String canonical) {
        if (canonical == null || canonical.isEmpty()) {
            throw new IllegalArgumentException("ck 为空");
        }
        int colon = canonical.indexOf(':');
        if (colon <= 0 || colon == canonical.length() - 1) {
            throw new IllegalArgumentException("ck 格式非法: " + canonical);
        }
        ChannelKind kind = ChannelKind.fromCode(canonical.substring(0, colon));
        if (kind == null) {
            throw new IllegalArgumentException("ck 频道类型未知: " + canonical);
        }
        String scope = canonical.substring(colon + 1);
        if (!SCOPE_PATTERN.matcher(scope).matches()) {
            throw new IllegalArgumentException("ck scopeId 非法: " + canonical);
        }
        return new ChannelKey(kind, scope);
    }
}
