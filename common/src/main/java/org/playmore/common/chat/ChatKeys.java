package org.playmore.common.chat;

/**
 * Redis 键布局唯一真相源（doc/refactor/49 D6 —— Cell hash tag）。
 * <p>
 * <b>为什么需要它</b>：doc/44 布局把频道 hash tag 设为 {@code {<ck>}}（一频道一 slot），
 * 发布 Lua 需要 6 个 key（meta/stream/rate/mute/idem/arch）落在 ≥4 个 slot ——
 * Redis Cluster 下直接 {@code CROSSSLOT}，单实例下也无原子性可言。
 * 本类把键布局收敛为两种形态：
 * <ul>
 *   <li><b>cell 布局（新，{@code cellEnabled=true}）</b>：频道域 key 统一带 cell hash tag
 *       {@code {cN}}（N = {@code fnv1a32(ck) & (cells-1)}，默认 32 个 cell），
 *       发布 Lua 的 4 个 KEYS（meta/stream/idem/arch）全落同一 slot；
 *       用户域 key（rate/mute/plist/blk）统一带 {@code {u:roleId}} tag；
 *       归档队列 per-cell（{@code chat:{cN}:arch}，32 条 Stream 分摊消费压力）。</li>
 *   <li><b>legacy 布局（一键回滚，{@code cellEnabled=false}）</b>：与 doc/44 旧代码逐字节等价，
 *       旧 key 保留期内可无损回退。</li>
 * </ul>
 * <b>⚠️ game 与 chat 两侧的 {@code chat.cell.enabled} / {@code chat.cell.count} 必须同值</b>
 * （ChatGuard 的 mute key 布局依赖它）；启动期由 {@code ChatCellConfig.verifyOrFailFast} 校验。
 * <p>
 * 键布局对照（§12.7）：
 * <pre>
 *   用途        legacy（doc/44）          cell（本方案）
 *   频道 meta   chat:ch:{wd:1001}:m       chat:{c7}:ch:wd:1001:m
 *   热态 Stream chat:ch:{wd:1001}:s       chat:{c7}:ch:wd:1001:s
 *   幂等占位    chat:idem:12345:c-abc     chat:{c7}:idem:12345:c-abc
 *   归档队列    chat:arch（单条）          chat:{c7}:arch（per-cell）
 *   重建锁      —（未实现）               chat:{c7}:rebuild:wd:1001
 *   限流        chat:rate:12345:1         chat:{u:12345}:rate:1
 *   禁言        chat:mute:12345           chat:{u:12345}:mute
 *   禁言负缓存  —（未实现）               chat:{u:12345}:mute:neg
 *   会话列表    chat:plist:12345          chat:{u:12345}:plist
 *   黑名单缓存  chat:blk:12345            chat:{u:12345}:blk
 * </pre>
 *
 * @author playmore
 */
public final class ChatKeys {

    private ChatKeys() {
    }

    // ======================== 频道域（cell hash tag {cN}）========================

    /**
     * 频道 meta Hash（水位 / 定序点 / 租约 / 会话快照 / 已读水位）。
     *
     * @param ck          频道规范名（如 {@code wd:1001}）
     * @param cells       cell 总数（2 的幂）
     * @param cellEnabled false = legacy 布局
     */
    public static String channelMeta(String ck, int cells, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{c" + cellOf(ck, cells) + "}:ch:" + ck + ":m"
                : "chat:ch:{" + ck + "}:m";
    }

    /** 频道热态 Stream（最近 N 条） */
    public static String channelStream(String ck, int cells, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{c" + cellOf(ck, cells) + "}:ch:" + ck + ":s"
                : "chat:ch:{" + ck + "}:s";
    }

    /**
     * 幂等占位 key（客户端重投可能落到任意 chat 实例，占位必须与频道同 slot 才能在发布
     * Lua 内原子判定）。
     *
     * @param clientMsgId 客户端消息 ID；无则传 {@code u+uid}（服务端兜底幂等）
     */
    public static String idem(String ck, long roleId, String clientMsgId, int cells, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{c" + cellOf(ck, cells) + "}:idem:" + roleId + ":" + clientMsgId
                : "chat:idem:" + roleId + ":" + clientMsgId;
    }

    /**
     * 归档 Stream（至少一次 → Mongo）。cell 布局下 per-cell（默认 32 条），
     * 消费侧按 cell 分摊轮询压力（ChatArchiveActor）。
     */
    public static String archiveStreamOf(String ck, int cells, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{c" + cellOf(ck, cells) + "}:arch"
                : "chat:arch";
    }

    /** 按 cell 号取归档 Stream key（ChatArchiveActor per-cell 轮询用） */
    public static String archiveStreamCell(int cell, boolean cellEnabled) {
        return cellEnabled ? "chat:{c" + cell + "}:arch" : "chat:arch";
    }

    /** 在线 chat 节点心跳（field = serverId，value = 过期时间毫秒）。不带 hash tag，全节点共读。 */
    public static final String NODES = "chat:nodes";

    /**
     * cell 写者围栏。与该 cell 的频道 key 同 slot，发布批写 Lua 在写入前比对。
     */
    public static String fence(int cell) {
        return "chat:{c" + cell + "}:fence";
    }

    /** 频道 mid 重建单飞锁（D7；legacy 布局此前未实现，无旧 key 需兼容） */
    public static String rebuildLock(String ck, int cells, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{c" + cellOf(ck, cells) + "}:rebuild:" + ck
                : "chat:rebuild:{" + ck + "}";
    }

    /**
     * 热窗口恢复单飞锁（doc/50 §10.2：与 mid 重建锁不同后缀，同一 {cN} slot，
     * 热恢复 Lua 的 KEYS 同 slot 不 CROSSSLOT）。
     */
    public static String hotWindowRebuildLock(String ck, int cells, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{c" + cellOf(ck, cells) + "}:hotrebuild:" + ck
                : "chat:hotrebuild:{" + ck + "}";
    }

    /**
     * 空频道负缓存标记（doc/50 §10.5：Mongo 确认无历史的短 TTL 空 Stream 语义，
     * 防不存在频道被反复打 Mongo；新消息 publish 后 history 先查 Stream，非空即忽略标记）。
     */
    public static String hotWindowEmptyMark(String ck, int cells, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{c" + cellOf(ck, cells) + "}:hotempty:" + ck
                : "chat:hotempty:{" + ck + "}";
    }

    // ======================== 用户域（role hash tag {u:roleId}）========================

    /** 非 game 通道兜底限流 key（B1：SET NX PX interval；kindCode = 频道两字母前缀如 "wd"） */
    public static String rate(long roleId, String kindCode, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{u:" + roleId + "}:rate:" + kindCode
                : "chat:rate:" + roleId + ":" + kindCode;
    }

    /** 禁言标记 key（game 侧 ChatGuard 与 chat 侧 guard Lua 共用） */
    public static String mute(long roleId, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{u:" + roleId + "}:mute"
                : "chat:mute:" + roleId;
    }

    /**
     * 禁言<b>负缓存</b>标记 key（chat-mute 三级缓存：Mongo 回源确认未禁言后由 game 写入，
     * 短 TTL 防未禁言玩家被反复打 Mongo；与 mute 同一 {@code {u:roleId}} slot）。
     * GM 禁言/解禁时由 account 侧与 mute key 一并清理。
     */
    public static String muteNegativeMark(long roleId, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{u:" + roleId + "}:mute:neg"
                : "chat:mute:neg:" + roleId;
    }

    /** 私聊会话列表 ZSET key（D8：ZADD + 裁剪 + 续期） */
    public static String plist(long roleId, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{u:" + roleId + "}:plist"
                : "chat:plist:" + roleId;
    }

    /** 黑名单缓存 Hash key（D13：版本裁决 + 墓碑） */
    public static String block(long owner, boolean cellEnabled) {
        return cellEnabled
                ? "chat:{u:" + owner + "}:blk"
                : "chat:blk:" + owner;
    }

    // ======================== cell 路由（FNV-1a，与迁移脚本 §12.5 逐位一致）========================

    /**
     * ck → cell 号：{@code (fnv1a32(ck) & 0x7fffffff) & (cells - 1)}。
     * <p>
     * 取 31 位再掩码是保证非负；cells 必须为 2 的幂（掩码即取模）。
     * 迁移脚本（§12.5）的 {@code cell_of()} 与此逐位一致，排障时可复算定位。
     */
    public static int cellOf(String ck, int cells) {
        if (Integer.bitCount(cells) != 1 || cells < 1 || cells > 1024) {
            throw new IllegalArgumentException("cells 必须为 2 的幂且 ∈[1,1024]: " + cells);
        }
        return (fnv1a32(ck) & 0x7fffffff) & (cells - 1);
    }

    /**
     * FNV-1a 32 位哈希（{@code h = (h ^ byte) * 0x01000193}，初值 {@code 0x811c9dc5}）。
     * <p>
     * 公开供测试与迁移工具复算（§12.5 用 Python 复刻了同一函数）。
     */
    public static int fnv1a32(String s) {
        int h = 0x811c9dc5;
        for (int i = 0; i < s.length(); i++) {
            h ^= s.charAt(i) & 0xff;
            h *= 0x01000193;
        }
        return h;
    }
}
