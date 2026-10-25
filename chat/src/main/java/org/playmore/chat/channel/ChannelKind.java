package org.playmore.chat.channel;

/**
 * 频道类型（doc/refactor/44 §6.2 频道策略表 —— 新增频道 = 加一行）。
 * <p>
 * 每类频道声明四要素：
 * <ul>
 *   <li>{@code code} —— Redis key 两字母前缀（key 长度直接吃内存与网络；<b>一旦上线永不变更</b>）；</li>
 *   <li>{@code fanout} —— 扩散形态（广播帧 / 全网关广播 / 双方单播，§7.3）；</li>
 *   <li>{@code hotSize} —— 热态 Stream 的 {@code MAXLEN ~N} 近似裁剪长度；</li>
 *   <li>{@code retainSeconds} —— Mongo 归档保留时长（0 = 不落库，如 SYSTEM）；</li>
 *   <li>{@code rateIntervalMs} —— 非 game 通道的 Redis 兜底限流最小间隔（game 通道已在内存校验，§10.6.3）；</li>
 *   <li>{@code offlineDeliver} —— 是否需要离线补齐（私聊有"完整性"承诺，世界频道允许丢，§10.6.0）。</li>
 * </ul>
 *
 * @author playmore
 */
public enum ChannelKind {

    /** 世界频道：一区一房 {@code wd:{zoneId}}（zoneId 由 game 权威提供） */
    WORLD("wd", Fanout.BROADCAST, 200, 7L * 86400, 10_000L, false, 1),

    /** 分区频道（预留，P6 不实现）：{@code rg:{zoneId}-{regionId}} */
    REGION("rg", Fanout.BROADCAST, 100, 3L * 86400, 5_000L, false, 2),

    /** 联盟频道：{@code al:{allianceId}}（allianceId 由 game 权威提供） */
    ALLIANCE("al", Fanout.BROADCAST, 200, 30L * 86400, 3_000L, false, 3),

    /** 私聊：确定性 key {@code pm:{min}-{max}}（§4 / §6.3-A） */
    PRIVATE("pm", Fanout.UNICAST_PAIR, 100, 30L * 86400, 1_000L, true, 4),

    /** 系统公告：{@code sy:{zoneId}}，不落库、强制订阅、不过滤 */
    SYSTEM("sy", Fanout.BROADCAST_ALL, 50, 0L, 0L, false, 5),

    /** 跨服频道（预留，P6）：{@code cs:{groupId}} */
    CROSS("cs", Fanout.BROADCAST, 200, 7L * 86400, 10_000L, false, 6),

    ;

    /** key 前缀 code（两字母，永不变更） */
    private final String code;
    /** 扩散形态 */
    private final Fanout fanout;
    /** 热态 Stream 长度 */
    private final int hotSize;
    /** Mongo 保留时长（秒；0 = 不落库） */
    private final long retainSeconds;
    /** 非 game 通道兜底限流最小间隔（毫秒；0 = 不限） */
    private final long rateIntervalMs;
    /** 是否离线补齐（完整性承诺） */
    private final boolean offlineDeliver;
    /** 与客户端 {@code ChatChannelKind} 枚举数值一致的协议值（稳定契约，禁改动） */
    private final int protoValue;

    ChannelKind(String code, Fanout fanout, int hotSize, long retainSeconds,
                long rateIntervalMs, boolean offlineDeliver, int protoValue) {
        this.code = code;
        this.fanout = fanout;
        this.hotSize = hotSize;
        this.retainSeconds = retainSeconds;
        this.rateIntervalMs = rateIntervalMs;
        this.offlineDeliver = offlineDeliver;
        this.protoValue = protoValue;
    }

    public String code() {
        return code;
    }

    public Fanout fanout() {
        return fanout;
    }

    public int hotSize() {
        return hotSize;
    }

    public long retainSeconds() {
        return retainSeconds;
    }

    public long rateIntervalMs() {
        return rateIntervalMs;
    }

    public boolean offlineDeliver() {
        return offlineDeliver;
    }

    public int protoValue() {
        return protoValue;
    }

    /** 是否归档（retainSeconds = 0 的频道不落库） */
    public boolean archived() {
        return retainSeconds > 0;
    }

    /** 按协议值解析（与客户端 ChatChannelKind 数值契约一致；未知值返回 null） */
    public static ChannelKind fromProtoValue(int value) {
        for (ChannelKind k : values()) {
            if (k.protoValue == value) {
                return k;
            }
        }
        return null;
    }

    /** 按 key code 解析（反解用，仅内部/GM） */
    public static ChannelKind fromCode(String code) {
        for (ChannelKind k : values()) {
            if (k.code.equals(code)) {
                return k;
            }
        }
        return null;
    }

    /** 扩散形态（§7.3：三种 Fanout 全部不经 game） */
    public enum Fanout {
        /** WORLD / ALLIANCE / REGION：广播帧 → 全部 gateway 查订阅表扇出 */
        BROADCAST,
        /** SYSTEM：广播帧 → 全部 gateway 对全部已登录连接下发（不查订阅表） */
        BROADCAST_ALL,
        /** PRIVATE：接收方经 SessionRegistry 单播；发送方沿回执链路 */
        UNICAST_PAIR
    }
}
