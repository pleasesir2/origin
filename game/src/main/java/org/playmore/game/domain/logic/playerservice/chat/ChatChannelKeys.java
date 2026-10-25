package org.playmore.game.domain.logic.playerservice.chat;

/**
 * game 侧频道 key 计算（doc/refactor/44 §13.4 —— 登录订阅下发的寻址副本）。
 * <p>
 * ⚠️ <b>§15-N1 唯一豁免点</b>：ck 构造规则在 chat 侧 {@code ChannelKey} 与本类各有一份
 * （game 不依赖 chat 模块）。两处规则变更必须同步 —— key 格式是线上 Redis 数据契约，
 * 改动等同数据迁移。格式：{@code wd:{zoneId}} / {@code sy:{zoneId}} /
 * {@code al:{allianceId}} / {@code pm:{min}-{max}}。
 *
 * @author playmore
 */
public final class ChatChannelKeys {

    private ChatChannelKeys() {
    }

    /** 世界频道：一区一房 */
    public static String world(int zoneId) {
        return "wd:" + zoneId;
    }

    /** 系统公告：强制订阅 */
    public static String system(int zoneId) {
        return "sy:" + zoneId;
    }

    /** 联盟频道 */
    public static String alliance(long allianceId) {
        return "al:" + allianceId;
    }

    /** 私聊：确定性 key（小 id 在前，双方计算结果一致） */
    public static String privateChat(long a, long b) {
        long lo = Math.min(a, b), hi = Math.max(a, b);
        return "pm:" + lo + "-" + hi;
    }
}
