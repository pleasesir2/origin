package org.playmore.chat.store;

import lombok.extern.log4j.Log4j2;
import org.playmore.common.config.AppConfig;

/**
 * 归档生产/消费开关纯函数（doc/refactor/49 D5 —— 归档生产侧总开关 + 背压）。
 * <p>
 * 开关语义表（写入配置注释与运维手册）：
 * <table border="1">
 *   <tr><th>archive.enabled</th><th>archive.produce-enabled</th><th>生产</th><th>消费</th><th>用途</th></tr>
 *   <tr><td>true</td><td>true（默认继承）</td><td>✅</td><td>✅</td><td>正常</td></tr>
 *   <tr><td><b>false</b></td><td>继承 false</td><td>❌</td><td>❌</td><td>Mongo 故障：只保热态（消息过期即丢，运维须知情）</td></tr>
 *   <tr><td>true</td><td><b>false</b></td><td>❌</td><td>✅</td><td><b>排空模式</b>（先停生产再排空存量）</td></tr>
 *   <tr><td>false</td><td>true</td><td>—</td><td>—</td><td><b>非法</b>：{@code log.error} 并按 (false,false) 处理</td></tr>
 * </table>
 * 非法组合的危害：生产开着、消费关着 ⇒ {@code chat:*:arch} 无限积压（Stream 无 MAXLEN 上限），
 * 最终打爆 Redis —— 必须在归一为关的同时留下 error 告警痕迹。
 *
 * @author playmore
 */
@Log4j2
public final class ChatArchiveSwitch {

    /** 非法组合告警只打一次（进程生命周期内，防热路径刷屏） */
    private static volatile boolean illegalWarned = false;

    private ChatArchiveSwitch() {
    }

    /** 消费总开关（false = 归档消费者停摆，Mongo 故障时止血） */
    public static boolean consumeEnabled() {
        return AppConfig.getBoolean("chat.archive.enabled", true);
    }

    /**
     * 生产开关：默认继承总开关；非法组合（总开关关 + 生产开）归一为关并告警。
     */
    public static boolean produceEnabled() {
        boolean master = consumeEnabled();
        boolean produce = AppConfig.getBoolean("chat.archive.produce-enabled", master);
        if (!master && produce && !illegalWarned) {
            synchronized (ChatArchiveSwitch.class) {
                if (!illegalWarned) {
                    illegalWarned = true;
                    log.error("[archive] 非法组合：chat.archive.enabled=false 但 chat.archive.produce-enabled=true"
                            + " ⇒ 会导致 chat:*:arch 无限积压，已按 false 处理（本次进程内不再重复告警）");
                }
            }
            return false;
        }
        return produce && master;
    }

    /** 生产侧背压上限（0 = 不限；非私聊 Stream 超限跳过投递，私聊永不跳过 R8） */
    public static long maxStreamLen() {
        return AppConfig.getLong("chat.archive.max-stream-len", 200_000L);
    }
}
