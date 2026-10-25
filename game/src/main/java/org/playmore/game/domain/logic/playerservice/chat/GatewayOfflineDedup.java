package org.playmore.game.domain.logic.playerservice.chat;

import java.util.concurrent.ConcurrentHashMap;

/**
 * 网关离线事件幂等窗口（docs/refactor/49 D3）。
 * <p>
 * <b>为什么需要</b>：同一下线事件可能被多次投递（gateway 重试广播 / etcd watch 抖动），
 * 而下游 {@link ChatFanoutIndex#removeGatewayAndCollect(int)} 是全索引扫描 —— 重复执行
 * 虽幂等但浪费（3000 在线 = 3000 条目 × N 次）。以 gatewayServerId 为 key 的本地
 * 时间窗裁决（默认 30s），一个窗口内只放行一次。
 * <p>
 * 静态工具（无状态注入需求）；{@code LAST_HANDLED} 条目数上限 = gateway 实例数（极小，
 * 无需清理）。测试 / GM 复位走 {@link #reset()}。
 *
 * @author playmore
 */
public final class GatewayOfflineDedup {

    private static final ConcurrentHashMap<Integer, Long> LAST_HANDLED = new ConcurrentHashMap<>();

    private GatewayOfflineDedup() {
    }

    /**
     * @return true = 本次应执行；false = 窗口内重复
     * <p>
     * 用 {@code compute}（而非 merge）：merge 的「返回值 == 本次值」判定在<b>同毫秒</b>重复
     * 时会误放行（old == fresh == now），compute 可在外部布尔里携带原子判定结果。
     */
    public static boolean tryBegin(int gatewayServerId, long windowMs) {
        long now = System.currentTimeMillis();
        boolean[] accepted = {false};
        LAST_HANDLED.compute(gatewayServerId, (k, old) -> {
            if (old != null && now - old < windowMs) {
                return old;             // 窗口内重复（含同毫秒）：保留原时间戳
            }
            accepted[0] = true;
            return now;
        });
        return accepted[0];
    }

    /** 测试 / GM 复位 */
    public static void reset() {
        LAST_HANDLED.clear();
    }
}
