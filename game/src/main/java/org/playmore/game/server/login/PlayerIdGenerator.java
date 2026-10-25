package org.playmore.game.server.login;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.db.SegmentIdAllocator;
import org.playmore.common.config.AppConfig;

/**
 * 玩家 ID 发号器（playerId 中可见区服 id）。
 * <p>
 * <b>生成规则</b>：{@code playerId = zoneId * ZONE_FACTOR + seq}
 * <ul>
 *   <li>{@code ZONE_FACTOR = 10^11}：低 11 位十进制为区服内自增序列（单服可容纳千亿玩家）</li>
 *   <li>高位十进制即为 zoneId，运维可直接从 playerId 肉眼识别区服</li>
 *   <li>示例：zoneId=1001，seq=5 → playerId = 100100000000005</li>
 * </ul>
 * <p>
 * <b>序列来源</b>：每个区服（= 一个游戏服进程 + 独立 DB）用 {@link SegmentIdAllocator} 号段分配，
 * 一次领取一段、本地分配，消除单文档写热点；唯一性由 MongoDB 原子 {@code $inc} 保证，高可用依赖副本集。
 * <p>
 * <b>为什么放在 {@code server.login}</b>：属于框架装配职责，
 * 放在不受 {@code ScopeIsolationProcessor} 约束的启动包下，避免 shared 作用域字段类型限制。
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class PlayerIdGenerator {

    /** 区服因子：playerId 低 11 位为区服内序列 */
    public static final long ZONE_FACTOR = 100_000_000_000L;

    /** 计数器集合 */
    private static final String COLL_ID_COUNTER = "id_counter";

    /** 计数器文档 _id */
    private static final String COUNTER_KEY = "role";

    private final SegmentIdAllocator allocator;

    @Inject
    public PlayerIdGenerator(MongoManagerComponent mongoManager) {
        long step = AppConfig.getLong("player.id.segment-step", 500L);
        // 使用本区服默认库（每个区服独立 DB，计数器天然按区服隔离）
        this.allocator = new SegmentIdAllocator(
                mongoManager.getDefaultClient(), COLL_ID_COUNTER, COUNTER_KEY, step);
    }

    /**
     * 生成下一个 playerId（阻塞，需在虚拟线程上下文调用）。
     * <p>
     * ⚠️ 内部经 {@link SegmentIdAllocator#next()}（{@code synchronized} + 持锁挂起），
     * <b>禁止在 Future 回调链 / loader 中调用</b>，异步场景一律改用 {@link #nextPlayerIdAsync(int)}。
     *
     * @param zoneId 区服 id
     * @return playerId（高位含 zoneId）
     */
    public long nextPlayerId(int zoneId) {
        long seq = allocator.next();
        long playerId = zoneId * ZONE_FACTOR + seq;
        log.info("生成 playerId, zoneId: {}, seq: {}, playerId: {}", zoneId, seq, playerId);
        return playerId;
    }

    /**
     * 异步生成 playerId（零阻塞，可在 Future 回调链 / loader 中调用）。
     * <p>
     * 内部经 {@link SegmentIdAllocator#nextAsync()}：本地段未耗尽时零 IO 立即返回，
     * 耗尽时在途领取去重（同时刻最多一次 {@code findOneAndUpdate}），无持锁挂起。
     *
     * @param zoneId 区服 id
     * @return playerId（高位含 zoneId）
     */
    public Future<Long> nextPlayerIdAsync(int zoneId) {
        return allocator.nextAsync().map(seq -> {
            long playerId = zoneId * ZONE_FACTOR + seq;
            log.info("生成 playerId, zoneId: {}, seq: {}, playerId: {}", zoneId, seq, playerId);
            return playerId;
        });
    }

    /**
     * 从 playerId 反解出 zoneId（运维/排查用）。
     *
     * @param playerId 玩家 id
     * @return 区服 id
     */
    public static int parseZoneId(long playerId) {
        return (int) (playerId / ZONE_FACTOR);
    }
}
