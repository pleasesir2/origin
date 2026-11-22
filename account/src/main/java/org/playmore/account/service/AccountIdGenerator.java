package org.playmore.account.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.constant.AccountConst;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.db.SegmentIdAllocator;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.PmFuture;

/**
 * 全局账号 ID 发号器。
 * <p>
 * 账号 id 全局唯一（与区服无关）。基于 {@link SegmentIdAllocator} 号段分配：
 * <ul>
 *   <li><b>唯一性</b>：MongoDB 原子 {@code $inc} 领取互不重叠的号段，多账号服节点共享账号库</li>
 *   <li><b>高性能</b>：每 {@code step} 个 id 才一次 DB 调用（消除单文档写热点）</li>
 *   <li><b>高可用</b>：依赖 MongoDB 副本集</li>
 * </ul>
 * <p>
 * 生成规则：{@code accountId = ACCOUNT_ID_BASE + seq}（seq 为无界递增 long，
 * 基数仅用于让 id 处于较大且统一的区间，<b>不构成上限</b>，理论上限为 long 最大值 ~9.2e18）。
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class AccountIdGenerator {

    /** 账号 id 起始偏移量（10 亿，使 id 统一为 10 位以上，便于识别） */
    private static final long ACCOUNT_ID_BASE = 1_000_000_000L;

    /** 计数器集合 */
    private static final String COLL_ID_COUNTER = "id_counter";

    /** 计数器文档 _id */
    private static final String COUNTER_KEY = "account";

    private final SegmentIdAllocator allocator;

    @Inject
    public AccountIdGenerator(MongoManagerComponent mongoManager) {
        long step = AppConfig.getLong("account.id.segment-step", 1000L);
        this.allocator = new SegmentIdAllocator(
                mongoManager.getClient(AccountConst.ACCOUNT_DB), COLL_ID_COUNTER, COUNTER_KEY, step);
    }

    /**
     * 生成下一个全局唯一账号 id（需在虚拟线程上下文调用，底层走 {@link #nextAccountIdAsync()} 无持锁挂起）。
     *
     * @return 账号 id
     */
    public long nextAccountId() {
        return PmFuture.await(nextAccountIdAsync());
    }

    /**
     * 异步生成下一个全局唯一账号 id（零阻塞，可在任意线程 / Future 回调链中调用）。
     *
     * @return 账号 id Future
     */
    public Future<Long> nextAccountIdAsync() {
        return allocator.nextAsync().map(seq -> ACCOUNT_ID_BASE + seq);
    }
}
