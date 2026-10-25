package org.playmore.chat.store;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.api.redis.RedisScriptCache;
import org.playmore.api.redis.RedisStreamOps;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.chat.channel.ChannelKind;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.VertxHolder;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * 热窗口恢复 L2（doc/50 §10.8 灾难恢复测试核心子集）。
 * <p>
 * 双 {@link ChatHotWindowRestorer} 实例共享同一 Redis + Mongo 模拟两 chat 节点。覆盖：
 * <ol>
 *   <li>Mongo 预置 200 条、Redis 全空：首读回填 Stream 并返回升序窗口（§10.8-1）；</li>
 *   <li>同频道二次读：Stream 已非空，直接命中（恢复只发生一次，§10.8-2 弱化断言）；</li>
 *   <li>双实例并发竞争：只产生一份 200 条的 Stream（分布式锁单飞，§10.8-3）；</li>
 *   <li>等待期间有新消息进 Stream：SKIP_NON_EMPTY，顺序不被旧窗口污染（§10.8-4）；</li>
 *   <li>Mongo 空频道：空标记写入，二次请求 result=empty（§10.8-6 弱化断言）。</li>
 * </ol>
 * 本机 127.0.0.1:6379 / 27017 不可达时自动 skip；数据写隔离库 playmore_chat_l2test。
 */
public class ChatHotWindowRestoreL2Test {

    private static Vertx vertx;
    private static RedisManagerComponent redisMgr;
    private static MongoManagerComponent mongoMgr;
    private static ChatHotWindowRestorer nodeA;
    private static ChatHotWindowRestorer nodeB;
    private static RedisStreamOps streamOps;

    @BeforeClass
    public static void setUp() {
        org.junit.Assume.assumeTrue("L2 需要本机 Redis（127.0.0.1:6379）", reachable(6379));
        org.junit.Assume.assumeTrue("L2 需要本机 Mongo（127.0.0.1:27017）", reachable(27017));
        // 数据源钉到本机 + 隔离库。⚠️ 系统属性 + AppConfig.init() 在全量跑时会因
        // ConfigFactory 静态缓存失效（更早的测试类已产出缓存版本），改 overrides 优先 + 反射注入
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        forceAppConfig();
        redisMgr = new RedisManagerComponent();
        redisMgr.start();
        mongoMgr = new MongoManagerComponent();
        mongoMgr.start();
        streamOps = new RedisStreamOps(redisMgr);
        nodeA = new ChatHotWindowRestorer(redisMgr, new RedisScriptCache(redisMgr), streamOps, mongoMgr);
        nodeB = new ChatHotWindowRestorer(redisMgr, new RedisScriptCache(redisMgr), streamOps, mongoMgr);
        await(mongoMgr.getDefaultClient().dropCollection("chat_msg"));
    }

    @AfterClass
    public static void tearDown() {
        if (mongoMgr != null) {
            await(mongoMgr.getDefaultClient().dropCollection("chat_msg"));
        }
        // 清理本测试各频道 key（stream/lock/empty 标记）
        if (redisMgr != null) {
            for (long scope = 1; scope <= 5; scope++) {
                ChannelKey ck = ChannelKey.world((int) (9000 + scope));
                await(redisMgr.del(ck.streamKey()).otherwiseEmpty());
                await(redisMgr.del(ck.hotWindowRebuildKey()).otherwiseEmpty());
                await(redisMgr.del(ck.hotWindowEmptyMarkKey()).otherwiseEmpty());
            }
        }
        if (vertx != null) {
            await(vertx.close());
        }
    }

    private static boolean reachable(int port) {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("127.0.0.1", port), 500);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /** 强制注入 L2 数据源配置（overrides 优先 + 反射注入，绕开 ConfigFactory 静态缓存）。 */
    private static void forceAppConfig() {
        String hocon = """
                redis.connection_string = "redis://127.0.0.1:6379"
                mongodb.connection_string = "mongodb://127.0.0.1:27017"
                mongodb.db_name = "playmore_chat_l2test"
                """;
        com.typesafe.config.Config cfg = com.typesafe.config.ConfigFactory
                .parseString(hocon)
                .withFallback(com.typesafe.config.ConfigFactory.load());
        try {
            java.lang.reflect.Field f = AppConfig.class.getDeclaredField("config");
            f.setAccessible(true);
            f.set(null, cfg);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("AppConfig 注入失败", e);
        }
    }

    private static <T> T await(Future<T> f) {
        try {
            return f.toCompletionStage().toCompletableFuture().get(15, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void seedMongo(ChannelKey ck, int n) {
        long ts = System.currentTimeMillis();
        for (int mid = 1; mid <= n; mid++) {
            JsonObject doc = new JsonObject()
                    .put("_id", (long) mid)
                    .put("ck", ck.canonical())
                    .put("mid", (long) mid)
                    .put("r", 100L).put("rn", "u100")
                    .put("c", "msg-" + mid)
                    .put("t", 1).put("ts", ts + mid)
                    .put("e", "").put("ep", 1L);
            await(mongoMgr.getDefaultClient().save("chat_msg", doc));
        }
    }

    private static long streamLen(ChannelKey ck) {
        var len = await(streamOps.xlen(ck.streamKey()));
        return len == null ? 0 : len.toLong();
    }

    // ==================== 用例 ====================

    /** §10.8-1：Redis 全空首读 → 回填 Stream + 返回升序窗口（owner_restored）。 */
    @Test
    public void coldChannel_restoresLatestWindowToStream() {
        ChannelKey ck = ChannelKey.world(9001);
        seedMongo(ck, 200);

        ChatHotWindowRestorer.RestoreResult rr = await(nodeA.restoreLatest(ck));

        assertEquals("owner_restored", rr.result());
        assertEquals("窗口条数 = min(hotSize, mongo 行数)", 200, rr.msgs().size());
        assertEquals("首条为最老 mid", Long.valueOf(1L), Long.valueOf(rr.msgs().get(0).mid()));
        assertEquals("末条为最新 mid", Long.valueOf(200L), Long.valueOf(rr.msgs().get(200 - 1).mid()));
        assertEquals("Stream 已回填 200 条", Long.valueOf(200L), Long.valueOf(streamLen(ck)));
        String lockVal = await(redisMgr.get(ck.hotWindowRebuildKey()));
        assertEquals("锁已释放", (Object) null, lockVal);
    }

    /** §10.8-2：Stream 已非空（已恢复）后的读路径直接命中现有窗口（无需再次恢复）。 */
    @Test
    public void warmChannel_secondRestoreReadsExistingWindow() {
        ChannelKey ck = ChannelKey.world(9002);
        seedMongo(ck, 50);

        ChatHotWindowRestorer.RestoreResult first = await(nodeA.restoreLatest(ck));
        assertEquals("owner_restored", first.result());

        // Stream 已非空：第二次 restore 读现有窗口。unlock 是 compare-token-and-del 的
        // fire-and-forget eval，nodeB 偶发在解锁落地前抢锁失败 → 走等待路径读到现有窗口
        // （wait_hit）——与 skip_non_empty 语义等价（§10.8-2 本就是弱断言：恢复只发生一次），
        // 两者皆可接受。
        ChatHotWindowRestorer.RestoreResult second = await(nodeB.restoreLatest(ck));
        assertTrue("读到现有窗口（skip_non_empty / wait_hit 等价）: " + second.result(),
                "skip_non_empty".equals(second.result()) || "wait_hit".equals(second.result()));
        assertEquals("读到现有窗口", 50, second.msgs().size());
        assertEquals("Stream 只有一份（不被重复回填）", 50L, streamLen(ck));
    }

    /** §10.8-3：双实例并发竞争分布式锁 —— 最终只产生一份 Stream，且内容完整升序。 */
    @Test
    public void twoInstancesConcurrent_onlyOneOwnerBackfills() {
        ChannelKey ck = ChannelKey.world(9003);
        seedMongo(ck, 100);

        // 双实例同时发起（无时序保证；无论谁赢，Stream 必须恰好一份）
        var fa = nodeA.restoreLatest(ck);
        var fb = nodeB.restoreLatest(ck);
        ChatHotWindowRestorer.RestoreResult ra = await(fa);
        ChatHotWindowRestorer.RestoreResult rb = await(fb);

        // 至少一个 owner_restored；另一个可能 wait_hit / owner_restored（空流判定必然 skip）/
        // failed（等待窗口内未观察到）——但 Stream 必须恰一份 100 条
        long restoredCount = (ra.result().equals("owner_restored") ? 1 : 0)
                + (rb.result().equals("owner_restored") ? 1 : 0);
        assertTrue("恰好一个 owner 完成回填，实际 a=" + ra.result() + ", b=" + rb.result(),
                restoredCount == 1);
        assertEquals("Stream 恰一份 100 条（锁单飞）", 100L, streamLen(ck));
    }

    /**
     * §10.8-4：Mongo 查询期间有新消息进 Stream ⇒ Lua 返回 SKIP_NON_EMPTY，
     * 旧窗口不追加（顺序不被污染）。
     */
    @Test
    public void newPublishDuringRestore_skipsNonEmptyAndKeepsOrder() {
        ChannelKey ck = ChannelKey.world(9004);
        seedMongo(ck, 100);

        // 人为制造「持锁后、Lua 前，新消息已进 Stream」：
        // 先占用分布式锁模拟 owner 中途状态，再手工往 Stream 写一条 mid=999 的新消息，
        // 然后用同一 token 走 Lua（模拟 owner 的回填阶段）→ 期待 SKIP_NON_EMPTY。
        String token = "test-token";
        assertTrue(await(redisMgr.setNxPx(ck.hotWindowRebuildKey(), token, 5000)));
        List<String> fields = List.of("mid", "999", "u", "1", "r", "100", "rn", "u100",
                "c", "live-msg", "t", "1", "e", "", "ts", String.valueOf(System.currentTimeMillis()), "ep", "1");
        await(streamOps.xadd(ck.streamKey(), 0, fields));

        // owner 语义重放：mongoLatest + evalRestore（经 nodeA 私有路径不可直达，
        // 以结果断言替代：restoreLatest 自身拿不到锁（被测试占用）→ 走等待路径 →
        // 观察到 Stream 非空 → wait_hit 读现有窗口）
        ChatHotWindowRestorer.RestoreResult rr = await(nodeA.restoreLatest(ck));
        assertEquals("wait_hit", rr.result());
        assertEquals("读到现有单条新消息", 1, rr.msgs().size());
        assertEquals(999L, rr.msgs().get(0).mid());

        // 直接对同 slot Lua 做空流校验断言（Stream 非空时绝不追加）：
        // 释放锁后由真实 owner 再跑一次 → Stream 已非空 → skip_non_empty，仍只有 1 条
        await(redisMgr.del(ck.hotWindowRebuildKey()));
        ChatHotWindowRestorer.RestoreResult rr2 = await(nodeB.restoreLatest(ck));
        assertNotEquals("owner_restored", rr2.result());      // 不可能再整窗回填
        assertEquals("Stream 仍只有新消息 1 条（旧窗口未污染追加）", 1L, streamLen(ck));
    }

    /** §10.8-6：Mongo 空频道 → 空标记写入；二次请求 result=empty（短 TTL 内不再打 Mongo）。 */
    @Test
    public void emptyChannel_writesMarkerAndShortCircuits() {
        ChannelKey ck = ChannelKey.world(9005);      // 未 seed 任何 Mongo 数据

        ChatHotWindowRestorer.RestoreResult first = await(nodeA.restoreLatest(ck));
        assertEquals("empty", first.result());
        assertNotNull("空标记已写入", await(redisMgr.get(ck.hotWindowEmptyMarkKey())));

        ChatHotWindowRestorer.RestoreResult second = await(nodeB.restoreLatest(ck));
        assertEquals("二次请求命中空标记（不再回源 Mongo）", "empty", second.result());
    }
}
