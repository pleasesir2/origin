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
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.VertxHolder;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * ChatBlockStore 跨节点一致性 L2（doc/50 §9.5.8 测试矩阵核心子集）。
 * <p>
 * 双 {@link ChatBlockStore} 实例（各自独立 loader/本地缓存）共享同一 Redis + Mongo，
 * 模拟两个 Chat 节点。覆盖：
 * <ul>
 *   <li><b>跨节点 add 后不复用旧快照</b>（P1-E 验收时序）：Node-A 冷加载后，Node-B 变更成功，
 *       Redis 被删/墓碑，Node-A 新请求必须回源权威 Mongo 得到新判定——旧实现经 reviver
 *       复用 1s 内沉淀的旧 Snapshot 会错误放行，本测试锁定修复；</li>
 *   <li><b>冷 miss 并发</b>：同 owner 并发判定结果一致（在途单飞）；</li>
 *   <li><b>回填后 recheck 重载上限</b>：高版本墓碑持续存在时最多加载 2 次后失败传播
 *       （BlockGuard fail-open/closed 裁决），不退回旧快照；</li>
 *   <li><b>Redis 热命中</b>：完整缓存下 1 次 EVAL 判定。</li>
 * </ul>
 * <p>
 * 每个用例使用独立 owner 并在开头清理自己的 Redis key + Mongo 文档，
 * 保证 JUnit 方法任意执行顺序下互不污染（墓碑 v=99 之类的状态不跨用例残留）。
 * 本机 127.0.0.1:6379 / 27017 不可达时自动 skip（doc/49 §3.4 Assume 边界）。
 * 数据写入隔离库 playmore_chat_l2test，@AfterClass 清理。
 */
public class ChatBlockStoreL2Test {

    private static final long CANDIDATE = 42L;
    /** 各用例独立 owner（0=跨节点 add，1=跨节点 remove，2=并发冷读，3=墓碑，4=热命中） */
    private static final long OWNER_ADD = 990_001L;
    private static final long OWNER_REMOVE = 990_002L;
    private static final long OWNER_CONCURRENT = 990_003L;
    private static final long OWNER_TOMBSTONE = 990_004L;
    private static final long OWNER_HOT = 990_005L;

    private static Vertx vertx;
    private static RedisManagerComponent redisMgr;
    private static MongoManagerComponent mongoMgr;
    private static ChatBlockStore nodeA;
    private static ChatBlockStore nodeB;

    @BeforeClass
    public static void setUp() {
        org.junit.Assume.assumeTrue("L2 需要本机 Redis（127.0.0.1:6379）", reachable(6379));
        org.junit.Assume.assumeTrue("L2 需要本机 Mongo（127.0.0.1:27017）", reachable(27017));
        // 数据源钉到本机 + 隔离库。⚠️ 不能用 System.setProperty + AppConfig.init()：
        // 更早执行的测试类（如 ChatExecutionCapacityGuardTest）已让 ConfigFactory.load()
        // 产出静态缓存（无本测试覆盖的版本），后续 init() 命中缓存导致覆盖失效
        // （单跑通过、全量跑连 192.168.0.103 的谜团即此）。改为 overrides 优先合并 + 反射注入。
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        forceAppConfig("redis.max_pool_size = 64");
        redisMgr = new RedisManagerComponent();
        redisMgr.start();
        mongoMgr = new MongoManagerComponent();
        mongoMgr.start();
        nodeA = new ChatBlockStore(redisMgr, new RedisScriptCache(redisMgr), mongoMgr);
        nodeB = new ChatBlockStore(redisMgr, new RedisScriptCache(redisMgr), mongoMgr);
        await(mongoMgr.getDefaultClient().dropCollection(ChatBlockStore.COLLECTION));
        clean(OWNER_ADD, OWNER_REMOVE, OWNER_CONCURRENT, OWNER_TOMBSTONE, OWNER_HOT);
    }

    @AfterClass
    public static void tearDown() {
        if (mongoMgr != null) {
            await(mongoMgr.getDefaultClient().dropCollection(ChatBlockStore.COLLECTION));
        }
        clean(OWNER_ADD, OWNER_REMOVE, OWNER_CONCURRENT, OWNER_TOMBSTONE, OWNER_HOT);
        if (vertx != null) {
            await(vertx.close());
        }
    }

    /** 清理指定 owner 的 Redis 缓存 key + Mongo 文档（用例级隔离，防墓碑/版本跨用例残留）。 */
    private static void clean(long... owners) {
        if (redisMgr != null) {
            for (long o : owners) {
                await(redisMgr.del(blockKey(o)).otherwiseEmpty());
            }
        }
        if (mongoMgr != null) {
            for (long o : owners) {
                await(mongoMgr.getDefaultClient()
                        .removeDocument(ChatBlockStore.COLLECTION, new JsonObject().put("_id", o))
                        .otherwiseEmpty());
            }
        }
    }

    private static String blockKey(long owner) {
        return org.playmore.common.chat.ChatKeys.block(
                owner, org.playmore.chat.channel.ChatCellConfig.enabled());
    }

    private static boolean reachable(int port) {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("127.0.0.1", port), 500);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * 强制注入 L2 数据源配置：parseString(overrides).withFallback(load()) 优先级最高，
     * 反射写入 AppConfig.config（无 setter；仅测试用）。extra 允许调用方追加覆盖项。
     */
    private static void forceAppConfig(String extraHocon) {
        String hocon = """
                redis.connection_string = "redis://127.0.0.1:6379"
                mongodb.connection_string = "mongodb://127.0.0.1:27017"
                mongodb.db_name = "playmore_chat_l2test"
                """ + (extraHocon == null ? "" : extraHocon + "\n");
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
            return f.toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static Throwable awaitFailure(Future<?> f) {
        try {
            f.toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
            return null;
        } catch (Exception e) {
            return e.getCause() != null ? e.getCause() : e;
        }
    }

    // ==================== 用例 ====================

    /**
     * P1-E 核心验收时序（doc/50 §9.5.3）：远端 add 已成功返回后，Node-A 的新判定
     * 即使遇到 Redis miss（删 key/墓碑）也必须回源权威 Mongo，不得复用变更前的旧快照。
     * <p>旧实现（sifter+reviver 沉淀 1s）会在本时序错误放行；新实现（零沉淀 + recheck）正确拦截。
     */
    @Test
    public void crossNodeAdd_remoteChangeVisibleAfterCacheLoss() {
        // Node-A 冷判定：Mongo 无文档 → 空名单 → fill v=0 → false（此时旧实现会沉淀 v=0 快照）
        assertEquals("冷加载空名单应放行", Boolean.FALSE, await(nodeA.isBlocked(OWNER_ADD, CANDIDATE)));

        // Node-B（远端）add 成功：Mongo v=1 + Redis 完整 v1
        ChatBlockStore.MutateResult r = await(nodeB.add(OWNER_ADD, CANDIDATE, "peer", false));
        assertTrue(r.ok());

        // 模拟 Redis 缓存丢失（运维误删 / 维护失败 DEL / 全空演练）
        await(redisMgr.del(blockKey(OWNER_ADD)));

        // Node-A 变更成功之后的新判定：必须回源 Mongo（v=1 含 CANDIDATE）→ 拦截
        assertTrue("远端 add 后不得复用旧快照（P1-E）",
                await(nodeA.isBlocked(OWNER_ADD, CANDIDATE)));
    }

    /** 跨节点 remove 同理：变更后新判定必须放行，不得继续用旧 true。 */
    @Test
    public void crossNodeRemove_remoteChangeVisibleAfterCacheLoss() {
        ChatBlockStore.MutateResult r = await(nodeB.add(OWNER_REMOVE, CANDIDATE, "peer", false));
        assertTrue(r.ok());
        assertTrue(await(nodeA.isBlocked(OWNER_REMOVE, CANDIDATE)));      // Node-A 已看到 blocked

        r = await(nodeB.remove(OWNER_REMOVE, CANDIDATE, false));   // 远端 remove 成功
        assertTrue(r.ok());
        await(redisMgr.del(blockKey(OWNER_REMOVE)));   // 缓存丢失

        assertFalse("远端 remove 后不得继续拦截",
                await(nodeA.isBlocked(OWNER_REMOVE, CANDIDATE)));
    }

    /**
     * 同 owner 并发冷 miss：在途单飞，全部结果一致（§9.5.8「本节点冷 miss 单飞」）。
     * 规模对齐 Redis 连接池等待队列（本机 L2 环境 24），验证语义而非压测连接池。
     */
    @Test
    public void concurrentColdMiss_resultsConsistent() throws Exception {
        await(nodeB.add(OWNER_CONCURRENT, CANDIDATE, "peer", false));    // Mongo v=1
        await(redisMgr.del(blockKey(OWNER_CONCURRENT)));   // Redis 全空

        int threads = 4, iters = 5;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch done = new CountDownLatch(threads * iters);
            AtomicInteger blocked = new AtomicInteger();
            List<Throwable> errors = new CopyOnWriteArrayList<>();
            for (int t = 0; t < threads; t++) {
                pool.submit(() -> {
                    for (int i = 0; i < iters; i++) {
                        nodeA.isBlocked(OWNER_CONCURRENT, CANDIDATE).onComplete(ar -> {
                            if (ar.succeeded()) {
                                if (ar.result()) {
                                    blocked.incrementAndGet();
                                }
                            } else {
                                errors.add(ar.cause());
                            }
                            done.countDown();
                        });
                    }
                    return null;
                });
            }
            assertTrue("并发判定未在 10s 内完成", done.await(10, TimeUnit.SECONDS));
            assertEquals("无失败: " + errors, List.of(), errors);
            assertEquals("全部一致判定 blocked", threads * iters, blocked.get());
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * 回填后 recheck 重载上限（§9.5.6）：高版本墓碑持续存在（fill 被 curVer 拒绝覆盖）
     * ⇒ 最多加载 2 次后 Future failed 传播，由 BlockGuard fail-open/closed 裁决；
     * 不得退回旧 Snapshot 静默判定。
     */
    @Test
    public void persistentTombstone_failsAfterBoundedReload() {
        await(nodeB.add(OWNER_TOMBSTONE, CANDIDATE, "peer", false));     // Mongo v=1
        // 人工制造高版本墓碑（模拟并发版本跳跃写场景的 p=1 状态）
        String key = blockKey(OWNER_TOMBSTONE);
        await(redisMgr.getApi().hset(List.of(key, "v", "99", "p", "1")));

        Throwable err = awaitFailure(nodeA.isBlocked(OWNER_TOMBSTONE, CANDIDATE));
        assertNotNull("持续墓碑必须失败传播（不静默用旧快照判定）", err);
    }

    /** Redis 完整缓存热命中：1 次 EVAL 判定（写路径已同步完整状态）。 */
    @Test
    public void redisHotHit_returnsImmediately() {
        await(nodeB.add(OWNER_HOT, CANDIDATE, "peer", false));
        assertTrue(await(nodeA.isBlocked(OWNER_HOT, CANDIDATE)));
        assertTrue(await(nodeB.isBlocked(OWNER_HOT, CANDIDATE)));
    }
}
