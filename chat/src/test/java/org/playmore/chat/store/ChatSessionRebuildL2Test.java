package org.playmore.chat.store;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * 会话重建聚合 L2（评审三轮 P1-5：真实 Mongo 验证数据契约——doc/49 §3.4 Assume 边界）。
 * <p>
 * 覆盖：① $group 聚合按 ck 分组取最新（高频会话不挤占窗口——二轮 P1-4 修复的直接验证）；
 * ② 聚合结果按 doc.ts 倒序、limit 生效；③ pr 多键索引查询命中双参与者。
 * <p>
 * 本机 127.0.0.1:27017 不可达时自动 skip（不红构建）；可达时真跑（CI/本地有 Mongo 即生效）。
 * 验证数据写入测试集合 chat_msg_l2test，@AfterClass 清理，不污染生产集合。
 */
public class ChatSessionRebuildL2Test {

    private static final String COL = "chat_msg_l2test";
    private static Vertx vertx;
    private static MongoClient mongo;

    @BeforeClass
    public static void setUp() {
        Assume.assumeTrue("L2 需要本机 Mongo（127.0.0.1:27017）", mongoReachable());
        vertx = Vertx.vertx();
        mongo = MongoClient.createShared(vertx, new JsonObject()
                .put("connection_string", "mongodb://127.0.0.1:27017")
                .put("db_name", "playmore_chat"));
        await(mongo.dropCollection(COL));   // 幂等清理历史残留
    }

    @AfterClass
    public static void tearDown() {
        if (mongo != null) {
            await(mongo.dropCollection(COL));
        }
        if (vertx != null) {
            await(vertx.close());
        }
    }

    private static boolean mongoReachable() {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("127.0.0.1", 27017), 500);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static <T> T await(Future<T> f) {
        try {
            return f.toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** 造一条私聊归档文档（pr 参与者字段 = 生产归档 toDocument 同构；expireAt 用 Mongo 扩展 JSON $date） */
    private static JsonObject pmDoc(long uid, long lo, long hi, long mid, long ts) {
        return new JsonObject()
                .put("_id", uid)
                .put("ck", "pm:" + lo + "-" + hi)
                .put("mid", mid)
                .put("r", lo)
                .put("rn", "n" + lo)
                .put("c", "msg" + mid)
                .put("t", 1)
                .put("ts", ts)
                .put("e", "")
                .put("pr", List.of(lo, hi))
                .put("expireAt", new JsonObject().put("$date",
                        java.time.Instant.ofEpochMilli(ts + 86_400_000L).toString()));
    }

    /**
     * 核心验证（二轮 P1-4）：roleId=100 与 3 个对象私聊，其中 pm:100-1 是高频会话
     * （灌 50 条），其余各 1 条——若用「扫描 400 条」窗口语义高频会话会挤占；
     * $group 聚合必须返回全部 3 个会话且各自取最新一条。
     */
    @Test
    public void aggregation_groupsAllSessions_despiteHotChannel() {
        long base = System.currentTimeMillis();
        List<JsonObject> docs = new ArrayList<>();
        for (int i = 1; i <= 50; i++) {
            docs.add(pmDoc(i, 100, 1, i, base + i));              // 高频会话 50 条
        }
        docs.add(pmDoc(101, 100, 2, 7, base - 1000));             // 低频会话 A（更早）
        docs.add(pmDoc(102, 3, 100, 9, base - 500));              // 低频会话 B（100 是 bigger 侧）
        await(mongo.insert(COL, docs.get(0)));
        for (int i = 1; i < docs.size(); i++) {
            await(mongo.insert(COL, docs.get(i)));
        }

        // 生产同源 pipeline（ChatSessionStore.sessionRebuildPipeline）
        List<JsonObject> grouped = await(mongo.aggregate(COL,
                        ChatSessionStore.sessionRebuildPipeline(100L, 100))
                .collect(java.util.stream.Collectors.toList()));

        assertEquals("高频会话不得挤占窗口：3 个会话全部聚合", 3, grouped.size());
        // 按 doc.ts 倒序：高频会话最新（base+50）应排第一
        assertEquals("pm:100-1", grouped.get(0).getJsonObject("doc").getString("ck"));
        assertEquals("高频会话取最新一条", 50L,
                grouped.get(0).getJsonObject("doc").getLong("mid").longValue());
        // bigger 侧（pm:3-100）也命中 pr 多键索引
        assertTrue(grouped.stream().anyMatch(g ->
                "pm:3-100".equals(g.getJsonObject("doc").getString("ck"))));
    }

    /** limit 生效：4 个会话限 2 ⇒ 只取最新 2 个 */
    @Test
    public void aggregation_limitTakesLatestSessions() {
        long base = System.currentTimeMillis() + 100_000;
        for (int i = 1; i <= 4; i++) {
            await(mongo.insert(COL, pmDoc(10_000 + i, 200, 300 + i, i, base + i)));
        }
        List<JsonObject> grouped = await(mongo.aggregate(COL,
                        ChatSessionStore.sessionRebuildPipeline(200L, 2))
                .collect(java.util.stream.Collectors.toList()));
        assertEquals(2, grouped.size());
        assertEquals("pm:200-304", grouped.get(0).getJsonObject("doc").getString("ck"));
        assertEquals("pm:200-303", grouped.get(1).getJsonObject("doc").getString("ck"));
    }
}
