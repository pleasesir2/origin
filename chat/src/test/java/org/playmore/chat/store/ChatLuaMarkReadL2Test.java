package org.playmore.chat.store;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.redis.client.Redis;
import io.vertx.redis.client.RedisAPI;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;

/**
 * chat_mark_read.lua 已读钳制语义 L2（评审三轮 P1-5：真实 Redis 验证 Lua 数据契约）。
 * <p>
 * 覆盖（doc/49 D10 验收）：① 正常上报返回 (readMid, unread=mid-readMid, none)；
 * ② 负上报钳到 0（negative）；③ 超最新水位钳到 latestMid（above_latest）；
 * ④ 回退上报保持旧水位（regress，单调不回退）；⑤ meta 不存在时负下界/无上界语义。
 * <p>
 * 本机 127.0.0.1:6379 不可达时自动 skip（doc/49 §3.4 Assume 边界）。
 */
public class ChatLuaMarkReadL2Test {

    private static Vertx vertx;
    private static RedisAPI redis;
    private static String lua;

    @BeforeClass
    public static void setUp() throws Exception {
        Assume.assumeTrue("L2 需要本机 Redis（127.0.0.1:6379）", redisReachable());
        vertx = Vertx.vertx();
        redis = RedisAPI.api(await(Redis.createClient(vertx, "redis://127.0.0.1:6379").connect()));
        try (InputStream in = ChatLuaMarkReadL2Test.class.getResourceAsStream("/lua/chat_mark_read.lua")) {
            lua = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @AfterClass
    public static void tearDown() {
        if (vertx != null) {
            await(vertx.close());
        }
    }

    private static boolean redisReachable() {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("127.0.0.1", 6379), 500);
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

    /** 执行 Lua：KEYS[1]=metaKey，ARGV=[roleId, readMid, metaTtlMs] → [newRead, unread, clamp] */
    private List<String> eval(String metaKey, long roleId, long readMid) {
        var resp = await(redis.eval(List.of(lua, "1", metaKey,
                String.valueOf(roleId), String.valueOf(readMid), "60000")));
        return List.of(resp.get(0).toString(), resp.get(1).toString(), resp.get(2).toString());
    }

    private void setMeta(String metaKey, String mid, String readField, String readVal) {
        await(redis.hset(List.of(metaKey, "mid", mid, readField, readVal)));
    }

    @Test
    public void normalReport_returnsUnread() {
        String key = "l2t:meta:normal";
        setMeta(key, "100", "read:42", "0");
        List<String> r = eval(key, 42, 30);
        assertEquals(List.of("30", "70", "none"), r);
        await(redis.del(List.of(key)));
    }

    @Test
    public void negativeReport_clampsToZero() {
        String key = "l2t:meta:neg";
        setMeta(key, "100", "read:42", "0");
        List<String> r = eval(key, 42, -5);
        assertEquals(List.of("0", "100", "negative"), r);
        await(redis.del(List.of(key)));
    }

    @Test
    public void aboveLatest_clampsToLatest() {
        String key = "l2t:meta:above";
        setMeta(key, "100", "read:42", "0");
        List<String> r = eval(key, 42, 9999);
        assertEquals(List.of("100", "0", "above_latest"), r);
        await(redis.del(List.of(key)));
    }

    @Test
    public void regressReport_keepsOldWatermark() {
        String key = "l2t:meta:regress";
        setMeta(key, "100", "read:42", "80");
        List<String> r = eval(key, 42, 30);          // 旧水位 80 > 上报 30 → 保持 80
        assertEquals(List.of("80", "20", "regress"), r);
        await(redis.del(List.of(key)));
    }

    @Test
    public void missingMeta_negativeAndZeroBaseline() {
        String key = "l2t:meta:missing";
        await(redis.del(List.of(key)));
        // meta 不存在：latestMid=0、oldRead=0 → 上报 -3 钳到 0（negative）
        assertEquals(List.of("0", "0", "negative"), eval(key, 42, -3));
        // 上报 5 超 latestMid(0) → 钳到 0（above_latest）
        assertEquals(List.of("0", "0", "above_latest"), eval(key, 42, 5));
    }
}
