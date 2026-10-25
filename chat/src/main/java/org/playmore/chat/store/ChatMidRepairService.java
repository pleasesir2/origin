package org.playmore.chat.store;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.FindOptions;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.redis.client.Response;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.api.redis.RedisScriptCache;
import org.playmore.api.redis.RedisStreamOps;
import org.playmore.api.transport.ServerIdAllocator;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * 频道 mid 水位重建闭环（doc/refactor/49 D7）。
 * <p>
 * 触发条件：{@code chat_publish.lua} 检测 {@code HEXISTS meta.mid == 0}（meta 被 TTL 过期 /
 * 驱逐 / 主从切换丢失）返回 {@code -4 NEED_REBUILD} —— 绝不裸 HINCRBY（那会让 mid 从 1
 * 重新编号，客户端全部历史倒序错乱）。
 * <p>
 * 重建流程（§4.7 流程图）：
 * <ol>
 *   <li>{@code SET rebuildLock token NX PX} 单飞（多 chat 实例只有一个 owner）；</li>
 *   <li>owner：{@code baseline = max(checkpoint.mid, streamMax.mid, coldMax.mid) + safety-gap}，
 *       经 {@code chat_mid_rebuild.lua} 的 {@code HSETNX} 写入（水位只进不退）+ epoch 递增；</li>
 *   <li>非 owner：每 {@code rebuild-wait-ms} 复查 {@code HEXISTS meta.mid}，最多
 *       {@code rebuild-wait-retries} 次；就绪则取 HGET；耗尽则失败（调用方转
 *       {@code CHAT_CHANNEL_REBUILDING}）；</li>
 *   <li>owner finally 经 {@code chat_unlock.lua}（比较 token 后 DEL）释放锁。</li>
 * </ol>
 * <b>三源取 max 的必要性</b>：checkpoint（归档消费者按批 $max 更新，滞后 ≤ 一个归档周期）
 * / streamMax（「meta 丢了但 Stream 还在」）/ coldMax（Mongo 兜底，仅前两源都为 0 时才查）。
 * <p>
 * ⚠️ 代价：mid 出现空洞 ⇒ 客户端 chatGapDetector 的 seenLimit 强制跳跃兜底必须实现（§8.5）。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatMidRepairService {

    private static final String COLLECTION_CHANNEL_META = "chat_channel_meta";
    private static final String COLLECTION_CHAT_MSG = "chat_msg";

    private final RedisManagerComponent redis;
    private final RedisScriptCache scripts;
    private final RedisStreamOps streamOps;
    private final MongoManagerComponent mongo;

    /** 本节点重建 token（serverId + 启动时间，便于 GM 定位是谁在重建） */
    private final String nodeToken = ServerIdAllocator.serverId() + ":" + System.currentTimeMillis();

    private volatile String rebuildLua;
    private volatile String unlockLua;

    @Inject
    public ChatMidRepairService(RedisManagerComponent redis, RedisScriptCache scripts,
                                RedisStreamOps streamOps, MongoManagerComponent mongo) {
        this.redis = redis;
        this.scripts = scripts;
        this.streamOps = streamOps;
        this.mongo = mongo;
    }

    /**
     * 确保 meta.mid 就绪（存在则直接返回当前水位；缺失则重建）。
     *
     * @return 就绪后的 mid 水位；未能就绪时 Future 失败（调用方转 CHAT_CHANNEL_REBUILDING）
     */
    public Future<Long> ensureBaseline(ChannelKey ck) {
        long start = System.nanoTime();
        String lockKey = ck.rebuildKey();
        long lockTtl = AppConfig.getLong("chat.rebuild-lock-ttl-ms", 10_000L);
        return redis.setNxPx(lockKey, nodeToken, lockTtl)
                .compose(locked -> locked ? rebuildAsOwner(ck, lockKey) : waitForOther(ck))
                .onSuccess(mid -> MetricsManager.record(ChatMetric.MID_REBUILD_DURATION,
                        java.time.Duration.ofNanos(System.nanoTime() - start)))
                .onFailure(t -> {
                    MetricsManager.increment(ChatMetric.MID_REBUILD, "result", "failed");
                    log.warn("[mid-repair] 重建未就绪 ck={}: {}", ck, t.getMessage());
                });
    }

    /**
     * 探测结果（评审#4：区分「无历史 EMPTY」与「查询失败 ERROR」）。
     * <p>
     * ERROR 不得当 0 用——对已有频道，Redis/Mongo 同时异常时若以 0+gap 重建，
     * 会把水位重置到 safety-gap（mid 回退违反单调性，客户端判重/缺口全线错乱）。
     */
    private record Probe(long mid, boolean ok) {

        static Probe of(long mid) {
            return new Probe(mid, true);
        }

        static Probe failed() {
            return new Probe(0L, false);
        }
    }

    /** 单飞 owner：三源取 max → HSETNX 重建 → 释放锁（评审#4：cold 失败 fail-closed） */
    private Future<Long> rebuildAsOwner(ChannelKey ck, String lockKey) {
        return Future.all(checkpointMid(ck), streamMaxMid(ck))
                .compose(cf -> {
                    Probe cp = cf.resultAt(0);
                    Probe sm = cf.resultAt(1);
                    long known = Math.max(cp.mid(), sm.mid());
                    if (known > 0) {
                        // 已确认水位（checkpoint/stream 任一成功且 > 0）：直接用，不惊动 cold
                        return Future.succeededFuture(known);
                    }
                    // 前两源均为 0（含查询失败降级）：必须查 cold 权威。
                    // cold 失败 → 整个重建失败（fail-closed 拒绝发布，评审#4）——
                    // 绝不把「查询失败」当「无历史」以 0+gap 覆盖已有频道水位。
                    return coldMaxMid(ck);
                })
                .compose(known -> {
                    long baseline = known + AppConfig.getLong("chat.mid.rebuild-safety-gap", 100L);
                    return scripts.eval(rebuildLua(), List.of(ck.metaKey()),
                                    List.of(String.valueOf(baseline), String.valueOf(metaTtlMs(ck))))
                            .map(resp -> {
                                long created = resp.get(0).toLong();
                                long mid = resp.get(1).toLong();
                                MetricsManager.increment(ChatMetric.MID_REBUILD,
                                        "result", created == 1 ? "locked" : "noop");
                                log.warn("[mid-repair] 水位重建 ck={}, baseline={}, mid={}, epoch={}",
                                        ck, baseline, mid, resp.get(2).toLong());
                                return mid;
                            });
                })
                .eventually(() -> scripts.eval(unlockLua(), List.of(lockKey), List.of(nodeToken)).mapEmpty());
    }

    /** 非 owner：轮询等他人重建完成（HEXISTS 复查 → HGET）；耗尽重试则失败 */
    private Future<Long> waitForOther(ChannelKey ck) {
        long waitMs = AppConfig.getLong("chat.mid.rebuild-wait-ms", 20L);
        int retries = AppConfig.getInt("chat.mid.rebuild-wait-retries", 5);
        return waitForOther(ck, waitMs, retries);
    }

    private Future<Long> waitForOther(ChannelKey ck, long waitMs, int remaining) {
        if (remaining <= 0) {
            return Future.failedFuture("等待重建超时（rebuild-wait-retries 耗尽）");
        }
        return delay(waitMs).compose(v -> redis.getApi()
                .send(io.vertx.redis.client.Command.HEXISTS, ck.metaKey(), "mid")
                .<Boolean>map(resp -> resp != null && resp.toLong() == 1)
                .compose(exists -> exists
                        ? redis.hGet(ck.metaKey(), "mid").map(s -> {
                            MetricsManager.increment(ChatMetric.MID_REBUILD, "result", "waited");
                            return s == null ? 0L : Long.parseLong(s);
                        })
                        : waitForOther(ck, waitMs, remaining - 1)));
    }

    // ======================== 三源查询 ========================

    /** 源 1：归档 checkpoint（chat_channel_meta.mid，$max upsert，滞后 ≤ 一个归档周期；失败降级 Probe.failed，由 cold 兜底） */
    private Future<Probe> checkpointMid(ChannelKey ck) {
        return mongo.getDefaultClient().findOne(COLLECTION_CHANNEL_META,
                        new JsonObject().put("_id", ck.canonical()), new JsonObject().put("mid", 1))
                .map(doc -> Probe.of(doc == null ? 0L : doc.getLong("mid", 0L)))
                .otherwise(t -> {
                    log.warn("[mid-repair] checkpoint 查询失败（降级为 Probe.failed，由 cold 权威兜底）: {}",
                            t.getMessage());
                    return Probe.failed();
                });
    }

    /** 源 2：热态 Stream 最新 mid（XREVRANGE 1 条；失败降级 Probe.failed，由 cold 兜底） */
    private Future<Probe> streamMaxMid(ChannelKey ck) {
        return streamOps.xrevrange(ck.streamKey(), 1)
                .map(entries -> Probe.of(firstMidOf(entries)))
                .otherwise(t -> {
                    log.warn("[mid-repair] stream 查询失败（降级为 Probe.failed，由 cold 权威兜底）: {}",
                            t.getMessage());
                    return Probe.failed();
                });
    }

    /**
     * 源 3：Mongo chat_msg 最新 mid（前两源都未确认时的<b>权威兜底</b>）。
     * <p>
     * 评审#4：<b>失败必须传播</b>（fail-closed）——cold 是唯一权威源，它失败时若以 0 重建
     * 会把已有频道水位重置到 safety-gap。传播后 ensureBaseline 失败 →
     * publish 返回 {@code CHAT_CHANNEL_REBUILDING}，客户端稍后重试。
     * EMPTY（查询成功无文档）= 新频道，0+gap 起步是合法编号起点。
     */
    private Future<Long> coldMaxMid(ChannelKey ck) {
        MongoClient client = mongo.getDefaultClient();
        JsonObject query = new JsonObject().put("ck", ck.canonical());
        FindOptions options = new FindOptions().setSort(new JsonObject().put("mid", -1)).setLimit(1);
        return client.findWithOptions(COLLECTION_CHAT_MSG, query, options)
                .map(docs -> docs.isEmpty() ? 0L : docs.getFirst().getLong("mid", 0L));
    }

    private long firstMidOf(Response entries) {
        if (entries == null || entries.size() == 0) {
            return 0L;
        }
        Response entry = entries.get(0);
        if (entry.size() < 2) {
            return 0L;
        }
        Response fields = entry.get(1);
        for (int f = 0; f + 1 < fields.size(); f += 2) {
            if ("mid".equals(fields.get(f).toString())) {
                return Long.parseLong(fields.get(f + 1).toString());
            }
        }
        return 0L;
    }

    // ======================== 工具 ========================

    private static Future<Void> delay(long ms) {
        io.vertx.core.Promise<Void> p = io.vertx.core.Promise.promise();
        org.playmore.common.util.VertxHolder.vertx.setTimer(ms, id -> p.complete());
        return p.future();
    }

    private static long metaTtlMs(ChannelKey ck) {
        // 与 ChatChannelStore 的 META_TTL_BUFFER_MS 语义一致：retain + 1 天缓冲
        long retain = ck.kind().retainSeconds();
        return retain > 0 ? retain * 1000L + 86_400_000L : 86_400_000L;
    }

    private String rebuildLua() {
        String lua = rebuildLua;
        if (lua == null) {
            synchronized (this) {
                if (rebuildLua == null) {
                    rebuildLua = loadLua("chat_mid_rebuild.lua");
                }
                lua = rebuildLua;
            }
        }
        return lua;
    }

    private String unlockLua() {
        String lua = unlockLua;
        if (lua == null) {
            synchronized (this) {
                if (unlockLua == null) {
                    unlockLua = loadLua("chat_unlock.lua");
                }
                lua = unlockLua;
            }
        }
        return lua;
    }

    static String loadLua(String name) {
        try (InputStream in = ChatMidRepairService.class.getClassLoader().getResourceAsStream("lua/" + name)) {
            if (in == null) {
                throw new IllegalStateException("Lua 脚本不存在: lua/" + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Lua 脚本加载失败: " + name, e);
        }
    }
}
