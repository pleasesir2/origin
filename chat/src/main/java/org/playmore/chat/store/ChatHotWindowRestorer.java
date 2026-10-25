package org.playmore.chat.store;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.FindOptions;
import io.vertx.ext.mongo.MongoClient;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.api.redis.RedisScriptCache;
import org.playmore.api.redis.RedisStreamOps;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 按需热窗口恢复（doc/50 §10 / R1）。
 * <p>
 * Redis 全空（驱逐/主从切换/演练）后的恢复形态是「请求触发、单飞、有界」，不是启动期全量预热：
 * <ul>
 *   <li>正确性已有 Mongo fallback，本组件解决的是「同频道持续打 Mongo」的恢复风暴——
 *       把 Mongo 请求规模从「并发客户端数」压到「活跃频道数」；</li>
 *   <li>本节点同 ck 在途去重（{@code inFlight}）；</li>
 *   <li>Redis 分布式锁（SET NX PX token）跨实例单飞，非持有者短抖动等待 Stream 非空；</li>
 *   <li>Mongo 读最新 {@code ChannelKind.hotSize()} 条（持锁网络阶段），经
 *       {@code chat_hot_window_restore.lua} 原子回填：锁所有权 + 空流判定 + 升序 XADD +
 *       XTRIM + PEXPIRE 单脚本完成——等待期间有新消息 publish 则 SKIP_NON_EMPTY，
 *       绝不把旧窗口追加到非空 Stream 尾部破坏顺序；</li>
 *   <li><b>不做</b>：不写 archive Stream（历史已归档）、不创建 idem key、不降 meta.mid；</li>
 *   <li>空频道负缓存（§10.5）：Mongo 确认无历史时写短 TTL 空标记，避免不存在频道反复打 Mongo；</li>
 *   <li>每实例并发闸门 {@code max-concurrent}：超限快速回落 Mongo fallback（rejected），
 *       禁止无界排队。</li>
 * </ul>
 * 指标（§10.7）：{@code HOT_REBUILD_TOTAL{result=owner_restored/wait_hit/skip_non_empty/
 * empty/failed/rejected}}、{@code HOT_REBUILD_DURATION}、{@code HOT_REBUILD_ENTRIES}、
 * {@code HOT_REBUILD_INFLIGHT}。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatHotWindowRestorer {

    /** 恢复结果（§10.4 history 接入判定用） */
    public record RestoreResult(String result, List<ChatChannelStore.ChatMsgData> msgs) {
        static final RestoreResult EMPTY = new RestoreResult("empty", List.of());
    }

    private static final String COLLECTION = "chat_msg";

    private final RedisManagerComponent redis;
    private final RedisScriptCache scripts;
    private final RedisStreamOps streamOps;
    private final MongoManagerComponent mongo;

    /** 本节点同 ck 在途去重 */
    private final ConcurrentHashMap<String, Future<RestoreResult>> inFlight = new ConcurrentHashMap<>();
    /** 每实例 Mongo 热恢复并发闸门（§10.6 max-concurrent；超限 rejected） */
    private final Semaphore permits;
    /** 在途规模 gauge 值 */
    private final AtomicLong inflightGauge = new AtomicLong();

    private volatile String restoreLua;

    @Inject
    public ChatHotWindowRestorer(RedisManagerComponent redis, RedisScriptCache scripts,
                                 RedisStreamOps streamOps, MongoManagerComponent mongo) {
        this.redis = redis;
        this.scripts = scripts;
        this.streamOps = streamOps;
        this.mongo = mongo;
        this.permits = new Semaphore(Math.max(1, AppConfig.getInt("chat.history.hot-rebuild.max-concurrent", 16)));
        MetricsManager.gauge(ChatMetric.HOT_REBUILD_INFLIGHT, inflightGauge, AtomicLong::get);
    }

    // ======================== 配置（§10.6，示例默认值需容量校准） ========================

    private static boolean enabled() {
        return AppConfig.getBoolean("chat.history.hot-rebuild.enabled", true);
    }

    private static long lockTtlMs() {
        return AppConfig.getLong("chat.history.hot-rebuild.lock-ttl-ms", 5000L);
    }

    private static long waitMs() {
        return AppConfig.getLong("chat.history.hot-rebuild.wait-ms", 20L);
    }

    private static int waitRetries() {
        return AppConfig.getInt("chat.history.hot-rebuild.wait-retries", 5);
    }

    private static int maxEntries() {
        return AppConfig.getInt("chat.history.hot-rebuild.max-entries", 200);
    }

    private static long emptyMarkerTtlMs() {
        return AppConfig.getLong("chat.history.hot-rebuild.empty-marker-ttl-ms", 2000L);
    }

    private static long streamTtlMs() {
        // 与 meta/stream 保留期同语义：ChannelKind 保留天数 → ms
        return 30L * 86_400_000L;
    }

    // ======================== 主入口 ========================

    /**
     * 恢复 {@code ck} 的热窗口并返回最新窗口（升序）。
     * <p>
     * 结果语义（§10.4）：
     * <ul>
     *   <li>{@code owner_restored}：本实例持锁完成回填；</li>
     *   <li>{@code wait_hit}：等待期间他实例完成回填（Stream 非空），读到窗口；</li>
     *   <li>{@code skip_non_empty}：回填时 Stream 已非空（新消息先到），读现有窗口；</li>
     *   <li>{@code empty}：Mongo 确认无历史（空标记已写），返回空列表；</li>
     *   <li>{@code failed}/{@code rejected}：恢复不可用（故障/并发闸门超限），
     *       调用方回落现有 Mongo fallback。</li>
     * </ul>
     */
    public Future<RestoreResult> restoreLatest(ChannelKey ck) {
        if (!enabled()) {
            return Future.succeededFuture(new RestoreResult("failed", List.of()));
        }
        Future<RestoreResult> prev = inFlight.get(ck.canonical());
        if (prev != null) {
            return prev;                                        // 本节点在途去重
        }
        io.vertx.core.Promise<RestoreResult> promise = io.vertx.core.Promise.promise();
        Future<RestoreResult> placeholder = promise.future();
        prev = inFlight.putIfAbsent(ck.canonical(), placeholder);
        if (prev != null) {
            return prev;
        }
        inflightGauge.incrementAndGet();
        long startNanos = System.nanoTime();
        doRestore(ck)
                .onComplete(ar -> {
                    inflightGauge.decrementAndGet();
                    inFlight.remove(ck.canonical(), placeholder);
                    MetricsManager.increment(ChatMetric.HOT_REBUILD_TOTAL, "result",
                            ar.succeeded() ? ar.result().result() : "failed");
                    MetricsManager.record(ChatMetric.HOT_REBUILD_DURATION,
                            Duration.ofNanos(System.nanoTime() - startNanos));
                    if (ar.succeeded()) {
                        MetricsManager.record(ChatMetric.HOT_REBUILD_ENTRIES, ar.result().msgs().size());
                        promise.complete(ar.result());
                    } else {
                        promise.fail(ar.cause());
                    }
                });
        return placeholder;
    }

    private Future<RestoreResult> doRestore(ChannelKey ck) {
        // ① 空标记命中（§10.5）：Mongo 已确认无历史，短 TTL 内直接返回空（不打 Mongo）
        return redis.get(ck.hotWindowEmptyMarkKey())
                .compose(mark -> {
                    if (mark != null && !mark.isEmpty()) {
                        return Future.succeededFuture(RestoreResult.EMPTY);
                    }
                    // ② 并发闸门（§10.6）：超限快速回落 Mongo fallback，禁止无界排队
                    if (!permits.tryAcquire()) {
                        MetricsManager.increment(ChatMetric.HOT_REBUILD_TOTAL, "result", "rejected");
                        return Future.succeededFuture(new RestoreResult("rejected", List.of()));
                    }
                    return tryAcquireLockAndRestore(ck)
                            .onComplete(v -> permits.release());
                });
    }

    /** ③ 分布式锁：持有者回填；非持有者短抖动等待 Stream 非空（有界，§10.4） */
    private Future<RestoreResult> tryAcquireLockAndRestore(ChannelKey ck) {
        String token = UUID.randomUUID().toString();
        return redis.setNxPx(ck.hotWindowRebuildKey(), token, lockTtlMs())
                .compose(locked -> Boolean.TRUE.equals(locked)
                        ? restoreAsOwner(ck, token)
                        : waitForOtherOwner(ck));
    }

    // ======================== Owner：Mongo 读 + Lua 原子回填 + 解锁 ========================

    private Future<RestoreResult> restoreAsOwner(ChannelKey ck, String token) {
        int hotSize = Math.min(ck.kind().hotSize(), maxEntries());
        return mongoLatest(ck, hotSize)
                .compose(docs -> {
                    if (docs.isEmpty()) {
                        // 空频道负缓存（§10.5）：短 TTL 空 Stream 语义；新消息 publish 后
                        // history 先查 Stream（非空即忽略标记），无需主动删
                        return redis.setPx(ck.hotWindowEmptyMarkKey(), "1", emptyMarkerTtlMs())
                                .map(v -> RestoreResult.EMPTY);
                    }
                    return evalRestore(ck, token, docs, hotSize)
                            .compose(status -> {
                                if (status == 0) {
                                    // SKIP_NON_EMPTY：等待期间有新消息进 Stream，读现有窗口
                                    return readWindow(ck).map(msgs -> new RestoreResult("skip_non_empty", msgs));
                                }
                                if (status < 0) {
                                    // ABORT_NOT_OWNER：锁过期被接管——不触碰 Stream，回落 Mongo
                                    log.warn("[hot-restore] 锁所有权丢失（TTL 过程中有新 owner），回落 Mongo: ck={}", ck);
                                    return Future.succeededFuture(new RestoreResult("failed", List.of()));
                                }
                                return Future.succeededFuture(new RestoreResult("owner_restored", toMsgs(docs)));
                            });
                })
                .onComplete(ar -> unlock(ck, token));          // finally：compare-token-and-del
    }

    /** Mongo 最新 N 条（mid 降序取 N 后反转为升序；与 ChatChannelStore.mongoPage 同构但带 ep） */
    private Future<List<JsonObject>> mongoLatest(ChannelKey ck, int n) {
        JsonObject query = new JsonObject().put("ck", ck.canonical())
                .put("mid", new JsonObject().put("$lt", Long.MAX_VALUE));
        FindOptions options = new FindOptions()
                .setSort(new JsonObject().put("mid", -1))
                .setLimit(Math.max(n, 1));
        return mongo.getDefaultClient().findWithOptions(COLLECTION, query, options)
                .map(docs -> {
                    List<JsonObject> asc = new ArrayList<>(docs);
                    asc.sort(java.util.Comparator.comparingLong(d -> d.getLong("mid", 0L)));
                    return asc;
                });
    }

    /**
     * Lua 原子回填（§10.3）：锁校验 + 空流判定 + 升序 XADD + XTRIM + PEXPIRE。
     * 返回：>=1 restoredCount / 0 SKIP_NON_EMPTY / -1 ABORT_NOT_OWNER。
     */
    private Future<Long> evalRestore(ChannelKey ck, String token, List<JsonObject> docs, int hotSize) {
        List<String> args = new ArrayList<>(4 + docs.size() * 9);
        args.add(token);
        args.add(String.valueOf(streamTtlMs()));
        args.add(String.valueOf(hotSize));
        args.add(String.valueOf(docs.size()));
        for (JsonObject d : docs) {
            args.add(String.valueOf(d.getLong("mid", 0L)));
            args.add(String.valueOf(d.getLong("_id", 0L)));
            args.add(String.valueOf(d.getLong("r", 0L)));
            args.add(d.getString("rn", ""));
            args.add(d.getString("c", ""));
            args.add(String.valueOf(d.getInteger("t", 1)));
            args.add(d.getString("e", ""));
            args.add(String.valueOf(d.getLong("ts", 0L)));
            args.add(String.valueOf(d.getLong("ep", 1L)));
        }
        return scripts.eval(restoreLua(), List.of(ck.streamKey(), ck.hotWindowRebuildKey()), args)
                .map(resp -> resp == null ? -1L : resp.toLong());
    }

    /** 解锁（compare-token-and-del，复用 chat_unlock.lua 语义：防误删他人锁） */
    private void unlock(ChannelKey ck, String token) {
        scripts.eval(unlockLua(), List.of(ck.hotWindowRebuildKey()), List.of(token))
                .onFailure(t -> log.debug("[hot-restore] 解锁失败（TTL 兜底）ck={}: {}", ck, t.getMessage()));
    }

    // ======================== 非 Owner：有界等待 Stream 非空 ========================

    /** 短抖动轮询（wait-ms × wait-retries，总量 50~200ms 级）：非空即读窗口；仍空回落 Mongo */
    private Future<RestoreResult> waitForOtherOwner(ChannelKey ck) {
        return waitForStreamNonEmpty(ck, 0)
                .compose(hit -> hit
                        ? readWindow(ck).map(msgs -> new RestoreResult("wait_hit", msgs))
                        : Future.succeededFuture(new RestoreResult("failed", List.of())));
    }

    private Future<Boolean> waitForStreamNonEmpty(ChannelKey ck, int attempt) {
        if (attempt >= waitRetries()) {
            return Future.succeededFuture(false);
        }
        return streamOps.xlen(ck.streamKey())
                .compose(len -> len != null && len.toLong() > 0
                        ? Future.succeededFuture(true)
                        : Future.<Void>future(p -> {
                            // 单次延迟调度（不占用线程池；wait-ms 有界）
                            io.vertx.core.Vertx vertx = io.vertx.core.Vertx.currentContext() != null
                                    ? io.vertx.core.Vertx.currentContext().owner()
                                    : org.playmore.common.util.VertxHolder.vertx;
                            if (vertx != null) {
                                vertx.setTimer(waitMs(), t -> p.complete());
                            } else {
                                p.complete();
                            }
                        }).compose(v -> waitForStreamNonEmpty(ck, attempt + 1)));
    }

    /** 读 Stream 最新窗口（升序，供 history 组装复用） */
    private Future<List<ChatChannelStore.ChatMsgData>> readWindow(ChannelKey ck) {
        int n = Math.min(ck.kind().hotSize(), maxEntries());
        return streamOps.xrevrange(ck.streamKey(), n)
                .map(ChatChannelStore::parseEntriesForRestore);
    }

    private static List<ChatChannelStore.ChatMsgData> toMsgs(List<JsonObject> docs) {
        List<ChatChannelStore.ChatMsgData> out = new ArrayList<>(docs.size());
        for (JsonObject d : docs) {
            out.add(new ChatChannelStore.ChatMsgData(
                    d.getLong("mid", 0L), d.getLong("_id", 0L), d.getLong("r", 0L),
                    d.getString("rn", ""), d.getString("c", ""), d.getInteger("t", 1),
                    d.getString("e", ""), d.getLong("ts", 0L)));
        }
        return out;
    }

    // ======================== Lua 加载（与 ChatBlockStore 同款惰性单检） ========================

    private String restoreLua() {
        String s = restoreLua;
        if (s == null) {
            synchronized (this) {
                if (restoreLua == null) {
                    restoreLua = loadLua("chat_hot_window_restore.lua");
                }
                s = restoreLua;
            }
        }
        return s;
    }

    private volatile String unlockLuaCache;

    private String unlockLua() {
        String s = unlockLuaCache;
        if (s == null) {
            synchronized (this) {
                if (unlockLuaCache == null) {
                    unlockLuaCache = loadLua("chat_unlock.lua");
                }
                s = unlockLuaCache;
            }
        }
        return s;
    }

    private static String loadLua(String name) {
        try (InputStream in = ChatHotWindowRestorer.class.getClassLoader()
                .getResourceAsStream("lua/" + name)) {
            if (in == null) {
                throw new IllegalStateException("Lua 脚本不存在: lua/" + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Lua 脚本加载失败: " + name, e);
        }
    }

    /** 指标/观测：当前在途恢复数（瞬时值） */
    public int inflightCount() {
        return inflightGauge.intValue();
    }
}
