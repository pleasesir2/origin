package org.playmore.chat.store;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.FindOptions;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.ext.mongo.UpdateOptions;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.cache.AsyncLoadCache;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.api.redis.RedisScriptCache;
import org.playmore.chat.channel.ChatCellConfig;
import org.playmore.common.chat.ChatKeys;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * 私聊黑名单存储（docs/refactor/45 §5 / §7.2；doc/refactor/49 D11~D14 重写）。
 * <p>
 * <b>分层</b>：Mongo {@code chat_block} 是权威（一玩家一文档，_id = blocker roleId）；
 * Redis Hash {@code chat:{u:roleId}:blk} 是热态缓存（版本化 + 墓碑，判定 1 次 RTT）。
 * <p>
 * <b>写路径（D11 条件更新）</b>：单文档内的「上限判断 + 幂等判断 + 成员变更 + 版本递增」
 * 用一条 {@code findOneAndUpdate} 的条件过滤器原子完成，<b>无需事务</b>；返回
 * {@code ReturningNewDocument} 的权威文档（ids + v），省掉改造前「更新后重读版本」
 * 的第二次点查，也消除读错版本的可能。未匹配（filter 不中 / E11000）走分类分支：
 * 幂等 / 超限 / 并发竞态（重试，D12）。
 * <p>
 * <b>缓存版本裁决（D13）</b>：chat_block_write.lua 先比 curVer/newVer 再按 op 分支 ——
 * 迟到旧写返回 {@code stale}（忽略），clear 与 add/remove 统一走版本裁决，
 * 消灭「迟到 clear 把新版缓存清成旧空集合」的错误放行窗口。
 * <p>
 * <b>无进程内正缓存</b>（doc/44 C5；doc/50 §9.5.5 收紧）：{@link AsyncLoadCache} 仅做
 * 「Mongo 回源<b>在途</b>去重」，加载完成的 Snapshot <b>不沉淀</b>（零容量 Caffeine），
 * 本地完成值缓存恒为空；下一波 Redis miss 必然回源权威 Mongo/Redis。跨节点一致性由
 * 共享 Redis（版本裁决）+ 回源后 recheck（doc/50 §9.5.6）保证，无跨实例失效通道。
 * <p>
 * <b>写序</b>：先 Mongo（权威）后 Redis（缓存）；Redis 失败只影响缓存（下次读回源），
 * 绝不产生"持久化的错误判定"。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatBlockStore {

    /** Mongo 集合名（惰性创建，无需 DDL） */
    public static final String COLLECTION = "chat_block";

    /** findOneAndUpdate 投影：ids + 版本号（权威返回文档只需这两样） */
    private static final JsonObject PROJ_IDS_V = new JsonObject().put("ids", 1).put("v", 1);

    private final RedisManagerComponent redis;
    private final RedisScriptCache scripts;
    private final MongoManagerComponent mongo;

    /** 回源在途去重：key = ownerRoleId，value = Mongo 快照（完成后不沉淀，doc/50 §9.5.5） */
    private final AsyncLoadCache<Long, Snapshot, Snapshot> loader;

    private volatile String checkLua;
    private volatile String writeLua;
    private volatile String fillLua;

    @Inject
    public ChatBlockStore(RedisManagerComponent redis, RedisScriptCache scripts,
                          MongoManagerComponent mongo) {
        this.redis = redis;
        this.scripts = scripts;
        this.mongo = mongo;
        // doc/50 §9.5.5：完成的 Snapshot 不再沉淀到 JVM —— 旧实现 sifter(s->s)+reviver(s->s)
        // 把 Mongo 快照留在本机 Caffeine 1s，跨节点无失效通知，远端 add/remove 后墓碑/删 key
        // 场景可复用旧快照（P1-E）。现在零容量 Caffeine 只作结构载体，完成值缓存恒空，
        // 同 owner 并发 miss 仍经 inFlight 单飞去重。
        // （旧配置 chat.block.inflight-cache-ms / inflight-cache-size 退役：它们实际控制的
        //   是「完成值缓存」TTL/容量而非 in-flight，命名误导，不再读取。）
        this.loader = AsyncLoadCache.<Long, Snapshot, Snapshot>builder()
                .name("chat-block")
                .cache(Caffeine.newBuilder().maximumSize(0).build())
                .loader(this::loadFromMongoAndFill)
                // 不配置 sifter / reviver：AsyncLoadCache 默认不沉淀、不短路
                .loadTimeout(Duration.ofMillis(AppConfig.getLong("chat.block.mongo-timeout-ms", 800L)))
                .build();
    }

    /** Mongo 快照（判定 + 回填共用；list 走单独读取以拿昵称） */
    public record Snapshot(long version, List<Long> ids) {
        static final Snapshot EMPTY = new Snapshot(0L, List.of());
    }

    /** 黑名单条目（含昵称快照，列表展示用） */
    public record BlockEntry(long roleId, String name, long blockTime) {
    }

    /**
     * 变更结果（D12：fail 时 version = -1；ok 时 version 为更新后权威版本号）。
     *
     * @param ok      是否成功
     * @param reason  失败原因：LIMIT / NOT_FOUND / CONFLICT（可重试语义）
     * @param total   更新后文档的 ids.size()（权威返回文档）
     * @param version 更新后权威版本 v
     */
    public record MutateResult(boolean ok, String reason, int total, long version) {
        static MutateResult ok(int total, long version) {
            return new MutateResult(true, null, total, version);
        }

        static MutateResult fail(String reason, int total) {
            return new MutateResult(false, reason, total, -1L);
        }
    }

    // ======================== 判定（热路径，1 RTT） ========================

    /**
     * {@code owner} 是否已拉黑 {@code candidate}（私聊拦截唯一入口）。
     * <p>
     * fail-open（{@code chat.block.fail-open=true}）只作用于本判定路径（BlockGuard 的
     * recover）；列表 / 变更路径一律传播失败（D14）。
     *
     * @param owner     黑名单归属者（= 接收方）
     * @param candidate 候选（= 发送者）
     * @return true = 已拉黑（拦截）
     */
    public Future<Boolean> isBlocked(long owner, long candidate) {
        long start = System.nanoTime();
        String mode = AppConfig.getString("chat.block.cache-mode", "version");
        if ("none".equals(mode)) {
            return loadSnapshot(owner)
                    .map(s -> s.ids().contains(candidate))
                    .onSuccess(v -> recordCheck(start, "mongo"));
        }
        return scripts.eval(checkLua(), List.of(key(owner)),
                        List.of(String.valueOf(candidate), String.valueOf(ttlMillis())))
                .compose(resp -> {
                    long r = resp == null ? -1L : resp.toLong();
                    if (r >= 0) {
                        recordCheck(start, "redis");
                        return Future.succeededFuture(r == 1L);
                    }
                    // -1：未加载 / 墓碑 ⇒ 回源（在途去重）+ 回填后 recheck（doc/50 §9.5.6）
                    MetricsManager.increment(ChatMetric.BLOCK_CACHE_MISS, "owner_bucket", bucket(owner));
                    return checkViaReload(owner, candidate, 0)
                            .onSuccess(v -> recordCheck(start, "mongo"));
                });
    }

    /**
     * 回源判定状态机（doc/50 §9.5.6）：
     * <pre>
     * single-flight Mongo 加载（fill Lua 版本防回退回填）
     *   → 再执行一次 check Redis
     *      HIT → 以共享 Redis 的最新结果判定（覆盖「Mongo 读取期间远端已写入」竞态）
     *      仍 MISS（期间出现更高版本墓碑）→ 丢弃旧快照，重新加载一次（总 Mongo 加载 ≤ 2 次）
     *      第二次仍不稳定 / Redis 故障 → Future failed，由 BlockGuard fail-open/closed 裁决
     * </pre>
     * Mongo 读取必须具备 read-your-writes（默认 primary 读）。
     */
    private Future<Boolean> checkViaReload(long owner, long candidate, int attempt) {
        return loader.get(owner)
                .compose(snap -> recheckRedis(owner, candidate))
                .compose(hit -> {
                    if (hit != null) {
                        MetricsManager.increment(ChatMetric.BLOCK_CACHE_RELOAD, "result", "current");
                        return Future.succeededFuture(hit);
                    }
                    if (attempt == 0) {
                        MetricsManager.increment(ChatMetric.BLOCK_CACHE_RELOAD, "result", "retry");
                        return checkViaReload(owner, candidate, 1);
                    }
                    MetricsManager.increment(ChatMetric.BLOCK_CACHE_RELOAD, "result", "failed");
                    return Future.failedFuture(new IllegalStateException(
                            "block cache recheck unstable after reload"));
                });
    }

    /** 回填后 recheck：HIT 返回判定值；仍 miss/墓碑返回 null（不稳定信号，触发重载）。 */
    private Future<Boolean> recheckRedis(long owner, long candidate) {
        return scripts.eval(checkLua(), List.of(key(owner)),
                        List.of(String.valueOf(candidate), String.valueOf(ttlMillis())))
                .map(resp -> {
                    long r = resp == null ? -1L : resp.toLong();
                    return r >= 0 ? r == 1L : null;
                });
    }

    // ======================== 变更（低频，D11 条件更新）========================

    /**
     * 拉黑（幂等）。
     * <p>
     * 条件过滤器：① {@code ids $ne target}（幂等：已包含则不匹配）
     * ② 非 GM 通道 {@code "ids.<limit-1>" $exists false}（上限：数组长度 < limit ⇔
     * 下标 limit-1 处无元素；标准谓词，不能用 $expr —— upsert 查询谓词禁止 $expr，
     * MongoDB 报 code 224 QueryFeatureNotAllowed）。
     * 未匹配的三种可能经 {@link #classifyAddMiss} 分类：幂等命中 / 超限 / 竞态重试。
     *
     * @param owner  归属者
     * @param target 目标
     * @param name   昵称快照（已消毒）
     * @param byGm   GM 通道（跳过上限）
     */
    public Future<MutateResult> add(long owner, long target, String name, boolean byGm) {
        return addAttempt(owner, target, name, byGm, 0);
    }

    private Future<MutateResult> addAttempt(long owner, long target, String name,
                                            boolean byGm, int attempt) {
        int limit = maxSize();
        long now = System.currentTimeMillis();
        // 条件过滤器：① 尚未包含 target（幂等）② 未超上限（GM 跳过）
        JsonObject query = new JsonObject()
                .put("_id", owner)
                .put("ids", new JsonObject().put("$ne", target));
        if (!byGm) {
            // 数组长度 < limit ⇔ 下标 limit-1 处无元素。必须用标准谓词：
            // $expr 不允许出现在 upsert 查询谓词中（MongoDB code 224 QueryFeatureNotAllowed）
            query.put("ids." + (limit - 1), new JsonObject().put("$exists", false));
        }
        JsonObject update = new JsonObject()
                .put("$addToSet", new JsonObject().put("ids", target))
                .put("$set", new JsonObject()
                        .put("nm." + target, new JsonObject()
                                .put("n", name == null ? "" : name).put("t", now).put("s", 1))
                        .put("u", now))
                .put("$inc", new JsonObject().put("v", 1L));
        if (byGm) {
            update.getJsonObject("$inc").put("gm", 1);
        }
        return findOneAndUpdate(query, update, true)
                .compose(doc -> doc != null
                        ? applyAndSync(owner, doc, target, "add")
                        : classifyAddMiss(owner, target, name, byGm, attempt, limit))
                // upsert 撞已存在文档（filter 不匹配）⇒ E11000：走判定分支，不是无脑重试
                .recover(t -> isDuplicateKey(t)
                        ? classifyAddMiss(owner, target, name, byGm, attempt, limit)
                        : Future.failedFuture(t))
                .onFailure(t -> {
                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "block_add");
                    log.error("[block-add] 失败 owner={} target={}", owner, target, t);
                });
    }

    /** 未匹配的三种可能：幂等命中 / 超限 / 并发竞态（重试） */
    private Future<MutateResult> classifyAddMiss(long owner, long target, String name,
                                                 boolean byGm, int attempt, int limit) {
        return readDoc(owner, PROJ_IDS_V).compose(cur -> {
            List<Long> ids = idsOf(cur);
            long ver = cur == null ? 0L : cur.getLong("v", 0L);
            if (ids.contains(target)) {
                return Future.succeededFuture(MutateResult.ok(ids.size(), ver));       // 幂等
            }
            if (!byGm && ids.size() >= limit) {
                return Future.succeededFuture(MutateResult.fail("LIMIT", ids.size()));
            }
            if (attempt < AppConfig.getInt("chat.block.write-retries", 2)) {
                MetricsManager.increment(ChatMetric.BLOCK_WRITE_CONFLICT, "op", "add");
                return addAttempt(owner, target, name, byGm, attempt + 1);              // 竞态：重试
            }
            return Future.succeededFuture(MutateResult.fail("CONFLICT", ids.size()));
        });
    }

    /** 解除拉黑（无 upsert；未匹配 = 不在名单 ⇒ NOT_FOUND） */
    public Future<MutateResult> remove(long owner, long target, boolean byGm) {
        long now = System.currentTimeMillis();
        JsonObject query = new JsonObject().put("_id", owner).put("ids", target);
        JsonObject update = new JsonObject()
                .put("$pull", new JsonObject().put("ids", target))
                .put("$unset", new JsonObject().put("nm." + target, ""))
                .put("$set", new JsonObject().put("u", now))
                .put("$inc", new JsonObject().put("v", 1L));
        if (byGm) {
            update.getJsonObject("$inc").put("gm", 1);
        }
        return findOneAndUpdate(query, update, false)
                .compose(doc -> doc != null
                        ? applyAndSync(owner, doc, target, "remove")
                        : readDoc(owner, PROJ_IDS_V)
                                .map(cur -> MutateResult.fail("NOT_FOUND", idsOf(cur).size())))
                .onFailure(t -> {
                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "block_remove");
                    log.error("[block-remove] 失败 owner={} target={}", owner, target, t);
                });
    }

    /** 清空（upsert；权威版本来自返回文档） */
    public Future<MutateResult> clear(long owner, boolean byGm) {
        long now = System.currentTimeMillis();
        JsonObject update = new JsonObject()
                .put("$set", new JsonObject()
                        .put("ids", new JsonArray()).put("nm", new JsonObject()).put("u", now))
                .put("$inc", new JsonObject().put("v", 1L));
        if (byGm) {
            update.getJsonObject("$inc").put("gm", 1);
        }
        return findOneAndUpdate(new JsonObject().put("_id", owner), update, true)
                .compose(doc -> applyAndSync(owner, doc, 0L, "clear"))
                .onFailure(t -> {
                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "block_clear");
                    log.error("[block-clear] 失败 owner={}", owner, t);
                });
    }

    // ======================== 列表（Mongo 权威读，含昵称；D14 失败传播）========================

    /**
     * 黑名单列表（按拉黑时间倒序，最多 limit 条）。
     * <p>
     * <b>语义边界（D14）</b>：文档不存在 ⇒ 正常空列表 + code=OK；存储故障 ⇒
     * Future failed（调用方转 SERVER_EXCEPTION —— 基础设施错误<b>不得</b>降级为合法空结果）。
     * fail-open 只作用于判定路径 isBlocked，不适用于列表。
     */
    public Future<List<BlockEntry>> list(long owner, int limit) {
        return readDoc(owner, new JsonObject().put("ids", 1).put("nm", 1))
                .map(doc -> {
                    if (doc == null) {
                        return List.<BlockEntry>of();
                    }
                    JsonObject nm = doc.getJsonObject("nm", new JsonObject());
                    List<BlockEntry> out = new ArrayList<>();
                    for (Long id : idsOf(doc)) {
                        JsonObject meta = nm.getJsonObject(String.valueOf(id), new JsonObject());
                        out.add(new BlockEntry(id, meta.getString("n", ""), meta.getLong("t", 0L)));
                    }
                    out.sort(Comparator.comparingLong(BlockEntry::blockTime).reversed());
                    return out.size() > limit ? List.copyOf(out.subList(0, limit)) : List.copyOf(out);
                })
                .onFailure(t -> {                       // 只记录，不吞：失败必须传播
                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "block_list");
                    log.error("[block-list] 失败 owner={}", owner, t);
                });
    }

    // ======================== 内部：Mongo（D11 findOneAndUpdate）========================

    private Future<JsonObject> readDoc(long owner, JsonObject fields) {
        return mongoClient().findOne(COLLECTION, new JsonObject().put("_id", owner), fields);
    }

    /** 条件更新并返回<b>更新后</b>的权威文档（投影 ids + v） */
    private Future<JsonObject> findOneAndUpdate(JsonObject query, JsonObject update, boolean upsert) {
        return mongoClient().findOneAndUpdateWithOptions(COLLECTION, query, update,
                new FindOptions().setFields(PROJ_IDS_V),
                new UpdateOptions().setUpsert(upsert).setReturningNewDocument(true));
    }

    private Future<Snapshot> loadSnapshot(long owner) {
        return readDoc(owner, PROJ_IDS_V)
                .map(doc -> doc == null
                        ? Snapshot.EMPTY
                        : new Snapshot(doc.getLong("v", 0L), idsOf(doc)));
    }

    /** 用更新后的权威文档同步缓存并组装返回值（删除原「更新后重读版本」：省 1 次往返 + 消除读错版本） */
    private Future<MutateResult> applyAndSync(long owner, JsonObject doc, long target, String op) {
        List<Long> ids = idsOf(doc);
        long newVer = doc == null ? -1L : doc.getLong("v", -1L);
        return syncCache(owner, newVer, target, op)
                .onSuccess(v -> loader.invalidate(owner))   // 防御性清理（doc/50 §9.5.5）：非跨节点
                                                            // 正确性机制；零沉淀状态下为空操作
                .map(v -> MutateResult.ok(ids.size(), newVer));
    }

    /** upsert 并发撞唯一键（E11000）：filter 不匹配 ⇒ 走分类分支 */
    private static boolean isDuplicateKey(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            String msg = cur.getMessage();
            if (msg != null && msg.contains("E11000")) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    // ======================== 内部：Redis ========================

    /** AsyncLoadCache loader：读 Mongo + 回填 Redis */
    private Future<Snapshot> loadFromMongoAndFill(long owner) {
        return loadSnapshot(owner).compose(snap -> {
            if ("none".equals(AppConfig.getString("chat.block.cache-mode", "version"))) {
                return Future.succeededFuture(snap);
            }
            List<String> argv = new ArrayList<>(2 + snap.ids().size());
            argv.add(String.valueOf(snap.version()));
            argv.add(String.valueOf(ttlMillis()));
            snap.ids().forEach(id -> argv.add(String.valueOf(id)));
            return scripts.eval(fillLua(), List.of(key(owner)), argv)
                    .map(r -> snap)
                    .otherwise(t -> {
                        MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "block_fill");
                        return snap;      // 回填失败不影响本次判定（用快照判）
                    });
        });
    }

    /**
     * 写后缓存维护（D13：Lua 统一版本裁决）；失败即删 key（收敛到回源），绝不留脏。
     */
    private Future<Void> syncCache(long owner, long newVer, long target, String op) {
        if ("none".equals(AppConfig.getString("chat.block.cache-mode", "version"))) {
            return Future.succeededFuture();
        }
        if (newVer <= 0) {
            // 版本未知：直接删缓存，下次读回源
            return redis.del(key(owner)).mapEmpty();
        }
        return scripts.eval(writeLua(), List.of(key(owner)),
                        List.of(String.valueOf(newVer), String.valueOf(target), op,
                                String.valueOf(ttlMillis())))
                .compose(resp -> {
                    if ("stale".equals(String.valueOf(resp))) {
                        MetricsManager.increment(ChatMetric.BLOCK_CACHE_STALE, "op", op);
                        log.info("[block-cache] 忽略迟到旧写 owner={} op={} newVer={}", owner, op, newVer);
                    }
                    return Future.<Void>succeededFuture();
                })
                .recover(t -> {
                    MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "block_write");
                    log.warn("[block-cache] 维护失败，删除缓存 owner={} op={}", owner, op, t);
                    return redis.del(key(owner)).mapEmpty();
                });
    }

    // ======================== 内部：工具 ========================

    private MongoClient mongoClient() {
        return mongo.getDefaultClient();
    }

    private static List<Long> idsOf(JsonObject doc) {
        if (doc == null) {
            return List.of();
        }
        JsonArray arr = doc.getJsonArray("ids");
        if (arr == null || arr.isEmpty()) {
            return List.of();
        }
        List<Long> out = new ArrayList<>(arr.size());
        for (int i = 0; i < arr.size(); i++) {
            out.add(((Number) arr.getValue(i)).longValue());
        }
        return out;
    }

    /** 缓存 key（doc/49 D6：布局委托 ChatKeys —— cell 开启带 {u:owner} tag） */
    private static String key(long owner) {
        return ChatKeys.block(owner, ChatCellConfig.enabled());
    }

    public static int maxSize() {
        return AppConfig.getInt("chat.block.max-size", 100);
    }

    private static long ttlMillis() {
        return AppConfig.getLong("chat.block.cache-ttl-days", 15L) * 86_400_000L;
    }

    /** 指标 tag 降基数：owner 分桶（防高基数标签） */
    private static String bucket(long owner) {
        return String.valueOf(owner % 16);
    }

    private void recordCheck(long startNanos, String source) {
        MetricsManager.record(ChatMetric.BLOCK_CHECK_DURATION,
                Duration.ofNanos(System.nanoTime() - startNanos), "source", source);
    }

    private String checkLua() {
        String s = checkLua;
        if (s == null) {
            synchronized (this) {
                if (checkLua == null) {
                    checkLua = loadLua("chat_block_check.lua");
                }
                s = checkLua;
            }
        }
        return s;
    }

    private String writeLua() {
        String s = writeLua;
        if (s == null) {
            synchronized (this) {
                if (writeLua == null) {
                    writeLua = loadLua("chat_block_write.lua");
                }
                s = writeLua;
            }
        }
        return s;
    }

    private String fillLua() {
        String s = fillLua;
        if (s == null) {
            synchronized (this) {
                if (fillLua == null) {
                    fillLua = loadLua("chat_block_fill.lua");
                }
                s = fillLua;
            }
        }
        return s;
    }

    private static String loadLua(String name) {
        try (InputStream in = ChatBlockStore.class.getClassLoader().getResourceAsStream("lua/" + name)) {
            if (in == null) {
                throw new IllegalStateException("Lua 脚本不存在: lua/" + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Lua 脚本加载失败: " + name, e);
        }
    }
}
