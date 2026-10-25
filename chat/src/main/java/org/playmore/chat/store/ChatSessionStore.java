package org.playmore.chat.store;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.redis.client.Command;
import io.vertx.redis.client.Request;
import io.vertx.redis.client.Response;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.api.redis.RedisScriptCache;
import org.playmore.api.redis.RedisStreamOps;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.chat.channel.ChatCellConfig;
import org.playmore.common.chat.ChatKeys;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 私聊会话列表（doc/refactor/44 §5.6.1 —— 每玩家一个 ZSET，Redis 而非 Mongo）。
 * <p>
 * 读路径 1 次 pipeline 化 HMGET（而非 N+1 个 HGETALL，§7.2）。
 * <ul>
 *   <li>ZSET：{@code chat:{u:roleId}:plist}（doc/49 D6），member = ck，score = lts（最近活跃排序）</li>
 *   <li>meta：双方昵称快照（n1/p1/f1/n2/p2/f2）、lc（最后摘要）、mid、read:{roleId}</li>
 *   <li>unread：{@code max(0, mid - readMid)} 水位重算（D18：容忍已读回退——取新值为准）</li>
 * </ul>
 * ZSET 过期策略：TTL=30 天滚动续期（chat_plist_touch.lua 内与 ZADD/裁剪一次原子完成，doc/49 D8）。
 * <p>
 * <b>Mongo 重建（评审#6）</b>：ZSET 丢失（Redis 故障/误删）时
 * {@code db.chat_msg.find({pr: roleId})}（归档文档的参与者多键索引）反查该玩家全部
 * 私聊会话，按 ck 聚合最新一条重建 ZSET——「Redis 可丢、Mongo 可恢复」闭环。
 * chat_private_room 已随 doc/44 退役，chat_msg.pr 是唯一重建源。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatSessionStore {

    private final RedisManagerComponent redis;
    private final RedisStreamOps streamOps;
    private final RedisScriptCache scripts;
    private final MongoManagerComponent mongo;

    /** chat_plist_touch.lua 脚本文本（首用时加载，doc/49 D8） */
    private volatile String plistTouchLua;

    @Inject
    public ChatSessionStore(RedisManagerComponent redis, RedisStreamOps streamOps,
                            RedisScriptCache scripts, MongoManagerComponent mongo) {
        this.redis = redis;
        this.streamOps = streamOps;
        this.scripts = scripts;
        this.mongo = mongo;
    }

    private static String plistKey(long roleId) {
        return ChatKeys.plist(roleId, ChatCellConfig.enabled());
    }

    /**
     * 新私聊消息 → 双方会话列表刷新（doc/refactor/49 D8）。
     * <p>
     * 单 key Lua（ZADD + 裁剪 + 续期一次原子完成）；lo/hi 属不同 slot ⇒ 必须分两次调用，不可合并。
     * <b>裁剪语义</b>：只裁「会话列表条目」，消息与未读水位都在 meta/Stream/Mongo 上不受影响；
     * 被裁掉的最旧会话在对方再次发言时（ZADD）自然回到列表。
     */
    public void onNewMessage(ChannelKey ck, long ts) {
        String member = ck.canonical();
        int maxSessions = AppConfig.getInt("chat.session.max-sessions", 100);
        long ttlMs = AppConfig.getLong("chat.session.ttl-days", 30L) * 86_400_000L;
        Future.all(touch(ck.minRole(), member, ts, maxSessions, ttlMs),
                        touch(ck.maxRole(), member, ts, maxSessions, ttlMs))
                .onFailure(t -> {
                    MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "plist_touch");
                    log.warn("[onNewMessage] 会话列表更新失败 ck={}", ck, t);
                });
    }

    private Future<Void> touch(long roleId, String member, long ts, int maxSessions, long ttlMs) {
        return scripts.eval(plistTouchLua(), List.of(plistKey(roleId)),
                        List.of(String.valueOf(ts), member,
                                String.valueOf(maxSessions), String.valueOf(ttlMs)))
                .map(resp -> {
                    long trimmed = resp == null ? 0 : resp.toLong();     // Lua 返回被裁条数
                    if (trimmed > 0) {
                        MetricsManager.increment(ChatMetric.SESSION_TRIMMED, trimmed);
                    }
                    return (Void) null;
                });
    }

    /**
     * 会话视图（会话列表条目）。
     *
     * @param ck            会话 key（pm:{min}-{max}）
     * @param peerRoleId    对方 roleId
     * @param peerName      对方昵称（发言时快照）
     * @param peerPortrait  对方头像
     * @param lastContent   最后一条摘要
     * @param lastMsgTime   最后活跃时间
     * @param latestMid     频道水位
     * @param readMid       我的已读位点
     */
    public record SessionView(String ck, long peerRoleId, String peerName, String peerPortrait,
                              String lastContent, long lastMsgTime, long latestMid, long readMid) {

        /** 未读数（水位重算，D18） */
        public int unread() {
            return (int) Math.max(0, latestMid - readMid);
        }
    }

    /**
     * 读取会话列表（最近活跃倒序；单次 pipeline 拉全部 meta，§7.2 手法 4）。
     * <p>
     * ZREVRANGE 取会话 id 后，N 个 HGETALL <b>一次 pipeline</b> 下发（1 次 RTT）——
     * 并发 N 次独立 HGETALL 是 N 次 RTT（重连风暴下往返放大），且 Redis API 层无并发收益。
     *
     * @param roleId 玩家
     * @param limit  条数上限
     */
    public Future<List<SessionView>> sessions(long roleId, int limit) {
        return redis.zRevRangeWithScores(plistKey(roleId), 0, Math.max(limit - 1, 0))
                .compose(entries -> {
                    if (entries.isEmpty()) {
                        // 评审#6：ZSET 丢失（Redis 故障/误删/30 天未活跃过期）→ Mongo 重建
                        // （「Redis 可丢、Mongo 可恢复」闭环；无私聊历史的玩家重建结果为空，等价原语义）
                        return rebuildFromMongo(roleId, limit);
                    }
                    // 一次 pipeline 拉 N 个会话 meta（响应顺序与提交顺序一一对应）
                    // meta key 经 ChannelKey 统一生成（doc/49 D6：cell/legacy 布局自适应）
                    List<Request> cmds = new ArrayList<>(entries.size());
                    for (var e : entries) {
                        cmds.add(Request.cmd(Command.HGETALL).arg(metaKeyOf(e.member())));
                    }
                    return redis.batch(cmds).map(responses -> {
                        List<SessionView> out = new ArrayList<>(responses.size());
                        for (int i = 0; i < responses.size(); i++) {
                            Response meta = responses.get(i);
                            SessionView view = buildView(roleId, entries.get(i).member(),
                                    entries.get(i).score(), meta);
                            if (view != null) {
                                out.add(view);
                            }
                        }
                        return out;
                    });
                });
    }

    /**
     * 会话索引 Mongo 重建（评审#6 + 二轮评审：aggregation 聚合 + meta 同步重建）。
     * <p>
     * <b>aggregation（二轮 P1：扫描 N×4 条不保证 N 个会话）</b>：
     * {@code $match pr → $sort ts desc → $group by ck first($$ROOT) → $sort doc.ts desc → $limit}，
     * 高频会话挤占扫描窗口时其他会话不被漏掉。
     * <p>
     * <b>meta 同步重建（二轮 P1）</b>：只重建 ZSET 不写 meta 会让第二次查询
     * （ZSET 命中 → pipeline HGETALL meta → 空 → buildView 跳过）全部消失。
     * 故每个会话 HSET 必要 meta 字段（mid/lc/n{peerSide}）——与 ZADD 同批 pipeline 原子性尽力而为。
     * <p>
     * <b>重建精度说明</b>：昵称快照不可得（rn 是发送者昵称）——对方发过言则用其昵称，
     * 否则 roleId 兜底；头像不可得（空串）；readMid 重置 0（未读短期虚高，安全方向宁多勿少）；
     * 重建失败降级返回空列表 + 指标（读路径不传播）。
     */
    private Future<List<SessionView>> rebuildFromMongo(long roleId, int limit) {
        MongoClient client = mongo.getDefaultClient();
        return client.aggregate("chat_msg", sessionRebuildPipeline(roleId, limit))
                .collect(java.util.stream.Collectors.toList())
                // 阶段化归因（doc/50 §8.2）：aggregate 是 Mongo 失败的最具体边界，
                // 计 MONGO_ERROR{op=session_rebuild}；不再由末尾 otherwise 混记为 Redis 失败
                .onFailure(t -> MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "session_rebuild"))
                .compose(grouped -> {
                    if (grouped.isEmpty()) {
                        return Future.succeededFuture(List.<SessionView>of());
                    }
                    // 已读水位读回（三轮 P2-6）：chat_read_mark 持久化的 readMid 恢复进 meta，
                    // 避免 Redis 全丢后未读数虚高；读回失败降级 0（安全方向宁多勿少）
                    List<String> markIds = new ArrayList<>(grouped.size());
                    for (JsonObject g : grouped) {
                        JsonObject doc = g.getJsonObject("doc");
                        if (doc != null && !doc.getString("ck", "").isEmpty()) {
                            markIds.add(doc.getString("ck") + "|" + roleId);
                        }
                    }
                    return loadReadMarks(client, markIds)
                            .compose(readByCk -> rebuildViews(roleId, limit, grouped, readByCk));
                })
                .otherwise(t -> {
                    // Mongo aggregate / read mark 失败已在其边界归因 MONGO_ERROR，
                    // Redis 写回失败已在 rebuildViews 归因 session_rebuild_writeback；
                    // 此处仅保留降级语义（返回空列表）与日志，不再重复计指标（doc/50 §8.1）
                    log.error("[sessions] 重建失败（降级返回空列表）roleId={}", roleId, t);
                    return List.<SessionView>of();
                });
    }

    /**
     * 会话重建聚合 pipeline（二轮 P1：$group 替代扫描窗口；包私有 = L2 可测——
     * ChatSessionRebuildL2Test 用同一 pipeline 驱动真实 Mongo 验证聚合语义）。
     */
    static JsonArray sessionRebuildPipeline(long roleId, int limit) {
        return new JsonArray()
                .add(new JsonObject().put("$match", new JsonObject().put("pr", roleId)))
                .add(new JsonObject().put("$sort", new JsonObject().put("ts", -1)))
                .add(new JsonObject().put("$group", new JsonObject()
                        .put("_id", "$ck")
                        .put("doc", new JsonObject().put("$first", "$$ROOT"))))
                .add(new JsonObject().put("$sort", new JsonObject().put("doc.ts", -1)))
                .add(new JsonObject().put("$limit", Math.max(limit, 1)));
    }

    /** 已读水位批量读回（三轮 P2-6；失败降级空 Map = 全部按未读，安全方向宁多勿少） */
    private Future<Map<String, Long>> loadReadMarks(MongoClient client, List<String> markIds) {
        if (markIds.isEmpty()) {
            return Future.succeededFuture(Map.of());
        }
        return client.find(ChatChannelStore.COLLECTION_READ_MARK,
                        new JsonObject().put("_id", new JsonObject().put("$in", new JsonArray(markIds))))
                .map(docs -> {
                    Map<String, Long> out = new LinkedHashMap<>();
                    for (JsonObject d : docs) {
                        out.put(d.getString("ck", ""), d.getLong("readMid", 0L));
                    }
                    return out;
                })
                .otherwise(t -> {
                    // Mongo 查询失败单独归因（doc/50 §8.2），仍按当前语义降级全部未读
                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "read_mark_restore");
                    log.warn("[sessions] 已读水位读回失败（降级全部未读）: {}", t.getMessage());
                    return Map.<String, Long>of();
                });
    }

    /** 重建视图 + Redis 写回（ZSET/meta/TTL；Cluster 按 hash tag 分组 batch） */
    private Future<List<SessionView>> rebuildViews(long roleId, int limit,
                                                   List<JsonObject> grouped, Map<String, Long> readByCk) {
        // Cluster 路由安全（三轮 P1）：玩家 ZSET 在 {u:roleId} slot，各频道 Meta
        // 分布在不同 {cN} slot——单个 batch 混合多 slot key 在 Cluster 下会 MOVED 失败。
        // 按 hash tag 分组分别 batch：玩家域一组，meta 按 cell slot 分组。
        String zkey = plistKey(roleId);
        long sessionTtlMs = AppConfig.getLong("chat.session.ttl-days", 30L) * 86_400_000L;
        Request zadd = Request.cmd(Command.ZADD).arg(zkey);
        List<SessionView> views = new ArrayList<>(grouped.size());
        // meta 命令按 slot 分组（key = hash tag 提取；legacy 无 tag 归 "" 组）
        Map<String, List<Request>> metaCmdsBySlot = new LinkedHashMap<>();
        for (JsonObject g : grouped) {
            JsonObject doc = g.getJsonObject("doc");
            if (doc == null) {
                continue;
            }
            String ck = doc.getString("ck", "");
            if (ck.isEmpty()) {
                continue;
            }
            long ts = doc.getLong("ts", 0L);
            long mid = doc.getLong("mid", 0L);
            long peer = peerOf(ck, roleId);
            long sender = doc.getLong("r", 0L);
            // 对方昵称：发送者是对面时用其昵称快照，否则 roleId 兜底（P2-7 已知限制）
            String peerName = sender == peer && peer > 0
                    ? doc.getString("rn", "") : String.valueOf(peer);
            String lastContent = doc.getString("c", "");
            long readMid = readByCk.getOrDefault(ck, 0L);   // 已读水位恢复（P2-6）
            zadd.arg(String.valueOf(ts)).arg(ck);
            // meta 同步重建（二轮 P1）：mid/lc/n{peerSide}/read:{roleId} 是 buildView 最小必需集
            ChannelKey key = ChannelKey.parse(ck);
            String metaKey = key.metaKey();
            int peerSide = key.sideOf(peer);
            Request hset = Request.cmd(Command.HSET).arg(metaKey)
                    .arg("mid").arg(String.valueOf(mid))
                    .arg("lc").arg(lastContent)
                    .arg("n" + peerSide).arg(peerName)
                    .arg("read:" + roleId).arg(String.valueOf(readMid));
            // Meta TTL（三轮 P1）：恢复出的频道若长期无新消息，meta 将永久驻留——
            // 按频道保留期 + 1 天缓冲设置 PEXPIRE（与 chat_publish.lua 的 metaTtlMs 同语义）
            long metaTtlMs = (key.kind().retainSeconds() + 86_400L) * 1000L;
            Request pexpireMeta = Request.cmd(Command.PEXPIRE).arg(metaKey)
                    .arg(String.valueOf(metaTtlMs));
            metaCmdsBySlot.computeIfAbsent(hashTagOf(metaKey), k -> new ArrayList<>())
                    .add(hset);
            metaCmdsBySlot.get(hashTagOf(metaKey)).add(pexpireMeta);
            views.add(new SessionView(ck, peer, peerName, "", lastContent, ts, mid, readMid));
        }
        if (views.isEmpty()) {
            return Future.succeededFuture(List.<SessionView>of());
        }
        // 玩家域批次：ZADD + ZSET PEXPIRE（同 {u:roleId} slot）
        List<Future<List<Response>>> batches = new ArrayList<>();
        batches.add(redis.batch(List.of(zadd,
                Request.cmd(Command.PEXPIRE).arg(zkey).arg(String.valueOf(sessionTtlMs)))));
        // meta 域批次：按 cell slot 分组（Cluster 下各自命中同节点）
        metaCmdsBySlot.forEach((slot, cmds) -> batches.add(redis.batch(cmds)));
        MetricsManager.increment(ChatMetric.SESSION_REBUILT, views.size());
        log.warn("[sessions] ZSET 丢失，Mongo 重建会话索引+meta(+TTL/readMid) roleId={}, n={}, slotBatches={}",
                roleId, views.size(), metaCmdsBySlot.size());
        // join 的完成语义是「全部完成（无论成败）」：写回失败不传播，必须显式检查
        // failures() 归因 Redis（doc/50 §8.2：session_rebuild_writeback 与 Mongo 阶段分开）
        return Future.join(new ArrayList<>(batches))
                .compose(cf -> {
                    for (int i = 0; i < cf.size(); i++) {
                        if (cf.failed(i)) {
                            MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "session_rebuild_writeback");
                            log.warn("[sessions] 重建写回 Redis 失败（部分 slot 批次）roleId={}: {}",
                                    roleId, cf.cause(i).getMessage());
                            break;   // 一次 stop 至多计一次，不按批次放大
                        }
                    }
                    return Future.succeededFuture(views);
                });
    }

    /** 提取 key 的 Cluster hash tag（`{...}` 内容；无 tag 返回 ""——legacy 布局归同组） */
    static String hashTagOf(String key) {
        int l = key.indexOf('{');
        int r = l < 0 ? -1 : key.indexOf('}', l + 1);
        return (l >= 0 && r > l + 1) ? key.substring(l + 1, r) : "";
    }

    /** pm:{lo}-{hi} 的对方 roleId（己侧取反；非法格式返回 0） */
    private static long peerOf(String ck, long roleId) {
        int dash = ck.indexOf('-', 3);
        if (dash <= 3) {
            return 0L;
        }
        try {
            long lo = Long.parseLong(ck.substring(3, dash));
            long hi = Long.parseLong(ck.substring(dash + 1));
            return lo == roleId ? hi : lo;
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    private SessionView buildView(long roleId, String ckCanonical, double lts, Response meta) {
        if (meta == null || meta.size() == 0) {
            return null;  // meta 读取失败 / 已过期（长期沉默会话）：跳过
        }
        ChannelKey ck;
        try {
            ck = ChannelKey.parse(ckCanonical);
        } catch (IllegalArgumentException e) {
            return null;  // 脏数据：跳过
        }
        Map<String, String> fields = new java.util.HashMap<>();
        for (String field : meta.getKeys()) {
            Response v = meta.get(field);
            fields.put(field, v == null ? "" : v.toString());
        }
        long peer = ck.peerOf(roleId);
        long latestMid = parse(fields.get("mid"));
        long readMid = parse(fields.get("read:" + roleId));
        // 对方昵称快照：side 1 → n2（对方在 min 侧时自己是 2 侧）
        int peerSide = ck.sideOf(peer);
        String peerName = fields.getOrDefault("n" + peerSide, "");
        String peerPortrait = fields.getOrDefault("p" + peerSide, "");
        String lastContent = fields.getOrDefault("lc", "");
        return new SessionView(ckCanonical, peer, peerName, peerPortrait,
                lastContent, (long) lts, latestMid, readMid);
    }

    private static long parse(String v) {
        return v == null ? 0L : Long.parseLong(v);
    }

    /**
     * 已读数清零验证（MarkRead 后重算，给回包用）。
     */
    public Future<Integer> unread(ChannelKey ck, long roleId) {
        return redis.hMGet(ck.metaKey(), List.of("mid", "read:" + roleId))
                .map(m -> {
                    long latestMid = parse(m.get("mid"));
                    long readMid = parse(m.get("read:" + roleId));
                    return (int) Math.max(0, latestMid - readMid);
                });
    }

    /** 归档积压观测（§10.6.6：> 10000 告警；legacy 布局单 key）。 */
    public Future<Long> archiveLag() {
        return streamOps.xlen(ChatChannelStore.ARCHIVE_STREAM)
                .map(r -> r == null ? 0L : r.toLong());
    }

    /** 会话 canonical → meta key（doc/49 D6：经 ChannelKey 统一生成，cell/legacy 自适应） */
    private static String metaKeyOf(String ckCanonical) {
        return ChannelKey.parse(ckCanonical).metaKey();
    }

    private String plistTouchLua() {
        String lua = plistTouchLua;
        if (lua == null) {
            synchronized (this) {
                if (plistTouchLua == null) {
                    plistTouchLua = loadLua("chat_plist_touch.lua");
                }
                lua = plistTouchLua;
            }
        }
        return lua;
    }

    private static String loadLua(String name) {
        try (InputStream in = ChatSessionStore.class.getClassLoader().getResourceAsStream("lua/" + name)) {
            if (in == null) {
                throw new IllegalStateException("Lua 脚本不存在: lua/" + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Lua 脚本加载失败: " + name, e);
        }
    }
}
