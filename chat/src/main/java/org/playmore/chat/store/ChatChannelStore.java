package org.playmore.chat.store;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.FindOptions;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.redis.client.Response;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.exception.GameError;
import org.playmore.common.chat.ChatKeys;
import org.playmore.common.config.AppConfig;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.api.redis.RedisScriptCache;
import org.playmore.api.redis.RedisStreamOps;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.chat.channel.ChannelKind;
import org.playmore.chat.owner.ChatCellDirectory;
import org.playmore.chat.owner.ChatPublishCoalescer;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 频道热态读写（doc/refactor/44 §7.1 / §7.2 —— Redis 是热态唯一真相源，chat 无本地状态）。
 * <p>
 * 写路径（doc/refactor/49 D5/D6/D7）：game 通道（preValidated=true）单次 Lua RTT
 * （{@code chat_publish.lua}：幂等 / 定序 / 私聊快照 / 热态 Stream / 归档投递 / 幂等占位，
 * 4 KEYS 全带 cell hash tag 同 slot）；非 game 通道先经 {@code chat_guard.lua} 兜底
 * 禁言 + 限流（role slot，顺带修复「限流剩余冷却恒为 0」B1），再进发布 Lua（2 RTT，低频）。
 * meta 缺失时 Lua 返回 {@code -4 NEED_REBUILD} ⇒ {@link ChatMidRepairService} 三源重建后重试一次。
 * <p>
 * 读路径：本地只读缓存（Caffeine，200ms，C5/D9）→ 热态 Stream（{@code XREVRANGE}）→
 * Mongo 回落（Stream 被裁剪的更早历史，§7.2-③）。Mongo 只服务"向上翻更早"和兜底，
 * 不在正常转发链路。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatChannelStore {

    /** 归档队列（legacy 布局单条；cell 布局 per-cell 见 {@link ChannelKey#archiveKey()}，§7.4） */
    public static final String ARCHIVE_STREAM = "chat:arch";

    /** 幂等占位 TTL（毫秒）—— 客户端重试窗口上限 */
    private static final long IDEM_TTL_MS = 60_000L;

    /** meta Hash TTL：与冷态保留时长对齐（retain + 1 天缓冲；SYSTEM 仍给 1 天观测窗口） */
    private static final long META_TTL_BUFFER_MS = 86_400_000L;

    private final RedisManagerComponent redis;
    private final RedisScriptCache scripts;
    private final RedisStreamOps streamOps;
    private final MongoManagerComponent mongo;
    private final ChatMidRepairService midRepair;
    /** 按需热窗口恢复（doc/50 §10/R1：Redis 全空后的有界回填） */
    private final ChatHotWindowRestorer hotWindowRestorer;

    /** chat_publish.lua 脚本文本（首用时加载） */
    private volatile String publishLua;

    /** chat_guard.lua 脚本文本（首用时加载，doc/49 D6） */
    private volatile String guardLua;

    /** chat_mark_read.lua 脚本文本（首用时加载，doc/49 D10） */
    private volatile String markReadLua;

    /** chat_publish_batch.lua 脚本文本 */
    private volatile String batchLua;

    private final ChatCellDirectory directory;
    private final ChatPublishCoalescer coalescer;
    private final ConcurrentHashMap<String, ChatHotWindow> hotWindows = new ConcurrentHashMap<>();

    /**
     * 本地只读水位缓存（C5 / D9：Caffeine 有界化）。
     * <p>
     * ⚠️ 只用 getIfPresent / put —— 禁止 Cache.get(key, loader)（CacheUsageArchTest R1：
     * 同步加载会对同 key 并发调用者 park，占 TaskQueue 名额）。
     * ⚠️ max-size / ttl-ms 是<b>启动期参数</b>（Caffeine 构建期固定）；运行期只能用
     * chat.local-cache.enabled 关闭（关闭时同时 invalidateAll，保证排障不读旧值）。
     */
    private final Cache<String, Long> localMidCache = Caffeine.newBuilder()
            .maximumSize(AppConfig.getInt("chat.local-cache.max-size", 2048))
            .expireAfterWrite(Duration.ofMillis(AppConfig.getLong("chat.local-cache.ttl-ms", 200L)))
            .build();

    @Inject
    public ChatChannelStore(RedisManagerComponent redis, RedisScriptCache scripts,
                            RedisStreamOps streamOps, MongoManagerComponent mongo,
                            ChatMidRepairService midRepair,
                            ChatHotWindowRestorer hotWindowRestorer,
                            ChatCellDirectory directory) {
        this.redis = redis;
        this.scripts = scripts;
        this.streamOps = streamOps;
        this.mongo = mongo;
        this.midRepair = midRepair;
        this.hotWindowRestorer = hotWindowRestorer;
        this.directory = directory;
        this.coalescer = new ChatPublishCoalescer(this, directory);
        MetricsManager.gauge(ChatMetric.CACHE_LOCAL_SIZE, localMidCache, c -> (double) c.estimatedSize());
    }

    // ======================== 写路径（§7.1） ========================

    /**
     * 发言落库 + 定序。
     * <p>
     * game 通道（preValidated=true）跳过兜底层直进发布 Lua（1 RTT）；
     * 其他通道先经 chat_guard.lua（禁言 + 限流，role slot 单 key 组，返回真实 PTTL —— B1）。
     *
     * @param ck   频道 key
     * @param rq   发言请求（sender / content / msgType / extra / clientMsgId / preValidated）
     * @param uid  全局唯一消息 id（Snowflake）
     * @return 定序结果
     */
    public Future<PublishOutcome> publish(ChannelKey ck, org.playmore.common.transport.proto.ChatPublishRq rq, long uid) {
        long roleId = rq.getSender().getRoleId();
        ChannelKind kind = ck.kind();
        Future<PublishOutcome> guarded = rq.getPreValidated()
                ? Future.succeededFuture(null)                 // game 已校验：跳过兜底层
                : guard(roleId, kind);                          // 返回非 null 即已被拒
        return guarded.compose(rejected -> rejected != null
                ? Future.succeededFuture(rejected)
                : localPublish(ck, rq, uid));
    }

    private Future<PublishOutcome> localPublish(ChannelKey ck,
                                                org.playmore.common.transport.proto.ChatPublishRq rq,
                                                long uid) {
        if (directory.enforce() && directory.owns(directory.cellOf(ck))) {
            return coalescer.submit(ck, rq, uid);
        }
        return publishInternal(ck, rq, uid, false);
    }

    /**
     * 兜底禁言 + 限流（role slot 单 key 组）—— 顺带修复「限流剩余冷却恒为 0」（B1）。
     */
    private Future<PublishOutcome> guard(long roleId, ChannelKind kind) {
        List<String> keys = List.of(
                ChatKeys.rate(roleId, kind.code(), org.playmore.chat.channel.ChatCellConfig.enabled()),
                ChatKeys.mute(roleId, org.playmore.chat.channel.ChatCellConfig.enabled()));
        return scripts.eval(guardLua(), keys,
                        List.of(String.valueOf(System.currentTimeMillis()),
                                String.valueOf(kind.rateIntervalMs())))
                .map(resp -> {
                    long st = resp.get(0).toLong();
                    if (st == -1) {
                        return PublishOutcome.rejected(GameError.CHAT_FORBIDDEN);
                    }
                    if (st == -2) {
                        return PublishOutcome.rateLimited(resp.get(1).toLong());   // 真实 PTTL
                    }
                    return null;
                })
                .otherwise(t -> {
                    // 兜底层 Redis 故障：拒绝发言（fail-closed，非 game 通道本就是低频路径）
                    MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "guard");
                    log.error("[guard] 兜底校验失败（拒绝发言）roleId={}", roleId, t);
                    return PublishOutcome.rejected(GameError.SERVER_EXCEPTION);
                });
    }

    /**
     * 发布 Lua 调用（KEYS/ARGV 顺序与 lua/chat_publish.lua v2 头注释逐一对应，
     * 任何插入字段都要同步改两侧注释）。
     *
     * @param retryOnce true = -4 重建后的重试（二次 -4 直接转 CHAT_CHANNEL_REBUILDING）
     */
    private Future<PublishOutcome> publishInternal(ChannelKey ck,
                                                   org.playmore.common.transport.proto.ChatPublishRq rq,
                                                   long uid, boolean retryOnce) {
        return Future.succeededFuture().compose(v -> {
            ChannelKind kind = ck.kind();
            long now = System.currentTimeMillis();
            String senderName = rq.getSender().getName();
            String portrait = rq.getSender().getPortrait();
            String frame = String.valueOf(rq.getSender().getFrame());
            long roleId = rq.getSender().getRoleId();
            String clientMsgId = rq.getClientMsgId().isEmpty()
                    ? "u" + uid   // 无客户端幂等 id：uid 天然唯一，占位无害
                    : rq.getClientMsgId();
            String idemKey = ck.idemKey(roleId, clientMsgId);
            String content = rq.getContent();
            String msgType = String.valueOf(rq.getMsgType());
            String extra = rq.getExtra().isEmpty() ? "{}" : rq.getExtra();
            long metaTtl = kind.retainSeconds() > 0
                    ? kind.retainSeconds() * 1000L + META_TTL_BUFFER_MS
                    : META_TTL_BUFFER_MS;
            int side = kind == ChannelKind.PRIVATE ? ck.sideOf(roleId) : 0;

            // D5/D15：归档生产开关 + 背压参数（私聊永不因背压跳过，R8）
            String archiveFlag = (kind.archived() && ChatArchiveSwitch.produceEnabled()) ? "1" : "0";
            String archMaxLen = String.valueOf(ChatArchiveSwitch.maxStreamLen());
            String isPrivate = kind == ChannelKind.PRIVATE ? "1" : "0";

            List<String> keys = List.of(
                    ck.metaKey(),
                    ck.streamKey(),
                    idemKey,
                    "1".equals(archiveFlag) ? ck.archiveKey() : ck.metaKey()   // 不投递时占位（Lua 不触达）
            );
            List<String> argv = List.of(
                    String.valueOf(now),                               // ARGV[1]  now(ms)
                    String.valueOf(kind.hotSize()),                    // ARGV[2]  hotSize
                    String.valueOf(metaTtl),                           // ARGV[3]  metaTtlMs
                    String.valueOf(roleId),                            // ARGV[4]  roleId
                    content,                                           // ARGV[5]  content
                    msgType,                                           // ARGV[6]  msgType
                    extra,                                             // ARGV[7]  extraJson
                    String.valueOf(IDEM_TTL_MS),                       // ARGV[8]  idemTtlMs
                    ck.canonical(),                                    // ARGV[9]  ck
                    String.valueOf(uid),                               // ARGV[10] uid
                    String.valueOf(side),                              // ARGV[11] side
                    senderName,                                        // ARGV[12] senderName
                    portrait,                                          // ARGV[13] portrait
                    frame,                                             // ARGV[14] frame
                    archiveFlag,                                       // ARGV[15] archiveFlag
                    archMaxLen,                                        // ARGV[16] archMaxLen
                    isPrivate,                                         // ARGV[17] isPrivate
                    "",                                                // ARGV[18] leaseToken（逐条模式）
                    "0"                                                // ARGV[19] presetMid
            );
            return scripts.eval(publishLua(), keys, argv);
        }).compose(resp -> {
            // Lua 返回 {status, mid, tag, epoch, archived}
            long status = resp.get(0).toLong();
            long mid = resp.get(1).toLong();
            String tag = resp.get(2).toString();
            String archived = resp.size() > 4 ? resp.get(4).toString() : "0";
            if ("skip".equals(archived)) {
                MetricsManager.increment(ChatMetric.ARCHIVE_PRODUCE_SKIPPED, "kind", ck.kind().code());
            }
            return switch ((int) status) {
                case 1 -> {
                    remember(ck, rq, uid, mid, System.currentTimeMillis());
                    yield Future.succeededFuture(PublishOutcome.ok(mid));
                }
                case 0 -> Future.succeededFuture(PublishOutcome.duplicate(mid));
                case -1 -> Future.succeededFuture(PublishOutcome.rejected(GameError.CHAT_FORBIDDEN));
                case -2 -> Future.succeededFuture(PublishOutcome.rateLimited(mid));
                case -3 -> Future.succeededFuture(PublishOutcome.rejected(GameError.CHAT_SEQ_FENCED));
                case -4 -> retryOnce                                   // D7：重建后只重试一次
                        ? Future.succeededFuture(PublishOutcome.rejected(GameError.CHAT_CHANNEL_REBUILDING))
                        : midRepair.ensureBaseline(ck)
                                .compose(_ -> publishInternal(ck, rq, uid, true))
                                .otherwise(t -> PublishOutcome.rejected(GameError.CHAT_CHANNEL_REBUILDING));
                default -> Future.failedFuture("chat_publish.lua 未知返回: " + tag);
            };
        }).onFailure(t -> {
            MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "publish");
            log.error("[publish] Lua 执行失败 ck={}", ck, t);
        });
    }

    /**
     * 定序结果。
     *
    /**
     * 定序结果。
     *
     * @param status OK / DUPLICATE / REJECTED
     * @param mid    房间内序号（OK / DUPLICATE 时有效；RATE_LIMITED 时为剩余冷却毫秒）
     * @param error  拒绝错误码（REJECTED 时有效；{@link GameError} 统一错误码）
     */
    public record PublishOutcome(Status status, long mid, GameError error) {

        public static PublishOutcome ok(long mid) {
            return new PublishOutcome(Status.OK, mid, null);
        }

        public static PublishOutcome duplicate(long mid) {
            return new PublishOutcome(Status.DUPLICATE, mid, null);
        }

        public static PublishOutcome rejected(GameError error) {
            return new PublishOutcome(Status.REJECTED, 0, error);
        }

        /** 限流拒绝（mid 复用为剩余冷却毫秒） */
        public static PublishOutcome rateLimited(long cdMs) {
            return new PublishOutcome(Status.REJECTED, cdMs, GameError.CHAT_COOLDOWN);
        }

        public boolean success() {
            return status != Status.REJECTED;
        }

        public enum Status {OK, DUPLICATE, REJECTED}
    }

    /**
     * 同一频道的一批发言一次 Lua。调用方已按频道分组。
     */
    public Future<Void> flushCoalesced(ChannelKey ck, List<ChatPublishCoalescer.Pending> members) {
        int cell = directory.cellOf(ck);
        String token = directory.token(cell);
        if (!directory.owns(cell) || token == null || token.isEmpty()) {
            PublishOutcome rejected = PublishOutcome.rejected(GameError.CHAT_CHANNEL_REBUILDING);
            for (ChatPublishCoalescer.Pending pending : members) {
                pending.promise.tryComplete(rejected);
            }
            return Future.succeededFuture();
        }
        return evalBatch(ck, members, token, false);
    }

    private Future<Void> evalBatch(ChannelKey ck, List<ChatPublishCoalescer.Pending> members,
                                   String token, boolean retried) {
        ChannelKind kind = ck.kind();
        long now = System.currentTimeMillis();
        long metaTtl = kind.retainSeconds() > 0
                ? kind.retainSeconds() * 1000L + META_TTL_BUFFER_MS
                : META_TTL_BUFFER_MS;
        String archiveFlag = (kind.archived() && ChatArchiveSwitch.produceEnabled()) ? "1" : "0";
        String isPrivate = kind == ChannelKind.PRIVATE ? "1" : "0";
        List<String> keys = new ArrayList<>(4 + members.size());
        keys.add(ck.metaKey());
        keys.add(ck.streamKey());
        keys.add("1".equals(archiveFlag) ? ck.archiveKey() : ck.metaKey());
        keys.add(ChatKeys.fence(directory.cellOf(ck)));
        List<String> argv = new ArrayList<>(10 + members.size() * 9);
        argv.add(String.valueOf(members.size()));
        argv.add(String.valueOf(now));
        argv.add(String.valueOf(kind.hotSize()));
        argv.add(String.valueOf(metaTtl));
        argv.add(String.valueOf(IDEM_TTL_MS));
        argv.add(ck.canonical());
        argv.add(archiveFlag);
        argv.add(String.valueOf(ChatArchiveSwitch.maxStreamLen()));
        argv.add(isPrivate);
        argv.add(token);
        for (ChatPublishCoalescer.Pending pending : members) {
            long roleId = pending.rq.getSender().getRoleId();
            String clientMsgId = pending.rq.getClientMsgId().isEmpty()
                    ? "u" + pending.uid
                    : pending.rq.getClientMsgId();
            keys.add(ck.idemKey(roleId, clientMsgId));
            int side = kind == ChannelKind.PRIVATE ? ck.sideOf(roleId) : 0;
            argv.add(String.valueOf(roleId));
            argv.add(pending.rq.getContent());
            argv.add(String.valueOf(pending.rq.getMsgType()));
            argv.add(pending.rq.getExtra().isEmpty() ? "{}" : pending.rq.getExtra());
            argv.add(String.valueOf(pending.uid));
            argv.add(String.valueOf(side));
            argv.add(pending.rq.getSender().getName());
            argv.add(pending.rq.getSender().getPortrait());
            argv.add(String.valueOf(pending.rq.getSender().getFrame()));
        }
        return scripts.eval(batchLua(), keys, argv).compose(resp -> {
            if (resp == null || resp.size() == 0) {
                return Future.failedFuture("chat_publish_batch.lua 空返回");
            }
            long head = resp.get(0).toLong();
            if (resp.size() == 1 && head == -3) {
                MetricsManager.increment(ChatMetric.LEASE_ACQUIRE, "result", "fenced");
                completeAll(members, PublishOutcome.rejected(GameError.CHAT_CHANNEL_REBUILDING));
                return Future.succeededFuture();
            }
            if (resp.size() == 1 && head == -4) {
                if (retried) {
                    completeAll(members, PublishOutcome.rejected(GameError.CHAT_CHANNEL_REBUILDING));
                    return Future.succeededFuture();
                }
                return midRepair.ensureBaseline(ck)
                        .compose(ignored -> evalBatch(ck, members, token, true))
                        .recover(t -> {
                            completeAll(members, PublishOutcome.rejected(GameError.CHAT_CHANNEL_REBUILDING));
                            return Future.<Void>succeededFuture();
                        });
            }
            int index = 0;
            for (ChatPublishCoalescer.Pending pending : members) {
                if (index + 2 >= resp.size()) {
                    pending.promise.tryFail("chat_publish_batch.lua 返回截断");
                    continue;
                }
                int status = resp.get(index).toLong().intValue();
                long mid = resp.get(index + 1).toLong();
                int archived = resp.get(index + 2).toLong().intValue();
                index += 3;
                if (archived == 2) {
                    MetricsManager.increment(ChatMetric.ARCHIVE_PRODUCE_SKIPPED, "kind", ck.kind().code());
                }
                if (status == 1) {
                    remember(ck, pending.rq, pending.uid, mid, now);
                    pending.promise.tryComplete(PublishOutcome.ok(mid));
                } else if (status == 0) {
                    pending.promise.tryComplete(PublishOutcome.duplicate(mid));
                } else {
                    pending.promise.tryComplete(PublishOutcome.rejected(GameError.SERVER_EXCEPTION));
                }
            }
            return Future.succeededFuture();
        }).onFailure(t -> {
            MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "publish_batch");
            log.error("[publish-batch] Lua 执行失败 ck={}", ck, t);
        });
    }

    private static void completeAll(List<ChatPublishCoalescer.Pending> members, PublishOutcome outcome) {
        for (ChatPublishCoalescer.Pending pending : members) {
            pending.promise.tryComplete(outcome);
        }
    }

    private void remember(ChannelKey ck, org.playmore.common.transport.proto.ChatPublishRq rq,
                          long uid, long mid, long now) {
        if (!directory.enforce() || !directory.owns(directory.cellOf(ck))) {
            return;
        }
        String extra = rq.getExtra().isEmpty() ? "{}" : rq.getExtra();
        hotWindow(ck).append(new ChatMsgData(mid, uid, rq.getSender().getRoleId(),
                rq.getSender().getName(), rq.getContent(), rq.getMsgType(), extra, now));
    }

    private ChatHotWindow hotWindow(ChannelKey ck) {
        return hotWindows.computeIfAbsent(ck.canonical(), key -> new ChatHotWindow(ck.kind().hotSize()));
    }

    private String batchLua() {
        String lua = batchLua;
        if (lua == null) {
            synchronized (this) {
                if (batchLua == null) {
                    batchLua = loadLua("chat_publish_batch.lua");
                }
                lua = batchLua;
            }
        }
        return lua;
    }

    // ======================== 读路径（§7.2 + 评审#1 冷回源修复） ========================

    /**
     * 历史消息读取：本地缓存水位 → 热态 Stream → Mongo 回落（评审#1 判定矩阵）。
     * <p>
     * <b>路径矩阵</b>（Redis Stream 是易失缓存，Mongo 是权威长期存储）：
     * <ol>
     *   <li><b>beforeMid &gt; 0（向前翻页）</b>：冷数据权威路径，直查 Mongo
     *       {@code mid < beforeMid} 降序取一页（不碰热态）。Mongo 失败<b>传播</b>；</li>
     *   <li><b>热态整体为空</b>（Stream 丢失/过期/新频道）：<b>无条件</b>回落 Mongo
     *       （sinceMid=0 取最新一页；&gt;0 取增量）。Mongo 失败<b>传播</b>——不得吞成
     *       空成功（客户端会误判「没有历史」，长期历史不可达即源于此）；</li>
     *   <li><b>热态有洞 / 首页不足 limit</b>：Mongo 补齐（补洞方向 after、首页方向 before）。
     *       Mongo 失败<b>降级返回热页</b>（部分结果优于报错，记指标）；</li>
     *   <li><b>热态自足</b>：直接返回（C5 快路径）。</li>
     * </ol>
     *
     * @param ck        频道 key
     * @param sinceMid  游标（0 = 最近一页；&gt; 0 = 取 mid &gt; sinceMid 的增量）
     * @param beforeMid 向前翻页游标（0 = 不启用；&gt; 0 = 取 mid &lt; beforeMid 的最近一页，Mongo 权威）
     * @param limit     条数上限
     */
    public Future<HistoryResult> history(ChannelKey ck, long sinceMid, long beforeMid, int limit) {
        long start = System.currentTimeMillis();
        // ① 向前翻页：冷数据权威路径（评审#1：协议补齐 beforeMid，长期历史可达）
        if (beforeMid > 0) {
            return mongoBefore(ck, beforeMid, limit)
                    .map(page -> assembleBefore(page, limit))
                    .onSuccess(r -> MetricsManager.record(ChatMetric.HISTORY_DURATION,
                            java.time.Duration.ofMillis(System.currentTimeMillis() - start),
                            "source", "mongo_before"))
                    .onFailure(t -> {
                        MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "history_mongo_before");
                        log.error("[history] 向前翻页 Mongo 查询失败（传播）ck={}, beforeMid={}", ck, beforeMid, t);
                    });
        }
        if (directory.enforce() && directory.owns(directory.cellOf(ck))) {
            ChatHotWindow window = hotWindows.get(ck.canonical());
            if (window != null) {
                HistoryResult local = window.page(sinceMid, limit);
                if (local != null) {
                    if (sinceMid > 0 || local.msgs().size() >= limit || local.oldestMid() <= 0) {
                        MetricsManager.record(ChatMetric.HISTORY_DURATION,
                                java.time.Duration.ofMillis(System.currentTimeMillis() - start),
                                "source", "local");
                        return Future.succeededFuture(local);
                    }
                    int fill = limit - local.msgs().size();
                    return mongoBefore(ck, local.oldestMid(), fill)
                            .otherwise(t -> {
                                MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "history_mongo_fill");
                                return List.of();
                            })
                            .map(cold -> {
                                HistoryResult merged = mergeHistory(cold, local.msgs(), limit, sinceMid);
                                boolean moreEarlier = cold.size() >= fill;
                                return new HistoryResult(merged.msgs(), moreEarlier || merged.hasMore(),
                                        merged.oldestMid(), merged.latestMid());
                            })
                            .onSuccess(r -> MetricsManager.record(ChatMetric.HISTORY_DURATION,
                                    java.time.Duration.ofMillis(System.currentTimeMillis() - start),
                                    "source", "local"));
                }
            }
        }
        return streamOps.xrevrange(ck.streamKey(), Math.max(limit, ck.kind().hotSize()))
                .compose(entries -> {
                    List<ChatMsgData> hot = parseEntries(entries);
                    if (directory.enforce() && directory.owns(directory.cellOf(ck))) {
                        hotWindow(ck).seed(hot);
                    }
                    List<ChatMsgData> filtered = new ArrayList<>();
                    for (ChatMsgData m : hot) {
                        if (sinceMid <= 0 || m.mid() > sinceMid) {
                            filtered.add(m);
                        }
                    }
                    // ② 热态整体为空：按需热窗口恢复（doc/50 §10.4）——请求触发、单飞、有界回填；
                    //    恢复不可用（failed/rejected/故障）再回落现有 Mongo fallback（失败传播语义不变）
                    if (hot.isEmpty()) {
                        return hotWindowRestorer.restoreLatest(ck)
                                .otherwise(t -> new ChatHotWindowRestorer.RestoreResult("failed", List.of()))
                                .compose(rr -> switch (rr.result()) {
                                    // 空标记（§10.5）：Mongo 已确认无历史 → 空页（不打 Mongo）
                                    case "empty" -> Future.succeededFuture(assemble(List.of(), limit, sinceMid));
                                    // 恢复完成（owner / 等到他人完成 / Stream 已有新消息）→ 用窗口组装
                                    case "owner_restored", "wait_hit", "skip_non_empty" -> {
                                        List<ChatMsgData> window = rr.msgs();
                                        if (window.isEmpty()) {
                                            yield legacyEmptyPath(ck, sinceMid, limit);
                                        }
                                        long restoredOldest = window.getFirst().mid();
                                        List<ChatMsgData> windowFiltered = new ArrayList<>();
                                        for (ChatMsgData m : window) {
                                            if (sinceMid <= 0 || m.mid() > sinceMid) {
                                                windowFiltered.add(m);
                                            }
                                        }
                                        // 游标早于恢复窗口最老 mid：不跳消息，仍走 mongoAfter
                                        //（恢复窗口留给后续请求，§10.4-3）
                                        if (sinceMid > 0 && restoredOldest > sinceMid + 1
                                                && windowFiltered.size() < limit) {
                                            yield mongoAfter(ck, sinceMid, limit)
                                                    .map(cold -> assemble(cold, limit, sinceMid));
                                        }
                                        yield Future.succeededFuture(assemble(windowFiltered, limit, sinceMid));
                                    }
                                    // failed / rejected（开关关/故障/并发闸门超限/锁等待超时）→ 现有路径
                                    default -> legacyEmptyPath(ck, sinceMid, limit);
                                });
                    }
                    // 升序语义下热态最老 mid = 首条（parseEntries 已统一反转）
                    long hotOldest = hot.getFirst().mid();
                    // ③ 热态有洞（增量路径 Stream 已裁剪）→ Mongo after 补齐（失败降级热页）
                    if (sinceMid > 0 && hotOldest > sinceMid + 1 && filtered.size() < limit) {
                        return mongoAfter(ck, sinceMid, limit)
                                .otherwise(t -> {
                                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "history_mongo_gap");
                                    log.warn("[history] 补洞 Mongo 失败（降级返回热页）ck={}", ck, t);
                                    return List.<ChatMsgData>of();
                                })
                                .map(cold -> mergeHistory(cold, filtered, limit, sinceMid));
                    }
                    // ③' 首页不足 limit（可能有更早历史）→ Mongo before(hotOldest) 补齐（失败降级热页）
                    if (sinceMid <= 0 && filtered.size() < limit) {
                        int fill = limit - filtered.size();
                        return mongoBefore(ck, hotOldest, fill)
                                .otherwise(t -> {
                                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "history_mongo_fill");
                                    log.warn("[history] 首页补齐 Mongo 失败（降级返回热页）ck={}", ck, t);
                                    return List.<ChatMsgData>of();
                                })
                                .map(cold -> {
                                    HistoryResult r = mergeHistory(cold, filtered, limit, sinceMid);
                                    // 补齐查满 ⇒ 前面可能还有更早（hasMore 保守 true）
                                    boolean moreEarlier = cold.size() >= fill;
                                    return new HistoryResult(r.msgs(), moreEarlier || r.hasMore(),
                                            r.oldestMid(), r.latestMid());
                                });
                    }
                    // ④ 热态自足（C5 快路径）
                    return Future.succeededFuture(assemble(filtered, limit, sinceMid));
                })
                .onSuccess(r -> {
                    MetricsManager.record(ChatMetric.HISTORY_DURATION,
                            java.time.Duration.ofMillis(System.currentTimeMillis() - start),
                            "source", "stream");
                })
                .onFailure(t -> {
                    MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "history");
                    log.error("[history] 读取失败 ck={}", ck, t);
                });
    }

    /** Mongo 增量查询（mid &gt; afterMid 升序；<b>失败传播</b>，降级决策在调用点——评审#1） */
    private Future<List<ChatMsgData>> mongoAfter(ChannelKey ck, long afterMid, int limit) {
        return mongoPage(ck, new JsonObject().put("$gt", afterMid), 1, limit);
    }

    /** Mongo 翻页查询（mid &lt; beforeMid 降序取一页后反转升序；<b>失败传播</b>——评审#1） */
    private Future<List<ChatMsgData>> mongoBefore(ChannelKey ck, long beforeMid, int limit) {
        return mongoPage(ck, new JsonObject().put("$lt", beforeMid), -1, limit)
                .map(desc -> {
                    List<ChatMsgData> asc = new ArrayList<>(desc);
                    asc.sort(java.util.Comparator.comparingLong(ChatMsgData::mid));
                    return asc;
                });
    }

    /** 热恢复不可用时的空 Stream 回落路径（= 改造前行为：sinceMid>0 增量 / 否则最新页） */
    private Future<HistoryResult> legacyEmptyPath(ChannelKey ck, long sinceMid, int limit) {
        return sinceMid > 0
                ? mongoAfter(ck, sinceMid, limit).map(cold -> assemble(cold, limit, sinceMid))
                : mongoBefore(ck, Long.MAX_VALUE, limit).map(cold -> assembleBefore(cold, limit));
    }

    /** Mongo 分页查询统一实现（sortDir: 1 升序 / -1 降序；失败传播） */
    private Future<List<ChatMsgData>> mongoPage(ChannelKey ck, JsonObject midCond, int sortDir, int limit) {
        MongoClient client = mongo.getDefaultClient();
        JsonObject query = new JsonObject().put("ck", ck.canonical()).put("mid", midCond);
        FindOptions options = new FindOptions()
                .setSort(new JsonObject().put("mid", sortDir))
                .setLimit(Math.max(limit, 1));
        return client.findWithOptions("chat_msg", query, options)
                .map(docs -> {
                    List<ChatMsgData> out = new ArrayList<>(docs.size());
                    for (JsonObject doc : docs) {
                        out.add(new ChatMsgData(
                                doc.getLong("mid", 0L),
                                doc.getLong("_id", 0L),
                                doc.getLong("r", 0L),
                                doc.getString("rn", ""),
                                doc.getString("c", ""),
                                doc.getInteger("t", 1),
                                doc.getString("e", ""),
                                doc.getLong("ts", 0L)));
                    }
                    MetricsManager.record(ChatMetric.HISTORY_DURATION, java.time.Duration.ZERO, "source", "mongo");
                    return out;
                });
    }

    /** 向前翻页组装（升序一页；查满 limit ⇒ 前面可能还有，hasMore 保守 true；包私有 = L1 可测） */
    static HistoryResult assembleBefore(List<ChatMsgData> page, int limit) {
        return new HistoryResult(
                List.copyOf(page),
                page.size() >= limit,          // 查满 ⇒ 前面可能还有（客户端再翻一次拿空页即到底）
                page.isEmpty() ? 0 : page.getFirst().mid(),
                page.isEmpty() ? 0 : page.getLast().mid());
    }

    private HistoryResult mergeHistory(List<ChatMsgData> cold, List<ChatMsgData> hot, int limit, long sinceMid) {
        List<ChatMsgData> merged = new ArrayList<>(cold.size() + hot.size());
        merged.addAll(cold);
        merged.addAll(hot);
        merged.sort(java.util.Comparator.comparingLong(ChatMsgData::mid));
        return assemble(merged, limit, sinceMid);
    }

    /** 历史页组装（裁剪 + hasMore；包私有 = L1 可测） */
    static HistoryResult assemble(List<ChatMsgData> msgs, int limit, long sinceMid) {
        // 严格执行 limit（热态读取量为 max(limit, hotSize)，组装必须裁剪——否则客户端
        // 请求 50 条会收到整段热数据，放大登录/重连风暴流量）：
        //   首次加载（sinceMid<=0，取最近一页）：保留末尾 limit 条（最新）
        //   增量拉取（sinceMid>0）：保留头部 limit 条（最早增量，配合游标推进）
        List<ChatMsgData> page = msgs;
        if (msgs.size() > limit) {
            page = sinceMid <= 0
                    ? msgs.subList(msgs.size() - limit, msgs.size())
                    : msgs.subList(0, limit);
        }
        boolean hasMore = msgs.size() > page.size();
        return new HistoryResult(
                List.copyOf(page),
                hasMore,
                page.isEmpty() ? 0 : page.get(0).mid(),
                page.isEmpty() ? 0 : page.get(page.size() - 1).mid());
    }

    /**
     * 历史读取结果。
     *
     * @param msgs      按 mid 升序的消息
     * @param hasMore   是否还有更早消息
     * @param oldestMid 本页最老 mid
     * @param latestMid 本页最新 mid
     */
    public record HistoryResult(List<ChatMsgData> msgs, boolean hasMore, long oldestMid, long latestMid) {
    }

    /** 热态消息数据（Stream entry / Mongo 文档的统一视图） */
    public record ChatMsgData(long mid, long uid, long senderRoleId, String senderName,
                              String content, int msgType, String extra, long ts) {
    }

    // ======================== meta（水位 / 已读） ========================

    /** 读取频道 meta（会话列表 / 水位观测） */
    public Future<Map<String, String>> readMeta(ChannelKey ck) {
        return redis.hGetAll(ck.metaKey());
    }

    /**
     * 已读上报结果（doc/refactor/49 D10：省掉改造前的第二次 unread 查询）。
     *
     * @param readMid 钳制后的新已读水位（单调、零下界、≤ latestMid）
     * @param unread  未读条数（Lua 原子计算：mid - readMid）
     */
    public record ReadOutcome(long readMid, int unread) {
    }

    /**
     * 已读位点上报（doc/refactor/49 D10 —— 原子 + 零下界 + 单调 + 上界钳制）。
     * <p>
     * 公式（Lua 内原子完成）：{@code newRead = max(oldRead, max(0, min(requestRead, latestMid)))}。
     * 改造前「latestMid 查询 + 写入」两次往返存在竞态且无单调保护 —— 异常客户端上报极大 mid
     * 会让未读数长期为负，乱序到达的旧请求会回退水位。
     *
     * @return (新已读水位, 未读数) —— 调用方直接回填响应，省掉第二次 unread 查询
     */
    public Future<ReadOutcome> markRead(ChannelKey ck, long roleId, long readMid) {
        return scripts.eval(markReadLua(), List.of(ck.metaKey()),
                        List.of(String.valueOf(roleId), String.valueOf(readMid),
                                String.valueOf(metaTtlMs(ck))))
                .map(resp -> {
                    long newRead = resp.get(0).toLong();
                    long unread = resp.get(1).toLong();
                    String clamp = resp.get(2).toString();      // none/negative/above_latest/regress
                    if (!"none".equals(clamp)) {
                        MetricsManager.increment(ChatMetric.READ_CLAMPED, "reason", clamp);
                    }
                    persistReadMark(ck, roleId, newRead);   // P2-6：低频异步持久化已读水位
                    return new ReadOutcome(newRead, (int) unread);
                })
                .otherwise(t -> {
                    MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "mark_read");
                    log.error("[markRead] Lua 执行失败 ck={}, roleId={}", ck, roleId, t);
                    // 故障语义：不更新水位，按 0 未读返回（客户端下次上报自然重试）
                    return new ReadOutcome(readMid, 0);
                });
    }

    /** meta TTL 毫秒（retain + 1 天缓冲；与发布路径一致） */
    private static long metaTtlMs(ChannelKey ck) {
        long retain = ck.kind().retainSeconds();
        return retain > 0 ? retain * 1000L + META_TTL_BUFFER_MS : META_TTL_BUFFER_MS;
    }

    /** 已读水位持久化集合（P2-6：Redis 全丢后的已读水位恢复源） */
    static final String COLLECTION_READ_MARK = "chat_read_mark";

    /**
     * 已读水位低频异步持久化（三轮 P2-6；doc/50 §5 改为原子单调 upsert）。
     * <p>
     * markRead 频率 = 用户查看会话频率（低频），直接 fire-and-forget upsert
     * {@code chat_read_mark {_id: "ck|roleId", readMid, expireAt}}——比「内存聚合 + 定时 flush」
     * 更简单且无重启丢失窗口。失败只记指标（读路径不阻塞；下一次 markRead 自然重试）。
     * TTL = 频道保留期 + 7 天（与 chat_channel_meta checkpoint 同语义）。
     * <p>
     * <b>单调性（doc/50 P1-A）</b>：改造前整文档 replace + upsert，异步完成乱序会把
     * {@code readMid=120} 回退为 {@code 100}（Redis Lua 的单调性保护不了另一个异步存储层，
     * Redis 全丢后恢复即读到回退值）。现改为单文档原子 operator update：
     * {@code $max readMid/expireAt}（水位只进不退，旧请求迟到也不缩短过期时间）+
     * {@code $set} 稳定元数据 + {@code $currentDate updatedAt}（排障用，不参与恢复正确性）。
     * 仍是单次 Mongo RTT，不增加热路径等待；现有完整文档可被原位更新，无需数据迁移。
     */
    private void persistReadMark(ChannelKey ck, long roleId, long readMid) {
        String id = ck.canonical() + "|" + roleId;
        long expireMs = System.currentTimeMillis()
                + (ck.kind().retainSeconds() + 7 * 86_400L) * 1000L;
        mongo.getDefaultClient().updateCollectionWithOptions(COLLECTION_READ_MARK,
                        readMarkQuery(id),
                        readMarkUpdate(ck.canonical(), roleId, readMid, expireMs),
                        new io.vertx.ext.mongo.UpdateOptions().setUpsert(true))
                .onFailure(t -> {
                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "read_mark_persist");
                    log.warn("[markRead] 已读水位持久化失败（下次上报重试）ck={}, roleId={}: {}",
                            ck, roleId, t.getMessage());
                });
    }

    /** 已读水位 upsert query（包可见纯函数 = L1 可测，doc/50 §5.3；_id 由 query 带入，update 不触碰） */
    static JsonObject readMarkQuery(String id) {
        return new JsonObject().put("_id", id);
    }

    /**
     * 已读水位单调 update spec（包可见纯函数 = L1 可测，doc/50 §5.2 推荐增强）：
     * <pre>
     * { $max:   { readMid: newRead, expireAt: expireAt },
     *   $set:   { ck: canonicalCk, roleId: roleId },
     *   $currentDate: { updatedAt: true } }
     * </pre>
     * 晚到的旧请求不得回退 readMid、不得缩短 expireAt（两者同入 $max）。
     */
    static JsonObject readMarkUpdate(String canonicalCk, long roleId, long readMid, long expireMs) {
        return new JsonObject()
                .put("$max", new JsonObject()
                        .put("readMid", readMid)
                        // $date 扩展 JSON，值必须是 ISO-8601 字符串：JsonObjectCodec.writeDateTime 直接
                        // OffsetDateTime.parse，数字/裸 java.util.Date 都会抛异常（导致已读水位永远写不进 Mongo）
                        .put("expireAt", new JsonObject().put("$date",
                                java.time.Instant.ofEpochMilli(expireMs).toString())))
                .put("$set", new JsonObject()
                        .put("ck", canonicalCk)
                        .put("roleId", roleId))
                .put("$currentDate", new JsonObject().put("updatedAt", true));
    }

    /** 读最新水位（本地 Caffeine 缓存优先，C5 / D9） */
    public Future<Long> latestMid(ChannelKey ck) {
        boolean cacheEnabled = AppConfig.getBoolean("chat.local-cache.enabled", true);
        if (!cacheEnabled) {
            if (localMidCache.estimatedSize() > 0) {
                localMidCache.invalidateAll();
            }
        } else {
            Long hit = localMidCache.getIfPresent(ck.canonical());
            if (hit != null) {
                MetricsManager.increment(ChatMetric.CACHE_HIT, "layer", "local");
                return Future.succeededFuture(hit);
            }
            MetricsManager.increment(ChatMetric.CACHE_MISS, "layer", "local");
        }
        return redis.hGet(ck.metaKey(), "mid")
                .map(s -> s == null ? 0L : Long.parseLong(s))
                .onSuccess(mid -> {
                    if (cacheEnabled) {
                        localMidCache.put(ck.canonical(), mid);
                    }
                });
    }

    // ======================== 内部工具 ========================

    /** 解析 Stream entries（新→旧）为 ChatMsgData 列表 */
    /** Stream entry → ChatMsgData（升序）；包可见静态 = ChatHotWindowRestorer 复用（doc/50 §10） */
    static List<ChatMsgData> parseEntriesForRestore(Response entries) {
        return parseEntries(entries);
    }

    private static List<ChatMsgData> parseEntries(Response entries) {
        List<ChatMsgData> out = new ArrayList<>();
        if (entries == null || entries.size() == 0) {
            return out;
        }
        for (int i = 0; i < entries.size(); i++) {
            Response entry = entries.get(i);
            // entry = [id, [field, value, field, value, ...]]
            if (entry.size() < 2) {
                continue;
            }
            Response fields = entry.get(1);
            long mid = 0, uid = 0, sender = 0, ts = 0;
            String name = "", content = "", extra = "";
            int msgType = 1;
            for (int f = 0; f + 1 < fields.size(); f += 2) {
                String key = fields.get(f).toString();
                String value = fields.get(f + 1) == null ? "" : fields.get(f + 1).toString();
                switch (key) {
                    case "mid" -> mid = Long.parseLong(value);
                    case "u" -> uid = Long.parseLong(value);
                    case "r" -> sender = Long.parseLong(value);
                    case "rn" -> name = value;
                    case "c" -> content = value;
                    case "t" -> msgType = Integer.parseInt(value);
                    case "e" -> extra = value;
                    case "ts" -> ts = Long.parseLong(value);
                    default -> { /* 忽略未知字段 */ }
                }
            }
            out.add(new ChatMsgData(mid, uid, sender, name, content, msgType, extra, ts));
        }
        // XREVRANGE 返回新→旧：反转为升序——统一服务端协议（msgs 按 mid 升序，
        // oldestMid=首条 / latestMid=末条），与 Mongo 回落路径（sort asc）及
        // assemble 的升序假设对齐；否则两条路径顺序/游标语义相反
        java.util.Collections.reverse(out);
        return out;
    }

    private String publishLua() {
        String lua = publishLua;
        if (lua == null) {
            synchronized (this) {
                if (publishLua == null) {
                    publishLua = loadLua("chat_publish.lua");
                }
                lua = publishLua;
            }
        }
        return lua;
    }

    private String guardLua() {
        String lua = guardLua;
        if (lua == null) {
            synchronized (this) {
                if (guardLua == null) {
                    guardLua = loadLua("chat_guard.lua");
                }
                lua = guardLua;
            }
        }
        return lua;
    }

    private String markReadLua() {
        String lua = markReadLua;
        if (lua == null) {
            synchronized (this) {
                if (markReadLua == null) {
                    markReadLua = loadLua("chat_mark_read.lua");
                }
                lua = markReadLua;
            }
        }
        return lua;
    }

    private static String loadLua(String name) {
        try (InputStream in = ChatChannelStore.class.getClassLoader().getResourceAsStream("lua/" + name)) {
            if (in == null) {
                throw new IllegalStateException("Lua 脚本不存在: lua/" + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Lua 脚本加载失败: " + name, e);
        }
    }
}
