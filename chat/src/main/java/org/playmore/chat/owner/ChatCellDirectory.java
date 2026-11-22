package org.playmore.chat.owner;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.api.transport.ServerIdAllocator;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.chat.channel.ChatCellConfig;
import org.playmore.common.chat.ChatCellAssignment;
import org.playmore.common.chat.ChatKeys;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.util.VertxHolder;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 32 个 cell 的写租约。存活节点心跳写在 {@link ChatKeys#NODES}，分配规则见 {@link ChatCellAssignment}。
 * 本节点名下的 cell 刷新 {@code chat:{cN}:fence}，发布批写必须带上同一枚 token。
 */
@Log4j2
@Singleton
public class ChatCellDirectory {

    private final RedisManagerComponent redis;
    private final AtomicBoolean refreshing = new AtomicBoolean();
    private final AtomicLong tokenSeq = new AtomicLong();

    private volatile boolean enforce;
    private volatile int selfId;
    private volatile int cellCount;
    private volatile int[] live = new int[0];
    private volatile boolean[] owned = new boolean[0];
    private volatile String[] tokens = new String[0];
    private volatile long timerId = -1L;

    @Inject
    public ChatCellDirectory(RedisManagerComponent redis) {
        this.redis = redis;
    }

    /** cell 布局关闭时不启用，写路径保持原样。 */
    public void start() {
        if (enforce || !ChatCellConfig.enabled()) {
            return;
        }
        this.selfId = ServerIdAllocator.serverId();
        this.cellCount = ChatCellConfig.cells();
        this.tokens = new String[cellCount];
        this.owned = new boolean[cellCount];
        this.enforce = true;
        MetricsManager.gauge(ChatMetric.CELL_OWNED, this, ChatCellDirectory::ownedCount);
        refresh();
        long renew = Math.max(200L, AppConfig.getLong("chat.cell.owner-renew-ms", 500L));
        this.timerId = VertxHolder.vertx.setPeriodic(renew, id -> refresh());
        log.info("[cell-owner] 单写者启用 self={} cells={} renewMs={}", selfId, cellCount, renew);
    }

    public void stop() {
        if (timerId >= 0 && VertxHolder.vertx != null) {
            VertxHolder.vertx.cancelTimer(timerId);
            timerId = -1L;
        }
        this.owned = new boolean[0];
        this.tokens = new String[0];
        this.live = new int[0];
    }

    public boolean enforce() {
        return enforce;
    }

    public int self() {
        return selfId;
    }

    public int cellOf(ChannelKey ck) {
        if (ck == null || !ChatCellConfig.enabled()) {
            return 0;
        }
        return ChatKeys.cellOf(ck.canonical(), ChatCellConfig.cells());
    }

    public int cellOf(String canonical) {
        if (canonical == null || !ChatCellConfig.enabled()) {
            return 0;
        }
        return ChatKeys.cellOf(canonical, ChatCellConfig.cells());
    }

    public boolean owns(int cell) {
        boolean[] snap = owned;
        return cell >= 0 && cell < snap.length && snap[cell];
    }

    public String token(int cell) {
        String[] snap = tokens;
        if (cell < 0 || cell >= snap.length) {
            return null;
        }
        return snap[cell];
    }

    /** 当前存活表上的主。表还空时返回 0。 */
    public int ownerOf(int cell) {
        return ChatCellAssignment.ownerOf(cell, live);
    }

    private void refresh() {
        if (!enforce || !refreshing.compareAndSet(false, true)) {
            return;
        }
        long now = System.currentTimeMillis();
        long ttl = Math.max(1000L, AppConfig.getLong("chat.cell.owner-ttl-ms", 3000L));
        redis.getApi().hset(List.of(ChatKeys.NODES, String.valueOf(selfId), String.valueOf(now + ttl)))
                .compose(v -> redis.hGetAll(ChatKeys.NODES))
                .onSuccess(map -> apply(map, now, ttl))
                .onFailure(t -> {
                    refreshing.set(false);
                    log.warn("[cell-owner] 心跳失败 self={}: {}", selfId, t.toString());
                });
    }

    private void apply(Map<String, String> map, long now, long ttl) {
        List<Integer> ids = new ArrayList<>();
        List<String> dead = new ArrayList<>();
        for (Map.Entry<String, String> entry : map.entrySet()) {
            long exp;
            int id;
            try {
                exp = Long.parseLong(entry.getValue());
                id = Integer.parseInt(entry.getKey());
            } catch (NumberFormatException e) {
                dead.add(entry.getKey());
                continue;
            }
            if (exp > now && id > 0) {
                ids.add(id);
            } else {
                dead.add(entry.getKey());
            }
        }
        for (String field : dead) {
            redis.getApi().hdel(List.of(ChatKeys.NODES, field));
        }
        int[] sorted = ChatCellAssignment.sorted(ids);
        String[] nextTokens = Arrays.copyOf(tokens, cellCount);
        if (nextTokens.length < cellCount) {
            nextTokens = Arrays.copyOf(nextTokens, cellCount);
        }
        boolean[] nextOwned = new boolean[cellCount];
        List<Future<Void>> claims = new ArrayList<>();
        for (int c = 0; c < cellCount; c++) {
            boolean mine = ChatCellAssignment.ownerOf(c, sorted) == selfId;
            if (!mine) {
                nextTokens[c] = null;
                continue;
            }
            if (nextTokens[c] == null) {
                nextTokens[c] = selfId + ":" + tokenSeq.incrementAndGet();
            }
            String token = nextTokens[c];
            int cell = c;
            claims.add(redis.getApi()
                    .set(List.of(ChatKeys.fence(cell), token, "PX", String.valueOf(ttl)))
                    .<Void>map(response -> {
                        nextOwned[cell] = true;
                        return null;
                    })
                    .recover(t -> {
                        log.warn("[cell-owner] 围栏刷新失败 cell={}: {}", cell, t.toString());
                        return Future.<Void>succeededFuture();
                    }));
        }
        String[] tokensToPublish = nextTokens;
        Future<Void> done = claims.isEmpty()
                ? Future.succeededFuture()
                : Future.all(claims).mapEmpty();
        done.onComplete(ar -> {
            this.live = sorted;
            this.tokens = tokensToPublish;
            this.owned = nextOwned;
            this.refreshing.set(false);
        });
    }

    private double ownedCount() {
        boolean[] snap = owned;
        int n = 0;
        for (boolean bit : snap) {
            if (bit) {
                n++;
            }
        }
        return n;
    }

    /** 测试注入一份存活表，不访问 Redis。 */
    void installForTest(int self, int[] liveSorted, int cells) {
        this.selfId = self;
        this.cellCount = cells;
        this.live = liveSorted;
        this.enforce = true;
        boolean[] bits = new boolean[cells];
        String[] held = new String[cells];
        for (int c = 0; c < cells; c++) {
            if (ChatCellAssignment.ownerOf(c, liveSorted) == self) {
                bits[c] = true;
                held[c] = self + ":test";
            }
        }
        this.owned = bits;
        this.tokens = held;
    }
}
