package org.playmore.game.domain.logic.playerservice.chat;

import org.playmore.api.config.AppContext;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.chat.ChatCellAssignment;
import org.playmore.common.chat.ChatKeys;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.VertxHolder;

import lombok.extern.log4j.Log4j2;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 读取 chat 节点心跳，把频道定到当前 cell 主。表还空时返回 0，调用方保持任意节点。
 */
@Log4j2
@AutoBind
public class ChatCellRouteCache implements ComponentLifecycle {

    private static volatile ChatCellRouteCache current;

    private volatile int[] live = new int[0];
    private long timerId = -1L;

    public static int ownerOf(String canonical) {
        ChatCellRouteCache cache = current;
        if (cache == null || canonical == null || canonical.isEmpty() || !cellEnabled()) {
            return 0;
        }
        int cell = ChatKeys.cellOf(canonical, cellCount());
        return ChatCellAssignment.ownerOf(cell, cache.live);
    }

    @Override
    public String name() {
        return "chat-cell-route";
    }

    @Override
    public void start() {
        current = this;
        if (!cellEnabled()) {
            return;
        }
        refresh();
        long renew = Math.max(200L, AppConfig.getLong("chat.cell.owner-renew-ms", 500L));
        if (VertxHolder.vertx != null) {
            timerId = VertxHolder.vertx.setPeriodic(renew, id -> refresh());
        }
    }

    @Override
    public void stop() {
        if (timerId >= 0 && VertxHolder.vertx != null) {
            VertxHolder.vertx.cancelTimer(timerId);
            timerId = -1L;
        }
        if (current == this) {
            current = null;
        }
        live = new int[0];
    }

    private void refresh() {
        RedisManagerComponent redis;
        try {
            redis = AppContext.getBean(RedisManagerComponent.class);
        } catch (RuntimeException e) {
            return;
        }
        if (redis == null) {
            return;
        }
        try {
            redis.hGetAll(ChatKeys.NODES).onSuccess(this::apply).onFailure(err ->
                    log.debug("[cell-route] 读取 chat 节点失败: {}", err.toString()));
        } catch (RuntimeException e) {
            log.debug("[cell-route] Redis 未就绪: {}", e.toString());
        }
    }

    private void apply(Map<String, String> map) {
        long now = System.currentTimeMillis();
        List<Integer> ids = new ArrayList<>();
        for (Map.Entry<String, String> entry : map.entrySet()) {
            try {
                long exp = Long.parseLong(entry.getValue());
                int id = Integer.parseInt(entry.getKey());
                if (exp > now && id > 0) {
                    ids.add(id);
                }
            } catch (NumberFormatException ignored) {
                // 脏字段下一轮被 chat 节点清掉
            }
        }
        live = ChatCellAssignment.sorted(ids);
    }

    private static boolean cellEnabled() {
        return AppConfig.getBoolean("chat.cell.enabled", true);
    }

    private static int cellCount() {
        int cells = AppConfig.getInt("chat.cell.count", 32);
        if (Integer.bitCount(cells) != 1 || cells < 1 || cells > 1024) {
            return 32;
        }
        return cells;
    }

    /** 测试注入。 */
    static void installForTest(int[] liveSorted) {
        ChatCellRouteCache cache = new ChatCellRouteCache();
        cache.live = liveSorted;
        current = cache;
    }

    static void clearForTest() {
        current = null;
    }
}
