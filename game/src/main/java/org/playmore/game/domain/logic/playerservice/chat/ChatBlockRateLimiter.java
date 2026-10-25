package org.playmore.game.domain.logic.playerservice.chat;

import com.google.inject.Singleton;
import org.playmore.common.config.AppConfig;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 拉黑操作限流（docs/refactor/45 §8.3）——纯内存、零 IO。
 * <p>
 * 双闸门：最小间隔（默认 500ms）+ 滚动分钟上限（默认 20 次）。
 * 正常路径由 PlayerActor 串行保证线程安全，ConcurrentHashMap 兜底跨 Actor 场景
 * （与 {@code ChatGuard#lastSendTs} 同款风格）。
 *
 * @author playmore
 */
@Singleton
public class ChatBlockRateLimiter {

    private record Window(long lastTs, long minuteStart, int count) {
    }

    private final Map<Long, Window> windows = new ConcurrentHashMap<>();

    public boolean tryAcquire(long roleId) {
        long minInterval = AppConfig.getLong("chat.block.min-interval-ms", 500L);
        int perMinute = AppConfig.getInt("chat.block.max-per-minute", 20);
        long now = System.currentTimeMillis();
        Window w = windows.get(roleId);
        if (w == null) {
            windows.put(roleId, new Window(now, now, 1));
            return true;
        }
        if (now - w.lastTs() < minInterval) {
            return false;
        }
        if (now - w.minuteStart() >= 60_000L) {
            windows.put(roleId, new Window(now, now, 1));
            return true;
        }
        if (w.count() >= perMinute) {
            return false;
        }
        windows.put(roleId, new Window(now, w.minuteStart(), w.count() + 1));
        return true;
    }
}
