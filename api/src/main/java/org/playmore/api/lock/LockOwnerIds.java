package org.playmore.api.lock;

import org.playmore.common.config.AppConfig;

/**
 * 本进程 Owner {@code ownerInstanceId}（64-bit，启动期一次生成，docs/refactor/52 §9.2）。
 * 不走 etcd；由配置 serverId + pid + 启动纳秒混合。
 */
public final class LockOwnerIds {

    private static final long INSTANCE_ID = mix();

    private LockOwnerIds() {
    }

    public static long instanceId() {
        return INSTANCE_ID;
    }

    private static long mix() {
        int serverId = 0;
        try {
            if (AppConfig.getConfig() != null) {
                if (AppConfig.hasPath("treasure.game.server.id")) {
                    serverId = AppConfig.getInt("treasure.game.server.id");
                } else if (AppConfig.hasPath("transport.server-id")) {
                    serverId = AppConfig.getInt("transport.server-id");
                }
            }
        } catch (RuntimeException ignored) {
            // 测试未加载 AppConfig
        }
        long pid = ProcessHandle.current().pid();
        long nano = System.nanoTime();
        return ((long) serverId << 48) ^ (pid << 16) ^ (nano & 0xffffL);
    }
}
