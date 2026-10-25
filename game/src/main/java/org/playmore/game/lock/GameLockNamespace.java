package org.playmore.game.lock;

import org.playmore.api.lock.config.LockConfig;
import org.playmore.common.concurrent.lock.CoroutineLockOptions;
import org.playmore.common.concurrent.lock.LockNamespace;
import org.playmore.common.concurrent.lock.LockNamespaces;

/**
 * game 模块锁命名空间（doc/54 §10.5：只保留 id/index）。
 * <p>
 * 等待预算由业务经 {@code LockAcquireDeadline} 显式传入（D54-5），
 * namespace 不再声明 fence/owner/options。
 */
public enum GameLockNamespace implements LockNamespace {

    /** 玩家资产（saveNow / 钻石消耗 / 交易）写互斥。 */
    PLAYER_ASSET("PLAYER_ASSET");

    private final String id;
    private final int index = LockNamespaces.nextIndex();
    /** 首次取锁时按 lock.conf 冻结，热路径不再读配置、不再分配。 */
    private volatile CoroutineLockOptions options;

    GameLockNamespace(String id) {
        this.id = id;
    }

    public static void registerAll() {
        LockConfig.get().register(values());
    }

    @Override
    public String id() {
        return id;
    }

    @Override
    public int index() {
        return index;
    }

    @Override
    public CoroutineLockOptions defaultOptions() {
        CoroutineLockOptions local = options;
        if (local != null) {
            return local;
        }
        boolean capture = false;
        try {
            capture = LockConfig.get().local().captureStack();
        } catch (RuntimeException ignored) {
            // 配置未加载时保持关闭，避免取锁热路径采集调用栈
        }
        local = capture ? CoroutineLockOptions.builder().captureStack(true).build()
                : CoroutineLockOptions.DEFAULT;
        options = local;
        return local;
    }
}
