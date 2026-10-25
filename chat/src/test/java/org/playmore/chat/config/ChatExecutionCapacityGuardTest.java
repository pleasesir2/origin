package org.playmore.chat.config;

import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.grpc.execution.RpcExecutionSettings;

import static org.junit.Assert.assertTrue;

/**
 * D15 chat 执行域容量守卫测试（docs/refactor/49 §4.14）。
 * <p>禁止框架默认值（4096/8192，远超 chat 下游 Mongo 50 / Redis 32 连接池承载）裸奔：
 * 必须显式配置且不超过 min(下游池) × 4；排队等待 ≤ 200ms。
 * <p>测试从 classpath 的 transport.conf / application.conf 加载（RpcExecutionSettings.load()）。
 */
public class ChatExecutionCapacityGuardTest {

    @BeforeClass
    public static void loadConfig() {
        AppConfig.init();   // 测试环境加载 chat 的 application.conf（include transport.conf）
    }

    @Test
    public void chat_execution_domain_must_be_explicitly_sized() {
        RpcExecutionSettings s = RpcExecutionSettings.load();      // 读 chat 的 transport.conf
        assertTrue("chat 必须显式配置 max-active（禁止框架默认 4096）", s.maxActive() < 1024);
        int mongoPool = AppConfig.getInt("mongodb.maxPoolSize", 50);
        int redisPool = AppConfig.getInt("redis.max_pool_size", 32);
        assertTrue("max-active 不得超过 min(下游池) × 4",
                s.maxActive() <= Math.min(mongoPool, redisPool) * 4);
        assertTrue("max-queued 应为 max-active 的 1~4 倍",
                s.maxQueued() >= s.maxActive() && s.maxQueued() <= s.maxActive() * 4);
        assertTrue("排队等待上限应 ≤ 200ms", s.maxQueueWaitMs() <= 200);
    }
}
