package org.playmore.api.session;

import io.vertx.core.Future;
import io.vertx.redis.client.RedisAPI;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.metrics.MetricsManager;

import java.util.List;

/**
 * 会话注册表（基于 Redis 的 roleId → 连接标识映射）。
 * <p>
 * 全部操作 best-effort：Redis 未启用/失败时记日志 + 指标埋点，不阻断主流程。
 * <ul>
 *   <li>{@link #bind} — 网关绑定 roleId 到当前连接（setex，TTL 24h）</li>
 *   <li>{@link #unbind} — 网关解绑（Lua compare-and-del，防顶号竞态）</li>
 *   <li>{@link #get} — 任意推送方查询 roleId 的当前会话</li>
 * </ul>
 *
 * @author playmore
 */
public final class SessionRegistry {

    private static final Logger log = LogManager.getLogger(SessionRegistry.class);

    /**
     * Lua compare-and-del 脚本：value 中的 channelId 匹配才删除，防顶号竞态。
     * <p>
     * KEYS[1] = session:role:{roleId}
     * ARGV[1] = 期望的 channelId
     * <p>
     * value 格式：channelId|gatewayServerId|bindTimeMillis
     * 比较规则：value 以 "channelId|" 开头则匹配。
     */
    private static final String LUA_COMPARE_AND_DEL =
            "local v = redis.call('GET', KEYS[1]) " +
            "if v and string.find(v, ARGV[1] .. '|', 1, true) == 1 then " +
            "  redis.call('DEL', KEYS[1]) " +
            "  return 1 " +
            "end " +
            "return 0";

    private SessionRegistry() {
    }

    /**
     * 绑定 roleId 到当前连接（网关调用）。
     * <p>
     * 新 bind 覆盖旧 key（顶号场景：新连接覆盖旧绑定）。
     *
     * @param redis   RedisManagerComponent 实例
     * @param session 会话信息
     */
    public static void bind(RedisManagerComponent redis, SessionInfo session) {
        if (!redis.isEnabled()) {
            return;
        }
        String key = SessionCacheKeys.sessionKey(session.roleId());
        String value = session.encode();
        try {
            redis.setex(key, SessionCacheKeys.SESSION_TTL_SECONDS, value)
                    .onFailure(e -> {
                        MetricsManager.increment("session.registry.error", "op", "bind");
                        log.error("会话绑定写 Redis 失败, roleId: {}, error: {}", session.roleId(), e.getMessage());
                    });
        } catch (Exception e) {
            MetricsManager.increment("session.registry.error", "op", "bind");
            log.error("会话绑定异常, roleId: {}, error: {}", session.roleId(), e.getMessage());
        }
    }

    /**
     * 解绑 roleId 的当前连接（网关调用，Lua compare-and-del）。
     * <p>
     * 仅当 Redis 中存储的 channelId 与传入的 expectedChannelId 匹配时才删除，
     * 防止旧连接延迟断开时误删新会话的绑定（顶号竞态保护）。
     *
     * @param redis             RedisManagerComponent 实例
     * @param roleId            玩家角色 id
     * @param expectedChannelId 期望的 channelId（当前断开连接的 channelId）
     */
    public static void unbind(RedisManagerComponent redis, long roleId, String expectedChannelId) {
        if (!redis.isEnabled()) {
            return;
        }
        String key = SessionCacheKeys.sessionKey(roleId);
        try {
            RedisAPI api = redis.getApi();
            api.eval(List.of(LUA_COMPARE_AND_DEL, "1", key, expectedChannelId))
                    .onSuccess(resp -> {
                        if (resp != null && resp.toLong() == 1) {
                            log.debug("会话解绑成功, roleId: {}, channelId: {}", roleId, expectedChannelId);
                        } else {
                            log.debug("会话解绑跳过（channelId 不匹配，可能已被新连接覆盖）, roleId: {}", roleId);
                        }
                    })
                    .onFailure(e -> {
                        MetricsManager.increment("session.registry.error", "op", "unbind");
                        log.error("会话解绑 Redis 失败, roleId: {}, error: {}", roleId, e.getMessage());
                    });
        } catch (Exception e) {
            MetricsManager.increment("session.registry.error", "op", "unbind");
            log.error("会话解绑异常, roleId: {}, error: {}", roleId, e.getMessage());
        }
    }

    /**
     * 查询 roleId 的当前会话信息（任意推送方调用）。
     * <p>
     * 解析失败视为不存在并顺手删除脏数据。
     *
     * @param redis  RedisManagerComponent 实例
     * @param roleId 玩家角色 id
     * @return 会话信息的 Future；未找到/解析失败返回 null
     */
    public static Future<SessionInfo> get(RedisManagerComponent redis, long roleId) {
        if (!redis.isEnabled()) {
            return Future.succeededFuture(null);
        }
        String key = SessionCacheKeys.sessionKey(roleId);
        return redis.get(key)
                .map(value -> {
                    if (value == null || value.isEmpty()) {
                        return null;
                    }
                    SessionInfo info = SessionInfo.parse(roleId, value);
                    if (info == null) {
                        // 解析失败：视为脏数据，顺手删除
                        MetricsManager.increment("session.registry.parse_error");
                        log.warn("会话注册表解析失败, 删除脏数据, roleId: {}, value: {}", roleId, value);
                        redis.del(key);
                        return null;
                    }
                    return info;
                })
                .recover(e -> {
                    MetricsManager.increment("session.registry.error", "op", "get");
                    log.error("会话查询 Redis 失败, roleId: {}, error: {}", roleId, e.getMessage());
                    return Future.succeededFuture(null);
                });
    }
}
