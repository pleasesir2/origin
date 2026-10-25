package org.playmore.api.session;

/**
 * 会话注册表 Redis Key 约定。
 * <p>
 * 放在 api 模块（与 {@link SessionRegistry} 同域），供网关（写入 bind/unbind）
 * 和任意推送方（读取 get）共享，参照 {@link org.playmore.common.login.AccountCacheKeys} 约定。
 *
 * @author playmore
 */
public final class SessionCacheKeys {

    private SessionCacheKeys() {
    }

    /** roleId → 会话信息 key 前缀 */
    public static final String REDIS_SESSION_PREFIX = "session:role:";

    /** 会话 TTL（秒），24 小时。显式解绑为主、TTL 兜底（网关宕机残留自动过期） */
    public static final long SESSION_TTL_SECONDS = 86400L;

    /**
     * 构建会话注册表 Redis key。
     *
     * @param roleId 玩家角色 id
     * @return Redis key，格式：{@code session:role:{roleId}}
     */
    public static String sessionKey(long roleId) {
        return REDIS_SESSION_PREFIX + roleId;
    }
}
