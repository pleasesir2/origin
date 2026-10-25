package org.playmore.common.login;

/**
 * 账号公共缓存（Redis）Key 约定。
 * <p>
 * 放在 common 模块，供账号服（写入）、网关（校验 token）、游戏服（begingame 二次校验）共享，
 * 避免各模块硬编码不一致。
 *
 * @author playmore
 */
public final class AccountCacheKeys {

    private AccountCacheKeys() {
    }

    /** token → accountId 映射 key 前缀 */
    public static final String REDIS_TOKEN_PREFIX = "acc:token:";

    /**
     * accountId → 当前有效 token 的反向索引 key 前缀（单设备互踢）。
     * <p>
     * 原实现只有 {@code token → accountId} 单向映射，同一账号多次登录会签发多个
     * 并存且都有效的 token（多端同时在线、旧端不被踢），且无法主动吊销某账号的全部会话。
     * 增加反向索引后，签发新 token 时可读到该账号的旧 token 并将其从白名单删除，
     * 实现「后登录挤掉先登录」。
     */
    public static final String REDIS_ACCOUNT_TOKEN_PREFIX = "acc:cur:";

    /** openId → accountId 映射 key 前缀 */
    public static final String REDIS_OPEN_PREFIX = "acc:open:";

    /** openId → 密码哈希映射 key 前缀（内网渠道登录缓存，Mongo 为真相源、缓存未命中回源） */
    public static final String REDIS_PWD_PREFIX = "acc:pwd:";

    /** token 默认有效期（秒），2 小时 */
    public static final long TOKEN_TTL_SECONDS = 7200L;

    /** openId 缓存有效期（秒），1 天 */
    public static final long OPEN_CACHE_TTL_SECONDS = 86400L;

    /**
     * 构建 token 缓存 key。
     *
     * @param token token
     * @return Redis key
     */
    public static String tokenKey(String token) {
        return REDIS_TOKEN_PREFIX + token;
    }

    /**
     * 构建 accountId → 当前有效 token 的反向索引 key（单设备互踢）。
     *
     * @param accountId 账号 id
     * @return Redis key
     */
    public static String accountTokenKey(long accountId) {
        return REDIS_ACCOUNT_TOKEN_PREFIX + accountId;
    }

    /**
     * 构建 openId 缓存 key。
     *
     * @param openId openId
     * @return Redis key
     */
    public static String openKey(String openId) {
        return REDIS_OPEN_PREFIX + openId;
    }

    /**
     * 构建 openId → 密码哈希缓存 key（内网渠道登录热路径，与 openKey 同 TTL）。
     *
     * @param openId openId
     * @return Redis key
     */
    public static String pwdKey(String openId) {
        return REDIS_PWD_PREFIX + openId;
    }
}
