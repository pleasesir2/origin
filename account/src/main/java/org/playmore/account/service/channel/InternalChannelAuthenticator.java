package org.playmore.account.service.channel;

import io.vertx.core.Future;
import org.apache.commons.lang3.StringUtils;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonObject;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.config.AppContext;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.config.AppConfig;
import org.playmore.common.crypto.HmacAuth;
import org.playmore.common.login.AccountCacheKeys;

/**
 * 内网调试渠道认证器（每账号独立密码，注册存库、登录查库校验）。
 * <p>
 * 定位：仅供内网开发 / 调试使用，<b>正式线上必须关闭本渠道</b>（{@code account.auth.internal.enabled=false}），
 * 玩家登录走第三方渠道（openId 合法性由渠道侧校验）。
 * <p>
 * 凭据模型：
 * <ul>
 *   <li><b>注册</b>：openId 首次登录即注册，密码经 {@link InternalPasswordHasher}（PBKDF2-SHA256 + 随机盐）
 *       哈希后写入账号文档 {@code passwordHash} 字段（明文密码不落库）</li>
 *   <li><b>登录</b>：优先走 Redis 缓存快路径（{@code acc:pwd:{openId}} 哈希 + {@code acc:open:{openId}} accountId）；
 *       缓存未命中回源 Mongo 查库比对并回填缓存（Mongo 始终是真相源，TTL 过期不产生正确性问题）</li>
 *   <li>存量老账号（文档无 {@code passwordHash} 字段）一律拒绝——防止无密接管，重新注册新 openId 即可</li>
 * </ul>
 * <p>
 * 配置（account/application.conf）：
 * <pre>
 * account.auth.internal {
 *   # 内网调试渠道开关；生产必须 false
 *   enabled = true
 * }
 * </pre>
 * <p>
 * 安全要点：fail-safe（开关关闭 / 未带密码 / 密码超长 / 库中无哈希，一律拒绝）；
 * 失败提示语统一，不回显「密码错误」「账号不存在」差异，防账号枚举探测。
 *
 * @author playmore
 */
@Log4j2
public class InternalChannelAuthenticator implements ChannelAuthenticator {

    /** 内网调试渠道标识（客户端请求体 channel 字段值） */
    public static final String CHANNEL = "internal";

    /** 账号文档中的密码哈希字段名（注册时写入） */
    public static final String FIELD_PASSWORD_HASH = "passwordHash";

    /** 请求体密码字段上限（防超长输入拖慢 PBKDF2） */
    private static final int MAX_PASSWORD_LENGTH = 128;

    private static final String REJECT_MSG = "内网渠道鉴权失败";

    @Override
    public String channel() {
        return CHANNEL;
    }

    @Override
    public void validate(String openId, JsonObject body) throws ChannelAuthException {
        if (!AppConfig.getBoolean("account.auth.internal.enabled", false)) {
            log.error("内网渠道鉴权失败，开关未开启 {}", openId);
            throw new ChannelAuthException(REJECT_MSG);
        }
        String password = body.getString("password", "");
        // 注册与登录都要求携带密码：注册时存库、登录时查库比对
        if (password.isEmpty() || password.length() > MAX_PASSWORD_LENGTH) {
            log.error("内网渠道鉴权失败，密码为空或超长 {}", openId);
            throw new ChannelAuthException(REJECT_MSG);
        }
    }

    @Override
    public long fastVerifyLogin(String openId, JsonObject body) throws ChannelAuthException {
        RedisManagerComponent redis = redis();
        if (redis == null || !redis.isEnabled()) {
            return -1L;
        }
        String cachedHash;
        String cachedId;
        try {
            cachedHash = PmFuture.await(redis.get(AccountCacheKeys.pwdKey(openId)));
            if (cachedHash == null || cachedHash.isEmpty()) {
                return -1L;
            }
            cachedId = PmFuture.await(redis.get(AccountCacheKeys.openKey(openId)));
        } catch (Exception e) {
            // Redis 异常回退查库（Mongo 是真相源），不影响鉴权正确性
            return -1L;
        }
        if (cachedId == null || cachedId.isEmpty()) {
            return -1L;
        }
        String password = body.getString("password", "");
        if (!InternalPasswordHasher.verify(password, cachedHash)) {
            // 安全消毒：密码与哈希不入日志，只记不可逆短指纹（审计 issue 3）
            log.error("内网渠道密码验证失败, openId: {}, passwordFp: {}, cachedHashFp: {}",
                    openId, HmacAuth.fingerprint(password), HmacAuth.fingerprint(cachedHash));
            throw new ChannelAuthException(REJECT_MSG);
        }
        return Long.parseLong(cachedId);
    }

    @Override
    public void verifyLogin(String openId, JsonObject accountDoc, JsonObject body) throws ChannelAuthException {
        String storedHash = accountDoc.getString(FIELD_PASSWORD_HASH);
        if (storedHash == null || storedHash.isEmpty()) {
            // 存量老账号未设密码：拒绝登录（fail-safe），避免无密接管他人账号
            log.error("内网渠道鉴权失败，账号无密码 {}", openId);
            throw new ChannelAuthException(REJECT_MSG);
        }
        String password = body.getString("password", "");
        if (StringUtils.isEmpty(password)) {
            log.error("内网渠道鉴权失败，传入的密码为空 {}", openId);
            throw new ChannelAuthException("传入的密码为空");
        }
        if (!InternalPasswordHasher.verify(password, storedHash)) {
            // 安全消毒：密码与哈希不入日志，只记不可逆短指纹（审计 issue 3）
            log.error("内网渠道密码验证失败, openId: {}, passwordFp: {}, storedHashFp: {}",
                    openId, HmacAuth.fingerprint(password), HmacAuth.fingerprint(storedHash));
            throw new ChannelAuthException(REJECT_MSG);
        }
        // 回源校验通过 → 回填 Redis，后续登录走快路径免查 Mongo
        cacheCredentials(openId, accountDoc.getLong("_id"), storedHash);
    }

    @Override
    public void prepareRegister(JsonObject newDoc, JsonObject body) throws ChannelAuthException {
        String password = body.getString("password", "");
        if (password.isEmpty()) {
            log.error("内网渠道鉴权失败，密码为空 {}", newDoc.getString("openId"));
            throw new ChannelAuthException(REJECT_MSG);
        }
        String hash = InternalPasswordHasher.hash(password);
        newDoc.put(FIELD_PASSWORD_HASH, hash);
        // 注册即回填 Redis，首次登录后续即可走快路径
        cacheCredentials(newDoc.getString("openId"), newDoc.getLong("_id"), hash);
    }

    /**
     * 回填登录凭据缓存（accountId + 密码哈希，同 TTL 避免两者错期）。
     * <p>尽力而为：写失败仅损失后续快路径，查库兜底不受影响。
     */
    private void cacheCredentials(String openId, long accountId, String passwordHash) {
        try {
            RedisManagerComponent redis = redis();
            if (redis == null || !redis.isEnabled()) {
                return;
            }
            PmFuture.await(redis.setex(AccountCacheKeys.openKey(openId),
                    AccountCacheKeys.OPEN_CACHE_TTL_SECONDS, String.valueOf(accountId)));
            PmFuture.await(redis.setex(AccountCacheKeys.pwdKey(openId),
                    AccountCacheKeys.OPEN_CACHE_TTL_SECONDS, passwordHash));
        } catch (Exception e) {
            log.warn("内网渠道凭据缓存回填失败（不影响登录）, openId: {}, error: {}", openId, e.getMessage());
        }
    }

    /** 懒加载 Redis 组件（注册表静态构造时 Guice 尚未就绪，请求期才取） */
    private volatile RedisManagerComponent redis;

    private RedisManagerComponent redis() {
        RedisManagerComponent r = redis;
        if (r == null && AppContext.isInitialized()) {
            r = AppContext.getBean(RedisManagerComponent.class);
            redis = r;
        }
        return r;
    }
}
