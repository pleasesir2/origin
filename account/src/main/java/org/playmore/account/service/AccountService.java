package org.playmore.account.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.constant.AccountConst;
import org.playmore.account.service.channel.ChannelAuthenticator;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.common.login.AccountCacheKeys;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.util.TurPle;

/**
 * 账号认证服务（无状态）。
 * <p>
 * 核心职责：
 * <ol>
 *   <li><b>注册 / 登录</b>：根据第三方/设备 openId 查找账号，不存在则注册并生成全局唯一 accountId</li>
 *   <li><b>签发 token</b>：从 {@link TokenPoolComponent} 预生成池取 token（内嵌 RSA 公钥）+ privateKey，
 *       token 写入 Redis 公共缓存（{@code acc:token:{token} → accountId}），供网关握手 + 校验，
 *       privateKey 返回客户端用于解密网关下发的 AES 密钥</li>
 * </ol>
 * <p>
 * <b>无状态多节点</b>：账号 id 由 MongoDB 原子计数器全局发号，token 存 Redis 公共缓存，
 * 任意账号服节点 / 网关 / 游戏服均可独立校验，节点之间无需共享内存状态。
 * <p>
 * <b>阻塞调用</b>：方法内部使用 {@link Future#await}，必须在虚拟线程上下文（HTTP Verticle）调用。
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class AccountService {

    private final MongoManagerComponent mongoManager;
    private final RedisManagerComponent redisManager;
    private final AccountIdGenerator idGenerator;
    private final TokenPoolComponent tokenPool;

    /** token 有效期（秒，可配置） */
    private final long tokenTtlSeconds;

    /** 是否启用单设备互踢（后登录挤掉先登录） */
    private final boolean singleDeviceLogin;

    @Inject
    public AccountService(MongoManagerComponent mongoManager,
                          RedisManagerComponent redisManager,
                          AccountIdGenerator idGenerator,
                          TokenPoolComponent tokenPool) {
        this.mongoManager = mongoManager;
        this.redisManager = redisManager;
        this.idGenerator = idGenerator;
        this.tokenPool = tokenPool;
        this.tokenTtlSeconds = org.playmore.common.config.AppConfig.getLong(
                "account.token.ttl-seconds", AccountCacheKeys.TOKEN_TTL_SECONDS);
        this.singleDeviceLogin = org.playmore.common.config.AppConfig.getBoolean(
                "account.token.single-device-login", true);
    }

    /**
     * 注册 / 登录账号并签发 token。
     * <p>
     * 渠道凭据校验内嵌在查/注册流程中：已存在账号先经
     * {@link ChannelAuthenticator#verifyLogin} 查库校验（如内网渠道密码比对），
     * 通过后才签发 token；新账号注册时经 {@link ChannelAuthenticator#prepareRegister}
     * 写入渠道凭据字段（如密码哈希）。
     *
     * @param openId        第三方/设备账号唯一标识
     * @param channel       渠道（可选）
     * @param authenticator 渠道认证器（请求级校验已在前置完成，此处走查库/注册钩子）
     * @param body          完整请求体（渠道凭据字段从中读取）
     * @return 认证结果（accountId + token + privateKey）
     * @throws ChannelAuthenticator.ChannelAuthException 渠道凭据校验失败（如密码错误）
     */
    public AuthResult authenticate(String openId, String channel,
                                   ChannelAuthenticator authenticator, JsonObject body)
            throws ChannelAuthenticator.ChannelAuthException {
        // 1. 查找或注册账号，得到 accountId（内含渠道凭据查库校验 / 注册写入）
        long[] result = findOrRegister(openId, channel, authenticator, body);
        long accountId = result[0];
        boolean newAccount = result[1] == 1L;

        // 2. 从令牌池取 token（避免现场 RSA keygen 开销）
        TurPle<String, String> pair = tokenPool.acquire();
        String privateKey = pair.getA();
        String token = pair.getB();

        // 3. 单设备互踢：吊销该账号此前签发的 token（从白名单移除，旧端下次校验即失效）
        if (singleDeviceLogin) {
            revokePreviousToken(accountId);
        }

        // 4. token → accountId 写入 Redis 公共缓存（TTL，自动过期，避免内存膨胀）
        PmFuture.await(redisManager.setex(
                AccountCacheKeys.tokenKey(token),
                tokenTtlSeconds,
                String.valueOf(accountId)));

        // 5. accountId → token 反向索引（TTL 与 token 一致），供下次登录时定位旧 token
        if (singleDeviceLogin) {
            PmFuture.await(redisManager.setex(
                    AccountCacheKeys.accountTokenKey(accountId),
                    tokenTtlSeconds,
                    token));
        }

        log.info("账号认证成功, openId: {}, accountId: {}, newAccount: {}", openId, accountId, newAccount);
        return new AuthResult(accountId, token, privateKey, newAccount);
    }

    /**
     * 吊销账号此前签发的 token（单设备互踢）。
     * <p>
     * token 轮换后旧 token 即刻失效：旧端无法再通过网关 CONFIRM 握手（Redis 查不到
     * token 白名单即拒绝）。已建立的旧连接由「同角色重新登录顶号踢」（RoleLoginHandler
     * 检测 channelId 更替 → GatewayDisconnect）负责关闭，不在账号维度处理。
     * <p>
     * 失败不阻断本次登录：反向索引仅用于「尽力吊销」，
     * 即使删除失败，旧 token 也会在 TTL 到期后自然失效，不影响新 token 可用性。
     */
    private void revokePreviousToken(long accountId) {
        try {
            String previous = PmFuture.await(
                    redisManager.get(AccountCacheKeys.accountTokenKey(accountId)));
            if (previous != null && !previous.isEmpty()) {
                PmFuture.await(redisManager.del(AccountCacheKeys.tokenKey(previous)));
                log.info("单设备互踢：已吊销旧 token, accountId: {}", accountId);
            }
        } catch (Exception e) {
            // 尽力而为：吊销失败仅记录，不影响本次登录（旧 token 仍会按 TTL 过期）
            log.warn("吊销旧 token 失败, accountId: {}, error: {}", accountId, e.getMessage());
        }
    }

    /**
     * 查找或注册账号（含渠道凭据校验）。
     *
     * @return [accountId, isNew(0/1)]
     * @throws ChannelAuthenticator.ChannelAuthException 已存在账号凭据校验失败
     */
    private long[] findOrRegister(String openId, String channel,
                                  ChannelAuthenticator authenticator, JsonObject body)
            throws ChannelAuthenticator.ChannelAuthException {
        // 1. 渠道凭据快路径（内网渠道 = Redis 缓存哈希比对，先过凭据再采信缓存 accountId，
        //    不会重演「缓存绕过密码校验」；缓存缺失自动回退查库）
        long fastAccountId = authenticator.fastVerifyLogin(openId, body);
        if (fastAccountId >= 0) {
            return new long[]{fastAccountId, 0L};
        }

        MongoClient client = mongoManager.getClient(AccountConst.ACCOUNT_DB);

        // 2. 查 Mongo（真相源）
        JsonObject query = new JsonObject().put("openId", openId);
        JsonObject doc = PmFuture.await(client.findOne(AccountConst.COLL_ACCOUNT, query, null));
        if (doc != null) {
            // 已存在账号：渠道凭据查库校验（内网渠道 = 密码哈希比对），失败即抛异常
            authenticator.verifyLogin(openId, doc, body);
            long accountId = doc.getLong("_id");
            return new long[]{accountId, 0L};
        }

        // 3. 注册新账号（渠道凭据字段写入文档，如内网渠道密码哈希）
        long accountId = idGenerator.nextAccountId();
        JsonObject newDoc = new JsonObject()
                .put("_id", accountId)
                .put("openId", openId)
                .put("channel", channel == null ? "" : channel)
                .put("createTime", System.currentTimeMillis());
        authenticator.prepareRegister(newDoc, body);
        try {
            PmFuture.await(client.insert(AccountConst.COLL_ACCOUNT, newDoc));
        } catch (Exception e) {
            // 并发注册兜底：openId 唯一索引冲突 → 重新查一次（同样要过凭据校验）
            log.warn("账号插入冲突，重查, openId: {}, error: {}", openId, e.getMessage());
            JsonObject existing = PmFuture.await(client.findOne(AccountConst.COLL_ACCOUNT, query, null));
            if (existing != null) {
                authenticator.verifyLogin(openId, existing, body);
                long existId = existing.getLong("_id");
                return new long[]{existId, 0L};
            }
            throw new RuntimeException("账号注册失败, openId: " + openId, e);
        }
        return new long[]{accountId, 1L};
    }

    /**
     * 认证结果。
     *
     * @param accountId  账号唯一 id
     * @param token      网关握手 + 校验用 token（内嵌 RSA 公钥）
     * @param privateKey 客户端用于解密 AES 密钥的 RSA 私钥
     * @param newAccount 是否新注册账号
     */
    public record AuthResult(long accountId, String token, String privateKey, boolean newAccount) {
    }
}
