package org.playmore.account.service.channel;

import io.vertx.core.json.JsonObject;

/**
 * 渠道认证器（登录入口鉴权扩展点）。
 * <p>
 * <b>背景</b>：本项目的 openId 由渠道方定义。正式线上接入第三方渠道后，
 * openId 合法性由渠道侧保证（渠道签名 / 服务端凭证校验）；内网调试渠道
 * （{@code internal}）以每账号独立密码兜底（注册时哈希存库、登录时查库校验）。
 * <p>
 * <b>强制约定</b>：{@code /account/auth} 必须先经渠道认证器校验再签发 token，
 * 未注册的渠道一律拒绝 —— 防止任意来源伪造 openId 直接登录他人账号。
 * 新增第三方渠道时：新增实现类 → 在 {@link ChannelAuthRegistry} 注册。
 *
 * @author playmore
 */
public interface ChannelAuthenticator {

    /**
     * 本认证器负责的渠道标识（与客户端请求体 {@code channel} 字段精确匹配）。
     */
    String channel();

    /**
     * 校验登录请求合法性（请求级前置检查，如开关、凭证字段是否齐全）；
     * 不合法直接抛 {@link ChannelAuthException}。
     * <p>
     * 注意：此时尚未查询账号库，「账号是否存在」相关的校验放在
     * {@link #verifyLogin(String, JsonObject, JsonObject)}。
     *
     * @param openId 客户端声明的账号标识
     * @param body   完整请求体（渠道凭证 / 签名等字段从中读取）
     */
    void validate(String openId, JsonObject body) throws ChannelAuthException;

    /**
     * 登录凭据快路径校验（查 Mongo 之前调用）。
     * <p>
     * 默认返回 -1（不支持快路径，走查库流程）。内网渠道重写为
     * 「Redis 缓存的密码哈希 + accountId」直接比对，命中则免查 Mongo。
     * 缓存缺失 / Redis 不可用一律返回 -1 回退查库（Mongo 是真相源），
     * 只有凭据确实错误才抛异常。
     *
     * @return 快路径校验通过返回 accountId；无法快路径返回 -1
     */
    default long fastVerifyLogin(String openId, JsonObject body) throws ChannelAuthException {
        return -1L;
    }

    /**
     * 已存在账号的登录凭据校验（注册时存库、登录时查库）。
     * <p>
     * 默认放行：第三方渠道的 openId 合法性由渠道侧保证，无需查库。
     * 内网渠道重写为「请求密码 vs 账号文档中的密码哈希」比对。
     *
     * @param openId     客户端声明的账号标识
     * @param accountDoc Mongo 账号文档（含注册时写入的渠道凭据字段）
     * @param body       完整请求体
     */
    default void verifyLogin(String openId, JsonObject accountDoc, JsonObject body) throws ChannelAuthException {
        // 默认放行（第三方渠道）
    }

    /**
     * 新账号注册时向账号文档追加渠道凭据字段。
     * <p>
     * 默认无操作：第三方渠道无需存任何凭据。内网渠道重写为写入密码哈希。
     *
     * @param newDoc 待插入的账号文档（可直接 put 追加字段）
     * @param body   完整请求体
     */
    default void prepareRegister(JsonObject newDoc, JsonObject body) throws ChannelAuthException {
        // 默认无操作（第三方渠道）
    }

    /**
     * 渠道鉴权失败异常（message 可直达客户端，禁止携带密钥等敏感信息）。
     */
    class ChannelAuthException extends Exception {
        public ChannelAuthException(String message) {
            super(message);
        }
    }
}
