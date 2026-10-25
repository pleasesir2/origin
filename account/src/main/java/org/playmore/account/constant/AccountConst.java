package org.playmore.account.constant;

/**
 * 账号服常量定义（账号库 / 集合等账号服专有常量）。
 * <p>
 * Redis 公共缓存 Key 约定见 {@link org.playmore.common.login.AccountCacheKeys}（common 模块，多服共享）。
 *
 * @author playmore
 */
public final class AccountConst {

    private AccountConst() {
    }

    /** 账号库名称（全局共享，所有账号服节点访问同一库） */
    public static final String ACCOUNT_DB = "playmore_account";

    /** 账号集合 */
    public static final String COLL_ACCOUNT = "account";

    /** 服务器列表集合（游戏服在账号库注册，客户端登录后拉取选服） */
    public static final String COLL_SERVER = "server";
}
