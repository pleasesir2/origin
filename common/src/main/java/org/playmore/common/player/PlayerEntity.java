package org.playmore.common.player;

/**
 * 玩家实体接口。
 * <p>
 * 供框架层（如 {@code BaseRpcHandler}）读取玩家身份。
 */
public interface PlayerEntity {

    /**
     * 获取玩家 id。
     */
    long getRoleId();
}
