package org.playmore.game.domain.logic.playerservice.role;

import lombok.Getter;
import lombok.Setter;

/**
 * 玩家数据库实体（DirtyTracker 字段级增量同步模型）
 * <p>
 * DirtyTracker 现在直接内嵌在每个 FunctionBase 中（由代码生成器自动创建），
 * 不再需要集中管理的 RoleFunctionData 实例。
 * DbRole 仅保留玩家 ID 和存档状态标记。
 * </p>
 *
 * @author playmore
 */
@Getter
@Setter
public class DbRole {

    /**
     * 玩家 ID
     */
    private final long roleId;

    /**
     * 是否需要存档
     */
    private boolean needSave;

    public DbRole(long roleId) {
        this.roleId = roleId;
    }
}