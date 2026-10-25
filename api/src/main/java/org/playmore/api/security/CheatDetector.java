package org.playmore.api.security;

/**
 * 作弊检测器接口。
 * <p>
 * 每种检测逻辑实现此接口，由 {@link AntiCheatManager} 统一管理和调度。
 * <p>
 * <b>设计原则</b>：
 * <ul>
 *   <li>检测器只负责<b>检测</b>，不负责处置——处置由 {@link AntiCheatManager} 根据策略决定</li>
 *   <li>检测器应是<b>无状态</b>或<b>玩家级状态</b>——不持有全局可变状态</li>
 *   <li>检测器的 {@link #check} 方法应尽量轻量，避免阻塞业务线程</li>
 * </ul>
 * <p>
 * <b>线程模型</b>：检测器在 PlayerActor 的 Verticle 单线程中调用，无需同步。
 *
 * @author playmore
 */
public interface CheatDetector {

    /**
     * 检测器名称（用于日志和配置）。
     */
    String name();

    /**
     * 执行检测。
     * <p>
     * 在业务操作的关键节点调用（如 Handler 入口、资源变更后、移动请求时）。
     *
     * @param context 检测上下文（包含玩家信息、操作信息等）
     * @return 检测到异常时返回 {@link CheatEvent}，正常返回 null
     */
    CheatEvent check(DetectContext context);

    /**
     * 检测器是否启用。
     * <p>
     * 可通过配置动态开关，方便线上灰度。
     */
    default boolean isEnabled() {
        return true;
    }

    /**
     * 检测上下文。
     * <p>
     * 携带本次检测所需的所有信息，避免检测器直接依赖业务对象。
     *
     * @param roleId    玩家 ID
     * @param cmdId     消息命令 ID
     * @param timestamp 操作时间戳（毫秒）
     * @param extra     额外数据（检测器自行解释，如坐标、资源变更量等）
     */
    record DetectContext(long roleId, int cmdId, long timestamp, Object extra) {

        /** 便捷构造：无额外数据。 */
        public static DetectContext of(long roleId, int cmdId) {
            return new DetectContext(roleId, cmdId, System.currentTimeMillis(), null);
        }

        /** 便捷构造：带额外数据。 */
        public static DetectContext of(long roleId, int cmdId, Object extra) {
            return new DetectContext(roleId, cmdId, System.currentTimeMillis(), extra);
        }
    }
}
