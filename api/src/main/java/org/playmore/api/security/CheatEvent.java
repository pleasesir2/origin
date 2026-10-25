package org.playmore.api.security;

/**
 * 作弊事件记录。
 * <p>
 * 当检测器发现异常行为时，生成此事件交给 {@link AntiCheatManager} 处理。
 * 事件包含完整的上下文信息，用于日志审计和后续分析。
 *
 * @param roleId      玩家 ID
 * @param detectorName 检测器名称（如 "FrequencyDetector"）
 * @param category    作弊类别（如 "MOVE_SPEED"、"OP_FREQUENCY"、"RESOURCE_AUDIT"）
 * @param severity    严重程度（1~10，越高越严重）
 * @param description 描述信息
 * @param evidence    证据数据（如具体数值、时间戳等）
 * @param timestamp   检测时间戳（毫秒）
 * @author playmore
 */
public record CheatEvent(
        long roleId,
        String detectorName,
        String category,
        int severity,
        String description,
        String evidence,
        long timestamp
) {

    /** 作弊类别常量 */
    public static final String CAT_OP_FREQUENCY = "OP_FREQUENCY";
    public static final String CAT_MOVE_SPEED = "MOVE_SPEED";
    public static final String CAT_RESOURCE_AUDIT = "RESOURCE_AUDIT";
    public static final String CAT_SEQUENCE_ANOMALY = "SEQUENCE_ANOMALY";
    public static final String CAT_PROTOCOL_VIOLATION = "PROTOCOL_VIOLATION";

    /**
     * 便捷构造：自动填充时间戳。
     */
    public static CheatEvent of(long roleId, String detectorName, String category,
                                int severity, String description, String evidence) {
        return new CheatEvent(roleId, detectorName, category, severity, description, evidence, System.currentTimeMillis());
    }
}
