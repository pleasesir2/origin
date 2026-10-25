package org.playmore.api.security.detector;

import org.playmore.api.security.CheatDetector;
import org.playmore.api.security.CheatEvent;
import org.playmore.common.config.AppConfig;

/**
 * 移动速度检测器 —— 检测玩家/Entity 的移动速度是否超过服务端权威值。
 * <p>
 * <b>检测逻辑</b>：
 * <ul>
 *   <li>服务端计算 Entity 在两次位置更新之间的实际距离</li>
 *   <li>对比 Entity 的配置最大速度 × 时间间隔 × 容差系数</li>
 *   <li>超过则触发告警</li>
 * </ul>
 * <p>
 * <b>使用方式</b>：
 * <pre>{@code
 * // 在 MoveComponent.tick() 或位置更新时调用
 * MoveSpeedDetector.MoveContext ctx = new MoveSpeedDetector.MoveContext(
 *     lastX, lastY, curX, curY, deltaTimeMs, maxSpeed);
 * CheatEvent event = detector.check(DetectContext.of(roleId, cmdId, ctx));
 * }</pre>
 * <p>
 * <b>配置</b>：
 * <ul>
 *   <li>{@code security.move-speed.tolerance}：容差系数（默认 1.5，允许 50% 误差）</li>
 *   <li>{@code security.move-speed.min-distance}：最小检测距离（默认 100，低于此不检测）</li>
 *   <li>{@code security.move-speed.severity}：触发时的严重程度（默认 7）</li>
 * </ul>
 *
 * @author playmore
 */
public final class MoveSpeedDetector implements CheatDetector {

    private final double tolerance;
    private final double minDistance;
    private final int severity;

    public MoveSpeedDetector() {
        this.tolerance = AppConfig.getDouble("security.move-speed.tolerance", 1.5);
        this.minDistance = AppConfig.getDouble("security.move-speed.min-distance", 100.0);
        this.severity = AppConfig.getInt("security.move-speed.severity", 7);
    }

    @Override
    public String name() {
        return "MoveSpeedDetector";
    }

    @Override
    public CheatEvent check(DetectContext context) {
        if (!(context.extra() instanceof MoveContext move)) {
            return null;
        }

        // 计算实际移动距离
        double dx = move.curX - move.lastX;
        double dy = move.curY - move.lastY;
        double actualDistance = Math.sqrt(dx * dx + dy * dy);

        // 距离太短不检测（避免浮点误差）
        if (actualDistance < minDistance) {
            return null;
        }

        // 计算允许的最大距离 = 最大速度 × 时间 × 容差
        double deltaTimeSec = move.deltaTimeMs / 1000.0;
        if (deltaTimeSec <= 0) {
            return null;
        }
        double maxAllowedDistance = move.maxSpeed * deltaTimeSec * tolerance;

        if (actualDistance > maxAllowedDistance) {
            double actualSpeed = actualDistance / deltaTimeSec;
            return CheatEvent.of(
                    context.roleId(),
                    name(),
                    CheatEvent.CAT_MOVE_SPEED,
                    severity,
                    String.format("移动速度异常: actual=%.1f, max=%.1f, tolerance=%.1f",
                            actualSpeed, move.maxSpeed, tolerance),
                    String.format("from=(%d,%d),to=(%d,%d),dist=%.1f,maxDist=%.1f,dt=%dms",
                            move.lastX, move.lastY, move.curX, move.curY,
                            actualDistance, maxAllowedDistance, move.deltaTimeMs)
            );
        }
        return null;
    }

    @Override
    public boolean isEnabled() {
        return AppConfig.getBoolean("security.move-speed.enabled", true);
    }

    /**
     * 移动检测上下文。
     *
     * @param lastX       上次位置 X
     * @param lastY       上次位置 Y
     * @param curX        当前位置 X
     * @param curY        当前位置 Y
     * @param deltaTimeMs 两次位置更新的时间间隔（毫秒）
     * @param maxSpeed    配置的最大速度（单位/秒）
     */
    public record MoveContext(int lastX, int lastY, int curX, int curY, long deltaTimeMs, double maxSpeed) {
    }
}
