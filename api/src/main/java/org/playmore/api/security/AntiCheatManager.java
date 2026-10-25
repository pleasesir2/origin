package org.playmore.api.security;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.config.AppConfig;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 反外挂管理器 —— 统一管理所有 {@link CheatDetector}，协调检测与处置。
 * <p>
 * <b>⚠️ 暂未接入</b>：当前为框架预留，尚无具体 {@link CheatDetector} 实现类。
 * 配置默认 {@code security.anti-cheat.enabled=false}，待业务逻辑稳定后再接入。
 * <p>
 * <b>三层防护体系</b>：
 * <ol>
 *   <li><b>协议安全</b>：消息频率限制、消息序号校验、消息大小限制</li>
 *   <li><b>行为检测</b>：操作频率异常、移动速度校验、资源变更合法性</li>
 *   <li><b>数值校验</b>：战斗结果服务端计算、资源产出服务端权威、关键数值变更日志</li>
 * </ol>
 * <p>
 * <b>处置策略</b>：根据 {@link CheatEvent#severity()} 分级处置：
 * <ul>
 *   <li>1~3：{@link CheatAction#LOG_ONLY}（仅记录，观察期）</li>
 *   <li>4~5：{@link CheatAction#WARN}（警告玩家）</li>
 *   <li>6~7：{@link CheatAction#REJECT}（拒绝操作）</li>
 *   <li>8~9：{@link CheatAction#DISCONNECT}（断开连接）</li>
 *   <li>10：{@link CheatAction#BAN}（封号，需人工确认）</li>
 * </ul>
 * <p>
 * <b>线程安全</b>：检测器列表使用 CopyOnWriteArrayList，注册在启动阶段完成；
 * {@link #detect} 方法在 PlayerActor 单线程中调用，无竞争。
 *
 * @author playmore
 * @deprecated 框架预留，暂未接入。待业务逻辑稳定后启用。
 */
@Deprecated(since = "P3-PLACEHOLDER", forRemoval = false)
public final class AntiCheatManager {

    private static final Logger log = LogManager.getLogger(AntiCheatManager.class);

    private static volatile AntiCheatManager INSTANCE;

    /** 已注册的检测器列表。 */
    private final List<CheatDetector> detectors = new CopyOnWriteArrayList<>();

    /** 是否全局启用反外挂。 */
    private final boolean enabled;

    public AntiCheatManager() {
        this.enabled = AppConfig.getBoolean("security.anti-cheat.enabled", false);
    }

    public static AntiCheatManager getInstance() {
        return INSTANCE;
    }

    public static void setInstance(AntiCheatManager instance) {
        INSTANCE = instance;
    }

    /**
     * 注册检测器。
     * <p>
     * 在启动阶段调用，运行时不应频繁注册/注销。
     */
    public void registerDetector(CheatDetector detector) {
        detectors.add(detector);
        log.info("注册作弊检测器: {}", detector.name());
    }

    /**
     * 执行所有检测器。
     * <p>
     * 在业务操作的关键节点调用。遇到第一个检测到异常的检测器即停止（短路）。
     *
     * @param context 检测上下文
     * @return 处置动作；null 表示正常通过
     */
    public CheatAction detect(CheatDetector.DetectContext context) {
        if (!enabled) {
            return null;
        }

        for (CheatDetector detector : detectors) {
            if (!detector.isEnabled()) {
                continue;
            }
            try {
                CheatEvent event = detector.check(context);
                if (event != null) {
                    return handleCheatEvent(event);
                }
            } catch (Exception e) {
                log.warn("检测器执行异常: detector={}, roleId={}, error={}",
                        detector.name(), context.roleId(), e.getMessage());
            }
        }
        return null;
    }

    /**
     * 处理作弊事件：根据严重程度决定处置策略。
     */
    private CheatAction handleCheatEvent(CheatEvent event) {
        // 记录日志（所有级别都记录）
        log.warn("[反外挂] 检测到异常: roleId={}, category={}, severity={}, desc={}, evidence={}",
                event.roleId(), event.category(), event.severity(),
                event.description(), event.evidence());

        // 根据严重程度决定处置策略
        CheatAction action = resolveAction(event.severity());

        // TODO: 发送到审计系统 / 告警系统
        // TODO: 累计计数，达到阈值升级处置

        return action;
    }

    /**
     * 根据严重程度解析处置策略。
     */
    private CheatAction resolveAction(int severity) {
        if (severity <= 3) return CheatAction.LOG_ONLY;
        if (severity <= 5) return CheatAction.WARN;
        if (severity <= 7) return CheatAction.REJECT;
        if (severity <= 9) return CheatAction.DISCONNECT;
        return CheatAction.BAN;
    }

    /**
     * 是否启用。
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * 已注册的检测器数量。
     */
    public int detectorCount() {
        return detectors.size();
    }
}
