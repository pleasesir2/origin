// ⚠️ 自动生成代码 — 禁止手动修改！
// 生成器: ProtocolIdCodeGenerator
// 数据源: codegen/protocol-segments.yml + codegen/protocol-id-registry.yml

package org.playmore.common.groovy;

/**
 * Groovy 远程脚本执行命令 ID 常量（cmdId）。
 * 编号段：9001~9100。
 * <p>
 * <b>编号段</b>：请求 9001~9100（RQ 奇数，RS = RQ + 1）。
 * <p>
 * <b>常量名</b>由 proto message 名推导（{@code BeginGameRq} → {@code BEGIN_GAME_RQ}）：
 * 新增协议只需在 proto 里加 message，再跑 {@code generate.bat}，无需人肉挑号。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public final class GroovyCmd {

    private GroovyCmd() {
    }

    /** 远程执行 Groovy 脚本请求（cmdId = GroovyCmd.GROOVY_EXECUTE_RQ） —— {@code playmore.framework.GroovyExecuteRq} */
    public static final int GROOVY_EXECUTE_RQ = 9001;
    /** 远程执行 Groovy 脚本响应 —— {@code playmore.framework.GroovyExecuteRs} */
    public static final int GROOVY_EXECUTE_RS = 9002;
}
