// ⚠️ 自动生成代码 — 禁止手动修改！
// 生成器: ProtocolIdCodeGenerator
// 数据源: codegen/protocol-segments.yml + codegen/protocol-id-registry.yml

package org.playmore.common.login;

/**
 * 登录流程命令 ID 常量（cmdId）。
 * 历史兼容：网关 {@code VertxWebSocketServer.getBeginGameRsCmd()} 返回 {@link #BEGIN_GAME_RS}（1102），
 * 回包时网关据此把 roleId 绑定到连接。
 * <p>
 * <b>编号段</b>：请求自 1101 起追加（RQ 奇数，RS = RQ + 1；上界开放）。
 * <p>
 * <b>常量名</b>由 proto message 名推导（{@code BeginGameRq} → {@code BEGIN_GAME_RQ}）：
 * 新增协议只需在 proto 里加 message，再跑 {@code generate.bat}，无需人肉挑号。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public final class LoginCmd {

    private LoginCmd() {
    }

    /** 开始游戏请求（客户端 → Gateway → Game.LoginActor） —— {@code playmore.login.BeginGameRq} */
    public static final int BEGIN_GAME_RQ = 1101;
    /** 开始游戏响应（Game → Gateway → 客户端） —— {@code playmore.login.BeginGameRs} */
    public static final int BEGIN_GAME_RS = 1102;

    /** 角色登录请求（确认 PlayerActor 在线并触发登录后逻辑） —— {@code playmore.login.RoleLoginRq} */
    public static final int ROLE_LOGIN_RQ = 1103;
    /** 角色登录响应 —— {@code playmore.login.RoleLoginRs} */
    public static final int ROLE_LOGIN_RS = 1104;
}
