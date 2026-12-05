// ⚠️ 自动生成代码 — 禁止手动修改！
// 生成器: ProtocolIdCodeGenerator
// 数据源: codegen/protocol-segments.yml + codegen/protocol-id-registry.yml
// 产物：Cmd 常量 + CMD_MESSAGE 映射 + RQ_TO_RS 配对（client 受众段）
// 消费方：h5-client/src/net/cmd.ts（re-export 后全客户端可用）

export const Cmd = {
  // login 段
  BEGIN_GAME_RQ: 1101,
  BEGIN_GAME_RS: 1102,
  ROLE_LOGIN_RQ: 1103,
  ROLE_LOGIN_RS: 1104,
  // chat 段
  CHAT_SEND_RQ: 6001,
  CHAT_SEND_RS: 6002,
  CHAT_HISTORY_RQ: 6003,
  CHAT_HISTORY_RS: 6004,
  CHAT_SESSION_LIST_RQ: 6005,
  CHAT_SESSION_LIST_RS: 6006,
  CHAT_READ_RQ: 6007,
  CHAT_READ_RS: 6008,
  CHAT_BLOCK_RQ: 6011,
  CHAT_BLOCK_RS: 6012,
  CHAT_BLOCK_LIST_RQ: 6013,
  CHAT_BLOCK_LIST_RS: 6014,
  // chat_ntf 段
  BATCH_CHAT_MSG_NTF: 6302,
  CHAT_MUTE_NTF: 6304,
  CHAT_MSG_NTF: 6306,
  CHAT_HINT_NTF: 6308,
} as const

/** cmdId → proto 消息全名（protobufjs lookup 用） */
export const CMD_MESSAGE: Record<number, string> = {
  [Cmd.BEGIN_GAME_RQ]: 'playmore.login.BeginGameRq',
  [Cmd.BEGIN_GAME_RS]: 'playmore.login.BeginGameRs',
  [Cmd.ROLE_LOGIN_RQ]: 'playmore.login.RoleLoginRq',
  [Cmd.ROLE_LOGIN_RS]: 'playmore.login.RoleLoginRs',
  [Cmd.CHAT_SEND_RQ]: 'playmore.chat.client.ChatSendRq',
  [Cmd.CHAT_SEND_RS]: 'playmore.chat.client.ChatSendRs',
  [Cmd.CHAT_HISTORY_RQ]: 'playmore.chat.client.ChatHistoryRq',
  [Cmd.CHAT_HISTORY_RS]: 'playmore.chat.client.ChatHistoryRs',
  [Cmd.CHAT_SESSION_LIST_RQ]: 'playmore.chat.client.ChatSessionListRq',
  [Cmd.CHAT_SESSION_LIST_RS]: 'playmore.chat.client.ChatSessionListRs',
  [Cmd.CHAT_READ_RQ]: 'playmore.chat.client.ChatReadRq',
  [Cmd.CHAT_READ_RS]: 'playmore.chat.client.ChatReadRs',
  [Cmd.CHAT_BLOCK_RQ]: 'playmore.chat.client.ChatBlockRq',
  [Cmd.CHAT_BLOCK_RS]: 'playmore.chat.client.ChatBlockRs',
  [Cmd.CHAT_BLOCK_LIST_RQ]: 'playmore.chat.client.ChatBlockListRq',
  [Cmd.CHAT_BLOCK_LIST_RS]: 'playmore.chat.client.ChatBlockListRs',
  [Cmd.BATCH_CHAT_MSG_NTF]: 'playmore.chat.client.BatchChatMsgNtf',
  [Cmd.CHAT_MUTE_NTF]: 'playmore.chat.client.ChatMuteNtf',
  [Cmd.CHAT_MSG_NTF]: 'playmore.chat.client.ChatMsgNtf',
  [Cmd.CHAT_HINT_NTF]: 'playmore.chat.client.ChatHintNtf',
}

/** Rq → Rs cmdId 配对（请求-响应往返统计用） */
export const RQ_TO_RS: Record<number, number> = {
  [Cmd.BEGIN_GAME_RQ]: Cmd.BEGIN_GAME_RS,
  [Cmd.ROLE_LOGIN_RQ]: Cmd.ROLE_LOGIN_RS,
  [Cmd.CHAT_SEND_RQ]: Cmd.CHAT_SEND_RS,
  [Cmd.CHAT_HISTORY_RQ]: Cmd.CHAT_HISTORY_RS,
  [Cmd.CHAT_SESSION_LIST_RQ]: Cmd.CHAT_SESSION_LIST_RS,
  [Cmd.CHAT_READ_RQ]: Cmd.CHAT_READ_RS,
  [Cmd.CHAT_BLOCK_RQ]: Cmd.CHAT_BLOCK_RS,
  [Cmd.CHAT_BLOCK_LIST_RQ]: Cmd.CHAT_BLOCK_LIST_RS,
}
