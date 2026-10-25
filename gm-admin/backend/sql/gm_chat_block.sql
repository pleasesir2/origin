-- 私聊黑名单 GM 管理菜单（docs/refactor/45 §9.3；在已有 RuoYi 库上执行）
-- 挂在「运维」目录（2100）下；无新表（数据在 chat 服 Mongo chat_block 集合，不经 RuoYi 库）

-- 页面菜单 + 四个按钮权限（查询 / 拉黑 / 解除 / 清空）
INSERT INTO sys_menu VALUES('2106', '私聊黑名单', '2100', '3', 'chatBlock', 'gm/chatBlock/index', '', '', 1, 0, 'C', '0', '0', 'gm:chatBlock:list', 'peoples', 'admin', sysdate(), '', NULL, '私聊黑名单管理菜单');
INSERT INTO sys_menu VALUES('2107', '黑名单查询', '2106', '1', '', '', '', '', 1, 0, 'F', '0', '0', 'gm:chatBlock:list', '#', 'admin', sysdate(), '', NULL, '');
INSERT INTO sys_menu VALUES('2108', '黑名单拉黑', '2106', '2', '', '', '', '', 1, 0, 'F', '0', '0', 'gm:chatBlock:add', '#', 'admin', sysdate(), '', NULL, '');
INSERT INTO sys_menu VALUES('2109', '黑名单解除', '2106', '3', '', '', '', '', 1, 0, 'F', '0', '0', 'gm:chatBlock:remove', '#', 'admin', sysdate(), '', NULL, '');
INSERT INTO sys_menu VALUES('2110', '黑名单清空', '2106', '4', '', '', '', '', 1, 0, 'F', '0', '0', 'gm:chatBlock:clear', '#', 'admin', sysdate(), '', NULL, '');

-- 超级管理员角色授权（role_id=1）
INSERT INTO sys_role_menu VALUES ('1', '2106');
INSERT INTO sys_role_menu VALUES ('1', '2107');
INSERT INTO sys_role_menu VALUES ('1', '2108');
INSERT INTO sys_role_menu VALUES ('1', '2109');
INSERT INTO sys_role_menu VALUES ('1', '2110');
