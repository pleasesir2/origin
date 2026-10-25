-- GM Java 热更平台：元数据表 + 菜单权限（在已有 RuoYi 库上执行）

-- ----------------------------
-- 补丁主表
-- ----------------------------
DROP TABLE IF EXISTS gm_hotfix_apply_log;
DROP TABLE IF EXISTS gm_hotfix_class;
DROP TABLE IF EXISTS gm_hotfix_patch;

CREATE TABLE gm_hotfix_patch (
  id              BIGINT          NOT NULL AUTO_INCREMENT    COMMENT '主键',
  patch_id        VARCHAR(64)     NOT NULL                   COMMENT '补丁 ID',
  title           VARCHAR(200)    DEFAULT ''                 COMMENT '标题',
  server_type     VARCHAR(32)     NOT NULL                   COMMENT '目标服务类型',
  status          VARCHAR(32)     NOT NULL                   COMMENT '状态',
  class_count     INT             DEFAULT 0                  COMMENT '类数量',
  build_id        VARCHAR(128)    DEFAULT ''                 COMMENT '编译节点 build 指纹',
  baseline_ok     CHAR(1)         DEFAULT '1'                COMMENT '基线是否一致',
  create_by       VARCHAR(64)     DEFAULT ''                 COMMENT '创建者',
  create_time     DATETIME                                   COMMENT '创建时间',
  confirm_by      VARCHAR(64)     DEFAULT ''                 COMMENT '确认人',
  confirm_time    DATETIME                                   COMMENT '确认时间',
  revert_by       VARCHAR(64)     DEFAULT ''                 COMMENT '撤销人',
  revert_time     DATETIME                                   COMMENT '撤销时间',
  remark          VARCHAR(500)    DEFAULT ''                 COMMENT '备注',
  PRIMARY KEY (id),
  UNIQUE KEY uk_patch_id (patch_id)
) ENGINE=InnoDB COMMENT='GM 热更补丁主表';

CREATE TABLE gm_hotfix_class (
  id                BIGINT          NOT NULL AUTO_INCREMENT    COMMENT '主键',
  patch_id          VARCHAR(64)     NOT NULL                   COMMENT '补丁 ID',
  fqcn              VARCHAR(512)    NOT NULL                   COMMENT '全限定类名',
  source            MEDIUMTEXT                                 COMMENT '源码',
  file_name         VARCHAR(256)    DEFAULT ''                 COMMENT '原始文件名',
  baseline_sha256   VARCHAR(64)     DEFAULT ''                 COMMENT '基线指纹',
  apply_mode        VARCHAR(32)     DEFAULT ''                 COMMENT '生效模式',
  PRIMARY KEY (id),
  KEY idx_patch_id (patch_id)
) ENGINE=InnoDB COMMENT='GM 热更补丁类明细';

CREATE TABLE gm_hotfix_apply_log (
  id            BIGINT          NOT NULL AUTO_INCREMENT    COMMENT '主键',
  patch_id      VARCHAR(64)     NOT NULL                   COMMENT '补丁 ID',
  server_type   VARCHAR(32)     NOT NULL                   COMMENT '服务类型',
  server_id     INT             DEFAULT 0                  COMMENT '节点 serverId',
  build_id      VARCHAR(128)    DEFAULT ''                 COMMENT '节点 build 指纹',
  result        VARCHAR(32)     NOT NULL                   COMMENT '结果 SUCCESS/FAIL',
  message       TEXT                                       COMMENT '详情',
  apply_time    DATETIME                                   COMMENT '应用时间',
  operator      VARCHAR(64)     DEFAULT ''                 COMMENT '操作人',
  PRIMARY KEY (id),
  KEY idx_patch_id (patch_id)
) ENGINE=InnoDB COMMENT='GM 热更应用日志';

-- ----------------------------
-- 菜单：运维目录 + Java热更 + Groovy脚本 + 按钮权限
-- ----------------------------
INSERT INTO sys_menu VALUES('2100', '运维', '0', '5', 'ops', NULL, '', '', 1, 0, 'M', '0', '0', '', 'tool', 'admin', sysdate(), '', NULL, '运维目录');
INSERT INTO sys_menu VALUES('2101', 'Java热更', '2100', '1', 'hotfix', 'gm/hotfix/index', '', '', 1, 0, 'C', '0', '0', 'gm:hotfix:list', 'code', 'admin', sysdate(), '', NULL, 'Java热更菜单');
INSERT INTO sys_menu VALUES('2102', 'Groovy脚本', '2100', '2', 'groovy', 'gm/groovy/index', '', '', 1, 0, 'C', '0', '0', 'gm:groovy:execute', 'edit', 'admin', sysdate(), '', NULL, 'Groovy脚本菜单');
INSERT INTO sys_menu VALUES('2102', 'Groovy脚本', '2100', '2', 'groovy', 'gm/groovy/index', '', '', 1, 0, 'C', '0', '0', 'gm:groovy:execute', 'edit', 'admin', sysdate(), '', NULL, 'Groovy脚本菜单');
INSERT INTO sys_menu VALUES('2103', '热更推送', '2101', '1', '', '', '', '', 1, 0, 'F', '0', '0', 'gm:hotfix:push', '#', 'admin', sysdate(), '', NULL, '');
INSERT INTO sys_menu VALUES('2104', '热更撤销', '2101', '2', '', '', '', '', 1, 0, 'F', '0', '0', 'gm:hotfix:revert', '#', 'admin', sysdate(), '', NULL, '');
INSERT INTO sys_menu VALUES('2105', '热更查询', '2101', '3', '', '', '', '', 1, 0, 'F', '0', '0', 'gm:hotfix:list', '#', 'admin', sysdate(), '', NULL, '');

INSERT INTO sys_role_menu VALUES ('1', '2100');
INSERT INTO sys_role_menu VALUES ('1', '2101');
INSERT INTO sys_role_menu VALUES ('1', '2102');
INSERT INTO sys_role_menu VALUES ('1', '2102');
INSERT INTO sys_role_menu VALUES ('1', '2103');
INSERT INTO sys_role_menu VALUES ('1', '2104');
INSERT INTO sys_role_menu VALUES ('1', '2105');
