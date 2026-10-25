# 改造记录：GM Java 热更平台

> 对应需求：`docs/requirements/gm-java-hotfix-platform.md`
> 状态：✅ 阶段 1–7 已落地（可 curl / GM 页面联调）

---

## 目标

在 gm-admin 上传改过的 `.java`，经 account 编排，一键热更到 game / chat / gateway / account 任意（或全部）节点，无需重启。

## 架构摘要

```
gm-admin → HMAC → account HotfixRoutes
  → HotfixService（选编译节点 → dry_run 预检 → fan-out Apply → Mongo 入库）
  → RpcHotfixService → HotfixActor(WORKER) → HotfixEngine
       ├ ClassLoaderJavaCompiler（Arthas mc 式）
       ├ HotfixTransformerRegistry（retransform 登记表，可撤销）
       └ HotfixSubClassWrapper（结构变更降级，不可撤销）
```

对账：`HotfixReconciler`（etcd watch + 60s 定时）保证重启/扩容自动补齐；基线漂移 → `PENDING_CONFIRM`。

## 关键改动

| 模块 | 内容 |
|---|---|
| `hotfix/` | `HotfixEngine` / `HotfixTransformerRegistry` / `ClassLoaderFileManager` / `BuildInfo` / `ClassFingerprint`；`InMemoryJavaCompiler` 多源码 + ClassLoader FileManager |
| `common/` | `playmore.rpc` 增 `RpcHotfixService`；DSL 支持 `enum`；etcd 注册 `tag.build`；`TimerDefine.HotfixReconcile`；`dispatch=none` 不再生成占位 `*ServiceImpl`（手写 `api/.../RpcHotfixServiceImpl`） |
| `api/` | `HotfixEvent` / `HotfixActor` / `RpcHotfixServiceImpl` / `HotfixComponent` / `HotfixMetric` |
| `account/` | `HotfixService` / `Repository` / `Reconciler` / `Routes` / 两阶段重放组件 |
| `gm-admin/` | `GmHotfixController` + MySQL 三表 + 菜单 SQL + `views/gm/hotfix/index.vue` |
| 各服务 | shade MANIFEST 写 `Git-Commit`/`Build-Time`；chat/gateway `hotfix.enabled=true` |

## 验证

- `generate.bat` + 根目录 `mvn package -DskipTests` 通过
- game fat jar MANIFEST 含 `Git-Commit` / `Build-Time`
- 使用前：RuoYi 库执行 `gm-admin/backend/sql/gm_hotfix.sql`，admin 重新登录

## 已知限制（见需求 §11）

- 子类降级补丁不可一键撤销（需重启回退）
- account 多节点时 HTTP 只打到一台，自身热更仅对该台生效（后续可为 account 开 gRPC Provider）
- 运行前提：JDK + `-Djdk.attach.allowAttachSelf=true`
