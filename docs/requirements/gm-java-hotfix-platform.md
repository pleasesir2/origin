# 需求文档：GM Java 热更平台 —— 上传 .java 一键热更到各服务

> 状态：✅ 阶段 1–7 已实施（见 `docs/refactor/39-gm-java-hotfix-platform.md`）
> 定位：需求/设计文档（非改造日志）

---

## 1. 背景与需求

目标：**在 gm-admin 增加一个页面，运维/开发上传改过的 `.java` 源文件，即可把补丁热更到
game / chat / gateway / account 任意服务的任意（或全部）节点，无需重启进程。**

链路要求：

- 页面上传 `.java` → 编译成 `.class` → 调 account 接口 → account 分发到目标服务 → 目标服务执行热替换。
- 目标选 account 时，account 直接对自身热更（不走 RPC）。
- 高扩展性：新增服务类型、新增补丁、节点扩容都不应回到本模块改架构。
- 性能优秀：编译不重复、生效不停顿、不占 EventLoop。

### 1.1 已确认的设计决策

| 决策项 | 结论 |
|---|---|
| 编译位置 | 目标类型内选一台节点**进程内编译一次**，字节码 fan-out 到该类型全部节点（Arthas `mc` 原理） |
| 传输通道 | `playmore.rpc` 新增 `RpcHotfixService`，走既有代码生成 |
| 补丁持久化 | 元数据落 gm-admin MySQL（列表/审计），补丁内容落 account MongoDB（重放数据源） |
| 重放形态 | 仓库存**源码**，节点补齐时在本地重新编译再 apply |
| 失效判定 | L1 build 指纹（节点级）+ L2 类级原始字节码指纹（补丁级） |
| 新版本上线 | 补丁绑定版本指纹，指纹变化的补丁标记「待确认」，不自动重放，需 GM 人工确认 |
| fan-out 版本守卫 | Apply 前逐节点校验 build 指纹，不一致的节点**拒绝**并在结果中明确列出 |
| 提交粒度 | 多文件一次原子提交（互相依赖的类必须一起编译） |
| 目标服务 | game / chat / gateway / account 全覆盖 |
| build 指纹来源 | `git-commit-id-maven-plugin` 写入 `MANIFEST.MF` |
| 上传形态 | 拖拽/选择多个 `.java` 文件，列表展示待提交清单，可单个移除 |
| 发布流程 | 先单节点灰度验证 → 一键全量；已生效补丁可一键撤销 |

---

## 2. 现状分析（关键事实）

**热替换引擎已经存在且四服务全部依赖。** `hotfix` 模块（artifactId 是 `hotswap`，注意目录名与
artifactId 不一致）已被 `game/pom.xml`、`chat/pom.xml`、`gateway/pom.xml`、`account/pom.xml`
全部引入。`ServerBootstrap.loadHotfixAgent()`（`api/.../server/ServerBootstrap.java:293`）
通过反射调 `AgentBootstrap.ensureAgentLoaded()`，用 Attach API 自挂载 Agent，
受 `hotfix.enabled` 开关控制。当前 game / account 为 `true`，chat / gateway 为 `false`。

**已具备的能力：**

- `InMemoryJavaCompiler.compile(fqcn, source)`：进程内 `javax.tools.JavaCompiler` 内存编译，
  `-proc:none` 关闭注解处理（避免误触发 `SubscribeCodegenProcessor`），classpath 取
  `System.getProperty("java.class.path")`。
- `HotfixClassWrapper.applyUnit()`：批量 `Instrumentation.redefineClasses` →
  结构变更失败自动降级 → `HotfixSubClassWrapper.hotfixFromBytes` 用 Javassist 派生
  `X$$$SUBCLASS` 子类 → `HotfixServiceReplacer.replaceService` 换实例并动态注册新增的
  `@ExternalSubscribe` 方法。这条降级链是本项目的核心资产。
- `suspension-agent/.../VirtualThreadTransformer` 已经在用 `addTransformer(t, true)` +
  `retransformClasses` 插桩 `java.lang.VirtualThread`，说明 retransform 路径在本项目是通的。

**现存的唯一触发方式不适合接 GM 页面：** `HotfixClassWrapper.launch()` 起了一个
`HotswapThreadPool` 单线程调度器，每 `check.class.interval`（默认 10s）扫描 jar 同级
`hotfix/` 目录。这条路径是 private 的、有延迟、无同步反馈、无审计、无版本校验。
（本方案落地后该路径已整体删除，见 §4.3。）

**传输与转发的模板是现成的**（Groovy 远程执行链路，可平移）：

```
GmGroovyController(HMAC 签名) → account /groovy/execute
  → GroovyRoutes(开关 + CIDR 白名单 + HMAC 验签 + 时间戳窗口)
  → GroovyScriptService(RpcRoutes.direct/any/all + RpcFanOut 逐节点聚合)
  → RpcGroovyServiceProvider(Provider 端实现，返回未完成 Future，代理自动回包)
  → VertxUtil.futureRequestEvent(GroovyEvent.XXX) → DoGroovyActor
```

**其他关键事实：**

- RPC 定义的唯一真相源是 `common/src/main/resources/playmore.rpc`（DSL），
  由根目录 `generate.bat` 生成 `transport.proto` 与 `*Service.java` / `*ProviderImpl.java` / `transport.conf`。
- account 是纯 Consumer：`account/src/main/resources/transport.conf` 中 `providers = []`，
  不暴露 gRPC Server 端口。
- gateway **不是** `RpcGroovyService` 的 Provider，要覆盖 gateway 必须新增 Provider 声明。
- account 的 HTTP 路由由 `AccountHttpActor` 用 ClassGraph 自动扫描
  `org.playmore.account.verticle.http.handler` 包下的 `RouteRegistrar` 实现类，
  **新增路由文件即自动挂载，无需改注册列表**。
- `ServiceMetadataKeys.tag(key)` 提供了 etcd 服务注册的任意 metadata 通道，可挂 build 指纹。
- 项目当前**没有任何 build 指纹机制**：无 git-commit-id 插件，shade 的 `ManifestResourceTransformer`
  只写了 `mainClass`。本需求需新建。
- gm-admin 是 RuoYi-Vue3，已有 `GmGroovyController` + `src/views/gm/groovy/index.vue` 可作模板。

---

## 3. 方案对比与选型记录

### 3.1 编译位置

| 方案 | 结论 | 理由 |
|---|---|---|
| gm-admin 后端编译 | ❌ 否决 | gm-admin 的 classpath 里根本没有 game/chat 的业务类；要编译就得把各服务部署 fat jar 挂载过来并保证 JDK 25 严格对齐，运维负担与漂移风险都高 |
| account 服编译 | ❌ 否决 | 同上，account 的 classpath ≠ game 的 classpath |
| 每个节点各自编译源码 | ⏸ 备选 | 实现最简单，但 N 台机器重复编译（编译是链路里唯一耗时较大的环节）；作为版本不一致时的兜底策略保留 |
| **一台节点编译 + 字节码 fan-out** | ✅ **选定** | classpath 天然正确（Arthas `mc` 同款原理）；编译只发生一次；配合 build 指纹守卫解决版本一致性 |

### 3.2 Arthas `mc` 原理的三点借鉴

`mc` 的内核（`com.taobao.arthas.compiler.DynamicCompiler`）与现有 `InMemoryJavaCompiler` 同源，
但有三处更讲究，全部适用于本需求：

1. **classpath 绑定 ClassLoader，而非 `java.class.path` 字符串。**
   `mc -c <classloader-hash>` 指定用哪个 ClassLoader 的可见性编译，内部靠
   `DynamicJavaFileManager` 重写 `list()` / `inferBinaryName()`，把该 ClassLoader 可见的类
   作为 `StandardLocation.CLASS_PATH` 喂给 javac。
   现有实现用 `java.class.path` 在 fat jar 部署下勉强可用，但**看不见运行期动态生成的类**——
   包括上一次热更派生出的 `$$$SUBCLASS`、Javassist 生成类、Groovy 编译类。
   后果：同一个类连续热更两次、第二次想引用第一次新增的东西会编译失败。
2. **一次编译多个源文件是原生能力。** `addSource()` 多次 → `build()` 返回 `Map<String, byte[]>`，
   互相依赖的类在同一个 `CompilationTask` 里一起解析。正是「多文件原子提交」所需。
3. **`redefine` 与 `retransform` 语义不同，直接决定持久化怎么做。**
   `redefine` 是一次性覆盖，打完即止，且会让已注册的 retransform entry 失效；
   `retransform` 是注册**常驻 `ClassFileTransformer`** + `retransformClasses`，
   补丁在整个 JVM 生命周期内常驻，Arthas 用 `retransform -l` 列出、`-d <id>` 撤销。
   本质是一张「补丁登记表」。

### 3.3 生效机制

| 方案 | 结论 | 理由 |
|---|---|---|
| 沿用纯 `redefineClasses` | ❌ 否决 | 一次性写入，不常驻；对「尚未加载的类」无效；无撤销语义 |
| **`retransform` 登记表 + 子类降级** | ✅ **选定** | 补丁进程内常驻、支持一键撤销、对未加载的类在首次加载时自动生效；结构变更仍走既有子类降级链 |

### 3.4 补丁重放（节点重启 / 扩容后补齐）

| 方案 | 结论 | 理由 |
|---|---|---|
| 节点启动时反向 HTTP 调 account 拉补丁 | ❌ 否决 | 引入 game→account 的反向依赖；各服务要配 account 地址；节点侧要新增 HTTP + HMAC 代码 |
| **account 侧对账循环（reconcile loop）** | ✅ **选定** | 复用与正常推送**完全相同**的 `Compile → Apply` 链路；节点侧零改动、零反向依赖；顺带覆盖 account 自身重启、推送漏发、网络抖动等所有漏推场景 |

---

## 4. 最终设计

### 4.1 总体架构与数据流

```
┌─ gm-admin frontend ─────────────────────────────────────────┐
│  views/gm/hotfix/index.vue                                  │
│  拖拽多个 .java → 补丁列表 → 灰度单节点 → 全量 → 撤销         │
└──────────────────────────┬──────────────────────────────────┘
                           │ /gm/hotfix/*
┌─ gm-admin backend ───────┴──────────────────────────────────┐
│  GmHotfixController  @PreAuthorize + @Log 审计               │
│  MySQL: gm_hotfix_patch / _class / _apply_log（元数据）       │
└──────────────────────────┬──────────────────────────────────┘
                           │ HTTP + HMAC-SHA256
┌─ account ────────────────┴──────────────────────────────────┐
│  HotfixRoutes(/hotfix)  开关 + CIDR + 验签                    │
│  HotfixService          编排：编译一台 → 校验 → fan-out       │
│  HotfixRepository       MongoDB 补丁仓库（源码 + 基线指纹）    │
│  HotfixReconciler       watch etcd 上线 + 定时全量对账        │
│                                                              │
│  目标 = account ──→ 本地 HotfixEngine（进程内直接热更）        │
└──────────────────────────┬──────────────────────────────────┘
                           │ RpcHotfixService (gRPC)
                           │ Compile / Apply / Revert / Query
┌─ game / chat / gateway ──┴──────────────────────────────────┐
│  RpcHotfixServiceProvider (返回 Future 不阻塞 EventLoop)      │
│    → VertxUtil.futureRequestEvent(HotfixEvent.XXX)          │
│      → HotfixActor (WORKER)                                 │
│        → HotfixEngine (hotswap 模块，全局串行锁)              │
│          ├ ClassLoaderJavaCompiler  (Arthas mc 式内存编译)    │
│          ├ HotfixTransformerRegistry (retransform 登记表)     │
│          └ HotfixSubClassWrapper     (结构变更降级，既有)      │
└─────────────────────────────────────────────────────────────┘
```

### 4.2 编译层：Arthas `mc` 式 ClassLoader 内存编译

改造 `hotfix/.../subclass/InMemoryJavaCompiler.java`：

- 签名从 `compile(String fqcn, String source)` 扩展为 `compile(Map<String,String> sources, ClassLoader cl)`，
  多个源文件放进同一个 `CompilationTask`，互相依赖一次解析完成。保留单源码重载做向后兼容。
- 新增 `ClassLoaderFileManager extends ForwardingJavaFileManager`，重写 `list()` 与
  `inferBinaryName()`，把传入 ClassLoader 可见的类暴露为 `StandardLocation.CLASS_PATH`。
  默认 ClassLoader 取 `HotfixEngine` 自身的 ClassLoader（即 fat jar 的 AppClassLoader），
  并叠加 `HotfixTransformerRegistry` 中已生效补丁的字节码与历史 `$$$SUBCLASS`。
- **包资源索引缓存**：`list()` 首次枚举 fat jar 内的包资源较慢，按「包名 → JavaFileObject 列表」
  缓存（Arthas 同款做法），后续编译走缓存。
- 保留 `-proc:none`、`-encoding UTF-8`，新增 `-nowarn`；`DiagnosticCollector` 的诊断信息
  完整回传到 GM 页面（编译失败时开发要看到 javac 的原始报错）。

### 4.3 生效层：retransform 登记表 + 子类降级

新增 `hotfix/.../agent/HotfixTransformerRegistry`：

- 进程内注册**一个**常驻 `ClassFileTransformer`（`inst.addTransformer(t, true)`，只注册一次）。
- 持有 `ConcurrentMap<String internalName, byte[] patched>` 登记表。
- `transform()` 回调：命中登记表返回补丁字节码，否则返回 `null`（JVM 用原始字节码）。
- **Apply**：写入登记表 → `inst.retransformClasses(classes...)`，**所有类一次性批量调用**，
  只触发一次 safepoint。
- **Revert**：从登记表移除 → 再次 `retransformClasses` → transformer 返回 `null` →
  JVM 恢复原始字节码。这就是「一键撤销」。
- **对未加载的类天然生效**：transformer 常驻，类首次加载时也会走 `transform()` 回调。
  这是选 retransform 而非 redefine 的关键收益，也让「补丁早于业务代码装载」成为可能。

`HotfixEngine`（新增，`hotfix/.../api/HotfixEngine.java`）是对外唯一入口，
所有操作在调用线程上执行，由一把 `ReentrantLock` **全局串行锁**互斥：

- 串行的必要性：子类降级路径会改 `ExternalEventManager` 的 consumer map 与
  `BaseVerticle` 的路由注册表，并发执行有数据竞争。
- 不再派发到专用线程：调用方（`HotfixActor` Worker 线程 / 对账虚拟线程 / account HTTP 线程）
  本就阻塞等待结果，多一次线程切换只是白白常驻一个线程。超时只作用于等锁阶段。
- 对外 API：`compile(sources)` / `apply(artifacts, expectBuildId, dryRun)` /
  `revert(patchId)` / `listActive()` / `baselineSha256(fqcn)`。
- 每个类的处理顺序：先试 retransform；抛出结构变更类异常（`UnsupportedOperationException`，
  或 message 含 `attempted to` / `schema` / `add` / `delete` / `hierarchy`）时降级
  `HotfixSubClassWrapper.hotfixFromBytes`；非结构性失败**不降级**，直接报错（沿用现有判定逻辑）。
- 每个类返回 `mode = RETRANSFORM | SUBCLASS | FAILED`，逐类回传给 GM 页面。

`HotfixClassWrapper` 的目录扫描整体删除（连同 `HotswapThreadPool` / `HotfixFilePath` /
`config.properties`）。它绕过 L1/L2 版本守卫（`expectBuildId=null`、基线指纹只记录不拦截），
生成的 `DIR_SCAN_*` 补丁不入 `hotfix_patch` 仓库，既不会被对账重放也不会被清理，
属于 GM 平台看不见的漂移。补丁生效路径唯一化为 GM 上传推送。

### 4.4 版本指纹：L1 build + L2 类级基线

**L1 — build 指纹（节点级，粗粒度）。**
`git-commit-id-maven-plugin` 在构建时把 commit hash + 构建时间写进 `MANIFEST.MF`；
新增 `hotfix/.../version/BuildInfo` 运行时读取，格式 `{commitShort}-{buildTime}`。
节点启动时通过 `ServiceMetadataKeys.tag("build")` 注册到 etcd，account 拉节点列表即可见。
用途：Apply 前的逐节点一致性守卫 + GM 页面展示每台节点跑的版本。

**L2 — 类级原始字节码指纹（补丁级，核心）。**
新增 `hotfix/.../version/ClassFingerprint`：

```java
// 关键性质：ClassLoader 资源读到的是 jar 里的原始文件，
// 不是 JVM 内存中已被 redefine/retransform 过的定义，
// 因此该指纹天然稳定，不会因为这个类先前打过补丁而漂移。
String path = fqcn.replace('.', '/') + ".class";
try (InputStream in = classLoader.getResourceAsStream(path)) { ... sha256 ... }
```

- **提交补丁时**：编译节点为每个 fqcn 记录 `baselineSha256`，随补丁一起入库。
- **Apply 时**：目标节点重算并与请求携带的基线比对，不一致则拒绝该类。
- **对账/重放时**：重算比对，一致则自动补齐；不一致说明新 build 已改动该类
  （大概率修复已合入主干），标记 `PENDING_CONFIRM` 不自动重放，页面高亮提示。

这一层的价值：把人工确认的范围从**整个 build** 收窄到**真正受影响的补丁**。
一次发版改 100 个类，只有涉及到的那几个补丁需要人工看，其余继续自动生效。

### 4.5 传输层：`RpcHotfixService`

在 `common/src/main/resources/playmore.rpc` 追加（随后跑 `generate.bat` 生成产物）：

```
enum HotfixMode { HOTFIX_MODE_UNSPECIFIED = 0; RETRANSFORM = 1; SUBCLASS = 2; FAILED = 3; }

message HotfixSource   { string fqcn = 1; string source = 2; }

message HotfixArtifact {
    string fqcn             = 1;
    bytes  bytecode         = 2;
    string baseline_sha256  = 3;   // 原类在 jar 中的原始字节码指纹
    bool   baseline_missing = 4;   // jar 中不存在该类（新增类）
}

message HotfixClassResult {
    string     fqcn    = 1;
    HotfixMode mode    = 2;
    string     message = 3;
}

message HotfixCompileRequest  { repeated HotfixSource sources = 1;  RpcRouteMeta route_meta = 10; }
message HotfixCompileResponse {
    int32 code = 1; string message = 2;
    string build_id = 3; int32 server_id = 4;
    repeated HotfixArtifact artifacts = 5;
    string diagnostics = 6;        // javac 原始诊断，编译失败时回传页面
}

message HotfixApplyRequest {
    string patch_id = 1;
    string expect_build_id = 2;    // 版本守卫；不一致直接拒绝
    repeated HotfixArtifact artifacts = 3;
    bool dry_run = 4;              // 只校验不生效（全量前预检）
    RpcRouteMeta route_meta = 10;
}
message HotfixApplyResponse {
    int32 code = 1; string message = 2;
    int32 server_id = 3; string build_id = 4;
    repeated HotfixClassResult results = 5;
}

message HotfixRevertRequest { string patch_id = 1; RpcRouteMeta route_meta = 10; }
message HotfixQueryRequest  { RpcRouteMeta route_meta = 10; }
message HotfixQueryResponse {
    int32 code = 1; int32 server_id = 2; string build_id = 3;
    repeated string active_patch_ids = 4;
}

// dispatch = "none"：与 RpcGroovyService 同款，Provider 实现类异步回包
service RpcHotfixService {
    rpc Compile(HotfixCompileRequest) returns (HotfixCompileResponse) { dispatch = "none"; reply = true; }
    rpc Apply(HotfixApplyRequest)     returns (HotfixApplyResponse)   { dispatch = "none"; reply = true; }
    rpc Revert(HotfixRevertRequest)   returns (HotfixApplyResponse)   { dispatch = "none"; reply = true; }
    rpc Query(HotfixQueryRequest)     returns (HotfixQueryResponse)   { dispatch = "none"; reply = true; }
}

provider RpcHotfixGameService    : RpcHotfixService { module = "game";    port = 50051; }
provider RpcHotfixGatewayService : RpcHotfixService { module = "gateway"; port = 50060; }
provider RpcHotfixChatService    : RpcHotfixService { module = "chat";    port = 50070; }
```

account 侧 `transport.conf` 的 `consumers` 追加一项，`providers = ["game", "gateway", "chat"]`，
`timeout = 65000`（编译可能数秒，须大于 Provider 侧 EventBus sendTimeout）。

### 4.6 编排层：account `HotfixService`

编排逻辑（沿用 `GroovyScriptService` 的 `RpcRoutes.direct/any/all` + `RpcFanOut` 模式）：

1. **选编译节点**：`scope=one` 用指定 serverId，`scope=all` 用 `RpcRoutes.any(type)` 选一台。
2. **Compile**：拿到 `artifacts`（字节码 + 逐类基线指纹）与编译节点的 `build_id`。
   编译失败直接返回 `diagnostics` 给页面，流程终止。
3. **预检**：`Apply(dry_run=true)` fan-out 到目标范围，校验各节点 build 指纹与基线指纹。
   任一节点 build 不一致 → 整体拒绝，在结果中明确列出被拒节点及其 build（**verify_reject**）。
4. **Apply**：`RpcFanOut` 并发下发到目标范围，逐节点聚合结果。
5. **入库**：源码 + 基线指纹 + build_id 写 MongoDB；元数据与逐节点结果回传 gm-admin 落 MySQL。

**目标为 account 时**：account 不是 gRPC Provider，直接调进程内 `HotfixEngine`，
跳过 RPC，其余（指纹校验、入库、审计）流程完全一致。

### 4.7 补丁仓库与对账循环

**account `HotfixReconciler`** —— 这是「重启/扩容不回退」的落地机制，也是整个方案扩展性的核心：

- **触发**：watch etcd 服务注册的节点上线事件 + 定时（60s）全量对账。
- **对账**：对每个目标节点调 `Query` 拿到已生效的 `active_patch_ids`，与仓库中
  `status = ACTIVE` 且 `serverType` 匹配的补丁集合做 diff。
- **缺失** → 走与正常推送**完全相同**的 `Compile(源码) → 指纹校验 → Apply(字节码)` 链路补齐。
  仓库存源码而非字节码，所以新 build 上的节点会用新 classpath 重新编译，编不过就明确报
  「补丁已过期」而不是静默打错字节码。
- **多余**（补丁已 REVERTED 但节点上还在） → 调 `Revert` 清除。
- **指纹不一致** → 跳过补齐，把补丁标记为 `PENDING_CONFIRM` 并回写 gm-admin，页面高亮。

这个设计让节点侧完全不需要知道 account 的存在，零反向依赖，且天然覆盖 account 自身重启、
推送漏发、网络抖动等所有漏推场景。

**account 自身的补丁重放**：account 启动完成后读 MongoDB 仓库，本地 `HotfixEngine`
编译并 apply，同样走指纹校验。

**重放时机（两阶段）**：

- retransform 类补丁可以**很早**装载——`ServerBootstrap` Step 2 加载 Agent 之后即可，
  此时 fat jar classpath 已完整。因为 transformer 常驻，补丁对尚未加载的类在首次加载时自动生效，
  等于「业务代码还没跑，补丁已就位」。
- 子类降级类补丁**必须晚装**——依赖 `AppContext` / `ExternalEventManager` 就绪，
  放在 `postStartHook`。

### 4.8 GM 后台

**后端** `GmHotfixController`（照 `GmGroovyController` 的 HMAC 转发模式）：

| 接口 | 权限 | 说明 |
|---|---|---|
| `POST /gm/hotfix/upload` | `gm:hotfix:push` | 接多个 `.java`，解析 fqcn，创建 `DRAFT` 补丁 |
| `POST /gm/hotfix/gray` | `gm:hotfix:push` | 灰度到指定单节点 |
| `POST /gm/hotfix/publish` | `gm:hotfix:push` | 全量发布到该类型所有节点 |
| `POST /gm/hotfix/revert` | `gm:hotfix:revert` | 一键撤销 |
| `GET /gm/hotfix/list` | `gm:hotfix:list` | 补丁列表 + 状态 |
| `GET /gm/hotfix/nodes` | `gm:hotfix:list` | 节点列表 + 各自 build 指纹 + 已生效补丁 |
| `POST /gm/hotfix/confirm` | `gm:hotfix:push` | 对 `PENDING_CONFIRM` 补丁人工确认，更新基线后恢复 `ACTIVE` |

所有写操作加 `@Log(title = "Java热更", businessType = BusinessType.OTHER)` 审计。

**前端** `views/gm/hotfix/index.vue`：

- 上方：目标服务下拉（game/chat/gateway/account）、`el-upload` 拖拽多文件（`accept=".java"`，
  `:auto-upload="false"`），待提交清单表格（fqcn / 文件名 / 大小 / 移除）。
- 中部：节点列表表格（serverId / build 指纹 / 已生效补丁数 / 状态），灰度时从这里选节点。
- 下方：补丁列表（状态标签 DRAFT/GRAY/ACTIVE/PENDING_CONFIRM/REVERTED、涉及类、
  提交人、时间、操作按钮），逐节点结果展开显示 `mode` 与失败原因。
- 编译失败时把 `diagnostics` 原样展示在深色代码块里（复用 groovy 页面的 `.result-view` 样式）。

---

## 5. 数据模型

**MySQL（gm-admin，元数据与审计）**

```sql
gm_hotfix_patch(
  id, patch_id, title, server_type, status, class_count,
  build_id, baseline_ok, create_by, create_time,
  confirm_by, confirm_time, revert_by, revert_time, remark)

gm_hotfix_class(id, patch_id, fqcn, baseline_sha256, apply_mode)

gm_hotfix_apply_log(
  id, patch_id, server_type, server_id, build_id,
  result, message, apply_time, operator)
```

`status`：`DRAFT` → `GRAY` → `ACTIVE` → (`PENDING_CONFIRM`) → `REVERTED`

**MongoDB（account，补丁内容与重放数据源）**

```
hotfix_patch {
  _id: patchId, serverType, status, buildId, contentSha256, createTime,
  sources: [{ fqcn, source }],
  classes: [{ fqcn, baselineSha256 }]
}
```

---

## 6. 关键流程时序

**推送（灰度 → 全量）**

```
上传多个 .java → 解析 fqcn → DRAFT
  → 灰度：Compile(direct serverId) → Apply(direct, dry_run) → Apply(direct) → GRAY
  → 人工验证
  → 全量：build 一致则复用灰度产物，否则重新 Compile(any)
         → Apply(all, dry_run) 预检，任一节点 build 不一致则整体拒绝
         → Apply(all) fan-out → 逐节点结果聚合 → ACTIVE → 入库
  → 此后 Reconciler 保证新上线节点自动补齐
```

**撤销**

```
Revert(all) → 各节点从登记表移除 + retransformClasses 恢复原始字节码
           → REVERTED → Reconciler 停止补齐，并清理仍残留的节点
```

**节点重启/扩容补齐**

```
节点上线注册 etcd → Reconciler 感知(或定时对账命中)
  → Query 该节点 active_patch_ids
  → diff 出缺失补丁 → Compile(direct 该节点, 源码) → 指纹校验
     ├ 一致   → Apply(direct) 补齐
     └ 不一致 → 跳过 + 标记 PENDING_CONFIRM + 回写 gm-admin 高亮
```

---

## 7. 性能设计

- **编译只做一次**：一台节点编译，字节码 fan-out。补丁字节码通常几十 KB，gRPC 传输开销可忽略；
  javac 编译才是数百毫秒到数秒级的大头。
- **不占 EventLoop**：Provider 侧沿用 `RpcGroovyServiceProvider` 的 Future 契约——收到请求立即返回
  未完成 `Future`，异步转发到 `HotfixActor`（WORKER 部署），代理在 Future 完成时回包。
  account 侧业务全在虚拟线程上，`await` 时 park 不占 OS 线程。
- **批量单次 safepoint**：`retransformClasses(classes...)` 一次传入全部类，只触发一次
  stop-the-world safepoint。现有 `applyUnit` 是按文件逐个 redefine，改造后合并。
- **包资源索引缓存**：`ClassLoaderFileManager.list()` 枚举 fat jar 包资源的结果按包名缓存，
  避免每次编译重复扫描整个 jar。
- **fan-out 并发**：`RpcFanOut` 已支持并发调用与逐节点聚合，全量发布耗时 ≈ 最慢单节点耗时。
- **对账循环低频且增量**：60s 一次，`Query` 只返回 patchId 列表（几十字节），
  只有 diff 非空才触发 Compile/Apply。
- **指标**（按 AGENTS.md §2，新增 `api/.../metrics/impl/HotfixMetric implements Metric` 枚举，
  禁止裸字符串）：编译耗时、apply 耗时、retransform/subclass/失败计数、对账补齐次数、
  待确认补丁数。

---

## 8. 安全设计

- **gm-admin 侧**：`@PreAuthorize("@ss.hasPermi('gm:hotfix:*')")` + `@Log` 全量审计。
  新增菜单与权限项 SQL。
- **account 侧**：完整照抄 `GroovyRoutes` 的中间件——配置自洽性检查（`configError` 非空一律 503）、
  功能开关（默认关闭）、来源 CIDR 白名单、HMAC-SHA256 签名 + ±5 分钟时间戳窗口。
  使用**独立**的 `hotfix.remote.secret` 与独立开关，不与 groovy 共用。
  同样**不信任** `X-Forwarded-For`，只用 TCP 层对端地址。
- **包名白名单**：只允许热更 `org.playmore.**`，显式拒绝 `java.*` / `javax.*` / `jdk.*` / `sun.*`。
  JVM 本身也会拒绝，提前拦截是为了给出清晰错误而不是晦涩的 JVM 异常。
- **体积限制**：单文件源码大小上限、单次提交文件数上限。
- **内容校验**：补丁内容入库前算 `contentSha256`，重放时校验，防止仓库被篡改。

---

## 9. 改动清单

### hotfix 模块（`hotfix/`，artifactId `hotswap`）

| 文件 | 动作 |
|---|---|
| `subclass/InMemoryJavaCompiler.java` | 改造：多源码一次编译 + ClassLoader-based FileManager + 包资源缓存 |
| `api/HotfixEngine.java` | 新增：对外唯一入口，全局串行锁，compile/apply/revert/list/baseline |
| `agent/HotfixTransformerRegistry.java` | 新增：常驻 transformer + 补丁登记表 + 批量 retransform + 撤销 |
| `version/ClassFingerprint.java` | 新增：类级原始字节码 SHA-256（从 ClassLoader 资源读） |
| `version/BuildInfo.java` | 新增：读 `MANIFEST.MF` 的 commit / 构建时间 |
| `agent/HotfixAgent.java` | 改造：只持有 `Instrumentation`，不再启动目录扫描 |
| `agent/HotfixClassWrapper.java` | 删除：目录扫描路径整体下线 |
| `agent/HotfixFilePath.java` | 删除：仅用于定位目录扫描的投放目录 |
| `thread/HotswapThreadPool.java` | 删除：串行改由 `HotfixEngine` 的 `ReentrantLock` 承担 |
| `resources/config.properties` | 删除：只有 `check.class.interval` 一项 |

### common 模块

| 文件 | 动作 |
|---|---|
| `src/main/resources/playmore.rpc` | 新增 message / enum / `RpcHotfixService` / 3 个 provider |
| 生成产物 | 跑 `generate.bat` 产出 `transport.proto` 与 `RpcHotfixService*.java` |

### api 模块

| 文件 | 动作 |
|---|---|
| `verticle/eventbus/event/impl/EventBusEntry.java` | 新增 `HOTFIX_INTERNAL_EVENT` |
| `verticle/eventbus/event/impl/HotfixEvent.java` | 新增枚举，`@InternalEntry("HOTFIX_INTERNAL_EVENT")` |
| `annotation/Subscribe.java` | 新增 `HotfixEvent[] hotfixEvent() default {};` |
| `verticle/manager/HotfixServiceReplacer.java` | `extractEventAddresses` 补 `sub.hotfixEvent()` |
| `verticle/hotfix/HotfixActor.java` | 新增（`BaseVerticle` 子类，`Actor` 后缀，WORKER 部署） |
| `rpc/provider/RpcHotfixServiceProvider.java` | 新增（Future 契约，照 `RpcGroovyServiceProvider`） |
| `metrics/impl/HotfixMetric.java` | 新增，`implements Metric` |
| `server/ServerBootstrap.java` | 新增补丁重放钩子（Agent 后早装 + `postStartHook` 晚装两阶段） |

### account 模块

| 文件 | 动作 |
|---|---|
| `service/HotfixService.java` | 新增：编排（选编译节点 → 校验 → fan-out → 入库） |
| `service/HotfixRepository.java` | 新增：MongoDB 补丁仓库 |
| `service/HotfixReconciler.java` | 新增：watch etcd 上线 + 定时全量对账 |
| `verticle/http/handler/HotfixRoutes.java` | 新增：`/hotfix` 挂载点（ClassGraph 自动发现，无需改注册列表） |
| `resources/transport.conf` | consumers 追加 `RpcHotfixServiceGrpc` |
| `resources/application.conf` | 新增 `hotfix.remote.*` 配置节 |

### gm-admin

| 文件 | 动作 |
|---|---|
| `backend/.../controller/gm/GmHotfixController.java` | 新增 |
| `backend/.../domain|mapper|service` 补丁元数据 CRUD | 新增（可用 RuoYi 代码生成器产出） |
| `backend/.../application.yml` | 新增 `gm.hotfix-secret` |
| SQL 脚本 | 新增菜单、`gm:hotfix:*` 权限、三张业务表 |
| `frontend/src/api/gm/hotfix.js` | 新增 |
| `frontend/src/views/gm/hotfix/index.vue` | 新增 |

### 各服务配置与构建

| 文件 | 动作 |
|---|---|
| 根 `pom.xml` | 统一引入 `git-commit-id-maven-plugin`，写入 `MANIFEST.MF` |
| `chat/gateway` 的 `application.conf` | `hotfix.enabled` 改 `true` |
| 各服务启动脚本 | 确认已带 `-Djdk.attach.allowAttachSelf=true`，且用 JDK 而非 JRE 运行 |
| 节点注册 | 注册 etcd 时写 `ServiceMetadataKeys.tag("build")` |

---

## 10. 实施阶段划分

每个阶段独立可验证，不依赖后续阶段。

**阶段 1 — 引擎层（无外部依赖，可单测）**
改造 `InMemoryJavaCompiler`（多源码 + ClassLoader FileManager）、新增
`HotfixTransformerRegistry` / `HotfixEngine` / `ClassFingerprint` / `BuildInfo`。
验证：单元测试 + 在 game 上直接调 `HotfixEngine.compile/apply` 投放多文件补丁，
确认 retransform 生效、撤销能恢复、连续两次热更能互相引用。

**阶段 2 — build 指纹**
根 pom 引入 git 插件，`BuildInfo` 读取，节点注册写 etcd tag。
验证：启动各服务，确认日志与 etcd 中 build 指纹正确。

**阶段 3 — 传输层**
`playmore.rpc` 加定义 → `generate.bat` → 实现 `RpcHotfixServiceProvider` + `HotfixActor` +
`HotfixEvent` 枚举 + `Subscribe` 属性。
验证：写一个临时测试入口，从 account 对 game 发起 Compile/Apply/Query/Revert。

**阶段 4 — account 编排 + 仓库**
`HotfixService` / `HotfixRepository` / `HotfixRoutes`。暂不含 Reconciler。
验证：curl 带 HMAC 直接打 account 接口，完成一次 game 全量热更。

**阶段 5 — GM 页面**
`GmHotfixController` + 元数据表 + 前端页面 + 菜单权限 SQL。
验证：页面走完「上传 → 灰度 → 全量 → 撤销」全流程。

**阶段 6 — 对账循环**
`HotfixReconciler` + 两阶段重放钩子 + `PENDING_CONFIRM` 流转与页面确认。
验证：热更后重启节点确认补丁自动补回；升级 build 让基线指纹变化，确认补丁转
`PENDING_CONFIRM` 且不自动重放。

**阶段 7 — 覆盖 chat / gateway / account**
打开 chat / gateway 的 `hotfix.enabled`，account 自身热更路径联调。

---

## 11. 风险与限制

- **retransform 与 redefine 的共同限制**：只能改方法体，**不能新增/删除方法与字段、不能改继承关系**。
  结构变更走既有子类降级链。
- **子类降级路径不可撤销**：它替换的是内存中的对象引用，无法用 transformer 表达，
  「一键撤销」只对 retransform 生效，子类模式的补丁只能靠重启节点回退。这点必须在页面上明确标注。
- **子类降级的既有限制**（沿用现状）：无法覆写 `static` / `private` / `final` 方法；
  原类构造函数不能是 private；源码不应包含内部类（Javassist 只加载主类，
  内部类会 `NoClassDefFoundError`，新增逻辑应写成主类的普通方法）；
  每次派生新 ClassLoader，需关注 Metaspace 增长。
- **account 多节点部署的盲区**：account 当前 `providers = []`，不暴露 gRPC Server。
  若 account 是多节点部署，HTTP 请求只会打到其中一台，自身热更只对该台生效。
  解决方案是为 account 也声明 `RpcHotfixService` provider（需开 gRPC server 端口），
  列为后续扩展项。
- **运行环境硬性前提**：必须用 JDK（不能是 JRE，否则 `ToolProvider.getSystemJavaCompiler()` 返回 null）；
  必须带 `-Djdk.attach.allowAttachSelf=true`（否则 Attach API 无法 attach 自身）。
- **补丁是临时修复而非长期方案**：`PENDING_CONFIRM` 机制会推动补丁及时合入主干，
  但需要运维纪律配合，避免补丁长期堆积。
