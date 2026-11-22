# origin 项目规则（Agent 通用）

> 本文件是所有 AI 编程助手在本项目工作时的通用规则。

## 0. 代码地图（CodeGraph）优先原则（重要）

**在了解项目结构、定位类/方法/调用关系之前，必须先查 `.codegraph/codegraph.db`（代码地图），不要直接全仓 Grep 盲搜。**

### 0.1 索引保鲜（先同步再读）

读代码地图前先保证索引是最新的。CodeGraph 实际安装在
`%LOCALAPPDATA%\codegraph\current\`（`codegraph` 已在 User PATH）；
兼容启动器 `C:\nodejs\codegraph.cmd` 转发到上述路径：

```bash
# 增量同步（日常默认）
codegraph sync
# 或：cmd //c "C:\\nodejs\\codegraph.cmd" sync
# 大重构后全量重建：codegraph index
# 查看状态：codegraph status
```

命令不可用或项目无索引时，调用 `install-codegraph` skill（检测/安装/初始化一条龙）。

### 0.2 查询方式

**优先用 MCP 工具**（已配置到 Kimi，新会话生效）：`codegraph_explore` —— 一次调用返回相关符号的带行号源码 + 调用方 + 影响面，用它代替"先 Grep 再 Read 多个文件"的探索流程。

MCP 不可用时的 CLI 备选：`query`（搜符号）、`explore`（区域上下文）、`callers`/`callees`（调用关系）、`impact`（影响面）、`files`（文件结构）、`node`（单符号详情）。

也可用 Python 内置 `sqlite3` 只读直查（无需驱动）：

```bash
python -c "
import sqlite3
con = sqlite3.connect('file:.codegraph/codegraph.db?mode=ro', uri=True)
# 核心表：nodes（符号，含 docstring/行号）、edges（关系）、files、project_metadata
# nodes_fts 是 nodes 的外部内容全文索引，需 JOIN 回 nodes 取字段：
#   SELECT n.kind,n.name,n.file_path,n.start_line
#   FROM nodes_fts f JOIN nodes n ON n.rowid=f.rowid
#   WHERE nodes_fts MATCH 'PlayerActor'
con.close()
"
```

定位到文件和行号后再用 Read 精读源码：codegraph 负责"在哪"，源码负责"细节"。

### 0.3 兜底

`.codegraph/codegraph.db` 不存在或损坏时，先尝试 `install-codegraph` skill 修复；仍不可用再退回 Grep/Glob/Read，并向用户说明。

## 1. EventBus 消费地址与 Verticle 命名规范（强制）

### 1.1 消费地址必须经枚举，处理方法用 `@Subscribe`

**所有 EventBus 消费地址都必须通过枚举声明，禁止裸字符串 `vertx.eventBus().consumer("xxx", ...)`。** 新增消费方法一律用
`@org.playmore.api.annotation.Subscribe` 标注，由编译期 `SubscribeCodegenProcessor` 生成归并 dispatcher（`{Class}$$SubscribeDispatcher`）统一分发。

- **地址枚举**：实现 `InternalAddress`（点对点归并）或 `BroadcastAddress`（广播），放在
  `api/.../verticle/eventbus/event/impl/`，用 `@InternalEntry("XXX_INTERNAL_EVENT")` 声明归并入口（`EventBusEntry` 常量）。
  现有域：`PlayerEvent` / `GlobalEvent` / `ShareEvent` /
  `GroovyEvent` / `DatabaseEvent` / `GmEvent` / `HttpEvent` / `TaskEvent` / `LoginEvent` / `ChatEvent`。
  （`OpsEvent` 已随 doc/48 P4 ops 迁移虚拟执行域退役 —— Actor 无关控制面 handler 走
  `VirtualHandlerRoute` + `VirtualCmdHandlerTarget`，不再需要 EventBus Actor 壳。）
  新增业务域时：先加 `EventBusEntry` 常量 → 新建域枚举 → 在 `@Subscribe` 加对应数组属性（处理器是泛化的，自动识别任何 `XxxEvent[]` 属性）。
- **消费侧**：`@Subscribe(chatEvent = ChatEvent.ARCHIVE_STATUS) public JsonObject archiveStatus(String empty)`，方法返回值即应答体。
- **发送侧**：一律走 `VertxUtil.sendEvent / requestEvent / futureRequestEvent(XxxEvent.XXX, payload)`，
  框架自动写 `eventAddress` header 并路由到归并入口。**禁止**手拼 `InternalAddress` 事件的收发地址（归并模型下事件专用地址无 consumer，手拼只会得到 `NO_HANDLERS`）。

**✅ 正面例子** — `game/.../playerservice/PlayerActor.java`：`@Subscribe(playerEvent = PlayerEvent.SAVE_AND_ACK) public Boolean saveAndAck(String empty)`。
**❌ 反面例子** — 裸 `vertx.eventBus().consumer("chat.data.test", this::handleTest)`（地址散落字符串、无追踪、无归并）。

### 1.2 `BaseVerticle` 子类必须以 `Actor` 为后缀

`org.playmore.api.verticle.BaseVerticle` 的**所有**子类（含直接子类与经 `BaseMongoActor` 等中间基类的间接子类），类名一律以 `Actor` 结尾。
这是「Actor 模型 = 单线程消息封装」的语义约定，便于在代码中一眼识别「此处消息处理串行、线程安全」。
现有子类已全部改名：`PlayerActor` / `DoGroovyActor` / `LoginActor` / `MongoDbActor` / `BaseMongoActor` / `AccountHttpActor` / `HttpActor` / `HttpTestActor` / `MainActor` / `ChatArchiveActor` / `HotfixActor`（`ChatDataActor` / `OpsActor` 已分别随 doc/44 chat 无状态化、doc/48 P4 ops 迁移虚拟执行域退役）。
新增 `BaseVerticle` 子类必须用 `Actor` 后缀，`*Verticle` 命名仅保留给不继承 `BaseVerticle` 的纯框架 Verticle（如各模块 `*VerticleDeployer` 部署器）。

### 1.3 EventBus 载荷类型白名单（编译期强制，零运行期成本）

`@Subscribe` / `@ExternalSubscribe` 方法的**参数与返回值**只允许：

1. Java 基础类型及其包装类
2. `String`
3. `io.vertx.core.json.JsonObject` / `JsonArray`
4. protobuf `MessageLite` 子类（不可变 proto 消息，经 `InJvmMessageCodec` 零拷贝直传——**跨 Actor 传参的首选形态**）
5. `void`（仅返回值）；零参（仅参数）
6. `org.playmore.api.rpc.RpcCmdEnvelope`（唯一 record 豁免，硬编码在 `SubscribeCodegenProcessor.PAYLOAD_WHITELIST`）

**禁止**：除 `RpcCmdEnvelope` 外的任何 record、POJO、集合（`List` / `Map` / `Set`）、数组、`Object`。
**框架豁免**：`Throwable` —— `futureRequestEvent` 的异常约定是 reply body 返回 `Throwable`（调用方做 `body instanceof Throwable` 判定）。它不作为声明类型出现，不在校验范围内。

上锁方式：`SubscribeCodegenProcessor` 在编译期对每个订阅方法做签名校验，违规即 `Diagnostic.Kind.ERROR`，错误信息列出白名单。新增豁免必须改处理器源码，形成天然阻力。

**✅ 正面例子** — `@Subscribe(chatEvent = ChatEvent.ARCHIVE_DRAIN) public JsonObject drain(String empty)`，载荷与返回值都在白名单内；跨 Actor 传 proto 时直接用 `MessageLite` 子类。
**❌ 反面例子** — `public Object mongoQuery(PbMongoOperateMsg msg)`（`Object` 逃逸口，编译报错）或 `public String apply(String argsJson)` 体内 `new JsonObject(argsJson)`（proto → JSON String → proto 纯损耗，应直传 proto）。

## 2. Metrics 指标命名规范（强制）

> 参考：指标记录统一走 `org.playmore.common.metrics.MetricsManager` 静态门面（唯一入口，记录到 Micrometer globalRegistry）；
> Registry 装配（Prometheus + Vert.x 集成）由 `org.playmore.api.metrics.VertxMetricsBootstrap` 负责。
> 二者已拆分，禁止再造第二个同名 `MetricsManager`（ArchUnit 全局禁止跨模块同名类）。

### 2.1 指标名称必须经枚举，禁止裸字符串

**所有传给 `MetricsManager`（`counter` / `timer` / `cachedTimer` / `cachedCounter` / `gauge` / `summary` / `increment` / `record` / `stopTimer` 等）的指标名称，都必须来自枚举，禁止裸字符串字面量。**

历史遗留的裸字符串指标名（如 `player.save.now.*` / `gateway.*` / `world.*`）需逐步迁移为枚举；新增指标一律走枚举，禁止再新增字符串常量。

- **名称枚举**：新建 `MetricName` 接口（约定 `String metricName()` 返回点号分层命名），各业务域枚举实现该接口，放在 `api/.../metrics/impl/`（或 `common/.../metrics/impl/`）下。可按域拆分（如 `ActorMetric` / `DisruptorMetric` / `MongoDbMetric` / `GatewayMetric` / `PlayerMetric`），与 §1 的 EventBus 域枚举保持同样的收口风格。
  新增域时：先建域枚举 → 调用处引用枚举常量。
- **调用侧**：优先为 `MetricsManager` 增加接收 `MetricName` 的重载（如 `cachedTimer(MetricName name, String... tags)`），调用处直接传枚举；暂未提供重载时，调用处也必须以 `XxxMetric.YYY.metricName()` 取值，不得写死字符串。
- **保留点号分层命名**：枚举的 `metricName()` 仍返回 `actor.message.duration` 这类点号分层字符串（Prometheus / Micrometer 要求），枚举只负责收口「名称定义点」，不改变最终上报的指标名。

**✅ 正面例子** — `MetricsManager.cachedTimer(ActorMetric.MESSAGE_DURATION, "actor_type", actorType)`（重载版）或 `MetricsManager.record(MongoDbMetric.OPERATION_DURATION, Duration.ofMillis(d), "operation", op)`。
**❌ 反面例子** — 裸 `MetricsManager.increment("player.online.count", "server_id", id)`（指标名散落字符串、无追踪、易拼写错）或 `MetricsManager.counter("my.custom.metric", ...)`（绕过枚举、无法统一治理）。

## 3. 模块依赖上锁规则（ArchUnit + enforcer 双重强制）

`common` 已拆为 **playmore-core**（目录仍叫 `common/`，Java 包名保持 `org.playmore.common.*`）+
**playmore-transport**，依赖方向必须是 **core ← transport ← api** 单向。由于「只改 artifactId、不改包名」，
包名不再自带模块边界，因此全靠下面的机器规则守：

| 模块 | 禁止依赖 |
|---|---|
| `playmore-core` | `io.grpc.*` / `io.vertx.grpc.*` / `io.etcd.*` / `io.opentelemetry.*` / `io.vertx.redis.*` / `io.vertx.ext.mongo.*` / `org.playmore.api.*` / `org.playmore.common.transport.*` / `org.playmore.common.protocol.*` |
| `playmore-transport` | `org.playmore.api.*`（反向依赖 = Maven 模块循环） |
| `playmore_api` | 无限制（顶层框架） |
| `hotfix` | `org.playmore.common.transport.*` / `org.playmore.api.*` / gRPC / etcd / OTel（热更 classpath 必须极薄） |
| 全局 | 禁止跨模块同名类；禁止 split package（同一 Java 包横跨两个模块） |

**双重上锁，各有分工**（两者都不可省）：

- **`maven-enforcer-plugin` 的 `bannedDependencies`**（`common` / `transport` / `hotfix` 三个 pom 的 `validate` 阶段）
  —— 守 Maven **依赖坐标**，构建期就失败，最早拦住。
- **ArchUnit 测试**（`CoreModuleArchTest` / `TransportModuleArchTest` / `HotfixModuleArchTest` / `GrpcBindingArchTest`）
  —— 守实际 **import**，能抓住 enforcer 抓不到的「依赖已在 classpath 上但本模块不该用」。

> ⚠️ ArchUnit 版本**不可降到 1.4 以下**：1.3.x 内置 ASM 读不懂 Java 25 字节码，会静默跳过全部类导致规则「空跑假绿」。
> 各 `*ArchTest` 已加「扫到 0 个类即失败」的非空断言兜底。

**业务代码只允许引用三类 gRPC 名字**：`XxxService`（契约）/ `XxxSink`（我要实现的）/ `XxxClient`（我要调用的）。
`*GrpcService` / `*GrpcClient` 是 `RpcVertxStubGenerator` 的自持绑定产物（2026-08 Vert.x 4.5 降级后
vertx-grpc protoc 插件已退役；其中 `*GrpcClient` 是 `ServiceMethod` 常量载体，consumer 配置的
`grpc-class` 指向它，框架只反射读常量；`*ServiceService` 形态已不再生成），
只允许传输层框架反射使用，业务直接引用会被 `GrpcBindingArchTest` 拦下。

**grpc-java `AsyncService`/`StreamObserver` 旧路径已整体退役**（2026-08）：`ProviderProxyFactory` /
`RpcProxyFactory` / `GrpcIoBridge` / `TraceClientInterceptor` / `TraceServerInterceptor` 已删除；
`*Grpc` 外层类不再生成（grpc-java protoc 插件已关）；RPC 流量全程走 Vert.x 原生
`GrpcClient`/`GrpcServer`（`GrpcTransportLauncher` 里 `GrpcClient.client(vertx)`），不再经 GrpcIo 桥接。
**禁止回流**：业务注入 `AsyncService`、使用 `StreamObserver` 式调用、或重新打开 grpc-java 插件。

## 4. 跨进程 RPC：`playmore.rpc` 是唯一真相源（强制）

**新增/修改 RPC 接口只允许改两个地方**：① `common/src/main/resources/playmore.rpc`；② `XxxSink` 实现类
（`dispatch = none` 时是手写 Provider 实现类）。改完跑 `generate.bat`。

由 DSL 自动生成、**一律禁止手改**（文件头均有标注）：

| 产物 | 位置 |
|---|---|
| `transport.proto` | `transport/src/main/proto/` |
| `Rpc*Service` / `Rpc*ServiceClient` / `Rpc*ServiceGrpcService` / `Rpc*ServiceGrpcClient` / `Rpc*ServiceClientProxy`（4.5 自持绑定类；`*ClientProxy` 是调用侧静态代理，替代已退役的 JDK 动态代理，治理逻辑在 `RpcCallRuntime`） | `transport/src/main/java/org/playmore/common/transport/proto/` |
| `*Provider`（分发骨架）/ `*Sink`（业务分发接口） | `transport/.../grpc/provider`、`transport/.../grpc/sink` |
| `transport-generated.conf`（`providers` / `consumers` 治理配置） | `{module}/src/main/resources/` |
| `TransportSinkModule`（Guice `bind(XxxSink).to(impl)`） | `{module}/.../module/` |
| `docs/rpc-catalog.md`（接口地图） | `docs/` |

- **provider 块必须声明 `sink`**（`dispatch != none`）或 `impl`（全 `dispatch = none`），否则**生成期**报错 —— 早于启动期 Guice 绑定缺失。
- **Provider 端实现一律以 `Provider` 结尾**，禁止万能的 `Impl` 后缀 —— 生成的分发骨架
  （`transport/.../grpc/provider/Rpc*ServiceProvider`）与 `dispatch = none` 时的手写实现
  （`api/.../rpc/provider/Rpc*ServiceProvider`）是**同一角色**，必须同后缀，否则在 IDE 类型层次里无法区分谁是服务端实现。
  由 `ProviderNamingArchTest` 上锁（同时校验它们确实 `implements` 契约接口）。
- **Provider 实现与契约接口不是继承关系，靠「DSL 声明 + 启动期反射」绑定**：
  `ProviderFutureProxyFactory` 把 `grpc-class` 的 `XxxGrpcService` 砍掉 `GrpcService` 后缀得到契约接口，
  再用 `contractInterface.isInstance(impl)` 校验 —— 绑错启动即抛，不会静默。
  所以手写实现只需 `implements Rpc*Service`，**不要** `extends` 任何生成类。
- **业务 Guice Module 一律 `install(new TransportSinkModule())`**，禁止手写 `bind(XxxSink.class).to(...)`。
- **`transport.conf`（人工）只放两类内容**：① 环境项（`server-type` / `group` / `grpc` / `etcd` / `health-check` / `shutdown-wait-seconds`）；
  ② 方法级治理覆盖 `consumers.<Service>.methods { ... }`。顶部必须 `include "transport-generated.conf"`。
- **`providers` / `consumers` 是「以名字为 key 的对象」，不是数组** —— HOCON 数组无法按元素合并，
  改成对象后 `include` 生成物 + 人工同名 key 覆盖才能深合并生效。**不要改回数组。**

## 5. 方案先行：动手改代码前先与开发者确认（强制）

**任何涉及「新建模块/文件、技术选型、架构改动、多文件修改」的任务，在写第一行代码之前，必须先向开发者陈述方案并获得确认；开发者未回复确认前，禁止创建或修改代码文件。**

### 5.1 必须先确认的场景

- **新建文件/模块**：创建新目录、新服务、新页面、新脚本前，先说明「做什么、放在哪、用什么技术栈、与现有模块的关系」。
- **技术选型**：引入新语言/框架/依赖（含"零依赖"方案）前，列出候选方案与取舍，由开发者拍板。
- **改动面 > 1 个文件**：涉及多文件或公共组件（`api/`、`common/` 等被多模块依赖的代码）时，先给影响面分析（可查 codegraph `impact`）。
- **需求有歧义**：需求存在多种合理解读时，列出选项让开发者选择，不得自行假设后闷头实现。

### 5.2 可直接执行的例外

- **纯探索与答疑**：查代码、读配置、回答"在哪/是什么/为什么"，不产生任何文件变更。
- **指令已足够具体**：开发者在当前会话中明确给出单点修改指令（如"把 X 改成 Y"），改动点唯一且直接。
- **修复自己刚引入的错误**：修正本轮改动造成的编译/linter 错误。

### 5.3 方案陈述格式（简短即可）

控制在 10 行以内：**目标 → 候选方案（含取舍）→ 推荐项 → 改动清单（文件/模块）→ 验证方式**。开发者确认后再动手。

**✅ 正面例子** — 用户说"做一个 GM 后台" → 先回复："方案 A：独立 Python 服务（零依赖、独立部署，推荐）；方案 B：嵌入 account 服静态路由（无跨域但侵入服务端）。改动：新建 `gm-admin/`。确认后开始？"
**❌ 反面例子** — 用户说"做一个 GM 后台" → 直接创建 `gm-admin/` 并写完前后端全部代码（技术栈、目录位置、代理模式均未确认，返工成本高）。

## 7. 协程锁使用规范（强制）

> 参考：`doc/refactor/53-jdk-style-reentrant-async-readwrite-lock-plan.md`（架构与语义矩阵）。
> 机器上锁：`LockSubsystemArchTest`（A1–A11）+ `ActorBlockingLockArchTest` + 注解处理器
> `SuspensionCheckProcessor`（编译期 R1–R6）。三者会持续拦截违规，本节是人读版。

### 7.1 唯一入口：门面 + Guice 注入，禁止碰实现

- 取锁一律经 `CoroutineLock<CoroutineLockKey>` 门面（`CoroutineLocks.create(vertx)` 或
  `LockSubsystem` 注入）；**禁止**业务 `new` 任何实现类 / 直接 `new` `*Hold` /
  引用 `concurrent.lock` 包私有内部（A1/A2/A8/A9）。
- **命名空间先声明后使用**：`LockNamespace`/`LockNamespaces` 集中注册（A3），
  禁止散落手拼 namespace 字符串。
- 旧 `AsyncKeyedLock` 家族已删除（A4），不得复活。

**✅ 正面例子** — `try (CoroutineLockHold h = locks.lockWrite(GameLockNamespace.PLAYER_ASSET, roleId)) { ... }`
**❌ 反面例子** — `new StripedCoroutineLock(...)` / `new FirstHold(...)` / 自建静态锁单例（A8/A9）。

### 7.2 持锁句柄生命周期：try-with-resources 强制

- `CoroutineLockHold` 必须 try-with-resources（或 Future 链终态 close），**严禁**裸持有不释放。
  编译期 R4 要求句柄进入 `try-with-resources` 或在同方法 `close()`。生成的
  `@Subscribe` dispatcher 不再包 `CoroutineLockTaskBoundary`，漏 `close()` 不会在消息结束时被强制释放。
- 消息出口由 `BaseVerticle` 调用 `CoroutineLineages.clearTaskLocal()`，避免下一条消息继承
  挂在 Vert.x Context 上的 lineage。这只清任务身份，不关锁。

### 7.3 阻塞规则：EVENT_LOOP Actor 禁阻塞取锁

- EVENT_LOOP Actor 内**禁止** `lock()` / `tryLock(timeout)` 等会挂起线程的调用（A6），
  用 `lockWriteAsync/lockReadAsync` 返回 `Future` 后 `compose`；虚拟线程 Actor
  可 `Future.await`（编译期由 `SuspensionCheckProcessor` 校验合法挂起点，R1–R6）。
- 读多写少场景优先 `lockRead`；批读语义（读批窗口/批上限）由 options 控制，不要手搓读写计数。

### 7.4 跨 Actor / 跨进程锁

- `OwnerLockScopeManager` / `OwnerLockScope` / `LockScopeStorage` 已删除：没有任何生产调用方。
  **禁止复活**这套 root scope / pin 配额 / drain API。
- 进程内互斥直接用 `CoroutineLock`。跨进程写操作走**命令路由**（发到 key 归属进程，owner 本地取锁）。
  **不存在远端取锁 API，禁止造**。
- 入站 hint 传播仍由 `LockContextRuntime` / `LockHeaderCodec` 负责（读重入放行、写重入拒绝
  `FORGED_LINEAGE`）。没有生产代码打开 scope 时，出站 hint 为空。

### 7.5 指标与诊断

- 锁相关指标一律 `LockMetric` 枚举（A5，交叉引用本文件 §2）。
- 诊断走 `CoroutineLockDiagnostics` / `LockDiag`，不要反射掏锁内部状态。

## 8. RPC 热路径治理缓存与拦截器快照（强制）

> 参考：`docs/refactor/55-rpc-hotpath-governance-cache-and-interceptor-snapshot-plan.md`（已实施）。
> 机器上锁：`RpcHotPathArchTest`（A1 热路径禁逐项治理 getter / A2 生成代理必须持有
> `RpcMethodHandle` / A3 拦截执行路径禁 `ArrayList`）。

### 8.1 治理参数只允许经 per-method 句柄快照

- 生成的 `*ClientProxy` 每方法持有 final `RpcMethodHandle`（经 `RpcCallRuntime.methodHandle`
  构造期创建，零 router 触达），治理 6 项（cluster/timeout/retries/idempotent/failback*）
  由 `(configVersion, interfaceRevision)` 二级校验的 `MethodGovernance` 不可变快照承载。
- **热路径零 Map 查找**：`ServiceRouter` 的 `getTimeout/getRetries/getClusterStrategy/
  isIdempotent/getFailback*` 逐项 getter 是非热路径诊断 API，`RpcCallRuntime` 与生成代理
  禁止调用（A1）；新增治理消费一律走 `handle.governance(router)` 或
  `router.resolveGovernance(iface, method)`（一次读齐，禁止拆 6 次）。
- 配置发布顺序强制：**先发布配置 Map → 再 bump 接口修订 → 最后 bump 全局版本**
  （etcd PUT/DELETE 回调与静态注册都经 `publishInterfaceConfigChange`）；etcd watcher 带
  revision 单调守卫，乱序/回放事件直接丢弃。

### 8.2 拦截器链两阶段生命周期

- `RpcInterceptorChain` 启动期 `addInterceptor` → `GrpcTransportComponent` 注册完调用
  `freeze()`（按 `(order, 注册序)` 稳定排序转不可变数组）；**freeze 后注册抛异常、
  bind 前必须 freeze**。接口拦截计划经 `bind(interfaceName)` 每接口只算一次 `supports`。
- `RpcInterceptor.begin` 返回 **null = 放弃 complete 回调**（含回滚路径）；需要 complete
  副作用的拦截器（如 Metrics）必须返回非空哨兵状态（参考 `MetricsInterceptor` 共享单例写法）。
- 拦截执行路径（`InterceptorPlan`/`RpcInvocation`）禁止 `ArrayList`/`LinkedList`（A3）；
  begin 按 NOOP/Single/延迟数组 Multi 专门化分配，complete 逆序、恰好一次、异常互不阻断。

## 9. 虚拟线程等待只走 `PmFuture.await`（强制）

虚拟线程上的阻塞等待**只允许** `org.playmore.common.util.PmFuture.await`。
**禁止**直接调用 `io.vertx.core.Future.await`，包括带超时的重载，也包括
`Future.await(future.timeout(...))`。

带超时的 Vert.x 重载在 `TaskQueue.suspend` 之后对 `CountDownLatch` 做 `await(timeout)`，到点直接抛
`TimeoutException`，不 `resume()`。Vert.x 4.5.32 与 5.2.1 都是这段实现，官方未修：

- 超时返回后，当前 handler 的后续代码与同上下文里已经放行的任务并行。
- 原 Future 在超时之后才完成时：队列空闲会把 `currentExecutor` 占住且不再拉起 runner，后续任务全部停住；
  当时已有任务在跑，则 continuation 被插到队头，runner 处理到它就 `return`，排在后面的任务留在队列里。

4.5 的无超时 `Future.await(Future)` 会 `catch (TimeoutException)` 并返回 `null`
（`future.timeout` 的失败类型 `NoStackTraceTimeoutException` 是 `TimeoutException` 的子类）。
超时**不会**进入业务的 `catch`。`PmFuture.await` 在这层外面把该失败重新抛出；成功的 `null`
（例如 `Future<Void>`）原样返回。

需要超时的时候调用带超时的重载，由它把超时挂到 Future 上：

```java
PmFuture.await(operation, timeout, unit);
```

JDK 的 `CountDownLatch.await` / `CompletableFuture.get(timeout, unit)` 不在本条范围内。

**✅ 正面例子** — `PmFuture.await(service().publish(pub), HARD_TIMEOUT_MS, MS);`
**❌ 反面例子** — `Future.await(hotfixClient.compile(req), CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);`
或 `Future.await(hotfixClient.compile(req).timeout(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS));`

