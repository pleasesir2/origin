# 需求文档：模块三分（core / transport / api）+ EventBus 载荷白名单 + gRPC 接口清晰化

> 状态：📋 **方案已定稿，未开工**（尚未登记 `REFACTOR_LOG.md` 索引）
> 定位：需求/设计文档（非改造日志）
> 决策已固化（开发者拍板）：
>
> 1. 议题一走**方案 C 彻底拆**，且**不改 Java 包名**（仅改 Maven `artifactId`）；
> 2. 议题二 EventBus 载荷白名单 = 基础类型 / String / JSON / protobuf，**record 仅豁免 `RpcCmdEnvelope` 一个**；
> 3. 议题三**只整理 gRPC**；EventBus 移出 RPC 范畴；gRPC 底层绑定类**不做物理移包**，用 ArchUnit + 文档约束。
> 4. 议题四：**退役 `VertxGrpcStubRunner`**，回归标准 Maven 生成链（安全软件拦截问题已可忽略）。
>    选型 **方案 B —— 换用 `io.github.ascopes:protobuf-maven-plugin:5.1.8`**（JVM 插件在 JVM 内运行，
>    从机制上不产生 wrapper exe），而非让 xolstice 继续生成 winRun4J shim。
>    连带把 Vert.x stub 的输出从源码树改到 `target/`，**顺带彻底解决议题三的"视觉噪音"**（见 §4.3）。
>
> 调研中发现 3 处会导致落地翻车的前提错误，已在 §1.3 / §2.1 / §3.3 修正，**开工前务必先读**：
>
> - `common-core` 无法做到"零 Vert.x"（工具类使用 `io.vertx.core.json`）→ 目标改写为禁止清单；
> - `MetricsManager` **不能**上移 api（会造成 `transport → api → transport` 循环）→ 归属反转 + api 侧改名；
> - 「底层绑定类移到 `.internal` 子包」技术上需改 `java_package`，会连带搬走 20+ 个 message 类 → 与决策 1 冲突，改用 ArchUnit 约束。

---

# 议题一：common 拆为 `playmore-core` + `playmore-transport`（不改包名）

## 1.1 决策确认与连带影响

**决策：只改 Maven 模块坐标（`artifactId`），Java 包名保持 `org.playmore.common.*` 不变。**

### ✅ 因此「零改动」的部分（这是本决策的全部价值）

| 项目 | 说明 |
|---|---|
| 全仓 `import` 语句 | 约 2000+ 处，包名不变 → 一行不用改 |
| `codegen/protocol-segments.yml` | 8 段 `cmdClass`（如 `org.playmore.common.transport.EventBusForwardCmd`）保持有效 |
| `codegen/protocol-id-registry.yml` | cmdId 账本（append-only）无需迁移 |
| 4 个 `transport.conf` | `grpc-class` / `impl` 全限定名字符串保持有效 |
| 16 个 proto 的 `java_package` | 全部不变 |
| `playmore.rpc` 的 `option java_package` | 不变 |

### ⚠️ 仍需改动的部分（已穷尽）

| 项目 | 数量 | 内容 |
|---|---|---|
| pom 坐标 | 2 新建 + 7 修改 | 新建 `playmore-core`（原 common 改名）、`playmore-transport`；`api` / `game` / `chat` / `gateway` / `account` / `benchmark` / `hotfix` 的 dependency artifactId |
| `generate.bat` 路径 | 8 处 | `:246` `-pl common` → 拆两次 proto 编译、`:258` `--proto_path`、`:265` 输出目录、`:291` / `:296` / `:301` / `:306` / `:311` 五处产物校验 |
| `ProtocolIdCodeGenerator` | 1 个生成器 | 需支持「按 `cmdClass` 包名路由目标模块」：`eventbus_forward` / `transport` 两段的 `cmdClass` 在 `org.playmore.common.transport.*`（→ transport 模块），而扫描源 `internal.proto` / `framework_cmd.proto` 在 core 模块 |
| **split package 例外** | **1 个类** | 见下 |

### 🔴 唯一必须改包名的地方：split package 例外

`org.playmore.common.component` 包有 7 个类，需一分为二：

| 类 | 归属 | 依据 |
|---|---|---|
| `AbsComponent` / `AutoBind` / `AutoBindModule` / `ComponentLifecycle` / `ComponentManager` | **留 core** | 通用组件框架；`GrpcTransportComponent implements ComponentLifecycle` → transport 反向依赖它们（单向 ✅） |
| `GrpcTransportComponent`（`:6-11` import transport 5 处） | **迁 transport** | 传输层生命周期组件 |
| `GrpcHandlerRegistrar` | **直接删除** | 已是空 SPI 死机制（见下） |

若 `GrpcTransportComponent` 保持包名 `org.playmore.common.component`，该包将横跨 core 与 transport 两个 jar，构成 **split package**（当前无 `module-info` 故不是编译错误，但会造成 classpath 语义混乱、IDE 跳转错乱、未来无法模块化）。

**处置：`GrpcTransportComponent` 包名改为 `org.playmore.common.transport.component`。**
连带改动 **4 处配置字符串**：
`game/src/main/resources/components.conf:27`、`gateway/.../components.conf:14`、`chat/.../components.conf:23`、`account/.../components.conf:12`

**顺带清理 `GrpcHandlerRegistrar`（空 SPI 死机制）**
`docs/rpc-static-codegen-tasks.md:91` 已记录 D2 改造删除了 `GameGrpcHandlerRegistrar` / `GatewayGrpcHandlerRegistrar` 全部实现，"registrar SPI 保留为空机制"。全仓无任何实现类。删除范围：

- `common/.../component/GrpcHandlerRegistrar.java`（整个文件）
- `common/.../component/AutoBindModule.java`：`:32-33`（Javadoc）、`:58-59`（`Multibinder.newSetBinder`）、`:84-87`（`isAssignableFrom` 分支）
- `common/.../component/GrpcTransportComponent.java`：`:22`、`:35`、`:55`、`:60`、`:83-84`（构造器参数 + 遍历逻辑）

## 1.2 目标拓扑

```
processor                    （注解处理器，零依赖，自举需要）
    ↑
playmore-core                （契约 + 无状态工具 + 业务 proto + 指标 API）
    ↑              ↖
playmore-transport            hotfix     （hotfix 只依赖 core）
    ↑
playmore-api                 （Actor / Verticle / Disruptor / Mongo / Registry 装配）
    ↑
game / gateway / chat / account / benchmark
```

依赖边全部单向，无环。

## 1.3 关键前提修正（务必先读，否则落地翻车）

### 修正 ①：目标不是「零 Vert.x」，而是「零 grpc / 零 etcd / 零 OTel / 零 Actor 框架」

201 个 common 文件中 **72 个 `import io.vertx`**，且大量落在 core 候选包，正是 hotfix 需要的那些：

| core 候选包 | 文件数 | 含 vertx | 污染内容 |
|---|---|---|---|
| `config` | 1 | 1 | `AppConfig.java:7` |
| `circuit` | 2 | 1 | `CircuitStateSyncCodec.java:6` |
| `wal` | 4 | 1 | `MapDbWalStore.java:3` |
| `constant` | 2 | 1 | `VertxContextConst.java:3`（`ContextLocal`） |

`JsonObject` 属 `vertx-core`，业务 JSON 已经用它做载体。剥离等于改写这些调用点。

**→ `playmore-core` 保留 `vertx-core` 依赖。** 可执行断言改为禁止清单（见 §1.6）。

### 修正 ②：`MetricsManager` 归属必须反转（否则构建循环失败）

`transport/**` 对 core 的反向依赖只有 4 个类：

| 被依赖类 | 引用点 |
|---|---|
| `common.config.AppConfig` | `TransportBody.java:9`、`grpc/tracing/OTelInitializer.java:18`、`grpc/router/TransportProviderConfig.java:7`、`grpc/router/TransportConsumerConfig.java:7`、`grpc/router/ServiceRouter.java:11`、`grpc/proxy/RpcVertxClientProxyFactory.java:17` |
| `common.metrics.MetricsManager` | `TransportBody.java:10`、`grpc/router/ServiceRouter.java:12`、`grpc/proxy/RpcVertxClientProxyFactory.java:18`、`grpc/proxy/RpcProxyFactory.java:12` |
| `common.util.MdcUtil` | `grpc/proxy/RpcVertxClientProxyFactory.java:34` |
| `common.util.VertxHolder` | `grpc/proxy/RpcVertxClientProxyFactory.java:35` |

这 4 个类**必须留在 core**。

> ⚠️ 若按 `AGENTS.md §2` 隐含的「MetricsManager 只留 api 一份」执行，则 `transport → api`，而 `api → transport` 已存在（`api/.../util/VertxUtil.java:20-22`、`api/.../rpc/provider/RpcHotfixServiceImpl.java:9-18`）→ **循环依赖，Maven 构建直接失败。**
>
> **正解：两者不是重复，而是错误同名的两件事** ——
>
> - `common.metrics.MetricsManager` = 指标**记录 API**（`micrometer-core`，不绑定 Registry；`common/pom.xml:122-126` 注释已写明此意图）→ **留 core，保留原名**；
> - `api.metrics.MetricsManager` = 只做 Registry **装配**（`:88-168` `configureVertxOptions` / `PrometheusMeterRegistry` / `BackendRegistries.setupBackend`）→ **改名 `VertxMetricsBootstrap`**，留 api。
>
> 改名后同名冲突自然消失。`AGENTS.md §2` 的 `MetricName` 接口 + 域枚举放 **core**，两模块共用。

### 修正 ③：proto 天然二分，无跨模块 import 风险

| 归属 | proto | java_package |
|---|---|---|
| **transport**（4） | `transport.proto`、`gateway_disconnect.proto`、`server_type.proto`、`route_scope.proto` | `org.playmore.common.transport.proto` |
| **core** | `common.proto`；`internal.proto`；`framework_cmd.proto`；`login.proto`；`chat_client.proto` | 各自独立 |

`transport.proto:9-12` 的三个 import（`route_scope` / `server_type` / `gateway_disconnect`）**同属 transport 组** → ✅ 无跨模块 proto import。

### 修正 ④：hotfix 的真实用量极小 —— 收益比预估更大

hotfix 只依赖 playmore-core，不引用 transport / grpc / etcd / OTel / redis / mongo。若依赖未拆分的整包 common，会被动携带这些运行时。**这是方案 C 最硬的收益。**

## 1.4 文件迁移清单

### `playmore-core`

| 包 | 文件数 | 备注 |
|---|---|---|
| `gen`（**除 `gen/grpc`**） | 18 | `gen/grpc` 5 个整体删除（议题三 S1） |
| `util`（**除 `TracedTimer`**） | 20 | 含 `MdcUtil`、`VertxHolder`（transport 依赖，必须留） |
| `metrics` | 1+ | `MetricsManager` 保原名 + 新增 `MetricName` 与域枚举 |
| `config` | 1 | `AppConfig`（transport 依赖，必须留） |
| `component`（**除 `GrpcTransportComponent`、`GrpcHandlerRegistrar`**） | 5 | 通用组件框架 |
| `player` / `login` / `msg` / `pb` / `protocol` / `constant` / `crypto` / `cache` / `concurrent` / `exception` / `groovy` / `circuit` / `wal` / `eventbus` / `net` | ~30 | |
| proto | 12 | protobuf-maven-plugin 留 core |

依赖：`vertx-core`、`protobuf-java`、`fastjson2`、`kryo`、`commons-lang3`、`reflectasm`、`classgraph`、`mapdb`、`micrometer-core`、`hutool`、`suspension-runtime`

### `playmore-transport`（89 + 1 文件）

| 内容 | 备注 |
|---|---|
| `transport/**` 全部 89 文件 | `discovery`、`grpc/{cluster,config,health,interceptor,provider,proxy,router,sink,tracing}`、`proto`、`TransportBody`、`TransportLauncher`、`EventBusForwardCmd`、`TransportCmd` |
| `GrpcTransportComponent` | 从 `common/component` 迁入，**包名改为 `org.playmore.common.transport.component`** |
| proto | `transport.proto` + `gateway_disconnect.proto` + `server_type.proto` + `route_scope.proto`；protobuf-maven-plugin + grpc-java execution + `VertxGrpcStubRunner` 调用迁此模块 |

依赖：`playmore-core`、`vertx-grpc-server/client/grpcio`、`grpc-api/protobuf/stub`、`jetcd-core`、OTel 全套

### `playmore-api`（现 136 文件 + 上移 4~6 件）

| 类 | 现位置 | 上移理由 |
|---|---|---|
| `GracefulShutdown` | `common/server/`（`:6` import `io.vertx.core.Vertx`；`:242-243` 注释仍提 Infinispan/JGroups，属历史残留） | 进程生命周期 = api 职责 |
| `DeployVerticleOptions` | `common/verticle/`（`:3-5`） | Verticle 部署 = api 职责 |
| `TracedTimer` | `common/util/`（`:3-4`） | Vert.x 定时器封装 |
| `session`(3) / `redis`(1) | `common/session/SessionRegistry.java:3-4`、`common/redis/RedisManagerComponent.java:3-7` | 依赖 `vertx-redis-client`；上移后 core 可去掉 redis 依赖 |
| `api.metrics.MetricsManager` | 原地 | **改名 `VertxMetricsBootstrap`** |

`api/pom.xml` 依赖改为 `playmore-transport`（间接得 core）+ mongo + prometheus + caffeine + vertx-redis-client。

### `hotfix`

`hotfix/pom.xml:26` `playmore_common` → **`playmore-core`**。

## 1.5 分阶段落地

| 阶段 | 内容 | 触及量 | 风险 |
|---|---|---|---|
| **P0** | `api.metrics.MetricsManager` → `VertxMetricsBootstrap` 改名；删 `GrpcHandlerRegistrar` 空 SPI（含 `AutoBindModule` / `GrpcTransportComponent` 连带清理） | ~5 文件 | 低 |
| **P1** | 新建 `playmore-transport`；`git mv` 89 文件（**包名不变**）+ `GrpcTransportComponent`（**改包名**）；4 个 proto + protobuf 插件 + `VertxGrpcStubRunner` 调用迁入；4 个 `components.conf` 改字符串；7 个 pom 加依赖 | ~95 移动 + 11 配置 | **中高**（proto 生成链） |
| **P2** | `common` → `playmore-core`（仅 artifactId）；12 proto 留下；`generate.bat` 8 处路径参数化；`ProtocolIdCodeGenerator` 加跨模块路由 | 1 pom + 1 bat + 1 生成器 | 中 |
| **P3** | `GracefulShutdown` / `DeployVerticleOptions` / `TracedTimer` / `session` / `redis` 迁 api；core 去掉 `vertx-redis-client` | ~8 文件 + 2 pom | 低 |
| **P4** | `hotfix` 改依赖 core；ArchUnit + `maven-enforcer` 上锁 | 3 pom + 1 测试 | 低 |

> **P1 前置检查**：确认 `org.playmore.common.transport.*` 下 89 个文件全部迁走、core 不留任何该包下的类（已核对 ✅ 无 split package），`GrpcTransportComponent` 是唯一例外（已处置）。

## 1.6 上锁规则（P4，写进 AGENTS.md + ArchUnit）

```
playmore-core       禁止 import: io.vertx.grpc.*, io.etcd.*, io.opentelemetry.*,
                                io.vertx.redis.*, io.vertx.ext.mongo.*,
                                org.playmore.api.*, org.playmore.common.transport.*
playmore-transport  禁止 import: org.playmore.api.*
playmore-api        无限制（顶层框架）
hotfix              禁止 import: org.playmore.common.transport.*, org.playmore.api.*
全局                禁止跨模块同名类
                    （存量：MetricsManager×2 → P0 消除；RpcGatewayService×3 → S1 消除；
                      MapDbWalStore×2 → P3 时确认死代码并删除，本轮未验证）
全局                禁止 split package（同一 Java 包横跨两个模块）
```

**验证方式**

- `mvn -pl hotfix -am dependency:tree` 不含 grpc / jetcd / OTel / redis
- ArchUnit 全绿
- `generate.bat` 重跑后 `git diff` 为空
- 四服务启动 + gateway↔game 回包 / chat 直通 / hotfix compile→apply→query 全链路回归

---

# 议题二：EventBus 载荷类型白名单

## 2.1 规则（定稿）

> `@Subscribe` / `@ExternalSubscribe` 方法的**参数与返回值**只允许：
>
> 1. Java 基础类型及其包装类
> 2. `String`
> 3. `io.vertx.core.json.JsonObject` / `JsonArray`
> 4. protobuf `Message` 子类
> 5. `void`（仅返回值）；零参（仅参数）
> 6. **`org.playmore.api.rpc.RpcCmdEnvelope`（唯一 record 豁免，硬编码白名单）**
>
> **禁止**：除 `RpcCmdEnvelope` 外的任何 record、POJO、集合（`List` / `Map` / `Set`）、数组、`Object`。
>
> **框架豁免**：`Throwable` —— `futureRequestEvent` 的异常约定是 reply body 返回 `Throwable`（调用方做 `body instanceof Throwable` 判定，见 `RpcHotfixServiceImpl.java:194-200`、`RpcGroovyServiceImpl.java:65-69`）。它不作为声明类型出现，不在校验范围内，但需在规则文档中写明。

**`RpcCmdEnvelope` 豁免依据**（`api/src/main/java/org/playmore/api/rpc/RpcCmdEnvelope.java:27`）：

```java
public record RpcCmdEnvelope(int rqCmd, int rsCmd, RpcRequest request) {
}
```

它是客户端协议分发的热路径核心载体，被 `PlayerActor` 两处 `@Subscribe` 使用（`:417 onGatewayOffline`、`:495 playerEvent`）。其 Javadoc（`:8-20`）明确说明为何不能退化成直传 `RpcRequest`：`rsCmd` 来自 `@CmdHandler(rsCmd=...)` 注册表元数据，不在 `RpcRequest` 内；改用不可变信封同时解决了「跨线程共享可变 handler 对象」的正确性问题。其三个组件（`int` / `int` / proto `RpcRequest`）本身全部是白名单类型，不含集合。

> **实现方式**：在 `SubscribeCodegenProcessor` 中以**常量 FQCN 集合**维护豁免名单（当前仅一项），**不引入 `@FrameworkPayload` 之类的通用豁免注解** —— 避免形成"万能特权通道"。新增豁免需改处理器源码，形成天然阻力。

## 2.2 全量合规审计（44 个订阅方法 / 12 个类）

### ✅ 合规（41 个）

| 类 | 方法 | 签名 |
|---|---|---|
| `HotfixActor` | compile / apply / revert / query | `String → String`（形式合规，**语义需改造，见 §2.3**） |
| `DoGroovyActor` | executeGroovyScripts（`:54`） | `String → String`（同上） |
| `ChatDataActor` | handleTest / handleRoomGet / handleMsgAppend（`:122` / `:142` / `:159`） | `String → JsonObject` / `Long → JsonObject` / `String → Long` |
| `HttpActor` | testMysql / testSleep（`:94` / `:116`） | `() → String` ×2 |
| `HttpTestActor` | simpleBack（`:19`） | `String → String` |
| `PlayerActor` | serverStartLogic（`:395`） | `String → void` |
| `PlayerActor` | onGatewayOffline（`:416`） | `RpcCmdEnvelope → void`（**豁免项** ✅） |
| `PlayerActor` | playerEvent（`:495`） | `RpcCmdEnvelope → RpcResponse`（**豁免项** + proto 返回 ✅） |
| `PlayerActor` | handleClientDisconnect（`:512`） | `RpcRequest → void`（proto ✅） |
| `PlayerActor` | onKickSlowPlayer（`:564`） | `Long → void` |
| 其余（`LoginActor` / `MainActor` 等） | — | 经盘点均为 proto / 基础类型 / void |

### ❌ 违规（3 个，集中在一个类）

| 类 | 方法 | 违规点 | 处置 |
|---|---|---|---|
| `MongoDbActor` | `Object mongoOperate(PbMongoOperateMsg)` `:166-167` | **返回 `Object`** —— 白名单外的逃逸口，编译器完全失能 | 收敛为具体类型；若确需多态返回，用 proto `oneof`（参照 `transport.proto:68-74` 的 `RpcResponse.oneof result` 设计） |
| `MongoDbActor` | `Object mongoQuery(PbMongoOperateMsg)` `:264-265` | 同上 | 同上 |
| `MongoDbActor` | `Object mongoBatch(PbMongoOperateMsg)` `:300-301` | 同上 | 同上 |

> 合规度 41/44。白名单落地成本低，且违规点集中，改造范围明确。

## 2.3 消除 Hotfix / Groovy 的 `proto → JSON String → proto` 纯损耗降级

### 现状：完整双向转换链（每个转换点已定位）

**Groovy（1 条链）**

| 环节 | 位置 | 动作 |
|---|---|---|
| ① proto → JSON | `RpcGroovyServiceImpl.java:53-60` | `new JsonObject().put("methodName",…).put("inputs",…)`，按 `hasContent` 放 `scriptContent` 或 `groovyPath` |
| ② 投递 | `:63` | `futureRequestEvent(GroovyEvent.EXECUTE_GROOVY_SCRIPTS, args.encode())` ← `encode()` 序列化成字符串 |
| ③ 解析 | `DoGroovyActor.java:55-57` | `new JsonObject(argsJson)` |
| ④ 结果 → proto | `RpcGroovyServiceImpl.java:70` | `String.valueOf(body)` 塞进 `GroovyExecuteResponse.result` |

**Hotfix（4 条链）**

| 环节 | 位置 | 动作 |
|---|---|---|
| compile ① | `RpcHotfixServiceImpl.java:44-46` | `sources` 逐条 `put(fqcn, source)` |
| compile ② | `:48` | `args.encode()` |
| compile ③ | `:204-219` | `new JsonObject((String) body)` → 逐字段重建 `HotfixCompileResponse` |
| **compile ④** | **`:215-216`** | **`ByteString.copyFrom(Base64.getDecoder().decode(a.getString("bytecode")))`** |
| **apply ①** | **`:183-191` `artifactsToJson`** | **`Base64.getEncoder().encodeToString(a.getBytecode().toByteArray())`** —— 字节码 Base64 编码后塞进 JSON 字符串 |
| apply ② | `:63-68` | `patchId` / `expectBuildId` / `dryRun` / `artifacts` → JSON |
| apply ③ | `:234-247` + `:250-256` | JSON → `HotfixApplyResponse` + 逐条 `HotfixClassResult` + `parseMode(String)` 字符串枚举反解 |
| revert | `:77-78` | JSON `patchId` |
| query | `:83`、`:94-115` | 投递字面量 `"{}"`；回程 JSON → `HotfixQueryResponse` |

**损耗量化**：字节码经历 `bytes → byte[] → Base64 String → JSON String → 解析 → Base64 decode → ByteString`。Base64 本身 **+33% 体积**，另加 JSON 转义与两次全量字符串拷贝。而 `playmore.rpc:271-276` 的 `HotfixArtifact.bytecode` **本来就是 `bytes` 字段**。

### 改造：直传 proto —— 零技术风险，项目内已有既有先例

**三条依据**：

1. `InJvmMessageCodec.transform()` 直接 `return o`（`api/.../verticle/codec/InJvmMessageCodec.java:21-23`）—— **引用传递、零拷贝、零序列化**；
2. `VertxUtil.buildOptions()` 已默认 `setCodecName(InJvmMessageCodec.CODEC_NAME)`（`:700-701`，注释"本地模式：直接使用内存引用，零拷贝"）；
3. **项目里已经在这么做**：`PlayerActor.playerEvent → RpcResponse`、`handleClientDisconnect(RpcRequest)`、`MongoDbActor.*(PbMongoOperateMsg)`。消息体经 InJvmMessageCodec 内存直传（Proto 不可变对象零拷贝）。

→ **Hotfix / Groovy 这条 JSON 链是全项目唯一的例外与倒退。**

**改动清单**

| 文件 | 改动 |
|---|---|
| `api/.../verticle/hotfix/HotfixActor.java` | 4 个签名改为：`HotfixCompileResponse compile(HotfixCompileRequest)`、`HotfixApplyResponse apply(HotfixApplyRequest)`、`HotfixApplyResponse revert(HotfixRevertRequest)`、`HotfixQueryResponse query(HotfixQueryRequest)`。体内 `new JsonObject(argsJson)` 取参 → `request.getXxx()`；结果 `JsonObject.toString()` → proto builder |
| `api/.../verticle/groovy/DoGroovyActor.java` | `String executeGroovyScripts(String)` → `GroovyExecuteResponse executeGroovyScripts(GroovyExecuteRequest)` |
| `api/.../rpc/provider/RpcHotfixServiceImpl.java` | **删除** `artifactsToJson`(`:183-191`)、`compileResponse`(`:193-221`)、`applyResponse`(`:223-248`)、`parseMode`(`:250-256`)，以及 5 个方法体内的 JSON 构造（`:44-46`、`:63-68`、`:77`、`:83`、`:131-135`）与解析（`:94-115`、`:148-156`）。每个方法收缩为：参数校验 → `futureRequestEvent(event, request)` → `.map(body -> (XxxResponse) body)` + `Throwable` 分支 |
| `api/.../rpc/provider/RpcGroovyServiceImpl.java` | 删 `:53-60` JSON 构造与 `:70` `String.valueOf` |
| `processor/.../SubscribeCodegenProcessor` | 新增签名白名单校验（见 §2.4） |
| `AGENTS.md` | 新增载荷白名单规则章节 |

**预期收益**：删除约 **150 行**手工转换代码；消除 Base64 +33% 膨胀与两次全量字符串拷贝；`HotfixClassResult` 3 字段的手工映射全部消失；`parseMode` 字符串枚举反解消失（proto 枚举 `HotfixMode` 本来就是强类型，`playmore.rpc:257-262`）；字段增删由 protobuf 在编译期保证两端一致。

## 2.4 规则上锁（编译期，零运行期成本）

在 `processor/` 的 `SubscribeCodegenProcessor` 生成 dispatcher 时增加校验，违规 `Diagnostic.Kind.ERROR`：

```
校验 @Subscribe / @ExternalSubscribe 方法：
  1. 参数个数 ≤ 1
  2. 参数类型 ∈ 白名单
  3. 返回类型 ∈ 白名单 ∪ {void}
  4. record：仅当 FQCN ∈ EXEMPT_RECORDS（常量集合，当前 = {"org.playmore.api.rpc.RpcCmdEnvelope"}）
     时通过，其余 record 一律报错
  5. 显式拒绝：Object、List/Map/Set、数组、未实现 Message 的自定义类
  6. 错误信息须列出白名单，便于开发者自查
```

**验证方式**：故意写 `@Subscribe public Object f(List<String> a)` 应编译失败并给出明确提示；`@Subscribe public void f(SomeOtherRecord r)` 应编译失败；`MongoDbActor` 3 处改造后全量编译通过；hotfix（compile→apply→query）+ Groovy（远程源码 / 本地脚本双模式）全链路回归。

---

# 议题三：让 gRPC 接口清晰明了

## 3.1 术语边界：EventBus 不是 RPC（硬证据）

| 证据 | 位置 | 说明 |
|---|---|---|
| 运行在**本地模式** | `api/.../server/ServerBootstrap.java:183` `VertxHolder.init(Vertx.vertx(vertxOptions))` | 是 `Vertx.vertx()` 而非 `clusteredVertx()` → 无 ClusterManager，**EventBus 物理上无法跨进程** |
| 编解码器**只在同 JVM 有效** | `api/.../verticle/codec/InJvmMessageCodec.java:11-18` | `encodeToWire()` **空实现**、`decodeFromWire()` **返回 null** → 一旦启用集群，消息内容会**静默丢失**。这是**不可逆的单机设计** |
| 默认 codec 即它 | `VertxUtil.java:700-701`、`:718-719` | 所有事件默认 `setCodecName(InJvmMessageCodec.CODEC_NAME)` |
| 历史决策已完成 | `REFACTOR_LOG.md:16`（06 EventBus 集群通讯 → gRPC + etcd）、`:73`（19 Gateway/Game 切本地 Vertx 模式，移除集群 EventBus 依赖）、`:74`（20 Chat 去除 EventBus 集群，移除 Infinispan） | 三条独立记录，状态均 ✅ |
| 舍弃动因 | `REFACTOR_LOG.md:13`（03 Infinispan 13→14→15 升级，JDK 25 兼容性）、`:69-72`（15~18：Consumer 配置驱动 / 方法级治理 / Provider DI / RpcResponse oneof） | ① Infinispan/JGroups 的 JDK 25 兼容性维护成本；② 集群 EventBus **无服务治理能力**——分组隔离/灰度、超时、重试、熔断、负载均衡、一致性哈希亲和、方法级覆盖，这些全部由 gRPC+etcd 方案提供（见 `game/.../transport.conf:63-92`）；③ 无强类型契约（EventBus 载荷是 `Object`）；④ 无独立可观测（gRPC 有 interceptor + OTel span） |

**术语约定（写进 AGENTS.md）**

> - **EventBus = 进程内 Actor 邮箱**（单机、零拷贝引用传递、串行消费）。**不是 RPC**，不参与服务发现与治理。`AGENTS.md §1` 标题建议由"EventBus 消费地址"明确为"**进程内 Actor 消息（非 RPC）**"，与 RPC 章节彻底分节。
> - **gRPC（`playmore.rpc` DSL）= 唯一的跨进程 RPC**。
> - **客户端协议（`@CmdHandler` + cmdId）= 对外接入层**，第三类，也不叫 RPC。
> - 唯一交界点：`EventBusForwardCmd`（`playmore.rpc` 的 `eventbus_forward` 段，cmdId 9201~9300）—— 由**跨进程 gRPC** 承载"投递到对端进程内 EventBus"的语义，仍是 gRPC，不是集群 EventBus。

**顺带清理 6 处过时表述**（纯注释/日志，零功能风险，但持续误导读者）：
`common/server/GracefulShutdown.java:242-243`（"离开集群…Infinispan/JGroups nodeLeft"）、`game/.../component/net/NetComponent.java:172` 与 `:176`（`TODO: 通过集群 EventBus 通知`）、`game/.../SyncRpcOfflineTask.java:10`（`@Description: 使用 Vert.x 集群 EventBus`）、`api/.../config/ExportServiceListener.java:26`（日志"Vert.x 集群 EventBus 服务就绪"）、`api/.../util/VertxUtil.java:149` 与 `api/.../util/HandlerUtil.java:48`（注释"集群 EventBus 通信异常"）。

## 3.2 现状：一个逻辑服务 9 个类型，3 个同名

以 `RpcGatewayService` 为例（`RpcGameService` / `RpcChatService` / `RpcGroovyService` / `RpcHotfixService` 完全同构）：

| # | 全限定名 | 身份 | 关键签名 | 引用状况 |
|---|---|---|---|---|
| 1 | `api.rpc.gateway.RpcGatewayService` | **手写**业务接口 | `asyncGameMessage(RpcRequest)` / `batchAsyncGameMessage(BatchRpcRequest)` | **零引用死代码**；方法名与 proto 的 `asyncMessage` **不一致**，最大误导源 |
| 2 | `common.gen.grpc.RpcGatewayService` | 旧生成器空别名（`:21-22` `extends RpcGatewayServiceGrpc.AsyncService`） | 无 | 仅 `ProviderProxyFactory.java:9-11` 引 3 个；同目录 `RpcGroovyService` / `RpcHotfixService` **零引用** |
| 3 | `common.transport.proto.RpcGatewayService` | vertx-grpc codegen **正式契约** | `Future<EmptyResponse> asyncMessage(GatewayMessage)` 等 3 个（`:28-36`） | 生成链正式产物 |
| 4 | `…proto.RpcGatewayServiceService` | vertx-grpc 服务端绑定 | | 生成物 |
| 5 | `…proto.RpcGatewayServiceGrpcService` | grpc-java 服务端 | | 生成物 |
| 6 | `…proto.RpcGatewayServiceClient` | Future 客户端 | | 生成物 |
| 7 | `…proto.RpcGatewayServiceGrpcClient` | grpc-java 客户端 | | 生成物 |
| 8 | `…grpc.sink.RpcGatewayServiceSink` | 业务分发接口（`:27-35`） | `void asyncMessage` / `void batchAsyncMessage` / `Future<…> disconnect` | 生成物，模块实现 |
| 9 | `…grpc.provider.RpcGatewayServiceImpl` | Provider 骨架 | | 生成物 |

**根因：三套生成路径并存，旧的没退役。**

| 生成器 | 产出 | 状态 |
|---|---|---|
| `game/.../codegen/RpcCodeGenerator.java` | `transport.proto` + `*Sink` + `*ProviderImpl`；`:45` 仍持有 `ALIAS_PACKAGE = "org.playmore.common.gen.grpc"` | 新，主线 |
| `game/.../codegen/GrpcServiceAliasGenerator.java:41` | `common/gen/grpc/*`（5 个空别名） | **旧，应退役**；`generate.bat:276` 仍在 `[7/9]` 执行，`:306-310` 还列为验收项 |
| protoc + `VertxGrpcStubRunner`（`generate.bat:256-271`） | `transport/proto/*`（25 个，**写入源码树**） | **待退役 → 见议题四**；原理留档见附录 A |

**新增一个 gRPC 接口现需改 5 处**：① `playmore.rpc` 加 `message` + `rpc` → ② 跑 `generate.bat` → ③ `transport.conf` 手配 `providers[].{grpc-class,impl}` 与 `consumers[].{grpc-class,providers,group,load-balance,cluster,timeout,retries,methods{}}`（`game/.../transport.conf:43-92`）→ ④ Guice 手写 `bind(XxxSink.class).to(XxxImpl.class)` → ⑤ 写 Sink 实现。

> **信息重复的铁证**：`playmore.rpc:393-435` 已声明 8 个 `provider Xxx : Service { module = "game"; port = 50051; }`，`transport.conf:43-58` 却要把同样信息用 `grpc-class` + `impl` 再写一遍。**DSL 已知全部信息，却没生成配置。**

## 3.3 关于「底层绑定类移到 `.internal` 子包」的技术验证结论

> **结论：技术上做得到，但本项目里边际收益很低，且与决策 1（不改包名）冲突。决定不做物理移包，改用 ArchUnit + 文档约束。**

### 验证 ①：不能通过参数控制输出包名

`VertxGrpcStubRunner` 只接受 3 个参数（`descriptorSet` / `fileToGenerate` / `outputDir`，`:44-51`），输出路径直接取官方生成器返回的相对路径（`:88-91`）：

```java
for (CodeGeneratorResponse.File file : response.getFileList()) {
    Path outputFile = outputDir.resolve(file.getName());
    ...
}
```

`file.getName()` 由 `io.vertx.grpc.plugin.VertxGrpcGenerator` 按 proto 的 `java_package` 生成，**无参数可调**。

### 验证 ②：改 `java_package` 不可行（与决策 1 直接冲突）

若把 `transport.proto` 的 `java_package` 改为 `…transport.proto.internal`，会**连带把所有 message 类一起搬走** —— `RpcRequest` / `RpcResponse` / `GatewayMessage` / `BatchGatewayMessage` / `PbChatMsg` / `PbChannelId` / `RpcRouteMeta` / `EmptyResponse` / `GroovyExecute*` / `Hotfix*`（20+ 个），而这些被 `api` / `game` / `gateway` / `chat` 全仓大量 import。**这是全项目最大规模的 import 改动，与「不改包名」决策直接矛盾。❌**

### 验证 ③：可行路径只剩「后处理」，但引入维护负担

在 `VertxGrpcStubRunner:87-94` 的写文件循环里加一层转换：对 service stub 文件改写 `package` 声明、调整输出路径、为原包类补 `import`。代码量不大，但等于**对官方生成器输出做文本改写** —— 升级 vertx-grpc 版本时存在失配风险。

### 验证 ④（关键）：底层类的实际引用面已极小，物理隔离收益不大

`Rpc*ServiceGrpcService`（5 个）全仓引用点：

| 引用方 | 类型 |
|---|---|
| `game/transport.conf:45,50,55`、`gateway/transport.conf`、`chat/transport.conf` | **配置字符串**（非 Java import） |
| `common/.../transport/grpc/provider/ProviderFutureProxyFactory.java` | 框架内部（合理） |
| `common/src/test/.../ProviderFutureProxyFactoryTest.java` | 测试 |
| `api/.../rpc/provider/RpcGroovyServiceImpl.java:18` | **仅 Javadoc 注释**中提及 |

→ **业务代码零 import。** 而 §3.4 第 3 步（DSL 生成 `transport.conf`）落地后，那些配置字符串也变成生成物，实际引用面收缩到 1 个框架类 + 1 个测试。

同时：物理移到 `.internal` 子包**并不能阻止 IDE 自动补全把它们列出来**（同一 jar、public 类型），"视觉噪音"依旧存在。真正解决"分不清接口是谁"的是**命名词表（第 2 步）+ 接口地图（第 4 步）**。

### 采纳决定

| 方案 | 采纳 | 理由 |
|---|---|---|
| **仅文档 + ArchUnit 禁止业务引用** | ✅ **采纳** | 零风险、零生成器改动、与决策 1 一致；ArchUnit 在测试期报错，约束强度等价于物理隔离 |
| 改 `java_package` 移包 | ❌ | 连带 20+ message 类全仓改 import，与决策 1 矛盾 |
| `VertxGrpcStubRunner` 后处理移包 | ❌ 已废弃 | Runner 本身将在议题四中退役，此路不复存在 |

> **补充（议题四定稿后）**：本节"视觉噪音无解"的结论已被 **§4.3 推翻** —— 把 stub 产物从源码树移到 `target/`，比移到 `.internal` 子包**更彻底**（源码树里完全看不到、grep 不命中、git diff 不被淹没），且不需要改 `java_package`、不需要改生成器。
> **本节的采纳决定（不做物理移包 + ArchUnit 约束）维持不变**，视觉噪音问题由议题四免费解决。

## 3.4 四步方案

### 第 1 步：删死代码，同名收敛 3 → 1（纯删除，零风险）

| 动作 | 文件 |
|---|---|
| 删手写死接口 | `api/src/main/java/org/playmore/api/rpc/gateway/RpcGatewayService.java` |
| `ProviderProxyFactory` 改引正式契约 | `common/.../transport/grpc/provider/ProviderProxyFactory.java:9-11`：`common.gen.grpc.{RpcChatService,RpcGameService,RpcGatewayService}` → `common.transport.proto.*` |
| 删整个别名包 | `common/src/main/java/org/playmore/common/gen/grpc/`（5 文件） |
| 退役旧生成器 | 删 `game/.../codegen/GrpcServiceAliasGenerator.java`；`RpcCodeGenerator.java:45` 去掉 `ALIAS_PACKAGE` 常量及产出逻辑 |
| 清理构建脚本 | `generate.bat`：删 `[7/9]` 段（`:273-281`）、删 `:306-310` 别名验收、删 `:334` 说明行；步骤编号 9 → 8 |

**效果**：`RpcGatewayService` 同名 3 → 1。

### 第 2 步：后缀词表 —— 每个后缀唯一含义，禁止叠词

| 后缀 | 唯一含义 | 归属 | 当前名 → 目标名 |
|---|---|---|---|
| `XxxService` | gRPC 契约接口（**唯一**） | `transport.proto` | `RpcGatewayService` ✅ 不变 |
| `XxxSink` | 业务分发接口（**唯一需手写实现的**） | `transport.grpc.sink` | `RpcGatewayServiceSink` ✅ 不变 |
| `XxxProvider` | Provider 骨架（服务端） | `transport.grpc.provider` | `RpcGatewayServiceImpl` → **`RpcGatewayServiceProvider`**（去掉万能的 `Impl`） |
| （客户端代理） | 调用侧入口 | `transport.proto` | `RpcGatewayServiceClient` —— **由 `VertxGrpcStubRunner` 生成，预计不可改名**，保持原名（见遗留项 2） |
| （底层绑定） | grpc-java / vertx-grpc 内部绑定 | `transport.proto` | `…ServiceService` / `…GrpcService` / `…GrpcClient` → **保持原名不动**（官方产物），在 AGENTS.md 标注"底层绑定，业务禁止直接引用"，由 ArchUnit 守住（见 §3.3） |

**业务开发者只需认识 3 个名字**：`XxxService`（契约）/ `XxxSink`（我要实现的）/ `XxxClient`（我要调用的）。

### 第 3 步：DSL 成为唯一真相源 —— 5 处改动压到 2 处

扩展 `RpcCodeGenerator`，新增两类产物：

**(a) 生成 `transport-generated.conf`**（各模块 `src/main/resources/`）

- 输入：`playmore.rpc` 的 `provider` / `consumer` 块（已有 `module` / `port`，需补 `impl` / `sink` / 治理默认值字段）
- 输出：`providers = [...]` 与 `consumers = [...]` 全量片段
- 人工 `transport.conf` 收缩为只保留**环境相关项**：`server-type` / `group` / `grpc.{port,host}` / `etcd.*` / `health-check.*` / `shutdown-wait-seconds`，以及**方法级治理覆盖**（`methods { disconnect { timeout = 3000 } }` 这类调优值），并 `include "transport-generated.conf"`

**(b) 生成 Guice Module**（如 `TransportSinkModule`）

- `playmore.rpc` 的 provider 块补一行 `sink = "org.playmore.game.xxx.GatewaySinkImpl";`
- 生成 `bind(XxxSink.class).to(XxxSinkImpl.class)`，消除手写 `bind`
- 绑定缺失在**生成期**即失败（早于当前的启动期失败）

**改造后新增接口的完整步骤（2 处）**：① 改 `playmore.rpc` → 跑 `generate.bat`；② 写 `XxxSink` 实现类。

### 第 4 步：接口地图 `docs/rpc-catalog.md`（生成物）

`generate.bat` 新增一步，从 `playmore.rpc` 生成：

| Service | 方法 | 请求 → 响应 | dispatch | reply | Provider 模块:端口 | Sink 实现 |
|---|---|---|---|---|---|---|
| `RpcGameService` | `Cast` | `RpcRequest → EmptyResponse` | `game_message` | false | game:50051 | … |
| `RpcGameService` | `Call` | `RpcRequest → RpcResponse` | `game_message` | true | game:50051 | … |
| `RpcHotfixService` | `Compile` | `HotfixCompileRequest → HotfixCompileResponse` | `none` | true | game:50051 / gateway:50060 / chat:50070 | `RpcHotfixServiceImpl` |
| …（共 5 service / 16 方法） | | | | | | |

与既有 `docs/protocol-catalog.json`（客户端 cmdId 账本，`generate.bat:340`）形成对照：**一份看客户端协议，一份看跨进程 RPC。**

## 3.5 gRPC 治理规则（AGENTS.md 新增章节）

```
1. 跨进程调用一律走 gRPC（playmore.rpc DSL）；禁止任何形式的跨进程 EventBus。
2. playmore.rpc 是 RPC 唯一真相源。transport.proto / *Sink / *Provider /
   transport-generated.conf / Guice Module / rpc-catalog.md 全部为生成物，
   文件头标注"禁止手改"，CI 校验 generate 后 git diff 为空。
3. 手写代码只允许出现在 *Sink 实现类。
4. 业务代码只能引用三类名字：XxxService（契约）/ XxxSink（实现）/ XxxClient（调用）；
   禁止引用 *ServiceService / *GrpcService / *GrpcClient（底层绑定，ArchUnit 守护，
   例外白名单：ProviderFutureProxyFactory 及其测试）。
5. 禁止跨模块同名接口。
6. 新增 service / rpc 方法必须在 playmore.rpc 写注释（会带入生成物 Javadoc 与 rpc-catalog）。
```

**验证方式**：`generate.bat` 幂等（重跑 `git diff` 为空）；`grep -r "gen.grpc"` 全仓无命中；ArchUnit 校验 import 白名单；四服务启动 + gateway↔game 回包 / chat Cast&Call 直通 / hotfix 四方法 / groovy 双模式全链路回归。

---

# 议题四：退役 `VertxGrpcStubRunner`，回归标准 Maven 生成链

## 4.1 背景澄清：被拦的不是"exe"，是 winRun4J shim

必须先纠正一个容易误解的前提 —— **项目现在本来就在用 exe 插件，而且工作正常**：

| 插件 | 配置位置 | 形式 | 状态 |
|---|---|---|---|
| `protoc` | `common/pom.xml:181` `com.google.protobuf:protoc:3.25.5:exe:${os.detected.classifier}` | Maven 仓库下载的**官方预编译 exe** | ✅ 正常 |
| `protoc-gen-grpc-java` | `common/pom.xml:190` `io.grpc:protoc-gen-grpc-java:1.76.0:exe:${os.detected.classifier}` | 同上 | ✅ 正常 |
| `vertx-grpc-protoc-plugin2` | 未配置在 pom（改用 `VertxGrpcStubRunner` 绕行） | **只有 jar，无 exe 分发** | ❌ 被绕开 |

**根因**：`vertx-grpc-protoc-plugin2` 在 Maven 仓库里**只提供 jar**。xolstice 的 `protobuf-maven-plugin` 遇到 JVM 插件时，会在 `target/` 里**现场生成一个未签名的 winRun4J wrapper exe** 来充当 protoc 插件 —— 触发安全软件"未签名 exe 被 java/cmd 进程拉起"的行为规则的正是这个动态生成的 shim，而不是从仓库下载的官方签名 exe。

→ 所以"还原成 exe 方式"的准确含义是：**让 xolstice 重新去生成 winRun4J shim**。

## 4.2 方案选型：**已选定方案 B**

### 4.2.1 三方案对比（结论）

| 方案 | 做法 | 结论 |
|---|---|---|
| A | xolstice 加 `<protocPlugins>`，让它继续生成 winRun4J shim | ❌ 未选。仍依赖动态生成的未签名 shim，换机器 / 换同事 / 换 CI agent 都可能再次触发拦截，需长期维护安全软件白名单 |
| **B** | **换用 `io.github.ascopes:protobuf-maven-plugin`，JVM 插件在 JVM 内运行** | ✅ **选定**。从机制上不产生任何 wrapper exe，拦截问题不可能复现；同时替换掉停更的 xolstice 0.6.1 |
| C | 保持现状（自制 `VertxGrpcStubRunner`） | ❌ 未选。`:63-64` 反射写私有字段 `generateClient`/`generateService`，上游改字段名即 `NoSuchFieldException`，是升级 Vert.x 的首要爆点 |

**选定插件坐标**：`io.github.ascopes:protobuf-maven-plugin:5.1.8`（最新版，发布于 2026-08-10）

> ⚠️ **语法已在 4.x 变更**：早期版本的 `<binaryMavenPlugins>` / `<jvmMavenPlugins>` / `<protocVersion>` 已收敛为**统一 `<plugins>` 容器 + `kind` 属性**。网上大量教程仍是旧写法，照抄会失效。下方配置按 5.1.8 语法给出。

### 4.2.2 目标 `common/pom.xml` 配置（可直接照抄）

```xml
<build>
  <!-- ① 删除 <extensions> 整段：本插件自动解析平台，不再需要 os-maven-plugin -->

  <plugins>
    <plugin>
      <groupId>io.github.ascopes</groupId>
      <artifactId>protobuf-maven-plugin</artifactId>
      <version>5.1.8</version>

      <configuration>
        <!-- protoc 本体：仍用 Maven Central 的官方签名 exe，版本与 protobuf-java 对齐 -->
        <protoc kind="binary-maven">
          <version>3.25.5</version>
        </protoc>

        <!-- proto 源目录（覆盖默认的 src/main/protobuf） -->
        <sourceDirectories>
          <sourceDirectory>${project.basedir}/src/main/proto</sourceDirectory>
        </sourceDirectories>

        <!-- well-known types：见 4.2.5 待验证项 ③，验证通过后本段可整体删除 -->
        <importPaths>
          <importPath>${project.basedir}/src/main/proto-include</importPath>
        </importPaths>

        <!-- 与现状保持一致的输出目录（不写则默认 target/generated-sources/protobuf） -->
        <outputDirectory>${project.build.directory}/generated-sources/protobuf/java</outputDirectory>

        <!-- 行为对齐：见 4.2.4 坑位 ① -->
        <embedSourcesInClassOutputs>false</embedSourcesInClassOutputs>

        <plugins>
          <!-- grpc-java：平台相关的官方签名 exe（与现状同源，不变） -->
          <plugin kind="binary-maven">
            <groupId>io.grpc</groupId>
            <artifactId>protoc-gen-grpc-java</artifactId>
            <version>1.76.0</version>
          </plugin>

          <!-- Vert.x gRPC：jar 形式的 JVM 插件，由本插件自动 bootstrap，
               不生成 wrapper exe —— 这正是 VertxGrpcStubRunner 的替代品 -->
          <plugin kind="jvm-maven">
            <groupId>io.vertx</groupId>
            <artifactId>vertx-grpc-protoc-plugin2</artifactId>
            <version>5.0.10</version>
            <!-- 见 4.2.5 待验证项 ①：若 jar 自带 Main-Class 则本行可省略 -->
            <mainClass>io.vertx.grpc.plugin.VertxGrpcGenerator</mainClass>
          </plugin>
        </plugins>
      </configuration>

      <executions>
        <execution>
          <goals>
            <!-- ② 单 goal 取代原来的 compile + compile-custom 两个 execution -->
            <goal>generate</goal>
          </goals>
        </execution>
      </executions>
    </plugin>

    <!-- ③ 删除 build-helper-maven-plugin 整段：
         registerAsCompilationRoot 默认 true，输出目录自动注册为编译根 -->
  </plugins>
</build>
```

**净效果**：`common/pom.xml` 的 `<build>` 从「1 个 extension + 2 个插件 + 3 个 execution」收敛为「**1 个插件 + 1 个 execution**」。

### 4.2.3 配置项迁移映射表

| 现状（xolstice 0.6.1） | 位置 | 目标（ascopes 5.1.8） |
|---|---|---|
| `os-maven-plugin` extension | `:166-172` | **删除**（自动解析平台） |
| `<protocArtifact>…:exe:${os.detected.classifier}</protocArtifact>` | `:181` | `<protoc kind="binary-maven"><version>3.25.5</version></protoc>` |
| `<protoSourceRoot>` | `:182` | `<sourceDirectories>` |
| `<additionalProtoPathElements>` | `:183-185` | `<importPaths>` |
| `<outputDirectory>` | `:186` | `<outputDirectory>`（同名） |
| `<clearOutputDirectory>false</clearOutputDirectory>` | `:187` | `<cleanOutputDirectories>` 默认即 `false`，**可省略** |
| `<addSources>true</addSources>` | `:188` | `<registerAsCompilationRoot>` 默认 `true`，**可省略** |
| `<pluginId>grpc-java</pluginId>` + `<pluginArtifact>` | `:189-190` | `<plugin kind="binary-maven">` |
| execution `compile-proto`（goal `compile`） | `:193-198` | 合并进单个 `generate` |
| execution `compile-grpc`（goal `compile-custom`） | `:199-207` | 合并进单个 `generate` |
| `<temporaryProtoFileDirectory>` | `:205` | **删除**（新插件无此概念） |
| `build-helper-maven-plugin` 整段 | `:211-229` | **删除**（`registerAsCompilationRoot` 接管） |
| （无）Vert.x stub 生成 | `generate.bat:253-271` | `<plugin kind="jvm-maven">` |

### 4.2.4 三个行为变化需要注意（坑位）

**① `embedSourcesInClassOutputs` 默认值不同（务必显式关闭）**
新插件从 4.0.0 起该项**默认 `true`**，会把编译的 `.proto` 源文件一并打进产物 jar。xolstice 无此行为。若不显式设为 `false`，fat jar 体积会增加，且 proto 契约会随发布物外泄。**已在 4.2.2 配置中显式关闭。**

**② 自动从项目依赖发现 proto**
新插件会扫描 `compile` / `provided` / `system` scope 依赖中的 `*.proto` 并自动加入 import path。这是好事（见待验证项 ③），但也意味着**行为不再由 `<importPaths>` 完全控制**。若出现"同一个 `google/protobuf/any.proto` 被解析两次"之类的冲突，用 `<ignoreProjectDependencies>true</ignoreProjectDependencies>` 关闭该特性。

**③ 增量编译默认开启**
`<incrementalCompilation>` 默认 `true`，只重建变更文件。好处是构建变快；副作用是**`cleanOutputDirectories` 会被强制视为 `false`**。若怀疑产物不一致，用 `mvn clean` 或临时 `-Dprotobuf.compiler.incremental=false` 排查。

### 4.2.5 落地时需验证的 3 个点

| # | 待验证 | 验证方法 | 兜底 |
|---|---|---|---|
| ① | `kind="jvm-maven"` 是否需要显式 `<mainClass>` | 先按 4.2.2 带 `<mainClass>` 配置跑通；再试删掉该行看是否仍成功（取决于 `vertx-grpc-protoc-plugin2` 的 jar 是否带 `Main-Class` manifest） | 保留 `<mainClass>io.vertx.grpc.plugin.VertxGrpcGenerator</mainClass>`（Vert.x 官方文档在 xolstice 下也是这么写的） |
| ② | 生成结果是否与现有 25 个 stub **逐字节一致** | 迁移前先备份 `common/src/main/java/.../transport/proto/` 全部 25 个文件；迁移后与 `target/generated-sources/` 产物做 diff（忽略换行风格，仓库 `core.autocrlf=true`） | 若有差异，逐个确认是插件版本差异还是配置差异；`VertxGrpcStubRunner:63-64` 强制开启了 `generateClient` + `generateService`，需确认新链路两者都开 |
| ③ | `src/main/proto-include`（11 个手工维护的 `google/protobuf/*.proto` 副本）能否删除 | 新插件会自动从 `protobuf-java` 依赖中发现 well-known types。删掉 `<importPaths>` 与该目录后重新生成，看 `transport.proto:9` 的 `import "google/protobuf/any.proto"` 是否仍能解析 | 保留该目录与 `<importPaths>` 配置（无害，只是冗余） |

> 待验证项 ③ 若通过，可**额外删掉 11 个手工维护的 proto 副本** —— 这些文件与 protobuf-java 版本存在静默漂移风险（升级 protobuf 时容易忘记同步），删掉是净收益。

## 4.3 连带决策：输出位置从源码树改到 `target/` —— 顺带解决议题三的视觉噪音

### 现状不一致

同一套 proto，产物却分在两处：

| 产物 | 输出位置 | 进 git |
|---|---|---|
| message 类（`RpcRequest` / `RpcResponse` / `GatewayMessage` …）+ grpc-java `*Grpc` | `target/generated-sources/protobuf/java`（`common/pom.xml:186`） | ❌ |
| **Vert.x stub 25 个**（`*Service` / `*ServiceService` / `*GrpcService` / `*Client` / `*GrpcClient`） | **`common/src/main/java/org/playmore/common/transport/proto/`**（`generate.bat:265`） | ✅ **进源码树** |

改用 Maven 插件后，stub 会自然输出到 `target/generated-sources/protobuf/java` —— 与 message 类归位一致。
`build-helper` 已把该目录注册为源码根（`common/pom.xml:224`），**无需额外配置即可被 IDE 识别**。

### 🎯 这带来一个免费的大收益：议题三 §3.3 的结论可以升级

之前讨论"把底层绑定类移到 `.internal` 子包"时，结论是「做不到，且移了也挡不住 IDE 补全」。
但**把它们移出源码树，比移到子包更彻底**：

| 维度 | 移到 `.internal` 子包 | **移到 `target/`（本方案）** |
|---|---|---|
| 源码树里能否看到 | ✅ 看得到（仍是 25 个 .java） | ❌ **完全看不到** |
| `grep` / 全局搜索是否命中 | ✅ 命中（噪音） | ❌ **不命中** |
| IDE 自动补全是否列出 | ✅ 仍列出 | ⚠️ 仍列出，但归在 "Generated Sources" 分类，可辨识 |
| git diff 是否被生成物淹没 | ✅ 会 | ❌ **不会** |
| 是否需要改 `java_package` | 需要（与决策 1 冲突） | **不需要** ✅ |
| 是否需要改生成器 | 需要文本后处理 | **不需要** ✅ |

→ **议题三 §3.3 的"不做物理移包 + ArchUnit 约束"决定维持不变，但视觉噪音问题由本议题免费解决。**
→ **遗留项 2（`*Client` 能否改名 `*Stub`）变得无关紧要** —— 类既然不在源码树里，命名噪音已不可见，无需再折腾。

### 权衡（需要接受的代价）

- clone 后必须先跑一次构建，IDE 才能解析这些类（与 message 类现状一致，团队已习惯）
- 全文检索找不到 stub 源码；需要看实现时去 `target/generated-sources/` 或反编译
- **需要 `git rm` 源码树里现存的 25 个文件**，并在 `.gitignore` 确认不会再被误提交

## 4.4 改动清单

| 文件 | 改动 |
|---|---|
| `common/pom.xml` | 按 §4.2.2 整体替换：`<extensions>`（os-maven-plugin）删除；xolstice 插件 → `io.github.ascopes:protobuf-maven-plugin:5.1.8`；`build-helper-maven-plugin` 删除。`<build>` 从「1 extension + 2 插件 + 3 execution」收敛为「1 插件 + 1 execution」 |
| `game/.../codegen/VertxGrpcStubRunner.java` | **整个删除**（103 行） |
| `generate.bat` | 按附录 A.6 清单逐条清理（8 处）：删 `[6.5/9]` 整段（`:253-271`）、`:193` 编译列表去掉 `VertxGrpcStubRunner.java`、删 `:152-161` 手动下载 `vertx-grpc-protoc-plugin2` 逻辑、删 `:264` 的 `VERTX_GRPC_CP`、删 `:257` 的 `PROTOC_EXE` 硬编码、`:311-315` 产物校验改指 `target/`；`[6/9]` 的 `mvn protobuf:compile -pl common` 改为 `mvn generate-sources -pl common`（单 goal 已含全部产物）；步骤重新编号 |
| `common/src/main/java/org/playmore/common/transport/proto/` | **`git rm` 25 个生成文件**（改由 `target/` 产出）。**删除前先备份，用于 §4.2.5 待验证项 ② 的 diff 比对** |
| `common/src/main/proto-include/`（11 个文件） | §4.2.5 待验证项 ③ 通过后**一并删除**（连同 `<importPaths>` 配置）；否则保留 |
| `generate.sh` | 无需改动（`:6-9` 已声明弃用） |
| `docs/`、`AGENTS.md` | 更新生成链说明；附录 A 转为历史留档 |

**预期收益**

- 删除自制 Runner 103 行 + `generate.bat` 约 30 行胶水；
- 消除反射私有字段（`generateClient` / `generateService`）的升级爆点；
- 源码树减少 25 个生成文件（+ 可能再减 11 个 proto 副本）；
- `common/pom.xml` 的 `<build>` 从 3 个 execution 收敛为 1 个，并去掉 `os-maven-plugin`、`build-helper-maven-plugin` 两个辅助插件；
- 获得**增量编译**（新插件默认开启），proto 未变更时不重建；
- 生成链回归"一条 `mvn` 命令"的标准形态，脱离 2018 年后停更的 xolstice 0.6.1。

## 4.5 实施顺序（分步执行清单）

> **总原则：先验证、后删除。** 每一步都保留可回退状态，任何一步失败都能退回上一步，不留半成品。

### 🕳️ 开工前必须知道的坑：同包同名重复类

源码树的 `common/src/main/java/org/playmore/common/transport/proto/`（25 个 stub）与新插件产出的 `target/generated-sources/protobuf/java/org/playmore/common/transport/proto/`（同样 25 个）**包名、类名完全相同**。

`maven-compiler-plugin` 会把两个源码根一起纳入编译 → **重复类编译错误**。

→ 因此**必须先把源码树的 25 个文件移走，再启用新插件**，两者不能并存。同理，`generate.bat` 的 `[6.5/9]` 若仍在运行，会把 stub 重新写回源码树，**必须先停掉**。

### Step 0：建立基线（不改任何东西）

| 动作 | 命令 / 说明 |
|---|---|
| 确认当前构建是绿的 | `generate.bat` 跑通 → `mvn clean package -DskipTests` 通过 |
| 备份 25 个 stub 到**仓库外**目录 | 例：`xcopy /E /I common\src\main\java\org\playmore\common\transport\proto %TEMP%\stub-baseline` |
| 记录基线清单 | 文件名列表 + 各文件 SHA256（供 Step 3 diff） |

**回滚点**：无改动，随时可停。

### Step 1：停掉旧生成路径 + 移走源码树 stub

| 动作 | 说明 |
|---|---|
| 注释掉 `generate.bat` 的 `[6.5/9]` 整段（`:253-271`） | **先注释不删**，便于回滚 |
| 从源码树移除 25 个 stub | `git rm -r common/src/main/java/org/playmore/common/transport/proto/` |

> 此时项目**处于不可编译状态**（stub 缺失），属预期，Step 2 后恢复。

**回滚点**：`git checkout -- .` 即可完全还原。

### Step 2：替换 `common/pom.xml` 插件配置

按 §4.2.2 完整替换：删 `<extensions>`、xolstice → `io.github.ascopes:protobuf-maven-plugin:5.1.8`、删 `build-helper-maven-plugin`。

**回滚点**：`git checkout -- common/pom.xml`。

### Step 3：生成并做产物 diff（本议题最关键的一步）

```bash
mvn clean generate-sources -pl common
```

| 验证项 | 期望 |
|---|---|
| 产物目录 | `common/target/generated-sources/protobuf/java/org/playmore/common/transport/proto/` 下出现 **25 个 stub + 全部 message 类 + `*Grpc` 类** |
| **逐文件 diff** | 与 `%TEMP%\stub-baseline` 比对，**忽略换行风格**（仓库 `core.autocrlf=true`，逐字节比会全量飘红） |
| 重点确认 | `*Client` 与 `*Service` 两类**都要存在** —— 旧 Runner 在 `:63-64` 强制开启了 `generateClient` + `generateService`，需确认新链路默认也都开 |

**若 diff 有差异**：先判断是插件版本差异还是配置差异，不要急着往下走。必要时回到 §4.2.5 待验证项 ①（`mainClass`）复核。

**回滚点**：Step 1 + Step 2 的 `git checkout`。

### Step 4：全量编译 + 全链路回归

```bash
mvn clean package -DskipTests
```

| 重点验证对象 | 原因 |
|---|---|
| `ProviderProxyFactory` / `ProviderFutureProxyFactory` | 直接引用 stub 类型 |
| 4 个 `transport.conf` 的 `grpc-class` 字符串 | 反射加载，类在 `target` 还是源码树都不影响 classpath，但要实跑确认 |
| 四服务启动 | gateway↔game 回包 / chat Cast&Call 直通 / hotfix 四方法 / groovy 双模式 |
| IDE | Reimport Maven，确认生成目录被识别为源码根（`registerAsCompilationRoot` 默认 true，**不再需要 build-helper**） |

**回滚点**：此步通过前，前三步的改动仍可整体 `git checkout` 还原。

### Step 5：确认无误后正式清理（此步之后不再回退）

| 动作 | 位置 |
|---|---|
| 删除 `VertxGrpcStubRunner.java` | `game/src/main/java/org/playmore/game/codegen/`（103 行） |
| 按附录 A.6 清单逐条清理 `generate.bat` | 8 处：`:193` 编译列表、`:152-161` 手动下载、`:253-271` 整段（由注释改为删除）、`:257` `PROTOC_EXE`、`:264` `VERTX_GRPC_CP`、`:311-315` 产物校验、`build/transport-desc.pb` 中间产物、**步骤重新编号** |
| `[6/9]` 命令替换 | `mvn protobuf:compile -pl common` → `mvn generate-sources -pl common`（单 goal 已含全部产物） |
| 删除本地备份 | `%TEMP%\stub-baseline` |

再跑一次 `generate.bat` 确认**幂等**（`git diff` 为空）。

### Step 6（可选）：验证并删除 `proto-include`

对应 §4.2.5 待验证项 ③：

1. 删掉 pom 中 `<importPaths>` 整段；
2. `mvn clean generate-sources -pl common`，看 `transport.proto:9` 的 `import "google/protobuf/any.proto"` 是否仍能解析（新插件会自动从 `protobuf-java` 依赖发现 well-known types）；
3. 通过 → `git rm -r common/src/main/proto-include/`（11 个手工维护的副本，存在与 protobuf-java 版本静默漂移的风险）；
4. 不通过 → 还原 `<importPaths>`，保留该目录（无害，仅冗余）。

### Step 7：收尾

- 更新 `AGENTS.md` / `docs/` 中关于生成链的描述；
- 本文附录 A 标注为「已退役，历史留档」；
- 在 `REFACTOR_LOG.md` 登记索引行。

---

## 4.6 排期位置：建议插在 S3 与 S4 之间（记为 **S3.5**）

理由：**能显著降低 S4（抽 `playmore-transport` 模块）的风险**。

- 若先做本议题：S4 迁移时 `transport/proto` 目录下**没有源码文件**，只需把 4 个 proto + pom 插件配置迁到新模块即可，`git mv` 的文件量从 ~95 降到 ~64；
- 若后做：S4 要先 `git mv` 25 个生成文件到新模块，本议题再把它们删掉 —— 白做一遍。

> 同时注意：S4 完成后，`generate.bat:258` 的 `--proto_path` 与输出目录若仍存在（方案 A/B 下应已由 pom 接管），需一并指向 `playmore-transport`。

## 4.7 验收标准（DoD）

> 分步执行过程见 §4.5；本节是**整体完工判定条件**。

1. `mvn clean generate-sources -pl common` 后，`target/generated-sources/protobuf/java/org/playmore/common/transport/proto/` 下出现 25 个 stub + message 类 + `*Grpc` 类；
2. `mvn clean package` 全量编译通过（重点看 `ProviderProxyFactory`、`ProviderFutureProxyFactory`、`transport.conf` 的 `grpc-class` 反射加载）；
3. 源码树 `common/src/main/java/.../transport/proto/` 目录为空或已删除，`git status` 干净；
4. `generate.bat` 重跑幂等（`git diff` 为空）；
5. 四服务启动 + gateway↔game 回包 / chat Cast&Call 直通 / hotfix 四方法 / groovy 双模式全链路回归；
6. `common/pom.xml` 的 `<build>` 只剩 **1 个插件 + 1 个 execution**（`os-maven-plugin` extension 与 `build-helper-maven-plugin` 均已移除）；
7. 全仓 `grep -r "VertxGrpcStubRunner"` 无命中；
8. **换一台未配安全软件白名单的机器**跑一次完整构建仍然成功 —— 这是方案 B 相对方案 A 的核心价值（不再依赖动态生成的未签名 shim），值得实测一次作为最终确认。

---

# 总排期

| 阶段 | 内容 | 依赖 | 风险 |
|---|---|---|---|
| **S1** | 议题三·第1步（删死代码 + 退役 Alias 生成器 + 清 `generate.bat`）<br>议题一·P0（`MetricsManager` → `VertxMetricsBootstrap` 改名 + 删 `GrpcHandlerRegistrar` 空 SPI） | 无 | 低 |
| **S2** | 议题二全部（`SubscribeCodegenProcessor` 白名单校验 + Hotfix/Groovy 6 方法直传 proto + `MongoDbActor` 3 处去 `Object`） | 无 | 低 |
| **S3** | 议题三·第2步（后缀词表；`*ProviderImpl` → `*Provider`；底层绑定纳入 ArchUnit 白名单） | S1 | 中 |
| **S3.5** | **议题四全部**（退役 `VertxGrpcStubRunner` + stub 产物移出源码树 + `generate.bat` 瘦身） | S1 | 中<br>**必须早于 S4** |
| **S4** | 议题一·P1（抽 `playmore-transport`：89 文件 + `GrpcTransportComponent` 改包 + 4 proto + 生成链 + 4 个 `components.conf`） | S1、S3、**S3.5** | **中高**<br>（S3.5 后降为「中」，迁移文件从 ~95 降到 ~64） |
| **S5** | 议题一·P2/P3（`common` → `playmore-core`；框架类上移 api；`generate.bat` 参数化；`ProtocolIdCodeGenerator` 跨模块路由） | S4 | 中 |
| **S6** | 议题三·第3步（DSL 生成 `transport.conf` + Guice Module）+ 第4步（`rpc-catalog.md`） | S4、S5 | 中 |
| **S7** | 议题一·P4（hotfix 依赖收窄 + ArchUnit + enforcer 上锁）+ 议题三·第5步（清 6 处过时注释）+（可选）stub 后处理移包评估 | 全部 | 低 |

**建议 S1 + S2 先做** —— 约占总收益的 50%，风险最低，且不阻塞任何后续阶段。

---

# 遗留待确认项（不阻塞 S1/S2）

1. **`MapDbWalStore` 同名两份**（`api/db/mapdb` 与 `common/wal`）—— 本轮未验证哪份是死代码，S5（P3）时确认并删除或合并。
2. ~~**`*Client` 是否可改名 `*Stub`**~~ —— **已关闭**：议题四把 stub 产物移出源码树后，命名噪音不再可见，无需折腾。保持官方原名 `*Client`。
3. **`GrpcHandlerRegistrar` 删除的影响面** —— `docs/rpc-static-codegen-tasks.md:91` 称"保留为空机制"，S1 执行前用 `grep` 二次确认全仓确无实现类（当前检索结果为 0 实现）。

---

# 附录 A：`VertxGrpcStubRunner` 是什么、为什么存在（退役前的原理留档）

> ⚠️ **本组件将在议题四（S3.5）中删除。** 本附录保留其原理说明，用于：
> ① 理解它在退役前承担的职责，避免删除时漏掉配套逻辑；
> ② 记录"为何底层类不能改名/移包"的历史成因（该限制随退役一并消失）。

## A.1 它在生成链中的位置

`generate.bat` 共 9 步，与 gRPC 相关的是这三步：

| 步骤 | 命令 | 产出 |
|---|---|---|
| `[3/9]` `:214` | `RpcCodeGenerator` | 读 `playmore.rpc` DSL → 写出 `transport.proto` + `*Sink` + `*ProviderImpl` |
| `[6/9]` `:246` | `mvn protobuf:compile -pl common` | protobuf-maven-plugin → **message 类**（`RpcRequest` / `RpcResponse` / `GatewayMessage` …）+ grpc-java 的 `*Grpc` 类，输出到 `common/target/generated-sources/`（**不进源码树**） |
| `[6.5/9]` `:256-271` | `protoc.exe` + **`VertxGrpcStubRunner`** | **Vert.x Future 风格的 5 类 stub**（`RpcXxxService` 契约接口 / `*Service` / `*GrpcService` / `*Client` / `*GrpcClient`），输出到 `common/src/main/java/org/playmore/common/transport/proto/`（**进源码树，25 个文件**） |

即：`[6.5]` 产出的正是 §3.2 表格里的第 3~7 项。

## A.2 它解决什么问题

**protoc 的插件机制要求插件是一个可执行文件**：protoc 启动插件进程，通过 **stdin 传入 `CodeGeneratorRequest`、stdout 读回 `CodeGeneratorResponse`**（protobuf 二进制协议）。

官方 `vertx-grpc-protoc-plugin2` 的分发形式是原生 exe / winRun4J shim。源码注释（`:18-22`）说明了本机遇到的实际问题：

> 本机环境下无论是官方原生 exe 还是 xolstice 插件生成的 winRun4J shim，都会被安全软件按"未签名 exe 被 java/cmd 进程拉起"的行为规则拦截（读/写/删均被拒），导致 Maven 内生成不稳定。

→ 所以作者把这个插件**"进程内化"**：不再让 protoc 去拉起一个 exe，而是在一个受信任的 `java` 进程里直接调用插件的 Java 类。

## A.3 它具体怎么工作（4 步）

```
① protoc.exe 只用来导出描述符（不加载任何插件）
   generate.bat:258
   protoc --proto_path=common/src/main/proto --include_imports \
          --descriptor_set_out=build/transport-desc.pb transport.proto
   ↑ protoc 是 Google 官方签名 exe，不被安全软件拦截

② VertxGrpcStubRunner 读入 descriptor，手工构造插件的输入报文（:53-57）
   FileDescriptorSet descriptors = FileDescriptorSet.parseFrom(读 transport-desc.pb);
   CodeGeneratorRequest request = CodeGeneratorRequest.newBuilder()
           .addFileToGenerate("transport.proto")
           .addAllProtoFile(descriptors.getFileList())   // 含全部依赖描述符
           .build();

③ 进程内反射调用官方生成器，并接管 stdin/stdout（:60-77）
   Class.forName("io.vertx.grpc.plugin.VertxGrpcGenerator")  // 从 jar 里加载，不用 exe
   setBoolField(generator, "generateClient", true);   // picocli 默认值只在命令行解析时生效，
   setBoolField(generator, "generateService", true);  // 直接 new 出来必须手动开开关
   System.setIn(new ByteArrayInputStream(request.toByteArray()));  // 假装 stdin
   System.setOut(new PrintStream(responseBuffer));                 // 截获 stdout
   generatorClass.getMethod("call").invoke(generator);             // jprotoc 是 picocli Callable

④ 解析响应，自己把 .java 写到磁盘（:82-94）
   CodeGeneratorResponse response = CodeGeneratorResponse.parseFrom(responseBuffer…);
   for (File file : response.getFileList()) {
       outputDir.resolve(file.getName())  ← 路径由生成器给出，不可控
   }
```

**一句话总结**：`VertxGrpcStubRunner` 是一个**"假装自己是 protoc"的适配器** —— 它替 protoc 完成"喂给插件输入、收下插件输出、落盘"这三件事，从而绕开"必须有可执行插件文件"的限制，把整个生成过程收进一个受信任的 java 进程。它自己**不生成任何代码**，真正生成代码的是 jar 里的 `io.vertx.grpc.plugin.VertxGrpcGenerator`。

## A.4 为什么它限制了我们（与议题三的关联）

| 我们想做的 | 受它限制的原因 |
|---|---|
| 把底层绑定类移到 `.internal` 子包 | 输出路径来自 `file.getName()`（`:89`），由官方生成器按 proto 的 `java_package` 决定，**Runner 只是原样落盘**，无参数可调（§3.3 验证 ①） |
| 把 `*Client` 改名 `*Stub` | 类名同样由官方生成器决定，**不可控**（遗留项 2） |
| 唯一可行的干预点 | `:87-94` 的写文件循环 —— 在此处做文本后处理（改 `package` 声明 + 输出路径）。可行，但等于维护官方产物的文本改写，vertx-grpc 升版有失配风险（§3.3 验证 ③） |

## A.5 维护提示（退役前仍适用）

- 它依赖的 jar 版本硬编码在 `generate.bat:264`（`vertx-grpc-protoc-plugin2-5.0.10`、`jprotoc-1.2.2`、`picocli-4.7.5`、`guava-32.1.2-jre` 等），升级 Vert.x 时需同步。
- `setBoolField(generator, "generateClient"/"generateService")`（`:63-64`）是**反射写私有字段**，字段名一旦在上游改动会立刻失效（`NoSuchFieldException`）。这是升级 vertx-grpc 时的首要爆点，也是议题四要退役它的主要动因之一。
- 若在议题四（S3.5）之前就先做了 S4（不推荐），`generate.bat:258` 的 `--proto_path` 与 `:265` 的输出目录都要改指向 `playmore-transport`。

## A.6 退役检查清单（S3.5 执行时逐条核对）

删除 Runner 时容易漏掉的**配套逻辑**（都在 `generate.bat` 里，非 Java 代码）：

| # | 位置 | 内容 | 处置 |
|---|---|---|---|
| 1 | `:193` | `javac` 编译列表含 `VertxGrpcStubRunner.java` | 从列表移除 |
| 2 | `:152-161` | 手动探测 / `mvn dependency:get` 下载 `vertx-grpc-protoc-plugin2-5.0.10.jar` | 整段删除（Maven 会自行解析依赖） |
| 3 | `:253-271` | `[6.5/9]` 全段：`protoc --descriptor_set_out` 导描述符 + 调 Runner | 整段删除 |
| 4 | `:257` | `PROTOC_EXE` 硬编码路径 `protoc-3.25.5-windows-x86_64.exe` | 随 ③ 删除（pom 的 `protocArtifact` 已按平台自动解析） |
| 5 | `:264` | `VERTX_GRPC_CP` 长 classpath（jprotoc / picocli / guava / proto-google-common-protos） | 整行删除 |
| 6 | `:311-315` | 产物校验「Vert.x gRPC Future stubs exist」检查源码树路径 | 改为校验 `target/` 或删除 |
| 7 | `build/transport-desc.pb` | Runner 的中间产物 | 不再产生；确认 `.gitignore` 无残留规则依赖 |
| 8 | 步骤编号 | `[1/9]`…`[9/9]` 与 `[6.5/9]` | 删两步后（本议题删 6.5、议题三 S1 删 7）重新编号为 `/7` |

> 注意 ⑧：议题三 S1 已删除 `[7/9]`（`GrpcServiceAliasGenerator`）。若 S1 与 S3.5 分两次做，**每次都要重排编号**，否则脚本输出的进度提示会对不上。
