# RPC 接口 Future 化改造任务清单（vertx-grpc 官方 protoc 插件路线）

> 本文档由会话规划产出，作为改造执行的跟踪文档。完成后请同步勾选。

## 目标

引入 Vert.x gRPC **官方**代码生成器 `vertx-grpc-protoc-plugin2`，让业务面向官方生成的 `Future` 风格接口编程：

- Consumer 侧：`Future<Resp> method(Req request)`（官方生成的 `XxxClient` 契约）
- Provider 侧：实现官方生成的 `XxxService` 基类，返回 `Future<Resp>`

**不改变现有 RPC 框架语义**：路由（route_meta）、集群容错（failover/failback/least_active/广播聚合）、deadline、provider 自动回包契约（EmptyResponse 自动补包、异常处理历史契约）全部保留；grpc-java 生成物（`XxxGrpc.AsyncService`）与 `GrpcIoBridge` 旧路径**并存不删**，业务可逐个服务迁移，无破坏式变更。

## 已核实的关键事实

- 插件坐标：`io.vertx:vertx-grpc-protoc-plugin2:5.0.10`（Maven Central 已确认存在，与项目 `vert.x.version=5.0.10` 对齐），mainClass `io.vertx.grpc.plugin.VertxGrpcGenerator`；可直接挂在项目已有的 `org.xolstice.maven.plugins:protobuf-maven-plugin:0.6.1`（`common/pom.xml`）的 `<protocPlugins>` 下，新增一个 `compile-custom` execution。
- 插件选项：`grpc-client=true`、`grpc-service=true`（`grpc-io` 不开——io.grpc 兼容层由现有 grpc-java 插件继续提供）。
- 每个 service 生成（落在 proto 的 `java_package = org.playmore.common.transport.proto` 下，与 grpc-java 产物同名不冲突）：
  - `Xxx.java` —— 契约接口，`Future<Resp> method(Req)`
  - `XxxClient.java` —— 客户端惯用接口（consumer 注入类型）
  - `XxxService.java` —— 服务端基类（provider 实现父类）
  - `XxxGrpcClient.java` / `XxxGrpcService.java` —— 底层绑定 + `ServiceMethod` 常量
- 客户端可按 `SocketAddress` 寻址（`XxxGrpcClient.create(grpcClient, socketAddress)`），且支持 per-request timeout 与请求 metadata——正好匹配 `ServiceRouter.select()` 选节点模型。
- 官方注明该生成器为 **tech preview**，API 可能随版本变化。
- 复用点：`ClusterInvoker.invokeAsync` 已面向异步回调（Vert.x `Future` 用 `toCompletionStage()` 适配即可）；`ServiceRouter` 选节点、健康检查、负载均衡计数全部可原样复用。

## 任务清单

**范围：consumer 和 provider 两侧都接入（全量执行 M0-M4）。**

### M0：Spike 验证（先于一切，验证两个最大不确定性）

- [x] **1. pom 集成验证**：在 `common/pom.xml` 的 protobuf-maven-plugin 中注册 `vertx-grpc-protoc-plugin2`（protocPlugin + `compile-custom` execution，输出到 `target/generated-sources/protobuf/vertx-grpc` 并 `addSources`），跑 `mvn protobuf:compile protobuf:compile-custom -pl common`，确认 5 类生成物产生且编译通过。
- [x] **2. trace 链路验证**：现有 `TraceServerInterceptor`/`TraceClientInterceptor` 是 grpc-java API，新路径不可用。验证：(a) server 侧——`XxxGrpcService` 挂到 `GrpcServer` 后能否拿到请求 metadata（包装 handler 或用 `GrpcServer.callHandler` 拦截），把 traceId 放入 MDC；(b) client 侧——经 `ServiceMethod` + request/response API 发请求时能否写 metadata 注入 traceId。若高层 API 拿不到 metadata，降级方案：consumer 代理统一走「`ServiceMethod` 常量 + request/response API」（仍官方 API、仍 Future 形式），server 侧在 `GrpcServer` 层包一层 metadata 提取。

### M1：Provider 侧接入

- [x] **3. 新增 `ProviderFutureProxyFactory`**（`common/.../transport/grpc/provider/`）：JDK 代理业务实现的 `XxxService`（Future 接口），复刻现有 `ProviderProxyFactory` 契约——(a) 业务返回 future → 透传（完成即回包）；(b) `EmptyResponse` 方法返回 null future → 自动补 `Future.succeededFuture(EmptyResponse)`（等价原自动补包）；(c) 业务抛异常 → `EmptyResponse` 方法按历史契约补空包，其他方法 `Future.failedFuture`（等价原 onError）。判定 EmptyResponse 方法：按返回泛型实参 `Future<EmptyResponse>`，缓存方式同 `AUTO_REPLY_CACHE`。
- [x] **4. `GrpcTransportLauncher` 注册分支**（`common/.../transport/grpc/GrpcTransportLauncher.java` 143-166 附近）：provider 实现若是 `io.grpc.BindableService`/`AsyncService` 实例 → 走原 `ProviderProxyFactory` + `GrpcIoBridge` 路径；若是生成的 `XxxService` 实例 → 经 `ProviderFutureProxyFactory` 包装后，反射找到同包 `XxxGrpcService` 绑定类，挂到现有 `GrpcServer`。`transport.providers` 配置格式不变。
- [x] **5. trace server 侧接入**：按 M0-2 结论实现 traceId 提取（替换/并行 `TraceServerInterceptor` 的能力）。

### M2：Consumer 侧接入

- [x] **6. 新增 `RpcVertxClientProxyFactory`**（`common/.../transport/grpc/proxy/`）：代理 `XxxClient` 接口。调用流程完全对齐现有 `StubInvocationHandler` 语义：读 `route_meta` → `ServiceRouter.invocationPlan` → 单播走 `ClusterInvoker.invokeAsync`（内部：选节点 → `loadBalancer.onCallStart/onComplete` → 按节点 SocketAddress + `ServiceMethod` 常量经共享 `GrpcClient` 发请求，per-request timeout，注入 traceId metadata → `Future<Resp>`）→ 广播逐节点 compose 聚合（等价 `doBroadcast`）。**`RpcProxyFactory`、`ServiceRouter` 零修改**，仅新增类与必要的少量适配（`Future`↔`CompletionStage`）。
- [x] **7. trace client 侧接入**：发请求时写 traceId metadata（等价 `TraceClientInterceptor`）。
- [x] **8. `RpcModule.configure()` 追加绑定**（`common/.../transport/grpc/proxy/RpcModule.java` 90-119 附近）：同一 consumer entry 追加 `bind(XxxClient.class).toInstance(RpcVertxClientProxyFactory.create(...))`；原 `AsyncService` 绑定保留。`application.conf` 不变。
- [x] **9. `RpcFanOut` 新增重载**：接受 `Function<Req, Future<Resp>>`，聚合逻辑复用现有实现；旧签名保留。

### M3：业务迁移（7 处，逐个服务迁移，先迁一个验证）

- [x] **10. 首选验证点 `account/.../GroovyScriptService.java`**：注入类型改为 `RpcGroovyServiceClient`，`futureObserver` 桥接删除，直接 `Future` 组合/`.toCompletionStage().toCompletableFuture().get(...)`（虚拟线程 park 语义不变）；fan-out 改用新重载。
- [x] **11. 其余 consumer 调用点**：`gateway/.../GateNetComponent.java`、`gateway/.../GatewayShutdownNotifier.java`、`api/.../SessionPushComponent.java`、`game/.../net/NetComponent.java`、`game/.../net/task/BatchGatewayRsTask.java`。
- [x] **12. provider 调用点**：`api/.../rpc/provider/GroovyTransportProviderImpl.java` 改名为 `RpcGroovyServiceImpl.java`，改为实现契约接口 `RpcGroovyService`，`executeGroovy` 返回 `Future<GroovyExecuteResponse>`（`futureRequestEvent` 的 Future 直接 map/otherwise 返回），删除手写 `reply()` 样板；game/chat `transport.conf` 的 grpc-class 改指 `RpcGroovyServiceGrpcService`（新路径）。

### M4：测试与验证

- [x] **13. 单测 `ProviderFutureProxyFactoryTest`**：三条契约（正常回包 / null future + EmptyResponse 自动补包 / 异常契约）与现状逐一对应。
- [x] **14. 单测 `RpcVertxClientProxyFactoryTest`**：路由分派、future 完成/异常透传、广播聚合。
- [x] **15. 回归**：`mvn test -pl common`（`ClusterInvokerAsyncTest` 等全绿）；全量编译；`generate.bat` 8 步端到端验证（`[5/8]` 的 `mvn protobuf:compile` 视 execution 配置决定是否需补 `compile-custom`，需要则同步改 `generate.bat`/`generate.sh`）。
- [ ] **16. 新老并存混跑验证**：同一进程内一个服务走新路径（如 GroovyTransport）、其余走旧路径，确认 `GrpcServer` 上两条路径共存无干扰。
- [x] **17. 文档**：更新 `RpcModule`/`RpcProxyFactory` javadoc、`GrpcTransportLauncher` 类注释；AGENTS.md 若涉及 RPC 约定同步更新。

## 风险与备注

- plugin2 为官方 tech preview，锁死 `5.0.10` 版本、不随 vert.x 小版本自动升级，API 变更风险在升级时再评估。
- 命名：proto service 名本身带 `Service` 后缀，生成物会出现 `RpcGameServiceService` 这类名字；可用插件 `--service-prefix` 选项（如 `Vertx`）缓解，实施时定夺。
- M0 若验证出「高层 API 拿不到 metadata」且降级方案也不可行，则 trace 能力短期退化（仅断 trace 不断功能），需确认是否接受后再继续 M1/M2。

## 明确不做

- 不改 `playmore.rpc` DSL、不改 `transport.proto` 内容。
- 不删除 grpc-java 生成物、`XxxGrpc.AsyncService` 绑定、别名接口、`GrpcIoBridge`、`ProviderProxyFactory`、`RpcProxyFactory`——旧路径完整保留。
- 不引入 `grpc-io` 兼容层选项（现有 grpc-java 插件已覆盖）。
- 不迁移到 ascopes protobuf-maven-plugin（继续用项目现有 xolstice 插件）。

## 执行记录（2026-07-26）

- **追加需求（用户）**：DSL 全量改名——`GameTransportService→RpcGameService`、`GatewayTransportService→RpcGatewayService`、`ChatTransportService→RpcChatService`、`GroovyTransportService→RpcGroovyService`。playmore.rpc、生成物、transport.conf、全库 Java 引用已一并替换；gRPC wire 服务名随之改变（`playmore.transport.Rpc*Service`），**要求集群同版本整体部署**。注意：`gen.grpc.Rpc*Service`（旧 StreamObserver 别名）与 `transport.proto.Rpc*Service`（新 Future 契约）同名不同包，import 时注意区分。
- **完成**：M0-M3 全部、单测（common 35 tests 全绿，含 ClusterInvokerAsyncTest 回归）、全量编译通过。
- **与计划的偏差**：
  1. `ProviderFutureProxyFactory` 未用 JDK 动态代理，改为直接构建 Vert.x `Service`（bind 时逐方法注册 callHandler），trace 提取与回包契约内建于 handler——业务实现契约接口即可，无需继承生成的 `XxxServiceService` 基类。
  2. `ServiceRouter` 有少量纯增量改动：`addressPool`（NodeKey→SocketAddress）、`getGrpcClient()`、`addressOf(NodeKey)`，无行为变更。
  3. fan-out 聚合在 Future 契约下无 observer 形参，新增 `FanOutScope`（ThreadLocal）传递聚合器；`RpcFanOut` 新增 `FutureInvoker` 重载。
  4. provider 实现类 `GroovyTransportProviderImpl` 改名 `RpcGroovyServiceImpl`（响应"不使用 transport 类名"要求）。
  5. pom 集成方式采用用户手改版本：`compile-vertx-grpc` execution 以 `pluginExecutable` 指向本地仓库 exe（与 grpc-java 同款），exe 已下载至本地仓库；`generate.bat` 的 `[7/8]` 校验文件名已随改名更新。
- **待人工验证（第 16 项）**：新老并存混跑需真实 etcd + 多节点环境，本环境无法覆盖。验证要点：(a) game/chat 以新路径暴露 `RpcGroovyService`（grpc-class 指向 `RpcGroovyServiceGrpcService`），account 经 `RpcGroovyServiceClient` 调用（scope=one 定向/LB、scope=all fan-out）；(b) 其余服务仍走旧路径，确认同一 GrpcServer 上两条路径并存无干扰；(c) 断连 ACK（disconnect）链路指标与日志正常。
- **清理记录**：proto 生成目录中改名前的陈旧生成物（`*TransportServiceGrpc.java`、vertx-grpc 旧名文件）已删除；`gen/grpc` 旧名别名接口已删除并由 `GrpcServiceAliasGenerator` 重新生成新名版本。

### 追加执行记录（2026-07-26 第二轮：provider 全量迁移 + 生成机制调整）

- **Provider 骨架模板 Future 化**：`RpcCodeGenerator.generateProviderImpls` 模板重写——生成的 5 个 ProviderImpl（Game/Gateway/Chat/GroovyGame/GroovyChat）改为实现官方 Future 契约接口；fire-and-forget 方法 `return null`（工厂自动补包），`disconnect` 经 `GrpcHelper.futureObserver` 桥接异步 ACK。game/gateway/chat 的 `transport.conf` provider 条目全部改指 `Rpc*ServiceGrpcService`（新路径）。至此**所有 provider 与 consumer 均已完成 Future 化迁移**，旧路径（AsyncService 绑定/别名接口/GrpcIoBridge）保留但已无业务使用。
- **生成机制调整（重要）**：放弃 Maven 内 protoc 插件方案。本机安全软件会按行为规则拦截"被 java/cmd 拉起的未签名 exe"——官方原生 exe 与 xolstice 生成的 winRun4J shim 均被锁定（文件读/写/删全拒），导致构建不稳定。改为项目既有 codegen 约定的**纯 Java 方案**：新增 `game/.../codegen/VertxGrpcStubRunner.java`，protoc（Google 签名 exe，可信）仅产出 FileDescriptorSet，官方插件 jar 在受信任的 java 进程内完成生成；产物 20 个 `Rpc*Service{,Client,Service,GrpcClient,GrpcService}.java` 写入 `common/src/main/java/org/playmore/common/transport/proto/`（与别名接口同为入库的生成源码）。`common/pom.xml` 已还原（不再含 vertx 插件 execution）。
- **generate.bat 接入**：新增 `[5.5/8]` 步骤（描述符导出 + runner 调用 + 本地仓库解析与依赖按需下载）；`[1/8]` javac 列表加入 runner 并附 protobuf-java classpath；`[7/8]` 校验新增 vertx 桩文件检查。已端到端验证通过（含 `.codegen.env` 无参运行）。注意：`generate.bat` 曾因批量 sed 被转成 LF 行尾导致 cmd 解析失败，已恢复 CRLF——**今后批量替换须跳过 .bat 文件**。
- **回归**：全量编译通过；`mvn test -pl common` 35 tests 全绿。

### 追加执行记录（2026-07-26 第三轮：Provider 实现类统一命名）

- 应要求将 Provider 实现类统一改为 `Rpc*ServiceImpl` 命名：DSL provider 块改名（`GameTransportProvider→RpcGameService`、`GatewayTransportProvider→RpcGatewayService`、`ChatTransportProvider→RpcChatService`、`GroovyGameTransportProvider→RpcGroovyGameService`、`GroovyChatTransportProvider→RpcGroovyChatService`），重新生成后实现类为 `RpcGameServiceImpl` / `RpcGatewayServiceImpl` / `RpcChatServiceImpl` / `RpcGroovyGameServiceImpl` / `RpcGroovyChatServiceImpl`；api 手写实现 `RpcGroovyProviderImpl` 改名 `RpcGroovyServiceImpl`；3 个 `transport.conf` 的 impl 条目与全库注释引用同步更新。
- 编译与 `mvn test -pl common`（35 tests）回归通过。
