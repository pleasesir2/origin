# RPC 静态生成代理 + 分发层重构任务清单

> 第二轮改造（待评审后执行）。前置：`docs/rpc-future-migration-tasks.md`（Future 化迁移已完成）。

## 背景与目标

两个现状问题：

1. **`GrpcMessageDispatcher` 全局单例注册表**：所有 RPC 的回调逻辑集中注册到一个类，每加一个服务/分发通道就要长一对 `registerXxxHandler/dispatchXxx` 方法（上帝注册表）；注册点（如 `GameGrpcHandlerRegistrar`）与 Provider 骨架分离，handler 未注册时运行期静默兜底。
2. **运行期反射/动态代理**：consumer 侧 `RpcVertxClientProxyFactory` 用 JDK 代理 + `Method` 预绑定，provider 侧 `ProviderFutureProxyFactory` 用 `Method.invoke` 调业务。性能上不是瓶颈（RPC 场景纳秒级开销可忽略），但反射黑盒不利于调试、AOT 和编译期校验。

**目标**：以 codegen 静态生成替代运行期反射；以 DI 注入的 per-service handler 接口替代全局单例注册表。

## 维护性第一原则（本次改造的核心约束）

> **治理逻辑只在手写运行时里存在一份；生成代码只做类型化胶水，不含任何治理/业务逻辑。**

- 语义变更（容错、超时、回包契约、trace）→ 只改手写运行时/工厂，一处生效；
- 契约变更（DSL 改 service/rpc）→ 只重跑 `generate.bat`；
- 模板与运行时的 API 耦合由**编译期检查**兜底：生成代码编译不过 = 契约破坏，立即暴露（优于运行期反射失败）；
- 生成物是普通 Java 类，stack trace 不再有 `InvocationHandler` 层，可直接断点。

## 设计决策

### D1. Consumer 静态代理形态

- **方案 A（推荐）**：`VertxGrpcStubRunner` 增加模板，生成 `RpcGameServiceClientProxy implements RpcGameServiceClient`，方法体 = 提取 `route_meta` → 调手写运行时 `RpcCallRuntime.unicast/broadcast(...)`。`RpcModule` 绑定 `new RpcGameServiceClientProxy(...)`，不再 `Proxy.newProxyInstance`。
- 方案 B：MethodHandles/LambdaMetafactory 运行期织入——省模板但仍是运行期黑盒，不推荐。

### D2. Provider 分发层形态（替代 `GrpcMessageDispatcher`）

- **方案 A（推荐）**：DSL `dispatch` 元数据 → codegen 生成 per-service handler 接口（如 `GameMessageSink`），Provider 骨架 `@Inject` 构造注入并直接委托；业务在自己模块的 Guice Module 里 `bind(GameMessageSink.class).to(GsEngineSink.class)`。`GrpcTransportLauncher` 已有 `providerInstanceFactory`（injector::getInstance），基础设施现成。依赖方向不变（common 定义接口，业务实现），handler 缺失在**启动期**即暴露（Guice 绑定缺失），不再有运行期静默兜底。
- 方案 B：EventBus 寻址分发（`rpc.game.message` 等地址）——与 actor 模型一致，但多一跳编解码且地址是字符串，作为备选不推荐。

### D3. 旧件去留

- `RpcVertxClientProxyFactory`：静态代理验证稳定后**退役删除**（治理逻辑已抽到运行时，反射壳无保留价值）；
- `ProviderFutureProxyFactory`：保留（trace 提取 + 回包契约所在），但 `Method.invoke` 业务调用的部分可由 D1 同款思路生成绑定类替代（可选项，收益小）；
- `GrpcMessageDispatcher`：D2 完成后退役删除；`GameGrpcHandlerRegistrar` 一并移除。

## 任务清单

### M0：运行时抽取（手写，行为不变）

- [x] **1. 新增 `RpcCallRuntime`**（`common/.../transport/grpc/proxy/`）：从 `RpcVertxClientProxyFactory.VertxStubInvocationHandler` 原样抽出治理逻辑——路由计划解析、`doInvoke`/`doSingleInvoke`/`doBroadcast`/`doFanOut`/`settle`、trace 注入、`sendRequest`；API 面向"直接调用"设计（入参：interfaceName、ServiceMethod、request、routeMeta 值、fanOut 聚合器），不面向反射。
- [x] **2. `RpcVertxClientProxyFactory` 改为薄委托**：InvocationHandler 只做"读 route_meta → 调 RpcCallRuntime"；`mvn test -pl common` 全绿（行为零变化）。

### M1：Consumer 静态代理生成

- [x] **3. `VertxGrpcStubRunner` 增加模板**：为每个 service 生成 `Rpc*ServiceClientProxy implements Rpc*ServiceClient`（输出到 `common/src/main/java/org/playmore/common/transport/proto/`，与其他生成物同目录）；方法体只做类型化胶水（`route_meta` 提取 → `RpcCallRuntime` 调用 → 返回 `Future`）。
- [x] **4. `RpcModule` 改绑静态代理**：`bind(RpcGameServiceClient.class).toInstance(new RpcGameServiceClientProxy(routerSupplier))`；命名约定同 D1（grpc-class → 生成类名反射加载或显式映射）。
- [x] **5. fan-out 适配**：`FanOutScope` ThreadLocal 协议保持不变，`RpcFanOut` 无需改动；生成代码与运行时读取同一作用域。

### M2：Provider 分发层重构（去单例）

- [ ] **6. DSL → handler 接口生成**：`RpcCodeGenerator` 依据 `dispatch` 元数据生成 per-service sink 接口（如 `GameMessageSink`，方法按 rpc 一一对应，reply 方法返回 `Future<Resp>`）。
- [ ] **7. Provider 骨架模板改造**：生成 `@Inject RpcGameServiceImpl(GameMessageSink sink)`，方法体直接 `sink.onXxx(request)`；删除对 `GrpcMessageDispatcher` 的调用。
- [ ] **8. 业务侧绑定迁移**：`GameGrpcHandlerRegistrar`（game）、gateway 的 response/disconnect handler、chat handler 改为实现 sink 接口并在各自 Module 绑定；`GrpcMessageDispatcher` 及其注册点删除。
- [ ] **9. 启动期校验**：handler 绑定缺失时 Guice 启动即失败（替代原运行期"not registered"兜底日志）。

### M3：清理与验证

- [x] **10. 退役 `RpcVertxClientProxyFactory`**（M1 稳定后），保留 `RpcProxyFactory`（旧路径，仍绑定中）与 `ProviderProxyFactory`（旧路径）。
- [x] **11. 等价性测试**：failover/广播/fan-out/trace 注入/自动补包契约的单测对齐现有 `ProviderFutureProxyFactoryTest` 覆盖面；`mvn test -pl common` 全绿；全量编译；`generate.bat` 端到端。
- [ ] **12. 微基准（可选）**：benchmark 模块加 RPC 代理分发微基准（静态代理 vs 旧 JDK 代理），数据留档到本文档。
- [x] **13. 文档**：更新本文件勾选、`rpc-future-migration-tasks.md` 交叉引用、`RpcModule`/运行时 javadoc。

## D1 执行记录（2026-09-04）

> 2026-07-26 评审暂缓的 D1/M0-M1/D3 决议经开发者确认后恢复执行；本轮动机从「性能」
> 升级为「消反射/可调试/AOT 友好」（调用热路径零反射、stack trace 无 InvocationHandler 层）。

- [x] **1. `RpcCallRuntime` 落地**（`common/.../transport/grpc/proxy/RpcCallRuntime.java`）：
  从 `RpcVertxClientProxyFactory.VertxStubInvocationHandler` 原样搬运全部治理逻辑
  （route_meta 提取、`doInvoke`/`doSingleInvoke`/`invokeAttempt`/`scheduleNodeWaitRetry`/
  `doBroadcast`/`doFireAndForgetBroadcast`/`doFanOut`/`settle`/`sendRequest`/trace 注入/
  `cmdTag`/router DCL），行为零变化；唯一入口
  `invoke(methodName, serviceMethod, routeMetaField, request)`。
- [x] **3. 生成模板**：任务描述中的 `VertxGrpcStubRunner` 实为 `RpcVertxStubGenerator`
  （4.5 自持化时已更名）；新增第 5 类产物 `Rpc*ServiceClientProxy implements Rpc*ServiceClient`
  （与其他 4 类同目录、同 GENERATED_HEADER、纳入 `MANAGED_SUFFIXES` 防漂移）；
  方法体只做胶水：每请求类型一个 `ROUTE_META_<ReqType>` 静态描述符常量 +
  `runtime.invoke("方法名", Rpc*ServiceGrpcClient.<Method>, 常量, request)` 直调。
- [x] **4. `RpcModule` 改绑**：反射实例化 `XxxClientProxy`（启动期一次；
  `ClassNotFound/NoSuchMethod` 均给出「先跑 generate.bat」的明确指引）；
  契约注入面不变（业务仍注入 `XxxClient`）。
- [x] **5. fan-out**：`FanOutScope` ThreadLocal 协议不变，`RpcFanOut` 零改动（本轮验证）。
- [x] **10. 退役**：`RpcVertxClientProxyFactory` 已删除（含 `VertxStubInvocationHandler`/
  `RpcMethodBinding`/`create()` 反射壳）；
  `RpcVertxClientProxyFactoryTest` 改写为 `RpcClientProxyTest`
  （首条用例改为「构造 `RpcGroovyServiceClientProxy` 不触碰 router supplier」）。
- [x] **11/13. 验证与文档**：全量编译 + `mvn test -pl transport` + game 模块
  `GrpcBindingArchTest`（生成 Proxy 名以 `ClientProxy` 结尾，不命中 `*GrpcClient` 封锁）；
  `GrpcBindingArchTest` javadoc、`RpcModule` javadoc、AGENTS.md §4 产物表同步。
- 与原方案的两处偏差：① 运行时类名沿用本文档 M0 命名 `RpcCallRuntime`
  （而非 D1 描述中的 `VertxGrpcStubRunner` 模板名——那是生成器，已更名）；
  ② `routeMetaField` 以描述符静态常量直传（而非提取后的 `RpcRouteMeta` 值），
  提取逻辑保留在运行时内——胶水更薄、行为与旧代理逐字节一致。
- [x] **Provider 侧同步清理（2026-09-05，D3 追记）**：`ProviderFutureProxyFactory`
  的 legacy 反射兜底路径（`HandlerBinding`/`handle`/`invoke`（含 `Method.invoke`）/
  `findContractMethod`/`buildBinding`/`isEmptyResponseMethod`/`responseClassOf`，
  约 230 行）已删除——生成器对所有 service 均生成 `bind(Object)`，该路径本就是死代码；
  其中的 trace/MDC/回包契约副本与 `GrpcProviderCallRuntime` 重复，删除后治理逻辑收敛为一份。
  `create()` 只保留类型化分支（缺 `bind` 即启动报错），
  `currentTraceId`/`currentOtelContext`/`ACTOR_*` 常量保留原位（业务侧在引用）。

## 明确不做

- 不改治理语义（路由/容错/超时/广播/回包契约/trace 全部保持现状）。
- 不删除旧路径（grpc-java AsyncService 绑定、`GrpcIoBridge`、`ProviderProxyFactory`、`RpcProxyFactory`）。
- 不做 MethodHandles/LambdaMetafactory 方案（D1-B/D2-B 仅作记录）。
- 不变更 wire 协议与 proto 定义。

## 风险与备注

- 生成物依赖运行时 API：运行时公共方法的签名变更必须同步模板——靠全量编译兜底，CI 必跑 `generate.bat` + `mvn -T1C compile`。
- sink 接口注入改变了 Provider 实现类的实例化方式（构造注入），`GrpcTransportLauncher.resolveProviderImpl` 的"反射无参构造"兜底将不适用于新骨架——以 Guice 注入为准，兜底分支保留给旧路径。
- `ProviderFutureProxyFactory` 的 `Method.invoke` 是否同步静态化：留待 M3 后评估（收益主要是调试体验，非性能）。

## 评审结论（2026-07-26）

- **D1（Consumer 静态代理）/ M0-M1 / D3 工厂退役：暂缓**——JDK 代理 + 反射在 RPC 场景为纳秒级开销，性能无感，本阶段不改。
- **D2（Provider 分发层去单例）：采纳并执行**（任务 6-9）。
- 执行范围调整为：M2（任务 6-9）+ M3 中与其相关的验证项（11、13）。

## D2 执行记录（2026-07-26）

- [x] **6. DSL → sink 接口生成**：`RpcCodeGenerator` 新增 `generateSinkInterfaces`，生成 `RpcGameServiceSink` / `RpcGatewayServiceSink` / `RpcChatServiceSink`（`common/.../transport/grpc/sink/`）；`reply=true` → `Future<Resp>`，否则 `void`；Groovy（dispatch="none"）不生成 sink。
- [x] **7. Provider 骨架模板改造**：骨架构造注入 sink 并逐方法委托（`@Inject RpcGameServiceImpl(RpcGameServiceSink sink)`），删除模板中的 dispatcher 调用与 GrpcHelper 依赖；`call` 的成功 ACK 语义移入业务 impl。
- [x] **8. 业务侧绑定迁移**：新增 `GameMessageSinkImpl`（委托 `GsEngine.dispatchGatewayMessage`，`call` 返回 successResponse ACK）、`GatewayMessageSinkImpl`（搬运原 registrar 的 forward/batch 逻辑 + disconnect 的 futureObserver 桥与 CLOSE_FAILED 兜底，构造器内保留 `initDependencies()`）、`ChatMessageSinkImpl`（原 TODO 占位行为）；GameModule/GatewayModule/ChatModule 各加一条 `bind(XxxSink.class).to(XxxImpl.class)`。已删除 `GrpcMessageDispatcher`、`GameGrpcHandlerRegistrar`、`GatewayGrpcHandlerRegistrar`、gateway 的 `GrpcTransportComponent`；registrar SPI（`GrpcHandlerRegistrar` + common `GrpcTransportComponent`）保留为空机制。
- [x] **9. 启动期校验**：sink 绑定缺失时 Guice 启动即失败（替代原运行期 "not registered" 兜底）。
- **验证状态**：`mvn test -pl common` 35 tests 全绿；~~全量编译暂被阻塞~~——`api/.../VertxUtil.java` 有未提交的重构（`String... params` → `String uniqueAddress`，移除了 2 个仍被引用的重载），报错点为 `VertxUtil.java:153` 与 `api/.../RpcGroovyServiceImpl.java:63`（user 确认由其自行修复，本次改造未触碰该文件）。待修复后需补跑 `mvn -T1C compile` 全量回归。
- **收尾验证（用户修复 VertxUtil 后）**：`mvn -T1C compile` 全量通过；`mvn test -pl common` 35 tests 全绿。D2 改造完成。
