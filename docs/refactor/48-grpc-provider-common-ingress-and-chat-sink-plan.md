# 48. gRPC Provider 共用入口、RpcDispatchTarget 多执行域与 Chat Sink 薄化方案

> 状态：审查修订完成，待按阶段实施与验收  
> 日期：2026-08-27  
> 适用工程：Playmore 当前工作区（包含本地未提交改动）  
> 关联文档：`docs/refactor/47-rpc-virtual-thread-execution-domain-plan.md`、`docs/rpc-dispatch-redesign-tasks.md`、`docs/rpc-static-codegen-tasks.md`  
> 本次修订原因：原方案把 `BaseRpcHandler` 执行与 EventBus/Actor 绑定得过死。经源码审查确认，`RpcDispatchTarget` 才是 cmdId 命中后的正确扩展点；Actor 无关 Handler 可以经有界虚拟线程执行域直接交给 `RpcCmdExecutor`，无需额外 EventBus 中转。

---

## 1. 最终裁决

本方案采用一张冻结分发表、三类分发目标、两类 `BaseRpcHandler` 执行域：

```text
gRPC Cast/Call（EventLoop）
  → AbstractRpcCommandSink（final 公共入口）
  → RpcCmdRouter.normalize
  → FrozenIntMap<RpcDispatchTarget>.get(cmdId)
      ├─ RpcDispatchHook
      │    └─ 框架直通，例如 EVENT_BUS_FORWARD_RQ
      │
      ├─ EventBusCmdHandlerTarget
      │    └─ EventBus → 目标 Actor mailbox
      │         └─ RpcCmdExecutor → BaseRpcHandler
      │
      └─ VirtualCmdHandlerTarget
           └─ 有界 RpcVirtualExecutionDomain
                └─ RpcCmdExecutor → BaseRpcHandler
```

核心结论：

1. `RpcDispatchTarget` 表示“cmdId 命中后如何执行”，不等于 EventBus。
2. EventBus 是 `RpcDispatchTarget` 的一种实现，只服务于 Actor 亲和、实例寻址、激活和串行语义。
3. Actor 无关、允许并发、需要 `Future.await()` 的 Handler，由 `VirtualCmdHandlerTarget` 直接提交有界虚拟线程执行域。
4. `RpcCmdExecutor` 是 `BaseRpcHandler` 的统一生命周期执行器，不再被定义为“只能在 Actor 中调用”。
5. `RpcCmdExecutor` 绝不能在 gRPC EventLoop 上直接执行；只能由 Actor 目标或虚拟线程目标调用。
6. `RpcCmdRouter` 运行期仍只有归一化、一次 int 查表和一次目标调用，不增加策略链、字符串查找或 Guice 查找。
7. Chat 的 `Publish/History/Sessions/MarkRead/Block/BlockList` 保留强类型 RPC，不包装成 `RpcRequest`；它们继续走 `VirtualRpcExecutor → ChatRpcApplicationService`。
8. Chat/Game 的通用 `Cast/Call(RpcRequest)` 必须进入 `RpcCmdRouter`；Chat 当前空 `cast` 和伪成功 `call` 必须删除。
9. `EVENT_BUS_FORWARD_RQ` 本身就是 EventBus 转发协议，继续由 `RpcDispatchHook` 处理，不能改成普通虚拟 Handler。
10. `playmore.rpc` 只描述跨进程契约，不写入 actor/virtual/route 等服务端执行策略。

一句话概括：

> 网络入口统一，cmd 查表统一，Handler 生命周期统一；执行域按业务一致性语义分为 EventBus Actor 与有界虚拟线程，禁止为了形式统一强制所有请求经过 EventBus。

---

## 2. 本次审查推翻和保留的结论

### 2.1 推翻的旧结论

以下旧结论不再成立：

1. “`RpcCmdExecutor` 只能在目标 Actor/Verticle 中执行。”
   - 修订为：它只能离开 gRPC EventLoop 后执行；目标可以是 Actor，也可以是受控虚拟线程。
2. “`HandlerRoute` 必然对应 EventBus 地址。”
   - 修订为：`HandlerRoute` 是启动期命名绑定器，负责生成一个冻结的 `RpcDispatchTarget`。
3. “所有 `@CmdHandler` 都必须封装 `RpcCmdEnvelope` 并投递 EventBus。”
   - 修订为：只有 Actor 亲和目标才需要信封和 EventBus；虚拟目标直接持有 Handler 冻结绑定。
4. “login/ops 必须通过 LoginActor/OpsActor 承接。”
   - 修订为：若其 Handler 满足 Actor 无关约束，可直接使用虚拟目标；Actor 仅因真实串行状态存在而保留，不能作为线程切换壳。
5. “`RpcCmdExecutor` 只能隐式读取 `VertxUtil.actor()`。”
   - 修订为：Actor 上下文必须支持显式传入；虚拟目标显式传 `null`，避免正确性依赖当前线程恰好有没有 Vert.x Context。

### 2.2 保留的结论

以下原结论继续有效：

1. transport 层统一 gRPC 收包、Trace、Future 完成、状态映射和网络 Context 回包。
2. 生成的 typed binding 替代请求热路径 `Method.invoke`。
3. `AbstractRpcCommandSink` 收敛通用 `cast/call`。
4. Chat 强类型 RPC 保持强类型，不二次包装/解析 protobuf。
5. `VirtualRpcExecutor` 继续用于“强类型 RPC → 应用服务”路径，不与 `RpcCmdExecutor` 强行合并。
6. 所有虚拟线程执行都必须经过有界执行域，禁止裸 `Thread.startVirtualThread` 和无界提交。
7. 运行期禁止字符串 route 查表、Handler 扫描、反射 parser 查找和 Guice `getInstance`。
8. 玩家 Actor Handler 必须继续经 EventBus mailbox 执行。

---

## 3. 当前代码基线与已发现问题

本节描述的是 2026-08-27 当前工作树，不代表目标状态。

### 3.1 已具备的基础

当前已存在：

- `api/.../rpc/dispatch/RpcDispatchTarget.java`
  - 定义 `cast(RpcRequest)` 和 `call(RpcRequest)`；
  - 接口本身没有要求实现必须使用 EventBus。
- `api/.../rpc/dispatch/CmdDispatchTable.java`
  - 使用 `FrozenIntMap<RpcDispatchTarget>`；
  - 框架 hook 和业务 cmd 已合并成一张冻结表。
- `api/.../rpc/dispatch/RpcCmdRouter.java`
  - 热路径已是 `normalize → get → target`。
- `transport/.../grpc/execution/RpcVirtualExecutionDomain.java`
  - 已提供 thread-per-task 虚拟线程；
  - 已提供 `max-active`、`max-queued`、queue timeout、draining、Trace/MDC 快照和完成回调用方 Context。
- `api/.../rpc/VirtualRpcExecutor.java`
  - 已承接 Chat 强类型虚拟执行。
- `transport/.../grpc/provider/GrpcProviderCallRuntime.java`
  - 已存在类型化 Provider 公共承接内核。
- `chat/.../service/ChatRpcApplicationService.java`
  - Chat 强类型业务编排已从 Sink 搬出。

因此，本方案不另造线程池、不另造 Router、不另造 Provider runtime。

### 3.2 `RpcDispatchTarget` 的实现被文档和注释错误限制为两种

当前 `RpcDispatchTarget` Javadoc 声称只有：

- `RpcDispatchHook`；
- `CmdHandlerTarget`。

但接口契约实际只要求：

```java
void cast(RpcRequest request);
Future<RpcResponse> call(RpcRequest request);
```

线程要求是“EventLoop 上不得阻塞”，不是“必须投递 EventBus”。因此新增 `VirtualCmdHandlerTarget` 是对既有接口的自然扩展，不是旁路框架。

### 3.3 `HandlerRoute` 错把执行域固定成 EventBus 地址

当前 `HandlerRoute` 暴露：

```java
String name();
Address address();
String targetId(RpcRequest rq);
boolean mustDeliver();
```

这把“路由名”与“EventBus 地址”强耦合，导致冻结阶段只能写死：

```java
new CmdHandlerTarget(rqCmd, rsCmd, route, handlerName)
```

结果是无状态 Handler 也必须先经过 EventBus，再由仅做一行转接的 Actor 调用 `RpcCmdExecutor`。

### 3.4 LoginActor/OpsActor 当前主要是线程切换壳

当前：

```text
LoginActor.execCmd(envelope) → RpcCmdExecutor.execute(envelope)
OpsActor.execCmd(envelope)   → RpcCmdExecutor.execute(envelope)
```

这两类 Actor 没有在入口方法中提供额外领域状态机；它们主要提供：

- 离开 gRPC EventLoop；
- 虚拟线程执行；
- 对 login/ops 的串行化。

若业务并不需要全域串行，EventBus 和 Actor 壳会增加：

- 一次 `RpcCmdEnvelope` 分配；
- 一次 EventBus 编解码/codec/headers 路径；
- 一次消费者调度；
- 单实例 Actor 的不必要队头阻塞；
- 两套执行域的容量与生命周期管理。

### 3.5 `RpcCmdExecutor` 已能在普通虚拟线程运行，但上下文仍需显式化

当前执行器：

```java
handler.setPlayerActor(currentActor());
handler.run();
```

`currentActor()` 在没有 Vert.x Context 时返回 `null`，现有测试也覆盖了虚拟线程调用。因此机制可行。

仍需修正：

- 不应让执行正确性依赖 `Vertx.currentContext()` 的偶然值；
- Actor 路径显式传当前 Actor；
- 虚拟路径显式传 `null`；
- Handler 实例必须在目标执行线程中创建，不能在 EventLoop 提前创建；
- `BaseFutureHandler` 才是 `RpcResponse` request/reply 契约，现有部分 Javadoc 误写成 `BaseReturnHandler`。

### 3.6 Chat 通用 Cast/Call 仍有 P0 正确性问题

当前 `AbstractRpcCommandSink` 只有 protected `onCast/onCall`，子类仍可绕过模板。

当前 `ChatMessageSinkImpl`：

- `cast` 为空；
- `call` 固定返回默认空 `RpcResponse`；
- 注释声称由已退役/不存在于当前调用链的 `GrpcMessageDispatcher` 直通。

这会导致：

- `EVENT_BUS_FORWARD_RQ` cast 被吞；
- call 返回伪成功；
- 已安装到 `ChatRpcDispatcherComponent` 的框架 hook 永远收不到请求。

目标必须恢复为基类 public final `cast/call`，并删除 Chat/Game 的重复或空 override。

---

## 4. 设计目标、约束与非目标

### 4.1 功能目标

1. 任意 cmdId 经一次冻结表查找得到最终执行目标。
2. Actor Handler 保持实例亲和、激活、mailbox 串行和玩家状态安全。
3. Actor 无关 Handler 可在有界虚拟线程中直接执行 `BaseRpcHandler` 生命周期。
4. cast/call 的成功、业务失败、拒绝、异常和无响应 Handler 行为明确。
5. Chat 通用入口不再吞消息或返回伪成功。
6. Chat 强类型方法继续保持编译期 Req/Resp 类型安全。
7. Trace/MDC 从 gRPC 入站覆盖到 Actor/虚拟线程 Handler 和最终回包。
8. 启动期完成 route、Handler 类型、parser、执行资格和执行域就绪校验。
9. 停机时先停止收流量，再 drain 虚拟执行域，最后停止 Actor/组件。

### 4.2 性能目标

1. gRPC EventLoop 只做：归一化、一次 int 查表、一次非阻塞投递。
2. 虚拟 Handler 路径只发生一次 EventLoop → virtual thread 跳转。
3. 虚拟 Handler 不构造 `RpcCmdEnvelope`，不进入 EventBus。
4. Actor Handler 不增加任何额外虚拟线程跳转。
5. route 字符串仅启动期解析，运行期不查注册表。
6. Handler constructor 和 parser 仅启动期解析/绑定；请求期不做类扫描和方法查找。
7. Handler 实例每请求一个，且在目标线程创建。
8. 所有队列有界，任务总数不超过各域 `max-active + max-queued`。
9. 玩家路径改造后吞吐不得回退；login/ops 去 EventBus 后 P50/P99 与分配率应改善。

### 4.3 扩展性目标

新增一种 cmd 执行位置时：

- 不修改 `RpcCmdRouter`；
- 不修改 `CmdDispatchTable` 的查表算法；
- 实现/组装一个新的 `HandlerRoute.bind(...)`；
- 冻结后直接得到 `RpcDispatchTarget`；
- 只有出现至少两个真实用例时才新增公共目标类型。

### 4.4 强制约束

- `playmore-core ← playmore-transport ← playmore_api` 依赖方向不变。
- transport 禁止依赖 `org.playmore.api.*`。
- EventBus 消费继续使用地址枚举和 `@Subscribe`。
- EventBus 载荷继续遵守编译期白名单；不得把 `RpcHandlerBinding` 送入 EventBus。
- 指标名必须来自 `MetricName` 实现枚举。
- `playmore.rpc` 不新增 `execution/virtual/actor/route/affinity/ordered` 字段。
- 禁止自动分析 Handler 代码后“猜”执行域；虚拟执行必须显式 opt-in。
- 禁止 Actor Handler 通过手工注入 Actor 后在虚拟线程执行。
- 禁止在 EventLoop 中调用 `RpcCmdExecutor.execute(...)`。

### 4.5 非目标

本方案不做：

- 不把所有 typed gRPC 方法改成 cmdId；
- 不把 Chat 强类型方法改成 `BaseRpcHandler`；
- 不建立 direct/worker/actor/virtual/eventbus 万能策略框架；
- 不提供本地 affinity/ordered gate 替代 Actor；
- 不改变客户端 cmdId 账本和 protobuf 线格式；
- 不改变 PlayerActor 数据一致性模型；
- 不让客户端或 RPC DSL 决定服务端线程模型；
- 不在本阶段重构 Handler 中的业务逻辑。

---

## 5. 目标架构

### 5.1 通用 RpcRequest 路径

```text
GrpcProviderCallRuntime
  → generated Provider
  → GameMessageSinkImpl / ChatMessageSinkImpl
  → AbstractRpcCommandSink.final cast/call
  → RpcCmdRouter
  → CmdDispatchTable
  → RpcDispatchTarget
```

分发目标：

| 目标 | 使用条件 | 是否 EventBus | 是否虚拟线程 | 是否允许 Actor 状态 |
|---|---|---:|---:|---:|
| `RpcDispatchHook` | 框架协议直通 | 按 hook 自身语义 | 按 hook 自身语义 | 否 |
| `EventBusCmdHandlerTarget` | Actor 亲和、激活、串行 | 是 | 由目标 Actor 模型决定 | 是 |
| `VirtualCmdHandlerTarget` | Actor 无关、允许并发 | 否 | 是，有界 | 否 |

### 5.2 Actor Handler 路径

```text
EventLoop
  → RpcCmdRouter
  → EventBusCmdHandlerTarget
  → RpcCmdEnvelope
  → VertxUtil.send/requestEvent
  → @Subscribe 归并 consumer
  → PlayerActor/其他状态 Actor mailbox
  → RpcCmdExecutor.execute(envelope, actor)
  → binding.create(request)
  → BaseRpcHandler.run()
```

保留的语义：

- `targetId` 实例寻址；
- `mustDeliver` 激活；
- 同 Actor mailbox 串行；
- `VertxUtil.actor()`/显式 Actor 上下文；
- EventBus Trace headers；
- 玩家请求 begin/end 和脏数据 flush。

### 5.3 Actor 无关 Handler 路径

```text
EventLoop
  → RpcCmdRouter
  → VirtualCmdHandlerTarget
  → RpcVirtualExecutionDomain.execute/submit
  → virtual thread
  → RpcCmdExecutor.execute(binding, request, null)
  → binding.create(request)
  → BaseRpcHandler.run()
  → RpcResponse/Future completion
  → caller Vert.x Context
  → GrpcProviderCallRuntime response.end
```

该路径没有：

- `RpcCmdEnvelope`；
- EventBus 地址计算；
- EventBus codec/header；
- Actor 部署和 mailbox；
- 第二次 cmdId 查表；
- 运行期 route 字符串查找。

### 5.4 Chat 强类型路径

```text
EventLoop
  → generated typed Provider binding
  → ChatMessageSinkImpl.publish/history/...
  → VirtualRpcExecutor.call
  → RpcVirtualExecutionDomain
  → ChatRpcApplicationService
  → Future.await Redis/Mongo/Fanout
  → typed protobuf response
```

该路径不进入 `RpcCmdRouter`，因为请求本身没有通用 cmdId 分发需求；强行包装只会损失类型安全和性能。

---

## 6. 核心类型设计

## 6.1 `RpcDispatchTarget`：保留接口，修正文档契约

文件：

```text
api/src/main/java/org/playmore/api/rpc/dispatch/RpcDispatchTarget.java
```

接口签名保持不变：

```java
public interface RpcDispatchTarget {
    void cast(RpcRequest request);
    Future<RpcResponse> call(RpcRequest request);
}
```

Javadoc 修订为：

- 实现数量开放，不再写“只有两种实现”；
- 方法在 gRPC EventLoop 被调用；
- 实现必须在返回前完成非阻塞投递，不能在调用线程运行阻塞业务；
- `call` 不得返回 null；
- `cast` 同步抛出表示“本进程未接受请求”，异步执行失败只能按 fire-and-forget 语义观测；
- 实现对象在启动期构建、运行期不可变并可被多线程并发调用。

不在接口中添加：

- `mode()`；
- `execute()`；
- 通用 Context Map；
- service locator；
- retry；
- timeout 策略。

### 6.1.1 为什么不新建独立于 `RpcDispatchTarget` 的虚拟转发器

如果虚拟转发逻辑独立存在，Router 将被迫变成：

```text
if hook
else if virtual route
else eventbus route
```

或维护第二张表。这样会破坏“一次 cmdId 查表得到最终动作”的现有优势。虚拟执行恰好满足 `cast/call` 契约，因此必须实现 `RpcDispatchTarget`。

## 6.2 新增冻结的 `RpcHandlerBinding`

建议文件：

```text
api/src/main/java/org/playmore/api/rpc/dispatch/RpcHandlerBinding.java
```

职责：承载一个 Handler 在启动期解析完成后、运行期只读的全部元数据。

建议结构：

```java
public final class RpcHandlerBinding {
    private final int rqCmd;
    private final int rsCmd;
    private final String handlerName;
    private final Class<? extends BaseRpcHandler> handlerType;
    private final Supplier<? extends BaseRpcHandler> factory;
    private final Parser<? extends Message> requestParser;
    private final boolean callCapable;

    public BaseRpcHandler create(RpcRequest request) {
        BaseRpcHandler handler = factory.get();
        handler.initCmd(rqCmd, rsCmd);
        handler.setPacket(request);
        handler.bindParser(requestParser);
        return handler;
    }
}
```

约束：

1. 所有字段 final。
2. `factory.get()` 必须在目标线程调用。
3. `callCapable` 启动期按 `BaseFutureHandler.class.isAssignableFrom(handlerType)` 计算。
4. parser 由 `ProtocolMessages` 启动期绑定。
5. 不保存 Guice Injector、ClassGraph `ClassInfo` 或反射 `Method`。
6. 不发送到 EventBus，仅在本进程冻结表/虚拟目标中持有。
7. `create` 不读取当前线程上下文，只负责构造和字段注入。

收益：

- EventBus 和虚拟线程共用同一 Handler 构造规则；
- 虚拟目标不需要再按 cmdId 查第二张 handler 表；
- 类型、parser、响应能力均可启动期校验；
- 避免两个目标各复制一份 Handler 初始化代码。

## 6.3 `HandlerRoute` 改为启动期目标绑定器

文件：

```text
api/src/main/java/org/playmore/api/rpc/route/HandlerRoute.java
```

目标签名：

```java
public interface HandlerRoute {
    String name();
    RpcDispatchTarget bind(RpcHandlerBinding binding);
}
```

语义：

- `name()` 仍由 `@CmdHandler(route="...")` 引用；
- `bind` 只在 `AbstractRpcDispatcherComponent.freeze()` 调用；
- `bind` 返回最终不可变目标；
- route 可在 bind 时校验 Handler 是否适用于该执行域；
- 运行期 `RpcCmdRouter` 不再看到 `HandlerRoute`。

这不是运行期策略 SPI，而是启动期工厂。冻结后热路径仍是目标对象的普通虚调用。

### 6.3.1 EventBus route 实现

建议将 `SimpleHandlerRoute` 改名或替换为：

```text
api/.../rpc/route/EventBusHandlerRoute.java
```

建议结构：

```java
public final class EventBusHandlerRoute implements HandlerRoute {
    private final String name;
    private final Address address;
    private final Function<RpcRequest, String> targetIdExtractor;
    private final boolean mustDeliver;

    @Override
    public RpcDispatchTarget bind(RpcHandlerBinding binding) {
        return new EventBusCmdHandlerTarget(
                binding.rqCmd(),
                binding.rsCmd(),
                binding.handlerName(),
                address,
                targetIdExtractor,
                mustDeliver);
    }
}
```

`SimpleHandlerRoute` 若保留兼容层，只允许短期 deprecated 委托；最终删除，避免名称掩盖 EventBus 语义。

### 6.3.2 Virtual route 实现

建议文件：

```text
api/src/main/java/org/playmore/api/rpc/route/VirtualHandlerRoute.java
```

建议结构：

```java
public final class VirtualHandlerRoute implements HandlerRoute {
    private final String name;
    private final RpcVirtualExecutionDomain domain;
    private final String serviceTag;
    private final int busyCode;

    @Override
    public RpcDispatchTarget bind(RpcHandlerBinding binding) {
        validateActorIndependent(binding);
        return new VirtualCmdHandlerTarget(binding, domain, serviceTag, busyCode);
    }
}
```

`bind` 必须 fail-fast 校验：

- Handler 实现 Actor 无关标记接口；
- Handler 不继承 Player 专用基类；
- domain 已构造且由生命周期组件管理；
- service/method 指标标签为固定低基数字符串；
- `busyCode` 合法；
- 若系统明确把该 cmd 配置为 call-only，可进一步要求 `callCapable=true`。

## 6.4 EventBus 目标显式命名

当前 `CmdHandlerTarget` 实际只表示 EventBus 目标。为避免未来继续误解，建议重命名：

```text
CmdHandlerTarget → EventBusCmdHandlerTarget
```

目标职责只保留：

- targetId 提取；
- unique address 校验；
- activation hints；
- mustDeliver；
- send/request/publish；
- EventBus 错误透传。

它不创建 Handler，不调用 `RpcCmdExecutor`，也不持有虚拟执行域。

## 6.5 新增 `VirtualCmdHandlerTarget`

建议文件：

```text
api/src/main/java/org/playmore/api/rpc/dispatch/VirtualCmdHandlerTarget.java
```

字段：

```java
private final RpcHandlerBinding binding;
private final RpcVirtualExecutionDomain domain;
private final String serviceTag;
private final String methodTag;
private final RpcResponse busyResponse;
```

其中：

- `methodTag` 在构造时取 `binding.handlerName()` 或稳定协议名；
- `busyResponse` 在启动期构造一次；
- 不为每次拒绝 new builder；
- target 对象不可变，可并发复用。

### 6.5.1 call 伪代码

```java
@Override
public Future<RpcResponse> call(RpcRequest request) {
    if (!binding.callCapable()) {
        return Future.failedFuture(
                "cmdId=" + binding.rqCmd() + " handler=" + binding.handlerName()
                + " 不支持 RpcResponse call");
    }
    return domain.execute(
            serviceTag,
            methodTag,
            () -> {
                RpcExecutionContext.requireVirtual();
                RpcResponse response = RpcCmdExecutor.execute(binding, request, null);
                if (response == null) {
                    throw new IllegalStateException("call-capable handler 返回 null");
                }
                return response;
            },
            () -> busyResponse);
}
```

语义：

- EventLoop 只提交，不运行 Handler；
- Handler 在虚拟线程中创建和执行；
- `BaseFutureHandler` 的错误码仍由原模板封装进 `RpcResponse`；
- 执行域 overload/queue-timeout/draining 返回 `RpcResponse.code = SERVER_IS_BUSY(106)`；
- Future 完成回调用 `RpcVirtualExecutionDomain` 返回调用方 Vert.x Context。

### 6.5.2 cast 伪代码

```java
@Override
public void cast(RpcRequest request) {
    RpcSubmission admission = domain.submit(
            serviceTag,
            methodTag,
            () -> RpcCmdExecutor.execute(binding, request, null),
            reason -> onCastRejected(request, reason));

    if (admission.immediatelyRejected()) {
        throw new RpcDispatchRejectedException(admission.reason());
    }
}
```

语义：

- 已开始或成功排队即表示本进程接受；
- immediate overload/draining 可同步抛出，让 ACK_ONLY Provider 返回非 OK gRPC Status；
- 已排队后 queue-timeout 无法撤销已返回的 ACK，只能记录丢弃指标和日志；
- 要求可靠结果的业务禁止使用 cast，必须使用 call + 幂等键；
- `CircuitStateSync` 当前由周期对账兜底，允许 best-effort cast。

### 6.5.3 `RpcVirtualExecutionDomain.submit` 的最小增强

当前 `submit` 返回 void，目标无法区分“已接受”和“立即拒绝”。建议改为返回轻量结果：

```java
public enum RpcSubmission {
    STARTED,
    QUEUED,
    REJECTED_OVERLOAD,
    REJECTED_DRAINING
}
```

或等价的无分配结果表示。要求：

- 不为每请求创建结果对象；
- immediate reject 在返回前确定；
- queue-timeout 仍经回调异步通知；
- 现有 `execute(...)` 在内部复用该准入结果；
- 不引入第三层 executor 队列。

若本阶段不修改 `submit` 返回值，则 cast 的立即拒绝只能记指标，不能向 ACK 调用方表达失败；该限制必须在上线说明中明确，不能伪装为可靠接受。

## 6.6 Actor 无关标记接口

建议新增：

```text
api/src/main/java/org/playmore/api/handler/ActorIndependentRpcHandler.java
```

```java
public interface ActorIndependentRpcHandler {
}
```

用途：

- virtual route 的显式 opt-in；
- 启动期 fail-fast；
- ArchUnit 可定位所有虚拟 Handler；
- Code Review 一眼识别并发语义。

它不提供默认方法，不持有状态，不替代 Handler 基类。

禁止把所有非 Player Handler 自动视为 Actor 无关；迁移必须逐个声明、逐个审查。

---

## 7. `RpcCmdExecutor` 的统一执行设计

文件：

```text
api/src/main/java/org/playmore/api/rpc/RpcCmdExecutor.java
```

## 7.1 目标职责

`RpcCmdExecutor` 只负责：

1. 从 binding 创建每请求 Handler；
2. 显式注入 Actor 或 null；
3. 调用 `handler.run()`；
4. 对 `BaseFutureHandler<?>` 返回 `RpcResponse`；
5. 对 void/side-channel Handler 返回 null；
6. 记录统一执行失败和契约错误。

它不负责：

- 选择 EventBus 或虚拟线程；
- 提交线程池；
- 计算 targetId；
- 激活 Actor；
- gRPC response.end；
- 运行期 route 查找；
- 重试。

## 7.2 建议 API

```java
public static RpcResponse execute(
        RpcHandlerBinding binding,
        RpcRequest request,
        PlayerEntity actor) {
    BaseRpcHandler handler = binding.create(request);
    handler.setPlayerActor(actor);
    handler.run();
    return handler instanceof BaseFutureHandler<?> futureHandler
            ? futureHandler.getResponse()
            : null;
}
```

EventBus 兼容入口：

```java
public static RpcResponse execute(RpcCmdEnvelope envelope) {
    RpcHandlerBinding binding = resolver.resolve(envelope.rqCmd());
    if (binding == null) {
        return null;
    }
    PlayerEntity actor = Vertx.currentContext() == null ? null : VertxUtil.actor();
    return execute(binding, envelope.request(), actor);
}
```

建议将现有 `HandlerFactory` SPI 收敛为只读 `BindingResolver`：

```java
@FunctionalInterface
public interface BindingResolver {
    RpcHandlerBinding resolve(int rqCmd);
}
```

这样：

- EventBus 路径按 cmdId 解析 binding；
- virtual target 已持有 binding，不做二次查表；
- Handler 初始化代码只有一处；
- `RpcCmdEnvelope.rsCmd` 迁移期可继续保留，执行时校验与 binding 一致；
- 本阶段不强制修改 EventBus 载荷结构，降低风险。

## 7.3 线程前置条件

进入 `execute` 前必须满足二选一：

1. 当前在目标 Actor mailbox 中，且传入正确 Actor；
2. 当前为 `RpcVirtualExecutionDomain` 管理的虚拟线程，且 actor 为 null。

建议增加仅开发/测试环境启用的断言：

- actor 为 null 时 `RpcExecutionContext.requireVirtual()`；
- actor 非 null 时校验当前 Actor 与传入引用一致。

生产热路径不做昂贵栈扫描或类扫描。

## 7.4 回包契约

| Handler 类型 | cast | call |
|---|---|---|
| `BaseFutureHandler` | 执行，结果忽略 | 返回 `RpcResponse` |
| `BaseReturnHandler` 非 Future | 通过原 side-channel 回包 | fail-fast/failed Future，禁止 null 成功 |
| `BaseVoidHandler` | 执行，无回包 | failed Future，禁止 null 成功 |
| 未注册 Handler | 记录错误 | failed Future |

必须修正所有把 `BaseReturnHandler` 误写为 request/reply 返回类型的 Javadoc 和测试名称。

---

## 8. `AbstractRpcDispatcherComponent.freeze()` 改造

文件：

```text
api/src/main/java/org/playmore/api/rpc/dispatch/AbstractRpcDispatcherComponent.java
```

目标冻结过程：

```text
扫描 @CmdHandler
  → 解析 constructor / parser / handler type
  → 构建 RpcHandlerBinding
  → 校验泛型 Rq 与协议账本
  → HandlerRouteRegistry.lookup(routeName)
  → route.bind(binding)
  → 得到最终 RpcDispatchTarget
  → 放入 CmdDispatchTable.Builder
  → 冻结 binding 表
  → 原子安装 RpcCmdRouter table
```

建议伪代码：

```java
for (Map.Entry<Integer, HandlerEntry> item : staging.entrySet()) {
    RpcHandlerBinding binding = freezeBinding(item.getKey(), item.getValue());
    HandlerRoute route = requireRoute(item.getValue().route());
    RpcDispatchTarget target = route.bind(binding);
    builder.handler(binding.rqCmd(), binding.handlerName(), target);
    frozenBindings.put(binding.rqCmd(), binding);
}

handlers = FrozenIntMap.of(frozenBindings);
RpcCmdExecutor.registerResolver(handlers::get);
RpcCmdRouter.install(builder.build());
```

### 8.1 Builder API 调整

当前 `CmdDispatchTable.Builder.handler` 只接受 `CmdHandlerTarget`，应改为接受任意业务目标：

```java
public Builder handler(int rqCmd, String handlerName, RpcDispatchTarget target)
```

或：

```java
public Builder handler(RpcHandlerBinding binding, RpcDispatchTarget target)
```

构建器仍负责：

- cmdId 非 0；
- hook 与业务 target 冲突；
- 重复 Handler 冲突；
- hookCount/handlerCount 统计。

不得用 `instanceof` 再决定执行模式；target 已是最终动作。

### 8.2 启动期校验清单

对每个 Handler：

1. cmdId 唯一；
2. route 已注册；
3. 构造器可创建；
4. 泛型请求类型与 `ProtocolMessages` 一致；
5. parser 存在或确属空协议；
6. rsCmd 合法；
7. virtual route 时实现 Actor 无关标记；
8. virtual route 时不继承 Player 专用基类；
9. call-capable 判定稳定；
10. route.bind 返回非 null target；
11. target 对应执行域已就绪；
12. 冻结日志输出 route 名、target 类型、handler、rqCmd、rsCmd。

任何失败都中断启动，禁止首个请求到达后才发现。

---

## 9. Handler 执行域分类规则

执行域由业务一致性语义决定，不能按“是否耗时”单一判断。

## 9.1 必须使用 EventBus Actor 的条件

命中任一条件即不得使用 `VirtualCmdHandlerTarget`：

1. 读取或修改 `PlayerActor`/其他 Actor 的可变内存状态；
2. 调用 `VertxUtil.actor()`；
3. 依赖同 roleId/sceneId/entityId 的 mailbox 串行；
4. 依赖 `mustDeliver` 激活目标 Actor；
5. 依赖 Actor 的 `onClientMsgBegin/onClientMsgEnd`；
6. 依赖 Vert.x Context local；
7. 依赖部署实例亲和；
8. 跨请求顺序只由 Actor 保证；
9. 直接访问仅 Actor 线程安全的组件/集合；
10. 执行期间会触发玩家脏数据收集、场景状态机或实体生命周期。

典型：

- `BasePlayerHandler` 子类；
- `ChatSendHandler` 等显式读取 `VertxUtil.actor()` 的 Handler；
- 玩家进入场景、移动、战斗、背包、任务、邮件领取等状态命令。

## 9.2 可以使用虚拟目标的条件

必须全部满足：

1. Handler 显式实现 `ActorIndependentRpcHandler`；
2. 不读取/写入 Actor 内存状态；
3. 不要求同 key 串行；
4. 共享状态由 Redis Lua、Mongo 唯一索引、CAS、幂等键或并发安全组件保护；
5. 允许多个请求并发执行；
6. 允许在不同虚拟线程执行；
7. 使用的 singleton service 是线程安全的；
8. 不依赖 Vert.x Context local；
9. 需要 `Future.await()` 时仅在受控虚拟线程中调用；
10. 超载和停机语义已定义；
11. cast 业务允许 best-effort，或改用 call；
12. 已有并发、重复、乱序测试证明业务不依赖 Actor 串行。

## 9.3 禁止自动分类

禁止以下实现：

- 扫描 Handler 是否引用 `PlayerActor` 后自动选择线程；
- 按 `BaseFutureHandler` 自动选择 virtual；
- 按方法是否调用 `Future.await()` 自动选择 virtual；
- 按 route 名前缀猜执行域；
- 收到请求后运行期判断 direct/EventBus/virtual。

正确方式是：开发者在 Java route 注册处显式选择，启动期验证，运行期直接执行已冻结目标。

## 9.4 ArchUnit 上锁建议

新增规则：

1. 标记 `ActorIndependentRpcHandler` 的类不得依赖 `PlayerActor`；
2. 不得调用 `VertxUtil.actor()`；
3. 不得继承 `BasePlayerHandler`；
4. `VirtualCmdHandlerTarget` 是生产代码中调用 `RpcCmdExecutor.execute(binding, request, null)` 的唯一入口；
5. Sink 不得直接调用 `RpcCmdExecutor`；
6. `EventBusCmdHandlerTarget` 不得依赖 `RpcVirtualExecutionDomain`；
7. `VirtualCmdHandlerTarget` 不得依赖 EventBus Address/VertxUtil send/request；
8. `HandlerRouteRegistry.lookup` 只能出现在启动/冻结路径；
9. `RpcCmdExecutor.execute` 不得从 gRPC Provider runtime 直接调用；
10. `BasePlayerHandler` 的 route 必须是 EventBus 类型。

ArchUnit 只能守结构，业务幂等与顺序仍需测试和评审。

---

## 10. 当前 Game 路由迁移裁决

### 10.1 player / player-transient

保持 EventBus route：

```text
player            → PlayerEvent.EXC_PLAYER_EVENT → mustDeliver=true
player-transient  → PlayerEvent.EXC_PLAYER_EVENT → mustDeliver=false
```

不得迁移到普通虚拟线程。

### 10.2 broadcast

若 Handler 的语义确实是 EventBus 广播，继续使用 EventBus route/publish。request/reply 调用广播目标只能返回“已发布”语义，不能伪装成聚合业务响应。

### 10.3 ops

`CircuitStateSyncHandler` 当前逻辑：

- 解析不可变 proto；
- 更新并发安全/volatile 熔断状态；
- newest-wins；
- 无 PlayerActor；
- 上游周期对账兜底；
- 允许 best-effort cast。

它是第一批迁移到 `VirtualCmdHandlerTarget` 的明确候选。

目标：

```text
route="ops"
  → VirtualHandlerRoute
  → opsDomain
  → VirtualCmdHandlerTarget
  → RpcCmdExecutor
  → CircuitStateSyncHandler
```

迁移后 `OpsActor` 不再作为转接壳。确认 `OpsEvent.EXC_OPS_CMD` 无其他调用方后，删除：

- `game/.../server/ops/OpsActor.java`；
- `game/.../server/ops/OpsVerticleDeployer.java`；
- 只为该 Actor 存在的组件/配置；
- `OpsEvent.EXC_OPS_CMD`，若枚举无其他用途再删除；
- 对应 EventBusEntry，若全仓无引用再删除。

删除前必须用 CodeGraph impact + 内容搜索双重确认，不能仅凭文件名判断。

### 10.4 login

`BeginGameHandler` 当前无 PlayerActor，但迁移会把“LoginActor 全局串行”改成“多个登录并发”，属于并发语义变化，不能与 ops 同等直接处理。

迁移前必须证明：

1. 同 accountId 并发 `AccountIdRoleCache.resolve` 在途去重；
2. 创角由唯一索引/原子 ID/幂等读回保证不会产生两个角色；
3. 同 playerId 并发 `PlayerActivationService.activate` 去重；
4. channel 绑定与断连不会因乱序绑定错误玩家；
5. lastLoginTime 异步更新允许乱序或使用最大值语义；
6. Redis token 校验不依赖 LoginActor Context；
7. `NetComponent.publish/disconnectChannel` 可从普通虚拟线程安全调用；
8. 不存在其他 `route="login"` Handler 依赖全局串行。

通过后目标为：

```text
route="login"
  → VirtualHandlerRoute
  → loginDomain
  → VirtualCmdHandlerTarget
  → RpcCmdExecutor
  → BeginGameHandler
```

若任一条件不成立，login 暂时保留 EventBus Actor，不阻塞 ops 和框架能力落地。

### 10.5 为什么 login 与 ops 使用隔离执行域

建议 game 提供两个独立域：

- login：高并发、I/O 编排、容量按 Redis/Mongo/激活能力规划；
- ops：低流量控制面，小容量但不应被登录洪峰挤压。

禁止把所有 Actor 无关 Handler 都塞入一个全局大池。虚拟线程便宜不等于下游连接池和数据库容量无限。

建议新增业务组件：

```text
game/src/main/java/org/playmore/game/rpc/GameRpcVirtualExecutionComponent.java
```

职责：

- 创建 loginDomain 和 opsDomain；
- 从独立配置段加载容量；
- start 时绑定 Vertx；
- 向 `GameRpcDispatcherComponent` 暴露只读 domain 引用；
- stop 时 draining/shutdown；
- 不执行 Handler，不注册 route。

建议扩展配置加载：

```java
RpcExecutionSettings.load(String basePath)
```

示例配置：

```hocon
transport.grpc.virtual-execution.game-login {
  max-active = 512
  max-queued = 1024
  max-queue-wait = 100ms
  shutdown-grace = 10s
}

transport.grpc.virtual-execution.game-ops {
  max-active = 8
  max-queued = 64
  max-queue-wait = 50ms
  shutdown-grace = 5s
}
```

数值只是初始建议，最终必须按连接池容量和压测结果配置；不能照抄为生产结论。

---

## 11. Chat 路径裁决

## 11.1 通用 Cast/Call 必须恢复公共入口

`AbstractRpcCommandSink` 目标实现：

```java
public abstract class AbstractRpcCommandSink {
    public final void cast(RpcRequest request) {
        RpcCmdRouter.route(request);
    }

    public final Future<RpcResponse> call(RpcRequest request) {
        return RpcCmdRouter.call(request);
    }
}
```

随后：

- 删除 `GameMessageSinkImpl.cast/call`；
- 删除 `ChatMessageSinkImpl.cast/call`；
- 删除关于 `GrpcMessageDispatcher` 直通的过期注释；
- 继承方法直接满足生成 Sink 接口。

结果：

- `EVENT_BUS_FORWARD_RQ` 正确进入 `RpcDispatchHook`；
- 未知 cmd 的 call 返回失败，不再伪成功；
- 子类无法再次绕过 Router。

## 11.2 强类型 Chat RPC 保持现状

以下方法继续使用 `VirtualRpcExecutor`：

- Publish；
- History；
- Sessions；
- MarkRead；
- Block；
- BlockList。

理由：

- 请求/响应由 gRPC 契约编译期校验；
- 无 `RpcRequest` 二次包装；
- 无 payload 二次解析；
- 无 cmdId 手工匹配；
- 一次 EventLoop → virtual 跳转；
- 应用服务可以安全 `Future.await()`。

`VirtualCmdHandlerTarget` 与 `VirtualRpcExecutor` 的区别：

| 类型 | 输入 | 业务模型 | 输出 |
|---|---|---|---|
| `VirtualCmdHandlerTarget` | `RpcRequest + cmdId` | `BaseRpcHandler` | `RpcResponse` |
| `VirtualRpcExecutor` | 强类型 protobuf | 普通应用服务 callable | 强类型 protobuf |

二者共用 `RpcVirtualExecutionDomain`，但不应强行合并 API。

---

## 12. 错误、拒绝与回包契约

## 12.1 分层原则

- 传输/解码/Provider 契约错误：gRPC non-OK status。
- 预期业务失败：protobuf/RpcResponse `code`，gRPC status 保持 OK。
- Handler 异常：由 `BaseRpcHandler.handleInvokeThrowable` 映射业务码。
- virtual call 过载：`RpcResponse.code = SERVER_IS_BUSY(106)`。
- Actor request 失败：failed Future 透传 Provider runtime。
- cast immediate reject：同步异常，ACK_ONLY 返回 non-OK。
- cast 已接受后执行失败：日志、指标、业务补偿；不能伪造同步结果。

## 12.2 详细矩阵

| 场景 | EventBus cast | EventBus call | Virtual cast | Virtual call |
|---|---|---|---|---|
| 正常 | 投递后返回 | Future 返回响应 | 提交后返回 | Future 返回响应 |
| 未注册 route | 启动失败 | 启动失败 | 启动失败 | 启动失败 |
| targetId 缺失 | 日志并丢弃/同步失败策略 | failed Future | 不适用 | 不适用 |
| Actor 激活失败 | 投递失败可观测 | failed Future | 不适用 | 不适用 |
| 执行域 immediate overload | 不适用 | 不适用 | 同步拒绝 | busy RpcResponse |
| 执行域 queue-timeout | 不适用 | 不适用 | 已 ACK 时记丢弃 | busy RpcResponse |
| draining | Actor/总线停机规则 | failed Future | 同步拒绝 | busy/failed，按停机阶段 |
| Handler 业务异常 | Handler 自身处理 | RpcResponse code | Handler 自身处理 | RpcResponse code |
| call 到非 Future Handler | 不适用 | failed Future | 不适用 | failed Future |
| 未注册 cmdId | Router 告警并丢弃 | Router failed Future | 同左 | 同左 |

## 12.3 禁止框架自动重试

框架不自动重试 cast/call，原因：

- 无法推断业务是否幂等；
- 重试可能重复创角、发奖、写消息；
- Actor 激活和虚拟线程拒绝的恢复策略不同；
- 调用方更了解幂等键和业务超时。

需要可靠投递的业务必须使用 call、幂等键和调用方受控重试。

---

## 13. Trace、MDC 与 Context

### 13.1 Virtual 路径

```text
gRPC SERVER context current
  → VirtualCmdHandlerTarget 调 domain.execute
  → domain 捕获 OTel Context + MDC traceId/roleId
  → virtual thread 恢复 Scope/MDC
  → RpcExecutionContext.enter
  → RpcCmdExecutor
  → BaseRpcHandler 创建 Handler child span
  → Handler run 完成并关闭 Scope
  → RpcExecutionContext.exit
  → Future 完成切回 caller Vert.x Context
  → GrpcProviderCallRuntime 写响应并结束 SERVER span
```

要求：

- target 必须在 gRPC Context 尚激活时提交任务；
- 不手工只传 traceId 字符串替代 OTel Context；
- 每任务一条虚拟线程仍必须 finally 清理上下文；
- `BaseRpcHandler` 不得关闭上游 SERVER span；
- MDC 清理不能破坏调用方 EventLoop 外层上下文；
- roleId 从 `RpcRequest` 注入日志，不需要 PlayerActor。

### 13.2 EventBus 路径

沿用：

- `VertxUtil.send/requestEvent` 写传播 header；
- consumer 恢复上下文；
- Handler span 继承恢复后的 parent；
- Actor 生命周期内不得串线。

### 13.3 必测场景

1. 两个并发 virtual Handler traceId 不串；
2. virtual 与 Actor 同时执行不串；
3. queue 等待后 parent span 仍正确；
4. queue-timeout/reject span 正确结束；
5. Handler 抛异常时 scope 关闭；
6. OTel 关闭时不创建无意义对象；
7. Future 完成和 `response.end` 在 network Context。

---

## 14. 生命周期与启动顺序

目标启动顺序：

```text
1. AppConfig / Vertx / Guice 就绪
2. RpcVirtualExecutionDomain 持有组件 start
   ├─ chat domain
   ├─ game login domain
   └─ game ops domain
3. AbstractRpcDispatcherComponent.start
   ├─ 注册 binding resolver
   └─ 注册组件级 route
4. 部署保留的 Actor，并注册 EventBus route
5. dispatcher.afterStart
   ├─ 扫描 @CmdHandler
   ├─ 创建 binding
   ├─ route.bind(binding)
   ├─ 冻结 target/binding 表
   └─ RpcCmdRouter.install
6. Provider generated bind
7. gRPC server 开始接收流量
```

要求：

- virtual route bind 前 domain 必须 ready；
- player route bind 前 Actor 激活基础设施必须 ready；
- 任一 route 未注册均 fail-fast；
- gRPC 端口不能早于分发表安装接流量；
- 同 JVM 测试重启需要恢复静态 resolver/table，防止跨测试污染。

停机顺序：

```text
1. gRPC Server 停止接收新请求
2. virtual domains 标记 draining
3. 拒绝排队任务，等待 active 在 grace 内完成
4. 停止 Actor/业务组件
5. shutdownNow 中断仍挂起虚拟任务
6. 测试/同 JVM 重启场景清理静态表和 resolver
```

ops 与 login 独立 drain，避免一个域卡住另一个域的状态观测。

---

## 15. 可观测性

所有名称进入 `RpcMetric` 等枚举，不使用裸字符串。

建议指标：

- `rpc.router.requests`
- `rpc.router.unknown_cmd`
- `rpc.router.unknown_close_status`
- `rpc.dispatch.duration`
- `rpc.dispatch.failures`
- `rpc.dispatch.virtual.rejected`
- `rpc.dispatch.virtual.queue_wait`
- `rpc.dispatch.virtual.execution_duration`
- `rpc.dispatch.virtual.active`
- `rpc.dispatch.virtual.queued`
- `rpc.dispatch.eventbus.failures`
- `rpc.handler.duration`
- `rpc.handler.failures`

允许低基数标签：

- `service`；
- `handler`（仅固定类名）；
- `target`：`hook/eventbus/virtual`；
- `mode`：`cast/call`；
- `reason`：固定枚举值；
- `route`：启动期固定路由名。

禁止：

- roleId；
- accountId；
- channelId；
- traceId；
- exception message；
- payload；
- 用户输入。

启动日志应打印完整冻结表摘要：

```text
cmdId, handler, route, targetClass, rqType, rsCmd, callCapable
```

日志只在启动期打印，不在每请求重复输出静态元数据。

告警：

1. virtual rejected > 0；
2. queue/max-queued > 0.7 持续一分钟；
3. queue-wait P99 超阈值；
4. unknown cmd > 0；
5. call 到非 Future Handler > 0；
6. EventBus NO_HANDLERS > 0；
7. gRPC response write failure > 0；
8. EventLoop blocked warning > 0。

---

## 16. 文件级改动计划

## 16.1 P0：先修正确性缺口

修改：

- `api/src/main/java/org/playmore/api/rpc/dispatch/AbstractRpcCommandSink.java`
  - `onCast/onCall` 改为 public final `cast/call`；
  - 删除允许子类空 override 的说明。
- `game/src/main/java/org/playmore/game/component/transport/GameMessageSinkImpl.java`
  - 删除重复 `cast/call`。
- `chat/src/main/java/org/playmore/chat/component/ChatMessageSinkImpl.java`
  - 删除空 `cast` 和伪成功 `call`；
  - 删除过期 `GrpcMessageDispatcher` 注释。
- 对应单元/集成测试。

P0 验收：

- Chat `EVENT_BUS_FORWARD_RQ` 到达 hook；
- Chat call 返回真实 Future；
- 未知 cmd call 不再默认成功；
- 子类无法 override final 入口。

## 16.2 P1：抽出冻结 Handler binding

新增：

- `api/.../rpc/dispatch/RpcHandlerBinding.java`

修改：

- `AbstractRpcDispatcherComponent`；
- `RpcCmdExecutor`；
- `RpcCmdExecutorTest`；
- dispatcher 相关测试。

P1 验收：

- Actor 路径行为完全不变；
- Handler 在目标线程创建；
- parser/泛型校验不回退；
- `BaseFutureHandler` 回包断言完整；
- call 到非 Future Handler 明确失败；
- virtual thread 直接执行 binding 的单测通过。

## 16.3 P2：让 route 绑定最终 target

新增：

- `api/.../rpc/route/EventBusHandlerRoute.java`；
- `api/.../rpc/route/VirtualHandlerRoute.java`；
- `api/.../handler/ActorIndependentRpcHandler.java`。

重命名/替换：

- `CmdHandlerTarget` → `EventBusCmdHandlerTarget`；
- `SimpleHandlerRoute` → `EventBusHandlerRoute`，不长期保留双实现。

修改：

- `HandlerRoute`；
- `HandlerRouteRegistry` Javadoc；
- `CmdDispatchTable.Builder.handler(...)`；
- `AbstractRpcDispatcherComponent.freeze()`；
- `RpcDispatchTarget` Javadoc；
- `RpcCmdRouter` Javadoc；
- `CmdHandler` Javadoc；
- `GameHandlerRoutes`；
- 所有 route 测试。

P2 验收：

- 冻结表同时容纳 hook/EventBus/virtual target；
- Router 无 target 类型分支；
- 运行期不访问 route registry；
- player route 全量回归通过。

## 16.4 P3：新增虚拟 Handler target 与准入返回

新增：

- `api/.../rpc/dispatch/VirtualCmdHandlerTarget.java`；
- 必要时 `api/.../rpc/dispatch/RpcDispatchRejectedException.java`。

修改：

- `transport/.../execution/RpcVirtualExecutionDomain.java`
  - `submit` 返回无分配 admission 结果；
  - 保留现有有界队列与 context 恢复。
- `transport/.../execution/RpcExecutionSettings.java`
  - 增加 `load(String basePath)`；
  - `load()` 保持兼容。
- `RpcMetric` 枚举。

P3 验收：

- virtual call 成功/异常/busy 全矩阵通过；
- virtual cast immediate reject 可观测；
- queue timeout 不泄漏 queued；
- Future 完成回调用方 Context；
- target 不构造 envelope、不发 EventBus。

## 16.5 P4：先迁移 ops

新增：

- `game/.../rpc/GameRpcVirtualExecutionComponent.java`，或等价 game 本地生命周期组件。

修改：

- `GameRpcDispatcherComponent` 注入执行域组件；
- `GameHandlerRoutes.ops(...)` 返回 `VirtualHandlerRoute`；
- `CircuitStateSyncHandler implements ActorIndependentRpcHandler`；
- game 配置增加 ops domain 容量。

删除条件满足后删除：

- `OpsActor`；
- `OpsVerticleDeployer`；
- 仅为它存在的组件、事件和配置。

P4 验收：

- account → all game circuit sync 全链路通过；
- 重复/过期同步语义不变；
- 无 Ops EventBus 投递；
- overload 时指标正确；
- 周期对账可收敛丢失 cast。

## 16.6 P5：评估并迁移 login

先新增并发 characterization tests，不直接删 Actor。

通过 §10.4 全部条件后：

- `GameHandlerRoutes.login(...)` 改 `VirtualHandlerRoute`；
- `BeginGameHandler implements ActorIndependentRpcHandler`；
- 增加 login 独立 domain 配置；
- 删除 LoginActor/Deployer 及仅为其存在的事件配置。

若测试不通过：

- 保留 EventBus login route；
- 修正并发不变量后另开阶段；
- 不允许靠放大 virtual queue 掩盖数据竞态。

## 16.7 P6：架构上锁和文档清理

修改/新增：

- api/game ArchUnit 测试；
- JMH benchmark；
- `AGENTS.md` 中 RPC 路由说明；
- `docs/rpc-dispatch-redesign-tasks.md` 的过期 Actor 必经描述；
- 所有仍声称“RpcDispatchTarget 只有两种”或“RpcCmdExecutor 只能 Actor 调用”的 Javadoc。

注意：本 P6 的文档同步应与代码提交一起完成；本方案文件是实施依据，不代替代码注释更新。

---

## 17. 测试矩阵

## 17.1 冻结与绑定测试

1. 未注册 route 启动失败。
2. route.bind 返回 null 启动失败。
3. cmdId 冲突启动失败。
4. hook 与 Handler 撞 cmdId 启动失败。
5. 泛型 Rq 与账本不一致启动失败。
6. parser 缺失启动失败或按空协议规则放行。
7. virtual Handler 未实现 marker 启动失败。
8. virtual Handler 继承 Player 基类启动失败。
9. EventBus route 正确生成 EventBus target。
10. Virtual route 正确生成 virtual target。
11. 冻结后新增注册整表原子替换，不出现半表。
12. 重启/测试 teardown 后静态表不污染下一用例。

## 17.2 `RpcCmdExecutor` 测试

1. binding 创建新 Handler 一次。
2. packet/rqCmd/rsCmd/parser 注入正确。
3. Actor 显式注入正确。
4. virtual 执行 actor 为 null。
5. `BaseFutureHandler` 返回正确 code/payload。
6. `BaseVoidHandler` 返回 null。
7. 非 Future return Handler 返回 null。
8. Handler action 异常按既有规则映射。
9. onCompletion 异常不泄漏 scope。
10. 未注册 envelope 返回明确错误/日志。
11. envelope rsCmd 与 binding 不一致时有 fail-fast 诊断。
12. Handler 构造发生在目标线程而非 EventLoop。

## 17.3 Virtual target 测试

1. `call` 在虚拟线程执行。
2. `Future.await()` 可用。
3. EventLoop 不阻塞。
4. 不发送 EventBus。
5. 不创建 `RpcCmdEnvelope`。
6. success 返回原 `RpcResponse`。
7. Handler 业务错误码保持。
8. Handler 未捕获异常返回 failed Future 或既有业务码。
9. call 到非 Future Handler 失败。
10. immediate overload 返回 busy。
11. queued 后成功执行。
12. queue-timeout 返回 busy。
13. draining 返回 busy/失败，契约固定。
14. active/queued 计数不泄漏。
15. 虚拟线程中断后 finally 完整执行。
16. Trace/MDC 正确恢复和清理。
17. Future completion 回原 Vert.x Context。
18. busyResponse 全请求复用不可变实例。

## 17.4 EventBus target 回归

1. player targetId 正确。
2. player mustDeliver hints 正确。
3. player-transient 不激活。
4. 广播使用 publish。
5. unique address 缺 targetId 不错误投递。
6. call 原样返回 consumer reply。
7. Actor unavailable 返回 failed Future。
8. Trace header 传播不变。
9. 同 roleId mailbox 顺序不变。
10. PlayerActor begin/end 钩子各执行一次。

## 17.5 Chat P0 回归

1. `AbstractRpcCommandSink.cast` 进入 Router。
2. `AbstractRpcCommandSink.call` 返回 Router Future。
3. Chat `EVENT_BUS_FORWARD_RQ` cast 到达 hook。
4. Chat call 不返回默认空成功。
5. Game 行为不变。
6. Chat 六个 typed 方法继续只跳一次虚拟线程。
7. typed request/response 不经过 `RpcRequest`。

## 17.6 Ops 集成测试

1. GM trip 即时同步到全部 game。
2. GM reset 即时同步。
3. periodic 重放幂等。
4. 旧时间戳被拒绝。
5. legacy payload 回退保持。
6. 多节点广播单节点失败不影响其他节点。
7. 执行域 overload 记录并由周期任务最终收敛。
8. 不部署 OpsActor 仍可启动且 route 可用。

## 17.7 Login 并发测试

1. 同 accountId 100 个并发请求只创建一个 role。
2. 同 playerId 只部署一个 PlayerActor。
3. 不同 accountId 可并行推进。
4. token 错误不会进入创角。
5. trustedAccountId 不匹配仍断开正确 channel。
6. 激活失败返回 LOGIN_FAIL。
7. Redis/Mongo 延迟时 EventLoop blocked 为 0。
8. login domain overload 返回明确结果。
9. 请求乱序不导致 channel 绑定旧 playerId。
10. lastLoginTime 最终值不倒退。
11. 停机中请求不产生半激活 Actor。
12. 保留 Actor 路径与 virtual 路径做同输入结果对比。

---

## 18. 性能基准与准入线

## 18.1 JMH 微基准

新增/扩展：

```text
benchmark/.../RpcDispatchTargetBenchmark.java
benchmark/.../RpcCmdExecutionBenchmark.java
```

比较：

1. 冻结表 → EventBus target（只测投递前段）；
2. 冻结表 → virtual target（只测准入前段）；
3. 当前 EventBus → LoginActor/OpsActor → executor；
4. virtual target → executor；
5. binding 直持有 vs envelope 后第二次查表；
6. accepted、queued、rejected 三种准入路径。

记录：

- ns/op；
- ops/s；
- B/op；
- allocs/op；
- P50/P95/P99；
- queue wait；
- CPU；
- EventLoop blocked count。

## 18.2 准入线

### Player 路径

- 吞吐不得低于改造前；
- P99 增量不超过 1%；
- 分配率不增加；
- 仍只有一次 EventBus 投递；
- 不出现额外 virtual domain task。

### Ops 路径

- 不再创建 `RpcCmdEnvelope`；
- 不再 EventBus 投递；
- P50/P99 优于旧 OpsActor 路径；
- 同等负载分配率下降；
- EventLoop blocked 为 0。

### Login 路径

- EventLoop blocked 为 0；
- 吞吐不低于旧单 LoginActor；
- 正常负载 queue wait P99 < 10ms；
- Redis/Mongo 连接池无额外超时风暴；
- 同账号并发正确性 100%；
- 30 分钟压测 active/queued/线程上下文无增长。

### Chat 路径

- typed RPC 仍只有一次虚拟线程跳转；
- 通用 Cast/Call 修复不影响 typed QPS；
- P99 不高于改造前；
- 无 protobuf 二次包装。

性能结论必须来自同机器、同 JVM、同配置 A/B；不得用理论判断替代数据。

---

## 19. 风险与防护

### 19.1 最大风险：把 Actor Handler 错分到 virtual

后果：玩家状态竞态、乱序、脏数据 flush 失效。

防护：

- 显式 marker；
- route bind fail-fast；
- ArchUnit；
- player 基类硬禁止；
- Code Review 清单；
- 先 ops、后 login，绝不批量自动迁移。

### 19.2 LoginActor 串行语义被移除

后果：重复创角、重复激活、channel 乱序。

防护：

- §17.7 并发测试；
- 唯一索引/去重/幂等审查；
- 单独灰度；
- 失败则立即保留 EventBus route，不影响框架改造。

### 19.3 虚拟线程放大下游压力

后果：Redis/Mongo/gRPC 连接池耗尽。

防护：

- 独立 domain；
- max-active 按下游容量而非 CPU 设置；
- 有界 queue 和短 queue wait；
- 拒绝指标告警；
- 压测后调参。

### 19.4 cast 已 ACK 后 queue-timeout

后果：调用方认为已接收，但任务未执行。

防护：

- cast 只用于 best-effort；
- 可靠业务改 call；
- ops 使用周期对账；
- queue-timeout 丢弃必须有指标；
- 可为关键 cast 配置 `max-queued=0`，使接受/拒绝尽量同步明确。

### 19.5 静态全局 Router/Resolver 污染

后果：测试或同 JVM 重启引用旧 component/domain。

防护：

- stop/测试 teardown 恢复 framework-only table；
- 清理 resolver；
- domain shutdown 后旧 target 不得继续接收；
- 生命周期测试覆盖两次 start/stop。

### 19.6 双套 Handler 创建逻辑漂移

防护：

- 统一 `RpcHandlerBinding.create`；
- Actor/virtual 都只通过 `RpcCmdExecutor`；
- 禁止 target 自己 new Handler。

### 19.7 文档/Javadoc 再次把 EventBus 写成唯一目标

防护：

- 更新 `RpcDispatchTarget`、`RpcCmdRouter`、`HandlerRoute`、`CmdHandler`、dispatcher 注释；
- 架构测试使用目标类而不是注释保证；
- 新 route 评审必须说明一致性语义。

---

## 20. 发布、灰度与回滚

### 20.1 提交拆分

建议至少拆为六个提交：

1. `fix rpc command sink ingress`
   - 修复 final Cast/Call 和 Chat 伪成功。
2. `extract frozen rpc handler binding`
   - 只重构 binding/executor，Actor 行为不变。
3. `bind routes to dispatch targets`
   - route 接口、EventBus target 重命名，仍全部走原执行域。
4. `add virtual cmd handler target`
   - 新增 virtual target、marker、domain admission 结果和测试。
5. `migrate ops handler to virtual target`
   - 删除 OpsActor 壳及配置。
6. `migrate login handler after concurrency proof`
   - 可延期、可独立回滚。

禁止把 player 路径、ops 迁移、login 并发改造混成一个不可回滚提交。

### 20.2 灰度顺序

1. 全模块单测、ArchUnit、Enforcer、生成物 check；
2. 本地多服务全链路；
3. 玩家路径回归基准；
4. ops 单节点测试；
5. ops 多 game 节点灰度；
6. 观察 rejected/queue/unknown cmd；
7. login 并发压测；
8. login 单 game 节点灰度；
9. 全量。

### 20.3 回滚

- P0 正确性修复原则上不回滚到吞消息/伪成功状态；
- virtual target 框架可保留，即使暂时无 route 使用；
- ops 可把 route 注册改回 EventBus 并恢复 Actor 制品；
- login 可独立恢复 EventBus route；
- 不保留请求期动态开关和双写执行，避免一条命令执行两次；
- 回滚通过制品/提交完成，不在线上临时修改 route registry。

---

## 21. 最终验收标准

### 架构

- [ ] `RpcDispatchTarget` 文档不再宣称只有两种实现。
- [ ] 冻结表可同时持有 hook/EventBus/virtual target。
- [ ] `HandlerRoute` 在启动期绑定最终 target。
- [ ] Router 不含 target 类型判断。
- [ ] EventBus 是 Actor route 的实现细节，不是所有 Handler 必经路径。
- [ ] `RpcCmdExecutor` 同时支持显式 Actor 和 actor=null virtual 执行。
- [ ] Sink 不直接调用 `RpcCmdExecutor`。
- [ ] Chat typed RPC 不进入通用 cmd 路径。

### 正确性

- [ ] Chat Cast/Call 不再空实现或伪成功。
- [ ] `EVENT_BUS_FORWARD_RQ` 正确到达 hook。
- [ ] Player Handler 全部保持 Actor mailbox。
- [ ] Virtual Handler 全部显式标记 Actor 无关。
- [ ] call 到非 Future Handler 明确失败。
- [ ] overload/queue-timeout/draining 契约测试通过。
- [ ] Trace/MDC 不串线。
- [ ] Future 回包回到 network Context。

### 性能

- [ ] Router 每请求仍只查一次 `FrozenIntMap`。
- [ ] virtual Handler 不创建 `RpcCmdEnvelope`。
- [ ] virtual Handler 不发送 EventBus。
- [ ] Actor Handler 不增加线程跳转。
- [ ] ops 路径 P50/P99 和分配率优于旧路径。
- [ ] EventLoop blocked 为 0。
- [ ] active + queued 始终受配置上限约束。

### 维护性

- [ ] 新 Actor route 只需组装 `EventBusHandlerRoute`。
- [ ] 新 Actor 无关 cmd 只需标记 Handler 并注册 `VirtualHandlerRoute`。
- [ ] 无需修改 Router/表结构。
- [ ] route 字符串只在启动期解析。
- [ ] 指标名全部来自枚举。
- [ ] 过期 LoginActor/OpsActor 注释和配置已按实际迁移状态清理。

---

## 22. 给实施者的执行顺序

```text
Step 1  补 Chat Cast/Call 当前失败用例和 Player/BeginGame/Ops characterization tests
Step 2  将 AbstractRpcCommandSink 改为 public final cast/call，删除子类 override
Step 3  抽出 RpcHandlerBinding，先保持所有 Handler 继续走原 EventBus 路径
Step 4  改 RpcCmdExecutor 为 binding + 显式 actor 的统一执行入口
Step 5  修正 BaseFutureHandler 回包契约、Javadoc 和测试
Step 6  将 HandlerRoute 改为启动期 bind(binding) → target
Step 7  把现有 CmdHandlerTarget 明确化为 EventBusCmdHandlerTarget
Step 8  调整 CmdDispatchTable.Builder 接受任意 RpcDispatchTarget
Step 9  新增 ActorIndependentRpcHandler、VirtualHandlerRoute、VirtualCmdHandlerTarget
Step 10 增强 RpcVirtualExecutionDomain 的 admission 返回和 cast 拒绝观测
Step 11 跑全量测试，证明 player/EventBus 路径行为不变
Step 12 新增 game ops 独立执行域并迁移 CircuitStateSyncHandler
Step 13 删除确认无引用的 OpsActor/Deployer/Event 地址和配置
Step 14 完成 login 并发不变量测试与压测
Step 15 条件满足才迁移 BeginGameHandler；否则保留 LoginActor
Step 16 跑 JMH、端到端压测、Trace/停机/过载测试后灰度
```

不可交换的关键依赖：

- P0 必须最先完成，不能让 Chat 继续吞通用请求；
- binding 抽取必须先保持 Actor 行为不变，再引入 virtual target；
- virtual target 完整测试必须早于任何 Handler 迁移；
- ops 必须早于 login，用低风险控制面验证框架；
- login 并发证明必须早于删除 LoginActor；
- Player route 永不参与本轮 virtual 迁移。

---

## 23. 最终目标代码形态示例

### 23.1 Game routes

```java
public final class GameHandlerRoutes {
    public static HandlerRoute player() {
        return new EventBusHandlerRoute(
                PLAYER,
                PlayerEvent.EXC_PLAYER_EVENT,
                rq -> rq.getRoleId() > 0 ? Long.toString(rq.getRoleId()) : null,
                true);
    }

    public static HandlerRoute playerTransient() {
        return new EventBusHandlerRoute(
                PLAYER_TRANSIENT,
                PlayerEvent.EXC_PLAYER_EVENT,
                rq -> rq.getRoleId() > 0 ? Long.toString(rq.getRoleId()) : null,
                false);
    }

    public static HandlerRoute login(RpcVirtualExecutionDomain domain) {
        return new VirtualHandlerRoute(
                LOGIN, domain, "game-login", GameError.SERVER_IS_BUSY.getCode());
    }

    public static HandlerRoute ops(RpcVirtualExecutionDomain domain) {
        return new VirtualHandlerRoute(
                OPS, domain, "game-ops", GameError.SERVER_IS_BUSY.getCode());
    }
}
```

### 23.2 Ops Handler

```java
@CmdHandler(
        rqCmd = CircuitCmd.CIRCUIT_STATE_SYNC_RQ,
        rsCmd = 0,
        route = GameHandlerRoutes.OPS)
public final class CircuitStateSyncHandler
        extends BaseVoidHandler
        implements ActorIndependentRpcHandler {
    // 业务 action 保持不变
}
```

### 23.3 冻结

```java
RpcHandlerBinding binding = freezeBinding(rqCmd, entry);
HandlerRoute route = requireRoute(entry.route());
RpcDispatchTarget target = route.bind(binding);
builder.handler(binding, target);
```

### 23.4 热路径

```java
RpcRequest request = normalize(input);
RpcDispatchTarget target = table.get(request.getCmdId());
target.cast(request);
```

或：

```java
return target.call(request);
```

热路径中没有 route 字符串、地址类型判断、执行模式判断和 Handler 类查找。

---

## 24. 一句话总结

`RpcDispatchTarget` 应当成为 cmd 分发的统一执行边界：需要 Actor 一致性的 Handler 绑定为 EventBus target，Actor 无关 Handler 绑定为有界虚拟线程 target，二者最终都由 `RpcCmdExecutor` 执行同一套 `BaseRpcHandler` 生命周期；这样既消除 login/ops 等纯转接 EventBus，又完整保留 PlayerActor 的状态安全，同时维持一次冻结表查找和最短运行时路径。
