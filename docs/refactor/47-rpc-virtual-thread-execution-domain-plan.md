# 47. RPC Provider 默认虚拟线程执行域改造方案

> 状态：方案已确认，待实施  
> 日期：2026-08-27  
> 关联：`docs/refactor/44-chat-full-link-plan.md`、`docs/refactor/45-chat-private-blacklist-full-stack-plan.md`  
> 核心决策：**gRPC 网络 I/O 固定使用 EventLoop；所有 Provider 业务方法默认进入框架级虚拟线程执行域。执行方式、亲和键和本地有序策略全部退出 `playmore.rpc`/proto，不让协议调用方或普通业务开发者选择执行模型。**

---

## 1. 最终结论

### 1.1 线程模型

采用“网络 EventLoop + Provider 默认虚拟线程”的两层结构：

```text
Netty / Vert.x EventLoop
  ├─ gRPC 收包、解码、trace、响应编码和 response.end
  └─ RpcVirtualExecutionDomain（直接调度，不走 EventBus）
       └─ Provider / Sink / Service
            ├─ 旧实现：继续返回 Future 链
            ├─ 新编排：允许 Future.await()
            └─ 完成后切回原 networkContext 回包
```

不把整个 `GrpcTransportLauncher.start()` 部署到虚拟线程 Verticle：

1. gRPC 网络 I/O 非阻塞，EventLoop 仍是最合适的网络线程模型；
2. server 在哪个 Context 创建，不等于业务获得了独立、有界、可观测的执行域；
3. 显式 execution domain 才能统一完成准入、排队、超时、停机和指标；
4. gRPC response 必须回到原网络 Context 写出，不能由启动 Context 隐式决定；
5. `transport` 不能依赖 `api` 中的 `DeployVerticleOptions`，否则破坏 `core ← transport ← api`。

执行域内部部署一组使用 Vert.x 原生 `ThreadingModel.VIRTUAL_THREAD` 的轻量 Context 载体。它们不是 gRPC Server、不是 Actor、不注册 EventBus consumer，只提供可使用 `Future.await()` 的业务执行上下文。

### 1.2 执行策略不属于 RPC 协议

`playmore.rpc` 只描述：

- 服务和方法契约；
- 请求/响应类型；
- Provider/Sink 分发关系；
- consumer/provider 治理生成信息。

它不再承载以下运行时策略：

```text
execution
 affinity
 ordered
```

原因：

- 调用方不应该决定 Provider 运行在哪种线程；
- 同一个 RPC 契约在不同服务端实现中可能采用不同并发模型；
- 把执行方式写进 DSL 会让新增接口时多一个容易误配的决策；
- 默认虚拟线程可为业务阻塞/await 提供安全底座，开发者无需逐方法声明；
- 执行域容量属于部署环境能力，应留在服务端 `transport.conf`，不是协议元数据。

因此本方案**不修改** `RpcDslParser`、`RpcCodeGenerator` 和 `playmore.rpc`，也不在 `transport-generated.conf` 中生成方法级 execution 配置。

### 1.3 game 路径的真实影响

统一默认虚拟线程后，game 玩家协议路径会从：

```text
gRPC EventLoop → GameHandlerRoutes → PlayerActor
```

变为：

```text
gRPC EventLoop → Provider 虚拟线程 → GameHandlerRoutes → PlayerActor
```

即增加一次 EventLoop 到 Provider 虚拟线程的调度，然后仍由 PlayerActor 保证玩家状态串行。该额外调度是“Provider 默认安全、业务零配置”的明确成本，不能在方案中隐藏。

首期不提供开发者可配置的 eventloop opt-out，原因是：

- opt-out 会重新引入认知负担和误把阻塞代码放回 EventLoop 的风险；
- 运行时无法可靠判断一个 Provider 是纯转发还是会在未来加入阻塞逻辑；
- 用方法名、请求类型或包名自动猜测执行方式不稳定；
- game 转发层逻辑很短，预期额外调度成本远低于网络、Actor 与业务处理，但必须由基准验证。

若基准未达到第 10 节准入线，当前版本不得上线。后续如确需优化，只能引入**框架维护者控制的服务端安全标记**，且必须由 ArchUnit/单测证明方法仅做 Actor 投递；不得把 execution 放回 RPC DSL，也不得让普通业务方法自行选择 EventLoop。该优化不在本期范围内。

### 1.4 Future 契约与虚拟线程

RPC 契约继续保持：

```java
Future<Response> method(Request request)
```

`Future` 是传输边界的异步完成信号；虚拟线程是 Provider 的执行载体，两者不冲突。

虚拟线程中的编排层可以写成：

```java
StoreResult value = store.query(request).await();
return Future.succeededFuture(buildResponse(value));
```

框架执行域在虚拟线程中调用 Provider，并对 Provider 返回的 Future 执行 `await()`，直到最终成功或失败后才释放 active permit、恢复 trace scope 并切回网络 Context。这样：

- 存量 Future 链无需一次性重写；
- 新代码可使用顺序编排；
- `await()` 会挂起虚拟线程并让出 Vert.x 有序 Context 的调度名额，不会阻塞 EventLoop；
- 禁止使用 `CompletableFuture.get/join`、`CountDownLatch.await` 或平台线程 sleep 等阻塞等待。

---

## 2. 删除本地 affinity 与 ordered 的理由

### 2.1 单节点亲和不等于集群有序

chat 是多节点无状态服务。即使单进程按 `role_id` 串行，也无法覆盖：

- 负载均衡把相邻请求路由到不同 chat 节点；
- 扩缩容、节点重启和连接重建导致路由变化；
- gateway/game 重试或跨节点转发；
- 同一玩家多端并发；
- 网络乱序和响应完成顺序变化。

因此本地 `affinity = "role_id"` 和 `ordered = true` 只能制造局部有序的错觉，不能成为业务正确性前提；同时还会引入热 key、队头阻塞、key map 生命周期和复杂背压问题。

本方案删除：

- `RpcAffinityExtractor`；
- `RpcOrderedGate`；
- per-role/per-key 队列；
- affinity 字段反射或 MethodHandle；
- ordered key 指标与泄漏治理；
- “同一 role 在 Provider 严格串行”的验收承诺。

### 2.2 chat 正确性的真正保证

chat 的消息正确性必须由跨节点共享、原子化的数据层协议保证：

1. `chat_publish.lua` 在 Redis 中一次 RTT 完成幂等、禁言、限流、频道 mid 定序、Stream 写入和归档投递；
2. `clientMsgId + roleId` 构成幂等键，重复请求返回已有结果；
3. `mid` 是频道内权威顺序，客户端和历史查询按 mid 排序，而不是按 RPC 到达/完成时间排序；
4. `uid` 提供全局消息唯一性，不能替代频道 mid 的展示顺序；
5. 黑名单写入继续依赖 Mongo 版本号和 Redis Lua 的版本检查，不能依赖本进程执行顺序；
6. read 水位若要求单调，只能在 Redis/Mongo 使用原子 `MAX`/版本 CAS，不能依赖本地串行；
7. 任何未来需要有序的 chat 操作，都必须先定义跨节点幂等键、版本号和原子提交点。

本地 execution domain 只保证容量安全和任务调度，不承担业务顺序语义。

---

## 3. 虚拟线程执行域设计

### 3.1 新增运行时类型

建议放入：

`transport/src/main/java/org/playmore/common/transport/grpc/execution/`

包含：

- `RpcVirtualExecutionDomain`：启动、准入、调度、完成和停止的主入口；
- `RpcVirtualExecutionVerticle`：仅提供 VIRTUAL_THREAD Context；
- `RpcExecutionTask`：请求、method、networkContext、trace 和 deadline 的不可变快照；
- `RpcExecutionContext`：当前 RPC 的只读线程上下文与 `requireVirtual()` 断言；
- `RpcRequestContextSnapshot`：OTel/MDC/trace/deadline 快照；
- `RpcBusyResponseFactory`：预编译超载业务响应构造器；
- `RpcExecutionSettings`：从人工 `transport.conf` 加载执行域容量配置。

不再需要 `RpcExecutionMode`、`RpcExecutionSpec`、`RpcAffinityExtractor` 和 `RpcOrderedGate`。

### 3.2 Context 分片

Vert.x VIRTUAL_THREAD Context 的任务队列具有有序调度语义；`Future.await()` 挂起后会让出调度名额，但 CPU 段仍需要足够的 Context 分片才能并行。

执行域启动 `context-count` 个 Context，默认值：

```text
max(2, Runtime.getRuntime().availableProcessors())
```

请求不按玩家或业务字段分片，使用无状态的 power-of-two-choices：

1. 从两个伪随机 Context 中采样；
2. 选择当前已分配 active 数较少者；
3. 相同时 round-robin；
4. 计数只用于负载分布，不产生业务顺序保证。

相比纯 round-robin，该策略可降低慢请求集中到单一 Context 的概率；相比 affinity，不产生热 key 和跨节点有序错觉。热路径不得遍历全部 Context。

### 3.3 有界准入

执行域只维护两级全局容量：

- `max-active`：已经提交到虚拟 Context，包含正在执行和 await I/O 的请求；
- `max-queued`：等待 active permit 的显式有界队列。

流程：

```text
EventLoop 收到请求
  ├─ active < max-active：原子获取 permit → 选择 Context → runOnContext
  └─ active 已满
       ├─ queued < max-queued：进入显式 MPSC 有界队列
       └─ queued 已满：立即拒绝
```

关键约束：

- 未拿到 active permit 的任务不得投递进 Vert.x Context 的内部队列，避免形成不可观测的第三层无界队列；
- active permit 直到 Provider 返回 Future 最终完成才释放；
- 释放后一次唤醒一个 queued task，避免惊群；
- 排队超过 `max-queue-wait` 的任务在开始执行前拒绝；
- 客户端取消或 deadline 到期时，从显式队列移除；
- 运行中取消只停止回包，不强制中断已进入外部存储的写操作；
- 不允许超载时回退 EventLoop 执行业务。

建议初始配置，最终值以压测和 Redis/Mongo 连接池容量为准：

```hocon
transport.grpc.virtual-execution {
  context-count = 0        # 0 = max(2, availableProcessors)
  max-active = 4096
  max-queued = 8192
  max-queue-wait = 100ms
  shutdown-grace = 10s
}
```

这些是服务端容量参数，不写入 `transport-generated.conf`。所有模块都有默认值，普通开发者新增 RPC 不需要增加配置；只有容量规划时才在人工 `transport.conf` 覆盖。

### 3.4 Provider 调用和回包

`ProviderFutureProxyFactory` 创建的所有 `HandlerBinding` 默认执行以下路径：

```text
1. network EventLoop 接收 request
2. 创建 SERVER span，捕获 networkContext、OTel Context、MDC、deadline
3. execution domain 做准入
4. 在选定 VIRTUAL_THREAD Context 上恢复请求上下文
5. 调用 contractMethod.invoke(contractImpl, request)
6. null 返回值按现有 fire-and-forget 规则补 EmptyResponse
7. 非 null Future 使用 Future.await() 等待最终完成
8. finally 清理 ThreadLocal/MDC/OTel scope，释放 active permit
9. 切回原 networkContext 完成 Promise
10. GrpcServiceBinding 在 EventLoop 执行 response.end
11. response 真正完成后结束 SERVER span
```

禁止：

- 在虚拟线程直接调用 `response.end()`；
- 在 EventLoop 调用 Provider 作为失败降级；
- Provider 内自行创建 executor；
- 用 EventBus 再包装一层通用 RPC worker；
- 让网络回调随机运行在业务虚拟线程。

### 3.5 trace 与上下文隔离

当前 `ProviderFutureProxyFactory` 使用 Vert.x Context local 保存 trace。执行域的 Context 会被多个请求复用，不能把请求级可变值当成 Context 级全局状态。

改造要求：

- 入站创建不可变 `RpcRequestContextSnapshot`；
- 虚拟线程执行期间用 OTel `Context.makeCurrent()` 和 MDC scope 恢复；
- finally 无条件关闭 scope、恢复原 MDC；
- `currentOtelContext()` 优先读取当前 OTel ThreadLocal，再兼容旧 Context local；
- `currentTraceId()` 优先读取当前 Span/MDC；
- 并发请求不得互相覆盖 traceId；
- SERVER span 生命周期覆盖业务 Future 和最终响应写出；
- 排队等待时间单独作为 span event/metric，不混入业务执行耗时。

---

## 4. 超载响应与 fire-and-forget

### 4.1 有业务响应的方法

仓库已有 `GameError.SERVER_IS_BUSY(106)`，不新增同义错误码。

`transport` 模块不能反向依赖 `api.GameError`。建议在 transport 定义 `RpcFailureResponseMapper` 接口，由 api 提供实现并通过 Guice 注入：

```java
MessageLite serverBusy(MessageLite responsePrototype);
```

api 实现使用 `GameError.SERVER_IS_BUSY.code` 构造具体响应。`RpcBusyResponseFactory` 在启动期为每个 response 类型编译 builder/MethodHandle，运行期拒绝路径不得反射扫描。

对于带 `code` 的业务响应：

- gRPC Status 保持 OK；
- response.code = 106；
- ClusterInvoker 不因 transport exception 自动重试；
- h5 `errors.ts` 补充 106 文案“服务器繁忙，请稍后重试”；
- 客户端沿用统一、自动消失的 toast。

### 4.2 fire-and-forget / EmptyResponse

`Cast` 等方法的响应是 `EmptyResponse`，无法表达业务错误码。超载时：

- 不得静默假装业务已执行；
- 服务端以 gRPC `RESOURCE_EXHAUSTED` 结束该调用并记录 rejected 指标；
- 调用端 fire-and-forget API 仍可忽略返回，但框架日志/指标必须可观测；
- 禁止为 EmptyResponse 增加通用 code 字段，避免破坏大量生成契约；
- 不自动重试 fire-and-forget，避免重复投递；可靠投递需求必须使用带幂等键和确认响应的 RPC。

### 4.3 停机

停止顺序：

1. gRPC Server 停止接受新请求；
2. execution domain 标记 draining；
3. 新请求立即拒绝；
4. 等待 active/queued 在 `shutdown-grace` 内完成；
5. 超时后取消未开始任务，记录 active/queued 数；
6. undeploy 全部虚拟线程 Context 载体；
7. 清理队列、指标引用和 trace scope。

---

## 5. chat 分层改写

### 5.1 仅改 4 个编排层文件

1. `chat/src/main/java/org/playmore/chat/component/ChatMessageSinkImpl.java`
2. `chat/src/main/java/org/playmore/chat/service/ChatPublishService.java`
3. `chat/src/main/java/org/playmore/chat/pipeline/ChatPipeline.java`
4. `chat/src/main/java/org/playmore/chat/service/ChatBlockService.java`

原则：

- 公开方法签名继续返回 `Future<T>`；
- 编排层可以对 store Future 调用 `await()`；
- 用顺序 `try/catch` 统一映射 `GameError`；
- 入口调用 `RpcExecutionContext.requireVirtual()`，用于捕获框架回归，而不是方法级配置；
- 不添加玩家锁、role 队列、synchronized 或本地 ordered gate；
- Publish 并发正确性继续由 `chat_publish.lua` 保证；
- 不在业务层创建虚拟线程/executor，不额外投递 EventBus。

示意：

```java
public Future<ChatHistoryRs> history(ChatHistoryReq request) {
    RpcExecutionContext.requireVirtual();
    try {
        var rows = channelStore.history(...).await();
        return Future.succeededFuture(buildHistory(rows));
    } catch (Throwable error) {
        return Future.succeededFuture(error(GameError.SERVER_EXCEPTION));
    }
}
```

### 5.2 store/fanout 保持 Future

以下能力层不改同步签名：

- `ChatChannelStore`
- `ChatSessionStore`
- `ChatBlockStore`
- Redis/Mongo 封装
- 广播/fanout client
- archive actor 调用

理由：

- 异步 I/O 的自然边界仍是 Future；
- 可被 EventLoop、Actor、虚拟线程和测试共同复用；
- 编排层 await 已消除主要 compose 嵌套；
- 不把底层能力强制绑定到“调用者必须处于虚拟线程”。

---

## 6. 文件级实施计划

### P0：探针和基线（必须先完成）

新增 transport 测试/benchmark，锁定：

- gRPC 入站和 `response.end` 位于 EventLoop；
- Provider 位于 Vert.x VIRTUAL_THREAD Context；
- `Future.await()` 会让出有序 Context 调度名额；
- Provider 完成后切回原 networkContext；
- game 新路径确实增加一次调度，并量化其成本。

记录 game/chat 当前与改造后的：QPS、P50/P95/P99、CPU、分配率、GC、EventLoop blocked、上下文切换、Redis/Mongo pool wait。

### P1：transport 执行域

新增：

- `transport/.../grpc/execution/RpcVirtualExecutionDomain.java`
- `transport/.../grpc/execution/RpcVirtualExecutionVerticle.java`
- `transport/.../grpc/execution/RpcExecutionTask.java`
- `transport/.../grpc/execution/RpcExecutionContext.java`
- `transport/.../grpc/execution/RpcRequestContextSnapshot.java`
- `transport/.../grpc/execution/RpcExecutionSettings.java`
- `transport/.../grpc/execution/RpcBusyResponseFactory.java`
- `transport/.../grpc/execution/RpcFailureResponseMapper.java`

修改：

- `ProviderFutureProxyFactory`：所有 binding 默认提交执行域，等待最终 Future，恢复 trace；
- `GrpcTransportLauncher`：网络 server 仍在原 EventLoop，只注入 execution domain；
- `GrpcTransportComponent`：执行域先启动、后 bind gRPC，停止时逆序关闭；
- api Guice module：绑定 `RpcFailureResponseMapper`，统一使用 `GameError.SERVER_IS_BUSY`；
- 各模块人工 `transport.conf`：仅在确需容量覆盖时添加 `virtual-execution`，默认无需改动。

明确不修改：

- `common/src/main/resources/playmore.rpc`
- `codegen/.../RpcDslParser.java`
- `codegen/.../RpcCodeGenerator.java`
- 生成的 Provider/Sink/transport-generated.conf
- `docs/rpc-catalog.md` 的契约列

### P2：指标与告警

在 `RpcMetric` 枚举增加：

- `rpc.provider.execution.duration`
- `rpc.provider.execution.queue.wait`
- `rpc.provider.execution.active`
- `rpc.provider.execution.queued`
- `rpc.provider.execution.rejected`
- `rpc.provider.execution.context.switch`
- `rpc.provider.execution.context.load`

标签仅允许低基数：`service`、`method`、`reason`、`response_kind`。禁止 roleId、channelKey、traceId 和请求内容作为 tag。

告警：

- 5 分钟 rejected > 0；
- queued/max-queued > 0.7 持续 1 分钟；
- P99 queue wait > 50ms；
- active 长期贴近 max-active；
- Context load 长期严重倾斜；
- EventLoop blocked 警告出现。

### P3：chat 编排层迁移

- 只按第 5 节修改 4 个编排层文件；
- 不加入 affinity/ordered 代码；
- 补充 Redis Lua 并发/幂等/定序集成测试；
- `h5-client/src/net/errors.ts` 增加 code 106 文案。

### P4：全模块回归

编译/测试至少覆盖：

- common
- transport
- api
- chat
- game
- gateway
- account
- gm-admin
- h5-client
- ArchUnit 与 Maven Enforcer

---

## 7. 测试矩阵

### 7.1 执行域单元测试

1. 任意 Provider 方法默认运行于虚拟线程，不依赖 DSL 配置。
2. `Thread.currentThread().isVirtual()==true` 且 `Vertx.currentContext()!=null`。
3. Provider 返回同步成功 Future、异步 Future、失败 Future、null 的行为正确。
4. `await()` 期间同 Context 的回调可以推进，不发生自饿死。
5. `CompletableFuture.get/join` 反例被测试或 ArchUnit 禁止。
6. max-active/max-queued 边界无 off-by-one。
7. 未拿 active permit 的任务不进入 Vert.x Context 内部队列。
8. queued timeout、deadline、客户端取消不会泄漏计数。
9. power-of-two 分配不会遍历全部 Context，负载可收敛。
10. 两个并发 trace/MDC 不串线，任务后 ThreadLocal 无残留。
11. response.end 始终在原 networkContext。
12. 停机后 active/queued/context 全归零。
13. 带 code 响应超载返回 106 + gRPC OK。
14. EmptyResponse 超载返回 RESOURCE_EXHAUSTED 且不重试。

### 7.2 chat 集成测试

- 六个强类型 RPC 成功、业务失败、存储失败和超载路径；
- 同一 role 的 100 个 Publish 可以并行到达不同 chat 节点，不依赖本地串行；
- 相同 `clientMsgId` 跨节点并发只产生一条逻辑消息；
- Redis Lua 生成的频道 mid 唯一、单调，结果按 mid 收敛；
- RPC 响应允许乱序，但客户端消息列表按 mid 排序；
- Redis 延迟 50/200/1000ms 时 EventLoop blocked 为 0；
- Mongo/Redis 故障恢复后 permit 不泄漏；
- 黑名单版本竞争由版本号/Lua 解决，而非进程顺序；
- 客户端收到 106 只显示一次自动消失 toast。

### 7.3 game 集成测试

- `RpcGameService.Call → GameHandlerRoutes.player → PlayerActor` 功能保持一致；
- PlayerActor 仍是玩家状态唯一串行边界；
- Provider 虚拟线程中 await Actor Future 不会阻塞 EventLoop；
- Cast/Call/ChatBroadcast 的 fire-and-forget 语义保持一致；
- 不新增第二次 EventBus 中转；
- 额外虚拟线程调度可由 metric/trace 明确观测。

---

## 8. 性能与容量准入

同机器、同 JVM、同 Vert.x/Netty 参数、同连接池进行 A/B：

### 8.1 通用门槛

- EventLoop blocked 次数为 0；
- 正常负载 P99 queue wait < 10ms，queued 长期接近 0；
- 过载时任务总数不超过 `max-active + max-queued`；
- 30 分钟压测后 active/queued/Context 引用无增长泄漏；
- trace/MDC 正确率 100%；
- execution domain 不按玩家创建任何永久对象。

### 8.2 game 门槛

由于 game 确实新增一次调度，单独设定门槛：

- 吞吐回退不超过 3%；
- P99 增量不超过 5%；
- CPU 增量不超过 5%；
- 分配率增量不超过 5%；
- PlayerActor mailbox 延迟无显著恶化。

任意一项不达标，停止发布并基于 profiler 判断是任务对象、Context 选择、trace 快照还是虚拟线程切换成本；不得通过让业务开发者在 DSL 中标 eventloop 来绕过问题。

### 8.3 chat 门槛

- 20ms 模拟 I/O 下，EventLoop blocked 为 0；
- QPS 不低于迁移前，P99 不高于迁移前；
- 下游连接池成为瓶颈时能稳定拒绝，不发生内存和延迟雪崩；
- 同等吞吐下 Future-await 编排不产生额外 Redis/Mongo RTT；
- 跨节点并发 Publish 的幂等率、mid 唯一性与归档一致性 100%。

---

## 9. 发布与回滚

采用两阶段：

1. **执行域阶段**：所有 Provider 默认进入虚拟线程，但业务代码仍保持原 Future 链；完成 game/chat 全链路和性能验证。
2. **chat await 阶段**：执行域稳定后，再迁移 4 个编排层文件。

不提供运行时按方法切回 EventLoop 的开关。原因是 await 代码一旦上线，热切 EventLoop 会直接造成阻塞风险。

紧急处理：

- 降低入口流量；
- 调低/调高 max-active 与 max-queued（必须受连接池容量约束）；
- 快速返回 SERVER_IS_BUSY；
- 回滚到上一阶段制品。

禁止：

- 线上把 Provider 改回 EventLoop；
- 用无限队列掩盖拒绝；
- 超载时无限重试；
- 增加本地 affinity 锁来修复跨节点顺序问题。

---

## 10. 最终验收标准

- gRPC 网络收发固定在 EventLoop；
- 所有 Provider 默认运行于框架虚拟线程执行域；
- `playmore.rpc`、proto 和生成配置不包含 execution/affinity/ordered；
- 普通开发者新增 RPC 不需要声明线程模型或亲和键；
- game 额外一次调度已被明确测量并满足性能门槛；
- chat 不声称本地 role 有序，业务顺序由 Redis 原子定序、幂等和 mid 收敛保证；
- Future RPC 契约不变，store/fanout 继续异步复用；
- 背压有界，无第三层隐藏队列；
- 带业务 code 的超载响应使用 `GameError.SERVER_IS_BUSY(106)`，fire-and-forget 有明确拒绝语义；
- trace/MDC 不串线，响应回到原 networkContext 写出；
- 指标名全部来自 `RpcMetric` 枚举且无高基数标签；
- 全模块编译、测试、ArchUnit、Enforcer 和性能准入全部通过后方可上线。

---

## 11. 实施裁决记录（2026-08-27）

实施时对 §1.1 / §3 / §10 的两处架构裁决修正（其余按本计划执行）：

1. **跳转决策在业务 Provider，不在代理层**：`ProviderFutureProxyFactory` 保持
   EventLoop 直调契约方法（game 的 PlayerEvent 分发等既有路径零额外跳转，
   §1.3「game 多一次调度」随之消失）；需要 `Future.await()` 顺序编排的 Provider
   在 Sink 方法入口自行提交执行域（chat 即此形态）。§10 的「所有 Provider 默认
   运行于执行域」相应修正为「需要 await 编排的 Provider 在业务入口跳转执行域」。
2. **执行域实现为 thread-per-task 虚拟线程池（`Thread.ofVirtual()`）**，
   不部署 VIRTUAL_THREAD Verticle 载体（无有序 Context 约束，每任务一条新虚拟线程；
   Verticle 套层仅剩「存在 Vert.x Context」一项收益，chat 编排层不依赖该语义，
   §7.1 对应断言随之作废）。执行域新增 `execute(service, method, Callable, busySupplier)`
   高层 API：入口捕获 OTel/MDC 快照、虚拟线程恢复执行、Future 完成显式派发回
   调用线程 Vert.x Context（Vert.x 4.5 的 Promise 不绑定 context，回包写响应必须回
   EventLoop）。超载拒绝由业务侧传入预构造的 `SERVER_IS_BUSY(106)` 响应完成
   （§4 的 mapper 预构造机制随之退役：跳转与拒绝都在业务入口，业务直接可见响应类型）。
3. **Sink 侧执行模式收口到 `VirtualRpcExecutor`**（`api/.../rpc/`，对标
   `RpcCmdExecutor` 的角色定位 + `BaseRpcHandler` 的模板关系）：绑定执行域 +
   服务名 + 超载业务码，`call(method, body, responseType)` 一行完成「抛入虚拟线程 +
   `requireVirtual` 断言 + 超载回业务码响应（按响应类型反射 `newBuilder().setCode()`
   预构造并缓存）」；业务方法只写业务体（对标 `action()` 子类契约），
   `ChatMessageSinkImpl` 各强类型方法不再手写 `execute(...)` 四参回调样板。

