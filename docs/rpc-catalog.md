<!-- ⚠️ 自动生成 — 禁止手动修改！源文件: playmore.rpc / 生成器: RpcCodeGenerator -->

# 跨进程 RPC 接口地图

> 本文件由 `generate.bat` 从 `playmore.rpc` 生成，是**跨进程 gRPC** 的唯一索引。
> 客户端协议（cmdId）见 `docs/protocol-catalog.json`；进程内 Actor 消息见 `AGENTS.md §1`。

统计：**5 个 service / 14 个方法 / 8 个 Provider / 10 个 Consumer**

## 方法一览

| Service | 方法 | 请求 → 响应 | dispatch | reply | Provider 模块:端口 | Sink / 实现 |
|---|---|---|---|---|---|---|
| `RpcGameService` | `Cast` | `RpcRequest → EmptyResponse` | `game_message` | false | game:50051 | `GameMessageSinkImpl` |
| `RpcGameService` | `Call` | `RpcRequest → RpcResponse` | `game_message` | true | game:50051 | `GameMessageSinkImpl` |
| `RpcGameService` | `Broadcast` | `RpcRequest → EmptyResponse` | `none` | false | game:50051 | `GameMessageSinkImpl` |
| `RpcGatewayService` | `AsyncMessage` | `GatewayMessage → EmptyResponse` | `gateway_response` | false | gateway:50060 | `GatewayMessageSinkImpl` |
| `RpcGatewayService` | `BatchAsyncMessage` | `BatchGatewayMessage → EmptyResponse` | `gateway_batch_response` | false | gateway:50060 | `GatewayMessageSinkImpl` |
| `RpcGatewayService` | `Disconnect` | `GatewayDisconnectRequest → GatewayDisconnectResponse` | `gateway_disconnect` | true | gateway:50060 | `GatewayMessageSinkImpl` |
| `RpcGatewayService` | `NotifyServerOffline` | `ServerOfflineNotice → EmptyResponse` | `gateway_server_offline` | false | gateway:50060 | `GatewayMessageSinkImpl` |
| `RpcChatService` | `Cast` | `RpcRequest → EmptyResponse` | `chat_message` | false | chat:50070 | `ChatMessageSinkImpl` |
| `RpcChatService` | `Call` | `RpcRequest → RpcResponse` | `chat_message` | true | chat:50070 | `ChatMessageSinkImpl` |
| `RpcGroovyService` | `ExecuteGroovy` | `GroovyExecuteRequest → GroovyExecuteResponse` | `none` | true | game:50051 / chat:50070 | `RpcGroovyServiceProvider` |
| `RpcHotfixService` | `Compile` | `HotfixCompileRequest → HotfixCompileResponse` | `none` | true | game:50051 / gateway:50060 / chat:50070 | `RpcHotfixServiceProvider` |
| `RpcHotfixService` | `Apply` | `HotfixApplyRequest → HotfixApplyResponse` | `none` | true | game:50051 / gateway:50060 / chat:50070 | `RpcHotfixServiceProvider` |
| `RpcHotfixService` | `Revert` | `HotfixRevertRequest → HotfixApplyResponse` | `none` | true | game:50051 / gateway:50060 / chat:50070 | `RpcHotfixServiceProvider` |
| `RpcHotfixService` | `Query` | `HotfixQueryRequest → HotfixQueryResponse` | `none` | true | game:50051 / gateway:50060 / chat:50070 | `RpcHotfixServiceProvider` |

## Consumer 治理默认值

> 方法级覆盖写在各模块人工维护的 `transport.conf`（HOCON 深合并），不在本表。

| 调用方模块 | 目标 Service | Provider serverType | group | 负载均衡 | 容错 | 超时(ms) | 重试 |
|---|---|---|---|---|---|---|---|
| gateway | `RpcGameService` | game | default | round_robin | failfast | 5000 | 2 |
| game | `RpcGatewayService` | gateway | default | round_robin | failfast | 5000 | 2 |
| chat | `RpcGatewayService` | gateway | default | round_robin | failsafe | 3000 | 2 |
| account | `RpcGameService` | game | default | round_robin | failfast | 30000 | 0 |
| account | `RpcGroovyService` | game, chat | default | round_robin | failfast | 35000 | 0 |
| account | `RpcHotfixService` | game, gateway, chat | default | round_robin | failfast | 65000 | 0 |
| game | `RpcChatService` | chat | default | round_robin | failfast | 1000 | 0 |
| chat | `RpcGameService` | game | default | round_robin | failfast | 2000 | 0 |
| chat | `RpcChatService` | chat | default | round_robin | failfast | 1000 | 0 |
| account | `RpcChatService` | chat | default | round_robin | failfast | 3000 | 0 |

## 每个 Service 的三个名字

> 业务代码只允许引用这三类；`*ServiceService` / `*GrpcService` / `*GrpcClient` 是底层绑定，禁止直接引用（`GrpcBindingArchTest` 上锁）。

| Service | 契约（调用签名来源） | 我要实现的 | 我要调用的 |
|---|---|---|---|
| `RpcGameService` | `RpcGameService` | `RpcGameServiceSink` | `RpcGameServiceClient` |
| `RpcGatewayService` | `RpcGatewayService` | `RpcGatewayServiceSink` | `RpcGatewayServiceClient` |
| `RpcChatService` | `RpcChatService` | `RpcChatServiceSink` | `RpcChatServiceClient` |
| `RpcGroovyService` | `RpcGroovyService` | （手写 Provider 实现） | `RpcGroovyServiceClient` |
| `RpcHotfixService` | `RpcHotfixService` | （手写 Provider 实现） | `RpcHotfixServiceClient` |

## IDE 里那一串类是什么（层次阅读指南）

在 IDE 里打开任一契约接口（如 `RpcHotfixService`）的「类型层次」，会看到一串类。
它们由 `RpcVertxStubGenerator` 从 `playmore.rpc` 自持生成（4.5 降级后 vertx-grpc protoc 插件已退役），
位于 `transport/src/main/java/org/playmore/common/transport/proto/` 并随仓库提交
（**手动生成物：改 playmore.rpc 后跑 generate.bat 更新，构建期不重新生成**），分为两条互不交叉的支路：

```
RpcHotfixService                          ← 契约接口（业务 implements 它）
├── RpcHotfixServiceClient                ← 【调用侧入口】业务注入它
└── RpcHotfixServiceProvider              ← 【服务端实现】生成骨架或手写，api/业务模块
RpcHotfixServiceGrpcClient                ← ServiceMethod 常量载体（consumer 的 grpc-class 指它；
                                            框架只反射读常量，从不实例化）
RpcHotfixServiceGrpcService               ← 服务端绑定类（provider 的 grpc-class 指它）
```

| 你要做什么 | 用哪个类 | 所在位置 |
|---|---|---|
| 实现 RPC 服务 | `XxxSink` 实现类（`dispatch=none` 时手写 `Rpc*ServiceProvider` 直接 implements 契约） | 业务模块 / `api/rpc/provider` |
| 调用 RPC 服务 | `@Inject` 注入 `XxxClient`（运行时实为 JDK 动态代理，`toString` 显示 `RpcVertxClientProxy[...]`） | 任意业务模块 |
| 其余 2 个类 | 不需要碰；在业务代码里 import 会被 `GrpcBindingArchTest` 拦下 | `transport/src/main/java/.../proto` |

> Provider 实现与契约接口之间**没有继承关系**：绑定靠 `playmore.rpc` 的 `provider.impl` 声明 +
> 启动期 `ProviderFutureProxyFactory` 反射校验（`XxxGrpcService` 砍后缀得契约接口，`isInstance` 校验，绑错启动即崩）。
> 手写实现只需 `implements XxxService`，**不要** `extends` 任何生成类。

## 新增一个 RPC 接口（2 步）

1. 改 `common/src/main/resources/playmore.rpc`（`message` / `rpc` / `provider` / `consumer`），跑 `generate.bat`
2. 写 `XxxSink` 实现类（`dispatch = none` 时写 `Rpc*ServiceProvider` 实现类）

其余产物（`transport.proto` / `*Provider` / `*Sink` / `transport-generated.conf` / `TransportSinkModule` / 本文件）全部自动生成。
