# Vert.x 5.0.10 → 4.5.x 回退迁移落地方案

> 状态：**待开工**（方案已定稿，代码尚未改动）
> 决策日期：2026-08-15
> 目标：在保持「性能极好 / 扩展性极好 / 代码简洁明了 / 功能完备」四项前提下，把全仓 Vert.x 依赖从 `5.0.10` 回退到 `4.5.x` 最新可用版。
> 适用范围：`api` / `common`(playmore-core) / `transport` / `game` / `gateway` / `chat` / `account` / `hotfix` / `codegen` / `processor` / `benchmark` 全部模块。

---

## 0. 已确认的决策（开工前提）

| # | 决策项 | 结论 |
|---|---|---|
| D1 | gRPC stub 生成方式 | **自持生成**（`codegen` 从 `playmore.rpc` 生成，弃用 `vertx-grpc-protoc-plugin2`） |
| D2 | 自持 stub 落地位置 | `transport/src/main/java/org/playmore/common/transport/proto/`（**入库**，与现有 `provider`/`sink` 惯例一致，构建不依赖 codegen 在线执行） |
| D3 | `PoolOptions.maxLifetime` 语义缺失 | **接受近似**：`HttpClientOptions.keepAliveTimeout + poolCleanerPeriod` |
| D4 | `executeBlocking` 差异 | **新增 `Blocking` 单点门面**适配，不在 9 个调用点各写各的 |
| D5 | JDK 版本 | 保持 **25**（`D:\dev_software\jdk25\jdk-25.0.3+9`），由 P0 验证；踩坑再议是否降 21 |

---

## 1. 环境事实（本轮实测，非推测）

| # | 事实 | 对方案的约束 |
|---|---|---|
| E1 | 仓库**不是 git 仓库**（`fatal: not a git repository`） | 无 VCS 回滚 → 必须做文件级基线备份（§10）；**强烈建议先 `git init` + 基线提交** |
| E2 | `mvn` 默认 JDK 为 **Kona 11**，JDK25 在 `D:\dev_software\jdk25\jdk-25.0.3+9` | 所有构建命令必须显式设置 `$env:JAVA_HOME`（§11 已固化） |
| E3 | 本地 `.m2` 中 vertx 全栈只有 `5.0.10`（`vertx-core` 另有 `4.5.11` / `4.5.23`） | 4.5.x 全栈需联网拉取；`4.5.23` 可作离线兜底 |
| E4 | 走 aliyun 镜像。`maven-metadata.xml` 显示 11 个 artifact **均有 4.5.28~4.5.32**；HEAD 校验 `vertx-mongo-client / grpc-server / web / micrometer-metrics / redis-client` 的 **4.5.32 jar 全部 200** | 4.5.32 全栈**实际可得** |
| E5 | 但 `mvn` 首次解析 `vertx-mongo-client:4.5.32` 报 `Could not find artifact` | 判定为**本地 `.m2` 缓存了失败标记**（`*.lastUpdated`）→ P0 用 `-U` + 清理 `.lastUpdated` 重试即可；重试仍失败才按 §2.1 降级 |
| E6 | `repo1.maven.org` 直连超时（ERR） | 不可依赖中央仓直连兜底，只能靠 aliyun + 版本降级 |
| E7 | `vertx-stack-depchain` 4.5.x 存在 | 改用 **BOM 统一版本**（当前 11 处散落 `${vert.x.version}`） |
| E8 | P0 语义探针 A~F **已运行（2026-08-15），全部 PASS**（结果落盘 `tmp_probe/vertx45/probe_result.txt`） | **GO** 成立，迁移已按本方案落地完成 |

---

## 2. 版本与依赖

### 2.1 依赖可得性门（P0 第一步，产出「版本决议」）

按顺序执行，先通过者即为目标版本：

1. 清理失败标记后重试 4.5.32 全栈解析：
   ```powershell
   Get-ChildItem "$env:USERPROFILE\.m2\repository\io\vertx" -Recurse -Filter "*.lastUpdated" | Remove-Item -Force
   mvn -U -f tmp_probe\vertx45\pom.xml dependency:copy-dependencies
   ```
   全部解析成功 → 目标 = **4.5.32**。
2. 仍缺失 → 在 `~/.m2/settings.xml` 为 `io.vertx` 增加非镜像仓库（profile + `<repository>`），重验。
3. 仍缺失 → 目标降为「全套齐备的最新 4.5.x」，候选顺序 **4.5.31 → 4.5.30 → 4.5.29 → 4.5.23**。
4. 把最终版本号与校验输出补写到本文件 §14「版本决议」。

### 2.2 pom 精确改动（6 个文件）

| 文件 | 改动 |
|---|---|
| `pom.xml`（根） | ① `<vert.x.version>` → 目标版本；② **新增** `dependencyManagement` 导入 `io.vertx:vertx-stack-depchain:${vert.x.version}`（`type=pom`, `scope=import`）；③ 新增 `io.netty:netty-bom` 锁最新 4.1.x（JDK25 上 `Unsafe`/`JEP 498` 告警规避）；④ `maven-enforcer-plugin` 增 `bannedDependencies` → `io.vertx:*:[5.0.0,)` |
| `transport/pom.xml` | 删 `protobuf-maven-plugin` 中的 `vertx-grpc-protoc-plugin2` 插件块（约 L134-139）；`vertx-grpc-server` / `vertx-grpc-client` 去掉 `<version>`（走 BOM） |
| `common/pom.xml` | 删 `vertx-grpc-protoc-plugin2` 插件块（约 L127-132）；保留 protoc 本体与 `protoc-gen-grpc-java` 现状 |
| `api/pom.xml` | `vertx-mongo-client` / `vertx-redis-client` / `vertx-micrometer-metrics` 去掉 `<version>` |
| `chat/pom.xml`、`account/pom.xml` | `vertx-web` 去掉 `<version>` |

> BOM 化的收益：版本敏感面从「11 处字符串」收敛为「1 个属性」，未来无论升 4.5.x 补丁还是回 5.x，改一行即可。

---

## 3. 不兼容点全清单（逐项对过 4.5.32 官方 javadoc / 源码）

### 3.1 需要改的

| # | 5.0.10 用法 | 4.5.x 写法 | 位置 | 量 | 风险 |
|---|---|---|---|---|---|
| 1 | `MessageConsumerOptions` | `eventBus().consumer(addr)` → `setMaxBufferedMessages(n)` → `handler(h)` | `BaseVerticle:469-471 / 823-826 / 863-866` | 3 | 低 |
| 2 | `io.vertx.core.internal.ContextInternal` | 改用公开 `io.vertx.core.Context`（本类只用 `runOnContext`）→ **internal 依赖归零** | `ActorActivationInterceptor:6/101/131` | 1 文件 | 低 |
| 3 | 实例 `future.await()` | 静态 `Future.await(future)`（**5.x 也支持 → 双版本兼容**） | 20 文件 | ~60 处 | 中（量大但机械） |
| 4 | `executeBlocking(Callable)` | `Blocking.call(...)` 门面（§7） | `HotfixRoutes`(7)、`TokenPoolComponent`(1)、`ParallelSyncExecutor`(1) | 9 处 | 低 |
| 5 | `ctx.putLocal(K,v)` / `ctx.getLocal(K)` | `K.put(ctx,v)` / `K.get(ctx)`（**双版本兼容**） | 7 处（见 §6） | 7 | 低 |
| 6 | `io.vertx.grpc.server.Service` + `GrpcServer.addService` | 自有 `GrpcServiceBinding.bind(GrpcServer)`，内部 `callHandler(ServiceMethod, …)` 循环原样保留 | `ProviderFutureProxyFactory:126/187`、`GrpcTransportLauncher:188-189` | 4 | 中 |
| 7 | `GrpcServerResponse.fail(Throwable)`、`server.StatusException` | `failResponse()`：`status(s).statusMessage(m).end()` | `ProviderFutureProxyFactory:296/314/326` | 3 | 低 |
| 8 | `client.InvalidStatusException` | 显式判定 `resp.status() != OK` → 自有 `RpcStatusException` | `RpcVertxClientProxyFactory:451-458`、`RpcFailureClassifier:5/26/37` | 2 文件 | 低 |
| 9 | `createHttpClient(opts, PoolOptions)` + `GrpcClient.client(vertx, httpClient)` | `GrpcClient.client(vertx, HttpClientOptions)`，池参数回迁 `HttpClientOptions` | `GrpcTransportLauncher:225-226/279-283` | 2 | 中 |
| 10 | `BackendRegistries.setupBackend(opts, reg)` | `metricsOptions.setMicrometerRegistry(reg)` | `VertxMetricsBootstrap:147` | 1 行 | 低 |
| 11 | `vertx-grpc-protoc-plugin2` 5.x 产物（含 `*ServiceService`/`Builder`/`Invoker`/`Completable`/`WireFormat`） | 删插件，`codegen` 自持生成 4 类同名同签名文件（§5） | 2 个 pom + `RpcCodeGenerator` | 见 §5 | 中 |

### 3.2 已核实**无需改**的（避免开工时反复求证）

| 能力 | 4.5.x 状态 |
|---|---|
| `ThreadingModel.VIRTUAL_THREAD` / `DeploymentOptions.setThreadingModel` | 已有 → `DeployVerticleOptions` 零改动 |
| `ContextLocal` SPI（`registerLocal` / `get` / `put` / `remove` / `AccessMode`） | 完整存在，且同样要求「Vertx 创建前注册」→ `GameModule.preRegisterVertxContextLocals()` **不动** |
| EventBus 拦截器延迟/跨线程 `next()` | 4.x 分支 `DeliveryContextBase` 已用 `AtomicIntegerFieldUpdater` + `volatile interceptorIdx` 推进，与 5.x 一致 → `ActorActivationInterceptor` 异步放行语义安全，仅改注释 |
| `ServiceMethod` / `ServiceName` / `GrpcMessageEncoder|Decoder` / `GrpcServer.callHandler` / `GrpcClient.request` | 已有 → 两个 ProxyFactory 的**核心调用形态不变** |
| `AbstractVerticle` / `start()` 签名、`MessageCodec`（`InJvmMessageCodec`）、`addOutboundInterceptor` | 一致 |
| `Router` / `BodyHandler`、`MongoClient`、`RedisAPI`、`WebClient` | 一致 |
| `deployVerticle(Class|Supplier, opts)`、`Future.all/any/join` | 一致 |
| `io.grpc.StatusRuntimeException`（jetcd 路径） | 与 Vert.x 无关，保留 |
| `SuspensionCheckProcessor` 挂起点规则 | 按 `owner=io.vertx.core.Future, method=await` 匹配，静态调用仍命中 → 规则不改 |
| 未使用 `Vertx.builder()` / `VerticleBase` / `Deployable` / `HttpClientAgent` | 无迁移成本 |

---

## 4. 设计原则与四项要求对账

### 4.1 性能（数据面零退化）

| 路径 | 迁移后形态 | 结论 |
|---|---|---|
| gRPC 服务端分发 | 仍是 `GrpcServer.callHandler(ServiceMethod, …)`，protobuf 编解码零拷贝 | 与 5.x **同构**，无退化 |
| gRPC 客户端 | `GrpcClient.request(SocketAddress, ServiceMethod)`，HTTP/2 多路复用 | 同构 |
| EventBus 跨 Actor | `InJvmMessageCodec` proto 直传（无序列化） | 不受版本影响 |
| `Future.await` | 静态形式，无额外栈帧/包装对象 | 无退化 |
| 反射 | 全部在**启动期**预绑定（现状保持），数据面零反射 | 无退化 |
| 新增抽象 | `GrpcServiceBinding`（启动期一次调用）、`Blocking`（`static`，JIT 可内联，无状态） | 稳态**零额外分配** |
| **唯一需压测复核** | 连接池 `maxLifetime` → `keepAliveTimeout + poolCleanerPeriod` 近似（D3） | P6 压测 + 连接年龄指标把关 |

### 4.2 扩展性

- 版本敏感面收口为 **4 个点**：`vert.x.version` 属性（+BOM）、`RpcVertxStubGenerator` 模板、`Blocking` 门面、`GrpcServiceBinding` 接口。
- gRPC stub 自持后，**免疫 Vert.x 插件产物形态变化**（5.x→4.5 的产物差异正是本次最大成本，此后不再重演）。
- `playmore.rpc` 仍是唯一真相源（符合 AGENTS §4），新增 RPC 接口的操作流程**完全不变**。
- 新增 `VertxVersionArchTest` + enforcer 双重上锁，防止代码「漂」回 5.x 写法（§9）。

### 4.3 简洁性（净删除清单）

- −1 个 protoc 插件（`vertx-grpc-protoc-plugin2`）
- −3 类生成文件（`*ServiceService` 抽象基类、`Builder`、`Invoker`）
- −1 个 `PoolOptions` 对象
- −1 个 `io.vertx.core.internal` 包依赖（归零）
- −2 个 Vert.x 专属异常类型依赖（`StatusException` / `InvalidStatusException`）
- −11 处散落版本号（BOM 收口）
- +4 个新文件（`Blocking` / `GrpcServiceBinding` / `RpcStatusException` / `VertxVersionArchTest`），均 < 60 行

### 4.4 功能完备（回退后逐项验证不丢）

背压丢弃语义 · 慢消息指标 · OTel span 链路 · 热更广播与归并路由 · 必达投递激活 · 熔断与路由治理 · 健康检查 · Prometheus 端点 · 优雅关闭 · 虚拟线程 Actor 模型 · 挂起点编译期检查。
→ 对应门禁见 §11 各阶段。

---

## 5. gRPC 生成链自持（P2）

### 5.1 为什么必须换

4.5 的 `vertx-grpc-protoc-plugin2` 产物形态与 5.x 不同（`Vertx*GrpcServer`、契约变内嵌接口、无 `Service` 类型）。若沿用官方插件，污染面将扩散到：`transport-generated.conf` 的 `grpc-class`、两个 ProxyFactory 的反射约定、`ProviderNamingArchTest`/`GrpcBindingArchTest`、以及业务侧 `implements`/`@Inject`。
自持生成 → **配置 / 业务 import / DI / ArchUnit 全部零改动**。

### 5.2 前置确认（P2 第一步，约 15 分钟）

确认 4.5 的 `GrpcMessageDecoder.decoder(...)` 入参类型：5.x 产物传 `Req.newBuilder()`，4.5 文档示例传 `Req.parser()`。用反射列出签名后固化进模板：

```powershell
java -cp "tmp_probe\vertx45\target\dependency\*" ^
  -e "java.util.Arrays.stream(io.vertx.grpc.common.GrpcMessageDecoder.class.getMethods())..."
```
（等价做法：在 `Vertx45Probe` 中打印 `GrpcMessageDecoder`/`GrpcMessageEncoder`/`ServiceMethod` 的方法签名清单。）

### 5.3 生成物规格

新增 `codegen/.../RpcVertxStubGenerator`，由 `RpcCodeGenerator` 调用；输出到 `transport/src/main/java/org/playmore/common/transport/proto/`（D2）。
覆盖 **5 个 service / 15 个 unary 方法**：`RpcGameService`、`RpcGatewayService`、`RpcChatService`、`RpcGroovyService`、`RpcHotfixService`（无 streaming → 模板简单）。

```java
// ① Rpc{X}Service —— Future 风格契约接口（业务 implements 的那个）
public interface RpcHotfixService {
    Future<HotfixCompileResponse> compile(HotfixCompileRequest request);
    // … 每个 rpc 一行
}

// ② Rpc{X}ServiceClient —— consumer 侧注入用
public interface RpcHotfixServiceClient extends RpcHotfixService { }

// ③ Rpc{X}ServiceGrpcService —— server 端 ServiceMethod 常量载体
//    （ProviderFutureProxyFactory 反射读 SERVICE_NAME / SERVICE_DESCRIPTOR / all()）
public final class RpcHotfixServiceGrpcService {
    public static final ServiceName SERVICE_NAME =
            ServiceName.create("playmore.transport", "RpcHotfixService");
    public static final Descriptors.ServiceDescriptor SERVICE_DESCRIPTOR =
            TransportProto.getDescriptor().findServiceByName("RpcHotfixService");
    public static final ServiceMethod<HotfixCompileRequest, HotfixCompileResponse> Compile =
            ServiceMethod.server(SERVICE_NAME, "Compile",
                    GrpcMessageEncoder.encoder(),
                    GrpcMessageDecoder.decoder(/* 按 §5.2 结论：parser() 或 newBuilder() */));
    // … 其余方法
    public static List<ServiceMethod<?, ?>> all() { return List.of(Compile, Apply, Revert, Query, Inspect); }
    private RpcHotfixServiceGrpcService() { }
}

// ④ Rpc{X}ServiceGrpcClient —— client 端常量载体（RpcVertxClientProxyFactory 反射读）
public interface RpcHotfixServiceGrpcClient {
    ServiceMethod<HotfixCompileResponse, HotfixCompileRequest> Compile =
            ServiceMethod.client(
                    ServiceName.create("playmore.transport", "RpcHotfixService"), "Compile",
                    GrpcMessageEncoder.encoder(), GrpcMessageDecoder.decoder(/* Resp */));
    // …
}
```

**验收**：`generate.bat` 后与旧插件产物做符号级 diff —— 类名 / 常量名 / 方法签名 **0 差异**；`ProviderNamingArchTest`、`GrpcBindingArchTest` 保持绿。
**文件头必须标注**「由 `playmore.rpc` 生成，禁止手改」（AGENTS §4）。

---

## 6. transport 运行期改动（P3：新增 2 文件 + 修改 4 文件）

### 6.1 新增 `transport/.../grpc/provider/GrpcServiceBinding.java`

```java
/** Provider 挂载契约（替代 5.x 的 io.vertx.grpc.server.Service）。 */
public interface GrpcServiceBinding {
    ServiceName name();
    void bind(GrpcServer server);
}
```

### 6.2 新增 `transport/.../grpc/proxy/RpcStatusException.java`

```java
/** 服务端已应答但状态非 OK —— 证明节点存活，属业务错误（不计健康失败）。 */
public final class RpcStatusException extends RuntimeException {
    private final GrpcStatus status;

    public RpcStatusException(GrpcStatus status, String message) {
        super(status + (message == null ? "" : ": " + message), null, false, false); // 无栈无抑制，热路径零开销
        this.status = status;
    }

    public GrpcStatus status() { return status; }
}
```

### 6.3 改 `ProviderFutureProxyFactory`（4 点，其余一行不动）

| 位置 | 改动 |
|---|---|
| L24-25 imports | 删 `io.vertx.grpc.server.Service` / `io.vertx.grpc.server.StatusException` |
| L126 / L187 | `create(...)` 返回类型 → `GrpcServiceBinding`；`record FutureService … implements GrpcServiceBinding`（`bind()` 内的 `server.callHandler(serviceMethod, …)` 循环**原样保留**） |
| L296 / L314 | `response.fail(cause)` → `failResponse(response, cause)` |
| L326 | `response.fail(new StatusException(INTERNAL, …))` → `failResponse(response, new IllegalStateException("provider returned null future"))` |

新增私有方法：

```java
private static <Req, Resp> void failResponse(GrpcServerResponse<Req, Resp> response, Throwable cause) {
    response.status(statusOf(cause));
    String msg = cause.getMessage();
    if (msg != null && !msg.isBlank()) {
        response.statusMessage(msg.replaceAll("[\\r\\n]", " ")); // gRPC trailer 不允许换行
    }
    response.end();
}

private static GrpcStatus statusOf(Throwable cause) {
    return switch (cause) {
        case java.util.concurrent.TimeoutException t -> GrpcStatus.DEADLINE_EXCEEDED;
        case IllegalArgumentException t              -> GrpcStatus.INVALID_ARGUMENT;
        default                                      -> GrpcStatus.INTERNAL;
    };
}
```

### 6.4 改 `RpcVertxClientProxyFactory.sendRequest`（1 处）

```java
return grpcReq.end(request)
        .compose(v -> grpcReq.response())
        .compose(resp -> resp.last()
                .recover(err -> Future.failedFuture(mapClientError(resp, err))));

/** trailers 到达后 status 才确定：非 OK 一律转自有异常，供 RpcFailureClassifier 判活。 */
private static Throwable mapClientError(GrpcClientResponse<?, ?> resp, Throwable err) {
    GrpcStatus status = resp.status();
    return (status != null && status != GrpcStatus.OK)
            ? new RpcStatusException(status, resp.statusMessage())
            : err;
}
```

### 6.5 改 `RpcFailureClassifier`

`io.vertx.grpc.client.InvalidStatusException` → `RpcStatusException`（判活语义不变：**已应答 = 节点存活**）；`io.grpc.StatusRuntimeException` 分支保留给 jetcd。

### 6.6 改 `GrpcTransportLauncher`

```java
// L188-189
- io.vertx.grpc.server.Service service = ProviderFutureProxyFactory.create(grpcClass, impl);
- grpcServer.addService(service);
+ ProviderFutureProxyFactory.create(grpcClass, impl).bind(grpcServer);

// L225-226（4.5 无 client(vertx, HttpClient)；池参数回迁 HttpClientOptions）
- HttpClient httpClient = vertx.createHttpClient(buildHttpClientOptions(), buildPoolOptions());
- grpcClient = GrpcClient.client(vertx, httpClient);
+ grpcClient = GrpcClient.client(vertx, buildHttpClientOptions());

// buildHttpClientOptions() 追加（并删除 buildPoolOptions()）
+ .setHttp2MaxPoolSize(http2MaxSize)
+ .setKeepAliveTimeout(keepAliveTimeoutSeconds)  // maxLifetime 近似①
+ .setPoolCleanerPeriod(poolCleanerPeriodMs)     // maxLifetime 近似②
```

**配置键**：新增 `transport.grpc-client.keep-alive-timeout-seconds`（默认 1800）、`transport.grpc-client.pool-cleaner-period-ms`（默认 5000）；旧键 `connection-max-lifetime-seconds` **保留读取**并映射到前者，避免运维配置断裂。

---

## 7. 框架内核改动（P4：5 个文件、12 处）

| 文件:行 | before → after |
|---|---|
| `BaseVerticle:469-471 / 823-826 / 863-866` | `new MessageConsumerOptions().setAddress(a).setMaxBufferedMessages(n)` + `consumer(options, h)` → `MessageConsumer<X> mc = vertx.eventBus().consumer(a); mc.setMaxBufferedMessages(n); mc.handler(h);`　**顺序不可换**：4.x 由 `handler()` 触发注册，必须先设背压再挂 handler |
| `ActorActivationInterceptor:6/101/131` | `io.vertx.core.internal.ContextInternal` → 公开 `io.vertx.core.Context`（本类只用 `runOnContext`）；javadoc 改为「4.x/5.x 的 `DeliveryContextBase` 均以 `AtomicIntegerFieldUpdater` 推进下标，支持跨线程延迟 `next()`」 |
| `PlayerActor:346` | `context.putLocal(KEY, v)` → `KEY.put(context, v)` |
| `VertxUtil:54` | `ctx.getLocal(KEY)` → `KEY.get(ctx)` |
| `VertxMetricsBootstrap:147` | `BackendRegistries.setupBackend(opts, reg)` → `metricsOptions.setMicrometerRegistry(prometheusRegistry)`，**必须在 `vertxOptions.setMetricsOptions(...)` 之前设置** |

> `GameModule.preRegisterVertxContextLocals()` **不动**：4.5.x 的 `ContextLocal` 同样要求在 `Vertx` 实例创建前注册。

---

## 8. `Blocking` 门面（P4，D4）

> **实施偏差（2026-08-15 实测后未建）**：P0 探针证实 `Future executeBlocking(Callable)`
> 在 **4.5.32 已回移存在**（4.5.10 起的回移），9 处调用点（`HotfixRoutes` × 7 /
> `TokenPoolComponent` / `ParallelSyncExecutor`）在 4.5 与 5.x 下编译语义完全一致，
> **零改动**。既然双版本同形，再建门面只增间接层，故 D4 决议按探针实证撤销——
> 本节保留仅为存档原始决策。若未来回 5.x 后 Callable 形态仍是唯一形态，本节永久封存。

新增 `common/src/main/java/org/playmore/common/concurrent/Blocking.java`：

```java
/**
 * 阻塞任务门面：收口 Vert.x 版本差异（4.x = Handler&lt;Promise&gt;，5.x = Callable）。
 * 全静态、无状态，JIT 可内联，稳态零额外分配。
 */
public final class Blocking {
    private Blocking() { }

    public static <T> Future<T> call(Vertx vertx, Callable<T> task) {
        return call(vertx, task, true);
    }

    public static <T> Future<T> call(Vertx vertx, Callable<T> task, boolean ordered) {
        return vertx.executeBlocking(promise -> settle(promise, task), ordered);
    }

    public static <T> Future<T> call(WorkerExecutor pool, Callable<T> task, boolean ordered) {
        return pool.executeBlocking(promise -> settle(promise, task), ordered);
    }

    private static <T> void settle(Promise<T> promise, Callable<T> task) {
        try {
            promise.complete(task.call());
        } catch (Throwable t) {
            promise.fail(t);
        }
    }
}
```

改写 9 处：

| 位置 | 改法 |
|---|---|
| `HotfixRoutes:189/218/238/258/274/293/331` | `vertx.executeBlocking(() -> x)` → `Blocking.call(vertx, () -> x)` |
| `TokenPoolComponent:112` | 同上 |
| `ParallelSyncExecutor:73` | `pool.executeBlocking(() -> x)` → `Blocking.call(pool, () -> x, false)`（**保持 `ordered=false` 并行语义**） |

---

## 9. `await` 静态化（P5：~60 处 / 20 文件）

**机械规则**（编译器逐个报错点出，零漏改）：

- `expr.await()` → `Future.await(expr)`
- `expr.await(n, unit)` → `Future.await(expr, n, unit)`　→ 抛 **checked `TimeoutException`**，需就地 `try/catch` 或方法签名加 `throws`
- **JDK 的 `latch.await(...)` / `condition.await(...)` 不动**（仅改 owner 为 `io.vertx.core.Future` 的调用）

分布：`BaseMongoActor`(11)、`AccountService`(8)、`HotfixService`(8)、`HotfixRepository`(7)、`HotfixReconciler`(6)、`VertxUtil`(5)、`BeginGameHandler`(5)、`ShardWriteGate`(2)、`AccountHttpComponent`(2)、`GroovyScriptService`(2)、`BulkUpsertAggregator` / `SegmentIdAllocator` / `MongoDbComponent` / `ActorRegistry` / `AccountHttpActor`(各 1)、测试 5 文件。

**线程合规**：4.5 与 5.x 约束一致 —— `await` 仅允许在**虚拟线程**调用（event-loop / worker / 非 Vert.x 线程抛 `IllegalStateException`）。`SuspensionCheckProcessor` 按 `owner + method` 匹配，静态形式仍命中 → 规则不改；P5 结束跑一次全量编译，确认告警面与迁移前**完全一致**。WORKER 部署的 `HotfixActor` 早已按「不 await、返回 Future」设计，无需改造。

---

## 10. 防回流上锁（P6）

**新增** `api/src/test/java/org/playmore/api/arch/VertxVersionArchTest.java`，禁止依赖：

```
io.vertx.core.internal..
io.vertx.core.eventbus.MessageConsumerOptions
io.vertx.core.Completable
io.vertx.grpc.server.Service
io.vertx.grpc.server.ServiceBuilder
io.vertx.grpc.server.StatusException
io.vertx.grpc.client.InvalidStatusException
io.vertx.grpc.common.WireFormat
```

按 AGENTS §3 要求，附加「扫到 0 个类即失败」的非空断言；ArchUnit 版本保持 ≥1.4（Java 25 字节码）。
**enforcer**：根 pom `bannedDependencies` → `io.vertx:*:[5.0.0,)`。

---

## 11. 备份与回滚（无 VCS 的应对）

1. 开工前生成基线：`backup/vertx5-baseline/` 按原相对路径复制**将改的 24 个文件 + 6 个 pom**，同时写 `MANIFEST.txt`（相对路径 + SHA256 + 时间戳）。
2. 新增文件清单单列 `NEW_FILES.txt`：`Blocking.java`、`GrpcServiceBinding.java`、`RpcStatusException.java`、`VertxVersionArchTest.java`、4×5 个自持 stub、`tmp_probe/vertx45/**`。
3. 回滚 = 反向复制基线 + 删除 `NEW_FILES.txt` 内文件 + 还原两个 pom 的 protoc 插件块 + `vert.x.version` 改回 `5.0.10`。
4. **建议（待你同意）**：先 `git init` 并做一次基线提交，回滚成本从「脚本」降为 `git checkout .`。
5. 每阶段结束在 `REFACTOR_LOG.md` 追加一条（改了什么、门禁结果、如何还原）。

---

## 12. 阶段、命令与门禁

所有命令前缀：

```powershell
$env:JAVA_HOME="D:\dev_software\jdk25\jdk-25.0.3+9"
```

| 阶段 | 工时 | 关键命令 | 通过标准 |
|---|---|---|---|
| **P0 Go/No-Go** | 0.5d | ① §2.1 依赖可得性门<br>② `mvn -f tmp_probe\vertx45\pom.xml compile dependency:copy-dependencies`<br>③ `java -cp "tmp_probe\vertx45\target\classes;tmp_probe\vertx45\target\dependency\*" org.playmore.probe.Vertx45Probe` | 探针 A~F 全 PASS 且 API 清单与本方案假设一致 → **GO**；A/B 任一 FAIL（虚拟线程 `await` 不让出 TaskQueue）→ **NO-GO，整案作废** |
| P1 | 0.5d | `mvn -T1C clean test-compile` | 除 `transport` 外全模块编译通过 |
| P2 | 1.5d | §5.2 签名确认 → `generate.bat` → 符号级 diff | 与旧插件产物 0 差异；`ProviderNamingArchTest`/`GrpcBindingArchTest` 绿 |
| P3 | 1d | `mvn -pl transport -am test` | `ProviderFutureProxyFactoryTest`、`RpcVertxClientProxyFactoryTest`、`ServiceRouterCapabilityTest`、`HealthCheckerTest` 绿；双端 loopback RPC 通 |
| P4 | 0.5d | `mvn -pl api -am test` | `ActorActivationInterceptorTest`、`EventBusReplyContextProbeTest` 绿 |
| P5 | 1d | `mvn -T1C clean test-compile` | 零编译错误；`SuspensionCheckProcessor` 告警面无新增 |
| P6 | 1d | `mvn clean verify` + e2e + benchmark | 5 个 ArchUnit + 新增 `VertxVersionArchTest` 全绿；`Actor*ProbeTest` / `RpcFanOut*Test` 绿；gateway↔game↔chat↔account 全链路 + hotfix apply/revert + groovy 执行通过；benchmark P99 回退 **≤3%** |

**合计 ≈6 人日**（不含压测调优）。

### P0 探针 A~F 判定项

| 探针 | 验证内容 | 失败后果 |
|---|---|---|
| A | 虚拟线程上 `Future.await` 阻塞时，同 context 的其它任务可继续执行（让出 TaskQueue） | **NO-GO** |
| B | duplicate context 上 `await` 可用（Actor 自请求不死锁） | **NO-GO** |
| C | `ThreadingModel.VIRTUAL_THREAD` 部署正常 | NO-GO |
| D | JDK25 + Netty 4.1 启动无异常（打印 Netty 实际版本） | 锁 netty-bom / 降 JDK21 |
| E | `ContextLocal` 注册与跨 duplicate 读写时序 | 调整注册点 |
| F | API 事实清单打印：`Future.await` 签名、`GrpcMessageDecoder.decoder` 入参、`GrpcServer` 方法集、`MessageConsumer.setMaxBufferedMessages`、`MicrometerMetricsOptions.setMicrometerRegistry` | 修正模板/写法 |

---

## 13. 风险登记册

| 风险 | 概率 | 检测手段 | 兜底 |
|---|---|---|---|
| 4.5 虚拟线程 `await` 不让出 TaskQueue（自请求死锁） | 低 | P0 探针 A/B | **NO-GO，整案作废** |
| 4.5.32 全栈镜像不全 | 中（E5 已现苗头） | §2.1 可得性门 | 清 `.lastUpdated` + `-U` → 非镜像仓库 → 降版本 4.5.31/…/4.5.23 |
| JDK25 + Netty 4.1 不稳（`Unsafe` / JEP 498） | 低 | P0 探针 D | 锁 `netty-bom` 最新 4.1.x；仍不行降 JDK21（需另议） |
| `GrpcMessageDecoder.decoder` 签名与 5.x 不同 | 中 | P2 第一步反射确认 | 模板按 4.5 实际签名生成 |
| 4.5 `GrpcClientResponse.status()` 时序（trailers 前为 null） | 中 | P3 单测 | 已用 `last().recover(...)` + null 判定双保险 |
| `maxLifetime` 缺失致长连接劣化 | 中 | P6 压测 + 连接年龄指标 | 自建定时连接轮换（+0.5d） |
| 拦截器延迟 `next()` 语义 | 低（4.x 源码已确认原子推进） | P6 真机探针 | 备选：激活前移到 `VertxUtil` 发送路径（更快更简，设计已成型） |
| 无 VCS 误改难回滚 | 中 | — | §11 基线备份；建议 `git init` |
| `await` 60 处漏改 | 极低 | 编译器强制 | — |

---

## 14. 版本决议（P0 完成，2026-08-15 填写）

| 项 | 值 |
|---|---|
| 目标 Vert.x 版本 | **4.5.32**（§2.1 第 1 步即通过：清 `.lastUpdated` + `-U` 后全栈解析成功，E5 确为本地失败标记假象） |
| 校验方式与输出 | `mvn -U -f tmp_probe\vertx45\pom.xml dependency:copy-dependencies` 全绿；P0 探针 A~F 全 PASS（`tmp_probe/vertx45/probe_result.txt`） |
| Netty 版本 | 4.1.137.Final（depchain 自带即为 4.1.x 最新线；根 pom `netty-bom` 显式锁定防传递管理覆盖） |
| JDK | 25（`D:\dev_software\jdk25\jdk-25.0.3+9`） |
| 决议时间 / 决议人 | 2026-08-15 / CodeBuddy（按本方案执行） |

### 迁移完成记录（2026-08-15）

**验证矩阵全绿**（enforcer 全开，未加 `-Denforcer.skip=true`）：

| 门禁 | 结果 |
|---|---|
| `mvn test -T1C`（14 模块，含全部 ArchUnit + 新增 `VertxVersionArchTest` 7 用例） | ✅ 全绿 |
| `mvn package -DskipTests -T1C`（shade/装配层） | ✅ 全绿 |
| `mvn validate`（enforcer bannedDependencies：core/transport/hotfix + 根 `io.vertx:*:[5.0.0,)`） | ✅ 全绿 |
| P0 探针 A~F | ✅ 全 PASS（Go 成立） |

**对方案的实测偏差**（探针/编译实证优先于方案假设，均已落地）：

| # | 方案假设 | 4.5.32 实测 | 实际落地 |
|---|---|---|---|
| 1 | §3.1#1 `MessageConsumerOptions` 需改为 `consumer(addr)+setMaxBufferedMessages` | **已回移存在**（4.5.10+），双版本同形 | `BaseVerticle` 3 处**零改动**；`VertxVersionArchTest` 禁表不含它 |
| 2 | §8 D4 `Blocking` 门面适配 `executeBlocking(Callable)` | **已回移存在**，9 处调用点双版本同形 | **未建门面**，9 处零改动（见 §8 偏差注记） |
| 3 | §3.1#9 `createHttpClient(HttpClientOptions, PoolOptions)` 是 5.x-only | `io.vertx.core.http.PoolOptions` 在 4.5.32 存在（回移），但池化收敛到 `HttpClientOptions` 更符合 4.5 习惯 | 按方案改为 `GrpcClient.client(vertx, HttpClientOptions)`，池化用 `http2MaxPoolSize`/`keepAliveTimeout`/`poolCleanerPeriod` |
| 4 | §3.1#10 `BackendRegistries` 是 5.x-only | 4.5.32 存在（回移） | 仍按方案改为 `setMicrometerRegistry(...)`（4.5 官方直挂形态，更简） |
| 5 | 文档未覆盖：`GrpcClientRequest.timeout(long, TimeUnit)` / `format()` | 4.5 **不存在**（无回移） | 超时改用 4.5 `idleTimeout(ms)`（unary ≈ per-request deadline，客户端兜底防挂起语义保留） |
| 6 | 文档未覆盖：`GrpcClientResponse.last()` 失败形态 | 4.5 仅给 `NoStackTraceThrowable("Invalid gRPC status ...")`，**结构化状态码丢失** | `sendRequest` 加 `.recover`：从 `resp.status()/statusMessage()` 捞回状态包装为 `RpcStatusException`；`RpcFailureClassifier` / `ClusterInvoker.classify` 改按 `RpcStatusException.status()` 分级（UNAVAILABLE/DEADLINE_EXCEEDED/CANCELLED=传输故障，其余=业务错误） |
| 7 | 文档未覆盖：jetcd 传递依赖 | `io.etcd:jetcd-grpc:0.8.6` 传递 `io.vertx:vertx-grpc:5.0.5`（5.x 泄漏） | transport/pom.xml 对 `jetcd-core` 加 `vertx-grpc` exclusion（jetcd 的 Vert.x 传输为可选路径，本框架用默认 Netty 传输） |
| 8 | §2.2 `common/pom.xml` +`vertx-web` | common 源码对 `io.vertx.ext.web` **零引用** | **未添加**（避免无用依赖）；`vertx-mongo-client` 下沉 core 保留，core 禁表同步放行 |
| 9 | §3.1#11 `io.vertx.core.internal.ContextInternal` | 4.5 包名为 `io.vertx.core.impl.ContextInternal` | `ActorActivationInterceptor` 仅改 import 一行 |
| 10 | §3.1#13 `MongoClient.createWithPool(settings)` | 实际代码用 `createShared(vertx, JsonObject, pool)` —— 双版本同形 | **零改动** |

**新增/删除文件**：

- 新增：`transport/.../grpc/GrpcServiceBinding.java`、`transport/.../grpc/provider/RpcStatusException.java`、`codegen/.../RpcVertxStubGenerator.java`、`api/src/test/.../arch/VertxVersionArchTest.java`、`transport/src/main/java/.../proto/Rpc{Game,Gateway,Chat,Groovy,Hotfix}Service{,Client,GrpcService,GrpcClient}.java`（5×4 自持生成物，随仓库提交）
- 删除：无源码删除（vertx-grpc protoc 插件配置从 transport/common pom 移除；`generate.bat` 编译清单与校验路径已同步，`generate.sh` 本就是弃用半套脚本未动）
- `RpcModule` / `RpcProxyFactory` 等旧桥接类：仓库中**已不存在**（早于本轮退役），方案假设与现状一致

**备份**：`backup/vertx5-baseline/`（46 个改动前文件 + `MANIFEST.txt`）。仓库仍非 git 仓库，**再次强烈建议 `git init` + 基线提交**。

**待真机环境验证**（构建层门禁已全部通过；以下依赖 etcd/Mongo/Redis 实机，本次执行环境不具备）：
gateway↔game↔chat↔account 全链路启动、双端 loopback RPC、hotfix apply/revert、groovy 执行、
`/metrics` 端点出数、benchmark P99 回退 ≤3% 对账。其中 `maxLifetime` 缺失的连接轮换语义
（风险登记册第 6 行）需随压测一并确认 `idleTimeout + keepAliveTimeout` 组合的实际表现。

---

## 15. 附录：P0 探针资产

隔离在 `tmp_probe/vertx45/`（**不入 reactor、不影响主构建**）：

| 文件 | 用途 |
|---|---|
| `pom.xml` | 独立探针工程（4.5.x 全栈依赖，验证可得性） |
| `src/main/java/org/playmore/probe/Vertx45Probe.java` | 语义探针 A~F + API 事实清单打印 |
| `build.log` | 探针构建日志 |
| `versions.txt` | 11 个 artifact 的 4.5.x 版本集合（`maven-metadata`） |
| `jarcheck.txt` | 关键 jar 的 HEAD 校验结果 |
| `dl_4532.txt` | `dependency:get` 拉取日志 |

迁移完成（P6 通过）后整体删除，或移入 `docs/refactor/` 归档。
