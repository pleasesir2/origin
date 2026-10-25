# Playmore OpenTelemetry 链路追踪统一与 gRPC 断链修复方案

> 文档状态：已确认方案，待分阶段实施  
> 编制日期：2026-08-21  
> 适用模块：`account`、`gateway`、`game`、`chat`、`api`、`transport`  
> 本文性质：架构与实施方案，不直接修改业务实现  

## 1. 决策摘要

### 1.1 最终选择

项目统一采用以下技术路线：

```text
启动期静态加载的 OpenTelemetry Java Agent（插桩白名单）
        +
少量 OpenTelemetry API 自定义插桩与上下文传播
        +
W3C Trace Context（traceparent / tracestate）
        +
OTLP
        +
本地 Jaeger 查询后端
```

这里的“使用 Java Agent”不是启用 Agent 内全部自动插桩。对于性能敏感的服务，默认采用 `otel.instrumentation.common.default-enabled=false`，再按服务显式开启经过压测的少数插桩。Agent 使用 JVM 启动期 `-javaagent`/`premain` 加载；运行中动态 Attach 只作为本地诊断或应急实验能力，不作为生产部署方式。

生产环境接入阿里云 ARMS 暂不实施，但架构必须保持可直接切换：

```text
本地：游戏服务 ──OTLP──> Jaeger
生产：游戏服务 ──OTLP──> OpenTelemetry Collector ──OTLP──> ARMS
```

### 1.2 ARMS 与 Jaeger 的定位

- **阿里云 ARMS 是阿里云提供的商业托管可观测服务，属于云厂商服务。**
- ARMS 支持标准 OTLP 接入，因此只要应用层坚持使用 OpenTelemetry API、W3C Trace Context 和 OTLP，未来接入 ARMS 不需要改业务埋点。
- Jaeger 是开源链路后端，本项目将其保留为本地开发、联调和故障复现环境的查询后端。
- 应用代码不得依赖 Jaeger Client、OpenTracing API 或阿里云专有 SDK。
- “OpenTelemetry”和“Jaeger”不再被描述为两套并列埋点方案：前者是应用侧标准，后者只是一个可替换后端。

### 1.3 单一真相源

统一后各层职责如下：

| 层次 | 唯一选择 | 禁止事项 |
|---|---|---|
| 应用埋点 API | OpenTelemetry API | Jaeger Client、OpenTracing、厂商专有 Trace API |
| SDK 所有者 | OpenTelemetry Java Agent | Agent 与应用内 SDK 同时初始化 |
| 跨边界传播 | W3C `traceparent` / `tracestate` | 自定义拼装 `x-trace-id` / `x-span-id` 作为长期协议 |
| 导出协议 | OTLP/gRPC | 业务代码感知后端协议 |
| 本地后端 | Jaeger | 将 Jaeger 名称写入通用追踪类、配置和 Span 注释 |
| 未来生产后端 | ARMS，可替换 | 在业务代码中硬编码 ARMS Endpoint、Token 或 SDK |
| 日志关联 | 从有效 OTel `SpanContext` 派生 MDC | 只生成 traceId 字符串却没有真实 Trace |

---

## 2. 目标与非目标

### 2.1 目标

1. 解决 gRPC 调用链没有有效 traceId、客户端与服务端断成两条 Trace、日志 traceId 为空或与后端不一致的问题。
2. 消除“OpenTelemetry + Jaeger 两套追踪栈”的认知混乱。
3. 标准 HTTP、线程池、MongoDB 等调用优先由 Java Agent 自动插桩，减少手工代码。
4. 对 Vert.x 原生 gRPC、EventBus、Disruptor、Actor、Timer 等自定义边界进行最少且正确的手工传播。
5. 任何异步回调、线程切换、重试、广播、虚拟线程切换后仍保持有效父子关系。
6. 追踪后端不可用时业务请求不阻塞、不失败，EventLoop 不执行导出 I/O。
7. 在高频玩家消息和广播场景中建立严格 Span 预算，避免追踪反向拖垮游戏服。
8. 本地默认可使用 Jaeger 查看链路；未来接入 ARMS 只修改部署配置或 Collector 配置。
9. 建立可自动验证的链路、日志、性能和滚动升级测试。

### 2.2 非目标

1. 本阶段不正式采购、创建或开通阿里云 ARMS。
2. 本阶段不把业务日志和 Micrometer 指标整体迁移到 OpenTelemetry Logs/Metrics。
3. 不为每条内部消息强制创建可导出 Span。
4. 不将玩家 Token、OpenId、请求完整报文等敏感数据写入 Span。
5. 不为了链路追踪改变 Actor 串行语义、RPC 契约、Protobuf 载荷或业务线程模型。

---

## 3. 当前实现调查结论

### 3.1 当前并不存在两套 SDK

项目当前只有 OpenTelemetry 依赖和实现：

- `transport/pom.xml:102-126` 引入 `opentelemetry-api`、`opentelemetry-sdk`、`opentelemetry-exporter-otlp` 和 `opentelemetry-semconv`。
- `transport/.../OTelInitializer.java:93-104` 使用 `OtlpGrpcSpanExporter` 与 `BatchSpanProcessor`。
- 未发现 `jaeger-client`、`JaegerTracer`、`io.opentracing.Tracer` 或 `GlobalTracer`。
- `Jaeger` 仅出现在注释、配置说明、历史文档和本地中间件说明中。

所以当前真实结构是：

```text
应用内 OpenTelemetry SDK ──OTLP/gRPC──> Jaeger 或 Tempo
```

造成“双追踪”错觉的原因是：

1. 通用类注释直接写“导出到 Jaeger/Tempo”。
2. 配置注释写“OpenTelemetry → Jaeger/Tempo”。
3. Span 注释和检索说明绑定了 Jaeger UI。
4. `docs/MIDDLEWARE_SETUP.md` 将 Jaeger 描述为“Jaeger (OTel Collector)”，角色边界不够清晰。

### 3.2 当前初始化模型

当前启动链如下：

```text
GrpcTransportComponent.start()
  ├─ OTelInitializer.init(serviceName)
  ├─ 注册 MetricsInterceptor
  ├─ 注册 TracingInterceptor
  └─ TransportLauncher.start()
```

证据：

- `transport/.../GrpcTransportComponent.java:57-67`
- `transport/.../GrpcTransportComponent.java:95-100`
- `transport/.../OTelInitializer.java:71-133`

当前 `OTelInitializer` 在应用内部创建并持有：

- `OpenTelemetrySdk`
- `SdkTracerProvider`
- `BatchSpanProcessor`
- `OtlpGrpcSpanExporter`
- `Sampler`
- W3C TraceContext Propagator

这与目标“Java Agent 作为唯一 SDK 所有者”不一致。直接增加 Java Agent 而不移除该初始化逻辑，会产生两套 Provider、两套导出器、重复 Span 或上下文不一致风险。

### 3.3 当前配置实际关闭追踪

当前源码配置中四个服务均关闭了追踪：

| 服务 | 文件 | 当前值 |
|---|---|---|
| account | `account/src/main/resources/application.conf:118-126` | `tracing.enabled = false` |
| game | `game/src/main/resources/application.conf:289-301` | `tracing.enabled = false` |
| gateway | `gateway/src/main/resources/application.conf:93-100` | `tracing.enabled = false` |
| chat | `chat/src/main/resources/application.conf:81-87` | `tracing.enabled = false` |

关闭时 `OTelInitializer.getTracer()` 返回 noop Tracer，无法创建可导出的 Span。日志中即使出现手工生成的 traceId，也不代表后端存在对应 Trace。

### 3.4 当前传播方式不统一

| 边界 | 当前传播方式 | 结论 |
|---|---|---|
| HTTP | W3C `traceparent` | 方向正确，但 Java Agent 接入后可能重复创建 SERVER Span |
| EventBus 归并事件 | `traceId` + `traceparent` | 双通道兼容状态；消费端实现不完全统一 |
| 普通 EventBus consumer | 仅恢复 `traceId` 到 MDC | 没有恢复完整 OTel Context |
| Vert.x gRPC | 自定义 `x-trace-id` + `x-span-id` | 应迁移为标准 Propagator |
| Disruptor | Task 字段只保存 traceId 字符串 | 无 parent spanId、采样标记和 tracestate |
| Timer | 每次触发创建 root Span 或伪 traceId | 高频任务存在 Span 洪峰和假 Trace 风险 |
| BaseRpcHandler | 尝试只凭 traceId 重建 parent | spanId 无效时不能形成合法父上下文 |

---

## 4. gRPC 无链路 ID与断链根因

### 4.1 P0：追踪默认关闭

`OTelInitializer.init()` 在 `tracing.enabled=false` 时直接返回，`sdk` 保持为空：

- `OTelInitializer.java:76-81`
- `OTelInitializer.java:140-145`

结果是所有手工 Span 都是 noop，Jaeger 不会收到数据。这是“后端完全看不到 gRPC 链路”的第一根因。

### 4.2 P0：CLIENT Span 在网络调用完成前已经结束

当前调用顺序：

```text
executeBefore(ctx)
  └─ TracingInterceptor 创建 CLIENT Span 并 makeCurrent
invokeAttempt()
  └─ sendRequest() 返回 Future
executeAfter(ctx, ..., null)
  └─ 立即结束 Span 并关闭 Scope
网络请求稍后才真正完成
```

证据：

- `RpcVertxClientProxyFactory.java:303-317` 调用 `executeBefore`。
- `RpcVertxClientProxyFactory.java:405-423` 在 `sendRequest` 返回 Future 后立即执行 `executeAfter`。
- `TracingInterceptor.java:68-94` 在 `afterCall` 中结束 Span 并关闭 Scope。

这会导致：

1. Span 耗时仅覆盖“发起调用”，不覆盖真实网络等待时间。
2. 异步失败不会正确写入 CLIENT Span。
3. Scope 生命周期与 Future 生命周期不一致。
4. 重试、广播和嵌套调用容易互相覆盖 ThreadLocal 状态。

### 4.3 P0：Header 注入发生在异步 compose 中

`sendRequest()` 先获取 Future，之后在 `compose` 回调中执行：

```text
grpcReq.idleTimeout(...)
injectTraceHeaders(grpcReq.headers())
grpcReq.end(request)
```

证据：`RpcVertxClientProxyFactory.java:455-468`。

`injectTraceHeaders()` 又从 `Context.current()` 读取 Span：

- `RpcVertxClientProxyFactory.java:499-506`

如果 `compose` 回调执行时 `TracingInterceptor.afterCall()` 已关闭 Scope，则当前线程拿不到 CLIENT Span，只能降级为 MDC traceId，最终表现为：

- 没有 `x-span-id`；
- 服务端无法建立合法 remote parent；
- 客户端和服务端成为不同 Trace；
- 日志可能有 traceId，但 OTel Trace 树不完整。

### 4.4 P0：ThreadLocal 不适合作为异步调用状态容器

`TracingInterceptor.java:44` 使用静态 `ThreadLocal<SpanHolder>` 保存 Span 与 Scope。

在 Vert.x Future、EventLoop、虚拟线程、重试及 fan-out 场景中，调用发起线程、Header 注入线程和完成回调线程不保证相同。ThreadLocal 只能表达同步栈，不能表达异步调用生命周期。

### 4.5 P1：自定义 Header 丢失标准传播信息

当前 gRPC 仅传递：

- `x-trace-id`
- `x-span-id`

没有标准传递：

- 采样标记；
- `tracestate`；
- 未来可能扩展的组合 Propagator 信息。

Provider 在 `ProviderFutureProxyFactory.java:374-385` 中自行创建 remote parent，并固定使用 `TraceFlags.getSampled()`，可能违背上游采样决定。

### 4.6 P1：出站日志在 MDC 对齐前输出

`RpcVertxClientProxyFactory.java:452-453` 先记录 `[grpc-out] 发出请求`，而当前 `TracingInterceptor.beforeCall()` 创建 CLIENT Span 后没有调用 MDC 同步。

没有上游 MDC 的根调用会出现：

- Span 已创建，但该条日志 trace_id 为空；或
- 日志仍带旧 Span 的 ID；或
- 后续降级生成了另一个仅用于日志的 traceId。

### 4.7 P1：BaseRpcHandler 无法只凭 traceId 恢复父 Span

`BaseRpcHandler.java:200-210` 使用有效 traceId 配合 `SpanId.getInvalid()` 创建 remote parent。OpenTelemetry 的有效 SpanContext 必须同时有合法 traceId 与 spanId，因此该逻辑无法可靠恢复真实父 Span，最终常退化为新 root Span。

### 4.8 P1：服务端 Span 与回包完成时机不一致

`ProviderFutureProxyFactory.java:295-311` 在业务 Future 完成时先结束 SERVER Span，之后才异步调用 `response.end()`。

目标语义应是：

- Span 覆盖请求读取、业务处理和响应写入；
- `response.end()` 成功或失败后再设置状态并结束；
- 完成回调短暂恢复对应 Context 和 MDC，但不跨线程长期持有 Scope。

---

## 5. 目标架构

### 5.1 总体结构

```text
┌─────────────────────────────────────────────────────────────┐
│ Java Process                                                │
│                                                             │
│  OpenTelemetry Java Agent（唯一 SDK 所有者）                │
│    ├─ 自动 HTTP / MongoDB / 常用线程框架插桩                 │
│    ├─ Sampler                                               │
│    ├─ BatchSpanProcessor                                    │
│    └─ OTLP Exporter                                         │
│                                                             │
│  Application                                                │
│    ├─ OpenTelemetry API                                     │
│    ├─ TelemetryFacade：Tracer / Propagator / MDC 桥接        │
│    ├─ Vert.x gRPC 自定义 CLIENT/SERVER Span                  │
│    ├─ EventBus / Disruptor Context 传播                     │
│    └─ 关键 Timer / WebSocket 业务入口 Span                  │
└──────────────────────────────┬──────────────────────────────┘
                               │ OTLP/gRPC
                               ▼
                     Jaeger（本地查询）
```

未来生产环境仅替换下游：

```text
Java Process ──OTLP──> OTel Collector ──OTLP + Authentication──> ARMS
```

### 5.2 SDK 单所有者原则

必须满足：

1. Java Agent 负责 SDK、Sampler、BatchSpanProcessor、Exporter 与全局 Propagator。
2. 应用只从 `GlobalOpenTelemetry` 获取 Tracer 和 Propagator。
3. 应用不再执行 `OpenTelemetrySdk.builder()`。
4. 应用不再自行创建 `OtlpGrpcSpanExporter`。
5. 应用不调用第二套 `GlobalOpenTelemetry.set()`。
6. 未加载 Agent 或 `OTEL_SDK_DISABLED=true` 时，自定义埋点自然退化为 noop，不影响业务。

### 5.3 上下文唯一真相源

上下文优先级固定为：

```text
OpenTelemetry Context / SpanContext
        ↓ 派生
日志 MDC trace_id / span_id
```

禁止反向使用 MDC traceId 构造 OTel 父 Span。MDC 只是日志视图，不是分布式传播协议。

没有有效 Span 时：

- `trace_id`、`span_id` 保持为空；
- 如确实需要本地日志串联，使用独立 `correlation_id`；
- 不再生成“后端永远查不到”的伪 traceId。

### 5.4 标准传播

所有可携带字符串 Header 的边界统一调用：

```java
GlobalOpenTelemetry.getPropagators().getTextMapPropagator().inject(...)
GlobalOpenTelemetry.getPropagators().getTextMapPropagator().extract(...)
```

默认传播格式：

- `traceparent`
- `tracestate`

`x-role-id` 属于业务辅助元数据，不进入 Baggage，不与追踪协议绑定。

---

## 6. Java Agent 接入设计

### 6.1 依赖调整原则

`transport` 主运行时依赖目标：

- 保留 `opentelemetry-api`；
- 移除应用内 `opentelemetry-sdk`；
- 移除应用内 `opentelemetry-exporter-otlp`；
- 删除未实际使用且版本不一致的 `opentelemetry-semconv:1.29.0-alpha`，或在确有使用时通过 BOM 统一到经过验证的版本；
- 测试代码可以使用 test scope 的 OTel SDK 与内存 Exporter。

Java Agent 作为部署产物管理，不打入业务 fat jar：

- 固定经过 Java 25、Vert.x 4.5.32 验证的 Agent 版本；
- 保存 SHA-256；
- 禁止运行时自动下载最新版本；
- 启动脚本显式指定路径；
- 升级必须经过兼容性与性能回归。

### 6.2 本地 Jaeger 推荐配置

本地 Jaeger 必须开启 OTLP receiver：

| 端口 | 用途 |
|---:|---|
| 4317 | OTLP/gRPC 接收 |
| 16686 | Jaeger UI |

应用侧建议使用标准环境变量，不再把 Endpoint、Exporter 和采样配置分散在四份 HOCON 中：

```text
OTEL_SERVICE_NAME=playmore-game
OTEL_RESOURCE_ATTRIBUTES=service.namespace=playmore,deployment.environment.name=local,service.instance.id=game-1,service.version=<build-version>
OTEL_TRACES_EXPORTER=otlp
OTEL_EXPORTER_OTLP_PROTOCOL=grpc
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317
OTEL_TRACES_SAMPLER=parentbased_traceidratio
OTEL_TRACES_SAMPLER_ARG=0.01
OTEL_METRICS_EXPORTER=none
OTEL_LOGS_EXPORTER=none
OTEL_BSP_SCHEDULE_DELAY=1000
OTEL_BSP_MAX_QUEUE_SIZE=2048
OTEL_BSP_MAX_EXPORT_BATCH_SIZE=512
OTEL_EXPORTER_OTLP_TIMEOUT=5000
```

说明：

- `service.name` 使用稳定的逻辑服务名，不把实例 ID 拼入服务名。
- 实例编号放入 `service.instance.id` 或受控的 `server.id` 属性。
- 现有 Micrometer 和 Log4j2 继续负责指标、日志，所以 Agent 的 metrics/logs exporter 默认关闭，避免重复采集。
- 本地低流量联调可临时把采样率调为 `1.0`；性能测试和接近生产的环境使用 `0.001`～`0.01` 起步。

### 6.3 与 suspension-agent 共存

项目使用 Java 25，并存在 `suspension-agent` 自启动或 `-javaagent` 模式。落地时必须验证：

1. OTel Agent 在 JVM 启动阶段加载，suspension-agent 保持当前自启动模式作为首选组合。
2. 若两个 Agent 都采用 `-javaagent`，固定启动顺序并执行类转换兼容测试。
3. 不允许 suspension-agent 同时显式加载和自启动出两份实例。
4. 验证虚拟线程、Vert.x Context、Log4j MDC 以及字节码转换失败时均 fail-open。
5. Agent 任一方升级都必须重新执行 Java 25 完整测试矩阵。

### 6.4 Agent 的插装、retransform 与真实开销

用户的判断是正确的：Java Agent 确实会修改目标类字节码，不是“零成本接入”。但必须把一次性转换成本和持续运行成本分开看待。

#### 6.4.1 启动期 `-javaagent`

启动期路径大致为：

```text
JVM 启动
  → 调用 Agent premain
  → 注册 ClassFileTransformer
  → 目标类首次加载时执行匹配和字节码转换
  → JVM 验证、JIT 编译转换后的方法
  → 稳态运行
```

- 绝大多数应用类是在首次加载时被 `transform`，不是运行期间不断 retransform。
- 少量早于 Agent 完成安装就已加载的 JDK/Bootstrap 类，可能仍需要一次 retransformation。
- 这部分主要影响启动时间、类加载 CPU、Metaspace、Code Cache 和预热时间。
- 转换完成后，ClassFileTransformer 不会在每次方法调用时重新转换字节码。

#### 6.4.2 运行期持续成本

真正需要重点控制的是被插入方法入口/出口的 advice。成本可拆成三层：

| 层次 | 典型成本 | 是否能靠采样消除 |
|---|---|---|
| A：插入钩子执行 | 方法进出判断、Context 查询、抑制重复插桩、参数读取 | 不能完全消除；即使未采样，钩子仍可能执行快速判断 |
| B：记录 Span | Span 对象、属性、异常 Event、Context/Scope、MDC 同步 | 采样可显著减少 |
| C：导出 | 队列、批处理、序列化、网络和后端存储 | 采样可显著减少 |

因此，**只把采样率调低还不够**。对每秒调用次数极高而单次业务逻辑很轻的方法，A 层固定成本也可能超过业务本身。高频热路径必须从源头禁用对应自动插桩，或只传播 Context 而不创建 Span。

#### 6.4.3 本项目的风险排序

| 区域 | 风险 | 决策 |
|---|---|---|
| 高频周期任务 | 极高 | 禁止自动或逐项 Span |
| EventBus、Disruptor、Actor 消息 | 高 | 默认仅传播；关键入口手工 Span |
| Vert.x 原生 gRPC 自定义封装 | 中高 | 手工边界插桩，严格控制每次调用状态对象 |
| MongoDB | 中 | 只保留命令级 Span，过滤健康检查和高频噪声 |
| HTTP 入站/出站 | 中低 | 由 Agent 自动插桩，过滤探针路径 |
| Log4j MDC 关联 | 低 | 只做 Context 到 MDC 映射，不导出 OTel Logs |

#### 6.4.4 白名单模式

生产候选配置采用官方支持的“默认全部关闭、按需开启”：

```text
OTEL_INSTRUMENTATION_COMMON_DEFAULT_ENABLED=false
OTEL_INSTRUMENTATION_<NAME>_ENABLED=true
```

每个 `<NAME>` 必须以锁定的 Agent 版本所列 instrumentation 名称为准，并验证其传递依赖。首批只评估：

- Vert.x HTTP Server/Client；
- MongoDB Client；
- 必要的线程/虚拟线程 Context 传播；
- Log4j2 trace/span 日志关联；
- 经验证不会与项目自定义实现重复的网络插桩。

以下组件不依赖通用 Agent 猜测式插桩，由项目自己的 API 边界实现负责：

- Vert.x 原生 gRPC 封装；
- EventBus 归并路由；
- Disruptor；
- Actor dispatcher；
- Timer；
- 自定义 WebSocket 游戏协议。

白名单模式能减少启动匹配与转换范围，也能避免无价值 advice 的运行时成本，但它属于高级配置：每次 Agent 或框架版本升级都要重新核对 instrumentation 名称、依赖关系和覆盖范围。

#### 6.4.5 分层压测，不能只对比“开/关”

必须至少比较以下五组：

| 组别 | Agent | 插桩 | 采样 | 用途 |
|---|---|---|---|---|
| A | 无 | 无 | 无 | 纯业务基线 |
| B | 已加载但 `OTEL_JAVAAGENT_ENABLED=false` | 无 | 无 | 测量 Agent 入口和加载最小成本 |
| C | 开启 | 白名单 | `always_off` | 测量 transform/advice/Context 的固定成本 |
| D | 开启 | 白名单 | `0.1%` | 生产低采样候选 |
| E | 开启 | 白名单 | `1%` | 生产高采样上界与容量评估 |

A→B 主要反映 Agent 自身启动成本；B→C 反映字节码转换和未采样钩子成本；C→D/E 反映 Span 记录与导出成本。只有这样才能知道损耗来自哪里。

### 6.5 能否像 hotfix 一样动态加载

#### 6.5.1 技术上可行

OpenTelemetry Java Agent 包含 `agentmain` 路径，并可在 Attach 后对已加载类执行 retransformation。从 JVM 能力角度，可以用 `VirtualMachine.attach(pid)` 和 `loadAgent(fullOtelAgentJar)` 动态加载。

但“可以运行”不等于“适合作为生产默认方案”。

#### 6.5.2 与项目 hotfix 的本质差异

| 对比项 | hotfix/suspension | OTel Java Agent |
|---|---|---|
| 目标 | 修改少量明确类或 JDK 结构 | 匹配大量框架、网络、数据库和并发类 |
| 触发频率 | 按需、低频 | 进程整个生命周期常驻 |
| 动态 Attach 影响面 | 相对可控 | 已加载类可能批量 retransform |
| 完整性要求 | 补丁类成功即可 | 必须在请求入口、出口和异步边界同时建立一致上下文 |
| 类加载时序 | 项目可显式控制目标类 | 第三方库、Bootstrap、多个 ClassLoader 时序复杂 |
| 卸载 | Agent 本身不能真正卸载；只能撤销部分补丁或关闭钩子 | 同样不能可靠完整卸载或恢复所有原字节码 |

项目 hotfix 的自 Attach 使用“应用类已在 fat jar + 动态生成最小 manifest jar”技巧。OTel Agent 是带隔离 ClassLoader、Bootstrap 注入、Byte Buddy 和大量模块的完整发行物，不能只生成一个最小 manifest 并假设应用 classpath 已具备全部实现。动态加载仍必须部署完整 OTel Agent JAR，所以并没有消除 Agent 文件的部署。

#### 6.5.3 动态加载的生产风险

1. 已加载类需要集中 retransform，可能触发 safepoint、CPU 峰值和延迟尖峰。
2. 多个 Agent 修改同一方法时，后挂载 Agent 的 retransformation 可能暴露字节码验证、转换顺序或兼容问题。
3. 类不可修改、ClassLoader 时序、Bootstrap 类已加载等情况可能导致部分插桩成功、部分失败，形成更难发现的“半条链路”。
4. 动态挂载之前已经开始或长期存在的请求、WebSocket 连接不可能补出完整上游 Span。
5. `VirtualMachine.detach()` 只是断开 Attach 会话，不会卸载 Agent；Transformer、辅助类和已转换字节码仍在 JVM 中。
6. 运行时关闭 Exporter 或把采样率设为零，也不等于恢复原始字节码；已插 advice 的快速判断成本通常仍存在。
7. JEP 451 已把动态加载视为需要显式授权的高权限行为。项目运行在 Java 25，必须将 `-XX:+EnableDynamicAgentLoading`、Attach 权限和未来 JDK 默认策略纳入运维风险。
8. 动态 Attach 失败通常只能重启恢复到确定状态，不适合对稳定 Tick 延迟敏感的 game 进程。

#### 6.5.4 决策

- **生产环境：只使用启动期 `-javaagent`，不使用 OTel self-attach。**
- **本地开发：允许提供动态 Attach 工具用于临时诊断，但不承诺可卸载，使用前后必须观察暂停和转换错误。**
- **应急排障：仅在无法滚动重启且风险被明确接受时使用，并优先在单个非核心实例验证。**
- **hotfix/suspension：保留现有用途，不把它们的动态加载模式推广为通用生产 Agent 加载器。**

### 6.6 让静态 Agent 部署保持简单

不用 self-attach 不代表每个服务都要手写一长串启动参数。推荐把复杂度收口在发行包和统一启动器：

```text
playmore-dist/
  agents/
    opentelemetry-javaagent-<locked-version>.jar
    opentelemetry-javaagent-<locked-version>.sha256
  bin/
    start.ps1
    start.sh
  app/
    playmore_game.jar
```

统一启动器只接受少量业务开关：

```text
PLAYMORE_OTEL_ENABLED=true|false
PLAYMORE_OTEL_PROFILE=local|test|prod-low|prod-debug
PLAYMORE_OTEL_ENDPOINT=http://127.0.0.1:4317
```

由启动器完成：

1. 校验 Agent 文件版本和 SHA-256。
2. `PLAYMORE_OTEL_ENABLED=true` 时拼接 `-javaagent:<absolute-path>`。
3. 根据 profile 注入白名单、采样率和 OTLP 配置。
4. 与 suspension-agent 约定固定顺序。
5. 输出不含鉴权信息的配置摘要。
6. `false` 时完全不添加 OTel `-javaagent`，得到真正无 Agent 基线。

也可以由容器基础镜像、systemd、Windows Service Wrapper 或发布平台统一设置 `JAVA_TOOL_OPTIONS`；业务 jar 与业务代码不感知 Agent 路径。这样部署动作仍是“一条标准启动命令”，只是把加载发生在正确且可预测的 JVM 启动阶段。

升级与回滚也不改业务 jar：

- 新 Agent 以新版本文件并存；
- 修改一个版本指针或 profile；
- 滚动重启；
- 失败时切回旧指针并再次滚动重启。

不建议运行时覆盖同名 Agent JAR，避免进程之间版本不一致且无法审计。

### 6.7 性能不达标时的降级顺序

若白名单 Agent 仍超过第 13.3 节预算，按以下顺序处理：

1. 缩小自动插桩白名单，而不是只降低采样率。
2. EventBus、Disruptor、Actor 改为纯 Context 传播。
3. gRPC 重试/fan-out 改为单个汇总 Span。
4. 禁用自动日志、JVM Metrics 等非核心 Agent 功能。
5. 降低采样率和 Span 属性数量。
6. 对 game 服务完全移除 Agent，只保留 Metrics 与日志；account/gateway/chat 可继续使用。
7. 如果仍要求 game 有 Trace，则另行评审“应用内轻量 SDK + 全手工关键边界”的方案；不得与 Agent 同时作为 SDK 所有者。

这意味着 OpenTelemetry 标准不会改变，但 Agent 可以按服务选择。性能优先级最高的 game 服务不必为了架构形式强制承担不可接受的 Agent 开销。

---

## 7. gRPC 关键改造方案

### 7.1 异步感知的拦截器生命周期

现有 `beforeCall/afterCall` 同步模型不能覆盖 Future 生命周期。目标接口应返回每次调用独立的状态对象，不再使用 ThreadLocal：

```text
invocation = interceptorChain.begin(rpcContext)
try {
    Future result = invokeNetwork(invocation.context())
    result.onComplete(outcome -> invocation.end(outcome))
} catch (Throwable error) {
    invocation.end(error)
}
```

设计要求：

- 每次调用拥有独立状态，支持嵌套、并发、重试和广播。
- `end()` 原子幂等。
- Metrics 和 Tracing 都在真实 Future 落定后完成。
- Scope 只在当前同步代码块中打开并关闭，绝不把 Scope 跨线程保存到异步结束。
- Span 可以跨异步周期保持未结束，但 Context 以不可变对象显式传递。
- 拦截器快照继续使用数组，运行时不排序、不反射。

### 7.2 Client Span 正确生命周期

单播正常调用：

```text
捕获 caller Context
  → 创建 CLIENT Span
  → callContext = callerContext.with(clientSpan)
  → 使用 callContext 注入 gRPC headers
  → 发出请求
  → Future 完成
  → 设置 status / exception / duration
  → 结束 CLIENT Span
```

关键点：

1. Header 注入使用捕获的 `callContext`，禁止在异步回调内临时读取 `Context.current()`。
2. `[grpc-out] 发出请求` 日志执行前，短暂激活 `callContext` 并同步 MDC。
3. 收到响应或失败日志同样短暂恢复 `callContext`。
4. CLIENT Span 在最终响应、超时、取消或失败后结束。
5. 不把 `Scope` 放入 ThreadLocal 或跨线程关闭。

### 7.3 Provider Span 正确生命周期

Provider 接收请求时：

```text
从 headers 提取标准 Context
  → 创建 SERVER Span
  → serverContext = extractedContext.with(serverSpan)
  → 在 serverContext 下调用业务契约
  → Future 完成后写响应
  → response.end 完成后记录结果并结束 SERVER Span
```

要求：

- 由 Propagator 自动保留采样标记和 `tracestate`。
- 上游缺失时由 SERVER Span 自动生成合法 root traceId/spanId。
- 业务 Future 回调、响应日志和错误处理必须恢复 `serverContext`。
- SERVER Span 的结束点覆盖响应写入完成。
- 取消、连接断开、超时和业务异常都必须只结束一次。

### 7.4 重试、Failover 与广播

为兼顾可读性和性能，默认采用“逻辑调用 Span”策略：

#### 普通单播

- 一个 CLIENT Span 覆盖完整网络调用。

#### Failover 重试

- 默认保持一个逻辑 CLIENT Span。
- 每次重试添加 Span Event：节点、attempt、失败类型、退避耗时。
- 记录最终 `rpc.retry.count`。
- 不默认为每次重试创建独立 Span，防止故障时 Span 数量放大。

#### Broadcast/Fan-out

默认 `summary` 模式：

- 一个逻辑 CLIENT/INTERNAL Span；
- 所有下游 SERVER Span 继承该上下文；
- 汇总节点数、成功数、失败数、总耗时；
- 单节点失败以限量 Event 记录，避免节点数线性制造 Span。

仅在小规模排障环境开启 `per-node` 模式，为每个节点创建 CLIENT Span。

### 7.5 滚动升级兼容

迁移分三步：

1. **双读**：Provider 优先读取 `traceparent`，不存在时兼容 `x-trace-id/x-span-id`。
2. **双写**：Consumer 写入标准 W3C Header，同时临时写旧 Header，保证新旧节点混部。
3. **去旧**：所有服务升级并验证后停止写旧 Header，下一版本删除旧解析逻辑。

旧 Header 兼容期必须有计数指标，用于判断是否仍存在旧节点或漏改调用方。

---

## 8. HTTP、WebSocket 与自定义业务入口

### 8.1 Account HTTP

Java Agent 已支持的 Vert.x HTTP 入口应优先由 Agent 创建 SERVER Span。

现有 `TracingRouteHandler` 在 Agent 接入后不能继续无条件创建第二个 SERVER Span。实施顺序：

1. 验证目标 Agent 版本对 Vert.x 4.5.32 HTTP Server 的自动插桩。
2. 验证 `RoutingContext`、BodyHandler 与虚拟线程切换后的 Context 传播。
3. 自动传播正常时，移除手工 SERVER Span，仅保留必要的请求上下文/MDC 恢复桥。
4. 如果虚拟线程边界仍丢失 Context，`HttpTraceContext` 只负责捕获和恢复 Agent 已创建的 Context，不再创建 Span。
5. `/health`、探针等高频低价值路径继续通过 Agent 排除配置过滤。

### 8.2 Gateway WebSocket

WebSocket 连接本身和每条游戏消息不是同一生命周期。建议：

- 握手可使用连接级 SERVER Span，但不得让 Span 存活整个连接周期。
- 每条客户端业务消息是一个新的可信边界，默认创建采样 root CONSUMER/INTERNAL Span。
- 客户端传入的 trace header 默认不可信，不允许任意玩家控制服务端采样和 Trace 关联。
- Span 名使用稳定名称，例如 `game.command`，命令号放属性，不把 roleId、cmdId 拼进名称。
- Gateway 出站 gRPC 继承该消息 Span。
- 超高流量环境可关闭消息入口明细 Span，让 gRPC CLIENT Span 成为 root，以降低 Span 数量。

---

## 9. EventBus、Actor 与 Disruptor

### 9.1 EventBus 默认“传播优先，Span 可控”

当前 `BaseVerticle.dispatchInternalEvent()` 为每条内部事件创建 Span。高频场景可能产生每秒数十万条内部事件，不宜无差别导出。

目标策略：

| 策略 | 行为 | 默认适用 |
|---|---|---|
| `PROPAGATE_ONLY` | 提取 Context、恢复 MDC，不创建新 Span | 高频 Actor 内部事件，默认 |
| `SPAN` | 创建 CONSUMER/INTERNAL Span | 登录、跨系统关键事件、GM 操作 |
| `OFF` | 不传播也不创建 | 明确无诊断价值的内部噪声 |

要求：

1. 所有 `send/request/publish` 统一通过全局 Propagator 注入。
2. 所有归并与非归并 consumer 使用同一个消费包装器提取 Context。
3. 消费逻辑执行期间短暂 `makeCurrent()`，结束后精确恢复此前 Context/MDC。
4. 禁止只调用 `restoreTraceContext()` 写 MDC 而不恢复 OTel Context。
5. request/reply 的 Span 生命周期应覆盖应答完成，而不是只覆盖同步分发片段。
6. 广播语义按需使用 Span Link 或同一父 Context，避免错误的单一串行父子树。

### 9.2 Disruptor

当前 `BaseTask` 只保存 traceId 字符串，无法保持完整 Trace。

目标方案：

- Task 发布时捕获不可变的 OTel `Context` 快照。
- 未采样或无有效 Context 时保存空值，避免无意义对象长期驻留。
- 消费时短暂恢复 Context，并从 SpanContext 同步 MDC。
- Task 执行结束必须清空 Context 引用，防止 RingBuffer 槽位复用导致对象滞留。
- 默认不为每个 Task 创建 Span，只传播上游 Context。
- 仅关键异步任务按策略创建 INTERNAL Span；队列等待时间优先使用既有 Micrometer 指标表达。
- 统一旧 `MDCUtils` 与 `MdcUtil` 的职责，避免两套日志上下文工具继续并存。

### 9.3 BaseRpcHandler

目标调整：

- 删除“traceId + invalid spanId 重建 remote parent”的逻辑。
- Handler 直接继承 Disruptor/EventBus 恢复出的当前 OTel Context。
- 是否保留 `Handler/<Class>` Span由业务价值和 Span 预算决定。
- 高频命令默认不逐 Handler 建 Span，可在上游消息 Span上添加 `handler.class`、`cmd.id` 和结果属性。
- 错误、慢请求或关键命令可以保留独立 Handler Span。
- `player.role_id` 默认不写入 Span；确有排障需要时通过开关控制并明确数据合规策略。

---

## 10. Timer 与热路径控制

### 10.1 分类策略

`TimerDefine` 增加追踪策略元数据，而不是所有 Timer 一律创建 root Span：

| Timer 类型 | 建议策略 | 原因 |
|---|---|---|
| 50ms 级周期任务 | 默认不创建 Span，仅指标 | 高频周期会形成持续 Span 洪峰 |
| `PlayerFlushDb` | 聚合指标，异常时事件/日志 | 按玩家创建 Span 基数过高 |
| `MongoBulkFlush` | 低比例 Span或仅慢批次 Span | 可观测批次耗时，但避免每 100ms 全量导出 |
| `DataBackupTick` | 创建 root Span | 低频、关键、适合追踪 |
| `HotfixReconcile` | 创建 root Span | 管理链路关键且低频 |
| `CircuitSyncBroadcast` | 创建 root Span | 需要观察跨服广播 |
| 健康扫描、Token 补充 | 默认指标，错误日志 | 高频且链路价值低 |

### 10.2 稳定 Span 名称

禁止：

```text
Timer/PeriodicFlush/1001
Timer/PlayerFlushDb/123456789
```

推荐：

```text
Span name: timer.periodic.flush
Attribute: timer.id=1001
```

Span 名必须是有限集合，实例 ID、roleId、sceneId、shardId 只能作为受控属性。

### 10.3 慢任务观测

Head Sampling 无法在任务结束后补采一条完整 Trace，因此：

- 常规慢 Tick 继续依赖 Micrometer Histogram/Timer 与日志告警。
- 已采样 Trace 中记录完整耗时与异常。
- 未来引入 Collector 后，可使用 Tail Sampling 保留错误和慢链路。
- 不采用“每次全量创建并导出，后端再过滤”的高成本方式。

---

## 11. MDC 与日志关联规范

### 11.1 字段规范

| 字段 | 来源 | 说明 |
|---|---|---|
| `trace_id` | 有效 `SpanContext.traceId` | 仅当存在真实 OTel Trace 时写入 |
| `span_id` | 有效 `SpanContext.spanId` | 与当前日志所在 Span 对齐 |
| `correlation_id` | 应用生成 | OTel 关闭或无 Span 时的本地日志关联 |
| `role_id` | 业务上下文 | 不自动传播到外部 Trace Baggage |

### 11.2 作用域管理

建立统一 MDC Scope：

1. 进入上下文时保存原值。
2. 从显式 OTel Context 写入 trace_id/span_id。
3. 业务逻辑结束后恢复原值。
4. 禁止在公共库中无差别 `ThreadContext.clearMap()`，避免误删 role_id 或其他并行业务字段。
5. 所有异步回调都通过捕获的 Context 恢复 MDC，不依赖线程继承。
6. MDC 同步失败不得影响业务。

### 11.3 日志时机

以下日志必须在对应 Span Context 激活后输出：

- `[grpc-out] 发出请求`
- `[grpc-out] 收到响应/调用失败`
- `[grpc-in] 收到请求`
- `[grpc-in] 回包/回包失败`
- EventBus/Disruptor 慢任务与异常日志

验收时日志中的 trace_id 必须可在 Jaeger 查到，且 span_id 指向产生该日志的 Span。

---

## 12. Span 命名、属性与数据安全

### 12.1 命名原则

Span 名称必须低基数、稳定、可聚合：

```text
HTTP {method} {route}
{rpc.service}/{rpc.method}
eventbus.consume {event-name}
game.command
timer.{task-name}
```

禁止把以下值拼入 Span 名：

- roleId、accountId、openId；
- sceneId、serverId、gatewayId；
- Mongo 文档 ID；
- URL query、Token；
- 动态异常文本。

### 12.2 属性限制

禁止采集：

- Token、密码、Secret、Authorization；
- 完整 Protobuf 请求/响应；
- Groovy/Hotfix 源码；
- 聊天正文；
- 客户端可控的任意大字符串。

允许的受控属性：

- RPC service/method；
- server type/instance；
- cmd ID；
- route type；
- retry count；
- fan-out target count；
- result code；
- payload size；
- 限长后的异常类型和状态。

### 12.3 Resource 规范

建议统一：

| Resource | 示例 |
|---|---|
| `service.namespace` | `playmore` |
| `service.name` | `playmore-game` |
| `service.instance.id` | `game-1` |
| `service.version` | Git commit 或发布版本 |
| `deployment.environment.name` | `local` / `test` / `prod` |
| `host.name` | 由 Resource Detector 获取 |

---

## 13. 采样与性能预算

### 13.1 采样策略

默认使用：

```text
parentbased_traceidratio
```

建议初始值：

| 环境 | 比例 | 备注 |
|---|---:|---|
| 本地功能联调 | `1.0` | 仅小流量、短时间 |
| 自动化测试 | `1.0` | 使用内存 Exporter |
| 压测环境 | `0.001`～`0.01` | 按真实流量评估 |
| 生产初始值 | 暂定 `0.001`～`0.01` | ARMS 接入时结合费用与容量确认 |
| 临时排障 | 按服务短时提高 | 必须有自动恢复与时限 |

父采样决定必须跨服务继承，服务端不得强制把未采样上游改成 sampled。

### 13.2 热路径约束

1. 未采样路径不得创建高成本属性、序列化 payload 或格式化大字符串。
2. 设置复杂属性前先检查 `span.isRecording()`。
3. EventBus、Disruptor 默认只传播 Context，不创建细粒度 Span。
4. 高频周期任务禁止逐项 Span。
5. Exporter 必须批量、异步、有界队列、超时失败即丢弃，绝不反压业务线程。
6. Exporter 错误日志限频，避免 Jaeger 未启动时刷盘。
7. Span Event 数量有上限；fan-out 单节点错误只保留前 N 条并增加汇总计数。
8. 不在 Metric tag 中使用 traceId、spanId、roleId 等高基数字段。

### 13.3 性能验收门槛

相同硬件、相同压测模型下，以不开启追踪为基线，`1%` Head Sampling 时建议门禁：

- 吞吐下降不超过 3%；
- P99 业务延迟上升不超过 5%；
- 进程 CPU 上升不超过 5%；
- 分配速率上升不超过 5%；
- GC Pause P99 无显著恶化；
- 周期任务超预算次数无显著增加；
- EventLoop 延迟无持续抬升；
- Jaeger/网络不可达时，上述指标不发生数量级恶化。

若不达标，按顺序处理：

1. 关闭高噪声 Agent instrumentation；
2. 将 EventBus/Disruptor 切为纯传播；
3. 降低采样率；
4. 减少 Span 属性与 Event；
5. 调整 BSP 队列和批大小；
6. 最后才考虑局部关闭 Agent，不能恢复 Jaeger Client 双栈。

---

## 14. 配置体系规整

### 14.1 标准配置与业务策略分离

标准 OTel 配置全部放到环境变量/JVM 参数：

- SDK 开关；
- service/resource；
- OTLP endpoint/protocol/headers；
- sampler；
- BatchSpanProcessor；
- Agent instrumentation 开关。

HOCON 只保留项目特有策略，例如：

```hocon
observability.tracing-policy {
  eventbus-span-mode = "critical"
  disruptor-span-mode = "propagate-only"
  rpc-fanout-detail = "summary"
  player-role-attribute-enabled = false
}
```

### 14.2 移除后端绑定命名

所有通用注释和配置应从：

```text
导出到 Jaeger/Tempo
在 Jaeger 中检索
Jaeger Span
```

改为：

```text
通过 OTLP 导出到配置的追踪后端
在追踪后端中检索
OpenTelemetry Span
```

本地部署文档单独说明 Jaeger，不把后端名称泄漏到通用运行时代码。

---

## 15. 本地 Jaeger 运维方案

### 15.1 定位

Jaeger 只承担：

- OTLP Trace 接收；
- 本地存储；
- 服务拓扑与 Trace 查询；
- 开发、联调、自动化验收中的链路可视化。

Jaeger 不承担：

- 应用埋点 API；
- 应用内 SDK 初始化；
- 自定义 Header 协议；
- 业务日志和 Micrometer 指标存储。

### 15.2 部署要求

后续实施应提供独立 observability profile 或脚本，满足：

1. 固定经过验证的 Jaeger 镜像版本和 digest。
2. 开放 4317 与 16686，不向公网暴露。
3. 开启 OTLP receiver。
4. 本地可使用内存存储；需要跨重启保留时再启用持久化后端。
5. 健康检查确认 OTLP receiver 与 UI 均就绪。
6. 停止 Jaeger 不影响游戏服务启动和请求处理。
7. 启动说明不包含任何真实生产 Token。

### 15.3 未来增加 Collector

本地首阶段可由 Agent 直连 Jaeger，保持接入简单。满足以下任一条件时增加 Collector：

- 需要 Tail Sampling；
- 需要同时导出到 Jaeger 与 ARMS；
- 需要集中脱敏、过滤、限流；
- 需要隐藏 ARMS Token；
- 需要缓冲和出口治理。

Collector 引入后应用 Endpoint 只指向 Collector，后端路由全部在 Collector 配置完成。

---

## 16. 分阶段实施计划

### 阶段 0：基线与保护

- [ ] 固化当前四服务启动、登录、跨服 RPC、EventBus、Disruptor、Timer 基线。
- [ ] 记录不开启追踪时的吞吐、P99、CPU、分配率、GC、EventLoop 延迟、Tick 超预算。
- [ ] 建立 Jaeger 本地环境和最小 OTLP 连通性测试。
- [ ] 确认 Java 25、Vert.x 4.5.32、目标 OTel Agent 与 suspension-agent 组合兼容。
- [ ] 保存当前有未提交修改的文件清单，实施时禁止覆盖用户正在进行的安全脱敏和本地配置修改。

### 阶段 1：单 SDK 所有者

- [ ] 引入固定版本 Java Agent 启动方式。
- [ ] 将应用内 SDK 初始化改为 `GlobalOpenTelemetry` API 门面。
- [ ] 移除运行时 SDK、Exporter 和无用 alpha semconv 依赖。
- [ ] `GrpcTransportComponent` 不再负责 SDK 初始化和关闭。
- [ ] 将 exporter、sampler、resource 配置迁移为标准 `OTEL_*` 配置。
- [ ] 无 Agent 时验证所有自定义埋点安全退化为 noop。

### 阶段 2：优先修复 gRPC

- [ ] 将拦截器生命周期改为异步完成感知。
- [ ] 删除 TracingInterceptor 的 ThreadLocal SpanHolder。
- [ ] Client 使用显式捕获的 Context 注入 Header。
- [ ] Provider 使用全局 Propagator 提取 Header。
- [ ] SERVER Span 覆盖响应写入完成。
- [ ] 实现 W3C 与旧 Header 的双读双写迁移。
- [ ] 修复 gRPC 日志 MDC 的建立和恢复时机。
- [ ] 覆盖超时、异常、取消、重试、广播和 fan-out。

### 阶段 3：内部异步边界

- [ ] EventBus 统一发送与消费传播器。
- [ ] 普通 consumer 与归并 consumer 统一 Context 恢复。
- [ ] 默认切换为 propagation-only，关键事件按策略创建 Span。
- [ ] Disruptor Task 保存并清理 Context 快照。
- [ ] BaseRpcHandler 删除仅 traceId 重建 parent 的逻辑。
- [ ] 统一 `MDCUtils` 与 `MdcUtil`。

### 阶段 4：HTTP、WebSocket 与 Timer 去重降噪

- [ ] 验证 Agent 的 Vert.x HTTP 自动插桩。
- [ ] 移除重复 HTTP SERVER Span；保留必要 Context Bridge。
- [ ] 建立 WebSocket 消息级采样入口策略。
- [ ] TimerDefine 增加策略，关闭世界 Tick/玩家刷盘的默认 Span。
- [ ] 动态 ID 从 Span 名迁移到受控属性。

### 阶段 5：本地 Jaeger 与文档

- [ ] 增加本地 Jaeger 启停与健康检查方式。
- [ ] 更新 `docs/MIDDLEWARE_SETUP.md` 的角色描述。
- [ ] 清理历史“Jaeger SDK/Jaeger Span”误导性命名。
- [ ] 给出 account、gateway、game、chat 的标准 Agent 启动示例。
- [ ] 输出常见故障表：无 Trace、断链、重复 Span、MDC 为空、Exporter 超时。

### 阶段 6：性能验证与灰度

- [ ] 先在本地与自动化环境开启全采样验证父子关系。
- [ ] 压测环境以 0.1%、0.5%、1% 三档测试。
- [ ] 先灰度 account/chat，再 gateway/game。
- [ ] 双 Header 兼容期观察旧 Header 命中指标。
- [ ] 全部实例升级后删除旧 Header。
- [ ] 达到性能门槛后再设为标准启动配置。

### 阶段 7：未来 ARMS 接入

- [ ] 部署或使用现有 OpenTelemetry Collector。
- [ ] 在 Collector 端配置 ARMS OTLP Endpoint 与鉴权。
- [ ] Token 通过 Secret 注入，不进入仓库、镜像或 JVM 日志。
- [ ] Collector 同时向 Jaeger/ARMS 双写进行迁移验证。
- [ ] 验证后按环境关闭不需要的出口。
- [ ] 应用代码零改动，仅调整 OTLP Endpoint 和 Collector 路由。

---

## 17. 预计代码影响面

> 下表是实施清单，不代表本文已修改这些文件。

| 文件/区域 | 计划动作 | 风险 |
|---|---|---|
| `transport/pom.xml` | 运行时只保留 OTel API；SDK 转测试范围或移除 | 依赖解析、Agent API桥接 |
| 根 `pom.xml` | 统一 OTel 版本/BOM（如测试依赖需要） | 多模块版本一致性 |
| `OTelInitializer.java` | 改造成不初始化 SDK 的通用门面，或由新 TelemetryFacade 替代 | 影响 8 个直接调用区域 |
| `GrpcTransportComponent.java` | 移除 SDK init/shutdown 职责 | 服务启动顺序 |
| `RpcInterceptor.java` | 增加异步调用状态模型 | 所有拦截器接口兼容 |
| `RpcInterceptorChain.java` | begin/end 与幂等完成 | 热路径性能 |
| `TracingInterceptor.java` | 删除 ThreadLocal，改显式 Context 状态 | 嵌套与并发调用 |
| `RpcVertxClientProxyFactory.java` | 标准注入、真实完成时结束、日志恢复 | 单播/重试/广播核心路径 |
| `ProviderFutureProxyFactory.java` | 标准提取、SERVER Span 生命周期 | 所有 Provider 入口 |
| `VertxUtil.java` | 统一 Propagator 和发送快照 | 全部 EventBus 发送 |
| `BaseVerticle.java` | 统一 consumer Context Scope 与 Span 策略 | 全部 Actor 消费 |
| `BaseRpcHandler.java` | 删除非法 remote parent 重建 | 玩家协议处理 |
| Disruptor Task/Handler | 传递完整 Context，槽位清理 | 对象驻留、吞吐 |
| `TracedTimer.java` / `TimerDefine.java` | 追踪策略化、稳定 Span 名 | 全部定时任务 |
| Account HTTP Trace 类 | 避免 Agent 重复 Span | HTTP/虚拟线程 |
| Gateway WebSocket 入口 | 消息级 root/span 策略 | 最高频入口 |
| 四份 `application.conf` | 删除 exporter/sampler 重复配置，只留业务策略 | 环境迁移 |
| 启动脚本/部署配置 | 加 Agent 与 `OTEL_*` | Java 25 与 Agent 顺序 |
| `docs/MIDDLEWARE_SETUP.md` | 明确 Jaeger 只是本地后端 | 文档一致性 |

模块边界保持：

```text
core ← transport ← api ← business modules
```

- `common`/core 继续不依赖 OpenTelemetry。
- 纯 MDC 工具可留在 core。
- OTel API 门面和传播实现位于 transport。
- api 负责 EventBus/Actor/Disruptor 的框架接线。
- hotfix 不引入 OTel 或 transport 反向依赖。

---

## 18. 测试与验收矩阵

### 18.1 单元测试

1. W3C Header inject/extract round-trip。
2. sampled、not-sampled、tracestate 保真。
3. 无上游 Context 时创建合法 32 位 traceId 与 16 位 spanId。
4. 无 Agent时 API 为 noop 且不抛异常。
5. MDC Scope 进入/退出恢复原值，不清除无关字段。
6. 异步回调换线程后仍使用捕获 Context。
7. Span `end()` 在成功、失败、取消、超时下只调用一次。
8. 旧 Header fallback 与标准 Header 优先级。
9. Disruptor RingBuffer 槽位 clear 后不保留 Context。
10. 高频 Timer 策略不会创建 Span。

### 18.2 集成链路

必须在 Jaeger 中验证：

```text
HTTP(account)
  → gRPC CLIENT(account)
    → gRPC SERVER(game)
      → EventBus/Actor
        → Handler
```

```text
WebSocket Message(gateway)
  → gRPC CLIENT(gateway)
    → gRPC SERVER(game)
      → EventBus
        → Disruptor
          → Handler
```

```text
Timer(account)
  → gRPC broadcast CLIENT
    ├─ gRPC SERVER(game-1)
    └─ gRPC SERVER(game-2)
```

验证项：

- 全链路 traceId 相同；
- 每个 Span 的 parentSpanId 正确；
- 日志 trace_id 可在 Jaeger 查到；
- 日志 span_id 对应当前 Span；
- 异常状态和 exception event 正确；
- RPC Span 耗时覆盖真实网络等待；
- 重试次数、目标节点汇总正确；
- 未采样请求不被下游强制采样；
- 健康检查不产生噪声 Span。

### 18.3 故障测试

1. Jaeger 未启动。
2. 4317 端口不可达。
3. Exporter 请求超时。
4. Batch queue 满。
5. Provider 业务异常。
6. gRPC timeout/cancel/reset。
7. EventBus 无 consumer 与 timeout。
8. Disruptor 队列满。
9. 服务滚动升级，新旧 Header 混部。
10. OTel Agent 与 suspension-agent 同时启用。

业务请求不得因为追踪后端故障而失败。

### 18.4 性能测试

至少覆盖：

- 3000 CCU 基准模型；
- 登录风暴；
- 高频客户端消息；
- 50ms 周期任务；
- Mongo 微批存档；
- RPC Failover；
- 全服广播与 fan-out；
- Jaeger 正常、慢响应和不可达三种状态。

输出对比：

- TPS/QPS；
- P50/P95/P99/P999；
- CPU、堆、直接内存；
- allocation rate；
- GC Pause；
- EventLoop blocked 告警；
- Tick deadline miss；
- 生成/采样/导出/丢弃 Span 数；
- OTLP 队列长度与失败数。

---

## 19. 可观测性自身监控

追踪系统必须可诊断，至少暴露或记录：

- Agent 是否加载；
- 当前 service/resource 摘要；
- OTLP Endpoint（不得打印鉴权 Header）；
- 当前 sampler 类型与比例；
- Span 导出成功/失败/丢弃数；
- 旧 Header fallback 命中数；
- 无有效 Context 的 gRPC 调用数；
- EventBus/Disruptor Context 提取失败数；
- Context/MDC 泄漏检测数；
- fan-out 追踪降级次数。

指标名称必须遵循项目 `MetricName` 枚举规范，禁止新增裸字符串指标名。

---

## 20. 回滚方案

### 20.1 Agent 回滚

- 从启动参数移除 OTel Java Agent，或设置标准 SDK 禁用配置。
- 应用侧 OTel API 自动退化为 noop。
- 不回滚到 Jaeger Client，不恢复第二套 SDK。

### 20.2 传播回滚

在双读双写期：

- 可暂时关闭标准 Header 写入并继续使用旧 Header；
- Provider fallback 保证旧链路继续工作；
- 问题修复后重新开启 W3C。

### 20.3 性能紧急降级

按优先级：

1. 采样率降为 0；
2. EventBus/Disruptor 改为 propagation-only；
3. 关闭 WebSocket 消息入口 Span；
4. 禁用高噪声自动 instrumentation；
5. 设置 `OTEL_SDK_DISABLED=true`；
6. 保留 Metrics 和日志，不影响业务服务。

---

## 21. 完成定义

以下条件全部满足才视为规整完成：

- [ ] 运行时只有一个 OTel SDK Provider。
- [ ] 业务主代码无 Jaeger Client/OpenTracing/厂商 SDK。
- [ ] 通用代码和配置不再把 Jaeger当作埋点框架。
- [ ] 本地 Jaeger 可以通过 OTLP 收到四个服务的 Trace。
- [ ] gRPC Client/Server 的 traceId、parentSpanId 和采样标记连续。
- [ ] gRPC Span 覆盖真实异步调用周期。
- [ ] EventBus、Disruptor、虚拟线程切换后 Context 不丢失。
- [ ] 日志 MDC 与真实 Span 一致，不再制造伪 traceId。
- [ ] 世界 Tick、玩家刷盘等热路径没有无界 Span 数量。
- [ ] Jaeger 停止时业务无阻塞、无失败、日志不刷屏。
- [ ] 性能测试满足第 13.3 节门槛。
- [ ] 新旧 Header 兼容期结束并删除旧协议。
- [ ] ARMS 接入只需修改 Collector/OTLP 配置，不改应用代码。

---

## 22. 推荐实施顺序结论

优先级必须是：

```text
P0：单 SDK 所有者
  → P0：gRPC 异步 Span 生命周期与 W3C 传播
    → P1：MDC 对齐
      → P1：EventBus / Disruptor 完整 Context
        → P1：HTTP 自动插桩去重
          → P1：Timer/Actor 热路径降噪
            → P2：本地 Jaeger 运维完善
              → P2：Collector 与未来 ARMS
```

不得先简单打开四个服务的 `tracing.enabled=true` 就直接上线。当前实现存在异步生命周期错误和高频 Span 风险，直接全量开启会同时带来断链、错误耗时和性能压力。

最终形态坚持三个原则：

1. **OpenTelemetry 是唯一应用追踪标准。**
2. **Jaeger 只是本地可替换查询后端。**
3. **ARMS 是未来可选的商业后端，不进入业务代码。**

---

## 23. 参考资料

- 阿里云：通过 OpenTelemetry 上报 Java 应用数据  
  <https://help.aliyun.com/zh/arms/tracing-analysis/use-opentelemetry-to-submit-trace-data-of-java-applications>
- 阿里云：通过 Jaeger 上报 Java 应用数据  
  <https://help.aliyun.com/zh/arms/tracing-analysis/use-jaeger-to-report-java-application-data>
- OpenTelemetry Java Instrumentation  
  <https://opentelemetry.io/docs/zero-code/java/agent/>
- OpenTelemetry Context Propagation  
  <https://opentelemetry.io/docs/concepts/context-propagation/>
- W3C Trace Context  
  <https://www.w3.org/TR/trace-context/>
- Jaeger 部署文档  
  <https://www.jaegertracing.io/docs/>
