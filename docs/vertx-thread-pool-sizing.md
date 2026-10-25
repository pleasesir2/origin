# Vert.x 线程池容量评估：game / account / chat 的 EventLoop 到底要多大

> 适用范围：game / account / chat（gateway 仅作对照，不在本次改动范围）。
> 背景：业务逻辑已全面迁到虚拟线程（`DeployVerticleOptions` 默认 `VIRTUAL_THREAD`），
> 三个服务的 EventLoop 池却一律沿用 Vert.x 默认 `2 × CPU`，需要评估是否过大。
> 结论：池子大小既不是性能杠杆、也几乎没有成本，**不值得作为优化对象**；
> 真正需要修的是几处失效/误导性配置与缺失的阻塞告警。

## 一、现状

| 服务 | `vertx` 配置节 | `event-loop-pool-size` 实际值 | `max-event-loop-execute-time` |
|---|---|---|---|
| game | 有（**重复两个块**） | 2 × CPU（配 `0` = 不覆盖） | 500ms |
| account | **无** | 2 × CPU | 2s（Vert.x 默认） |
| chat | **无** | 2 × CPU | 2s（Vert.x 默认） |
| gateway | 有 | 2 × CPU | 300ms |

`ServerBootstrap.buildVertxOptions()` 的语义是「传 0 视为不覆盖」，因此 `event-loop-pool-size = 0`
等于沿用 Vert.x 默认的 `2 × CPU 核数`，而不是「不用 EventLoop」。

## 二、EventLoop 被谁使用

三类使用者，都是轻量共享：

1. **所有 socket I/O 的编解码**
   gRPC 服务端 / 客户端、account 与 chat 的 HTTP server、Redis 连接、
   MongoDB（vertx-mongo-client 把 driver 的 Netty transport 挂在 Vert.x 的 EventLoopGroup 上）、
   game 的 metrics 内嵌 HTTP 端口。
2. **虚拟线程 Verticle 的调度交接**
   每个 context 都绑定一条 EventLoop，定时器回调与 EventBus 投递先落到 loop 再交给虚拟线程。
   3000 CCU 下 `PlayerActor` 的 200ms 存档节流定时器就是每秒上万次轻量任务。
3. **gRPC provider 回调本身**
   `ProviderFutureProxyFactory.handle` 直接跑在 EventLoop 上 —— 这也是
   `RpcGroovyServiceProvider` 必须 `futureRequestEvent` 异步转发、禁止阻塞等待的原因。

## 三、为什么调大池子不会让 gRPC 变快

`GrpcTransportLauncher.start()` 里是**单个** `HttpServer` 实例，且从组件启动线程（root context）创建：

```java
httpServer = vertx.createHttpServer(new HttpServerOptions().setPort(serverPort));
httpServer.requestHandler(req -> grpcServer.handle(req)).listen();
```

Vert.x 的端口共享 / 连接分摊靠「多个 Verticle 实例各建一个同端口 server」实现
（`AccountHttpActor` 的 `instances = 4` 正是这个模式）。单实例 server 意味着所有入站连接
固定落在**一条** EventLoop 上；再叠加 HTTP/2 单条 TCP 承载全部 stream，
game 解码网关流量实际只用到 1 条 loop。出站侧 `GrpcIoClient.client(vertx)` 为全局单例，
每个对端 endpoint 默认 1 条 HTTP/2 连接，同样钉在一条 loop 上。

**推论**：想让 gRPC 入站横向扩，必须把 gRPC server 改成多实例 Verticle 部署，
与 `event-loop-pool-size` 无关。该项属架构改动，不在本次范围。

## 四、各服务实际需要多少

| 服务 | 真实用量 | 够用值 | 是否调整 |
|---|---|---|---|
| game | gRPC 1 + metrics 1 + Redis/Mongo/出站若干 + 定时器分摊 | ≥ 8 | **不动**（保持 0） |
| account | HTTP 4（`account.http.instances = 4`）+ gRPC 1 + Redis/Mongo | 8 | 显式设 8 |
| chat | HTTP 1 + gRPC 1 + Redis/Mongo | 4 | 显式设 4 |

game 不缩：I/O loop 与定时器交接目前没有隔离手段，缩小池子会让
gRPC/Redis/Mongo 的 socket I/O 抢同一条线程。account / chat 收缩的收益仅限于
少几十条空闲线程与 Netty per-thread arena 的直接内存，同机部署多服时才明显。

## 五、改动清单（方案 A：低风险配置收口）

不改任何 Java 代码，只动 3 个 `.conf`；game 侧运行时行为零变化（删的都是被覆盖或不被读取的键）。

### 5.1 `game/src/main/resources/application.conf`

**删除** 172–182 行的第一个 `vertx {}` 块。它唯一的「活」键
`blocked-thread-check-interval-ms = 5000` 已被 307 行块的 `1000` 覆盖（HOCON 同名对象合并、
后者胜出），其余三个 `-ns` 后缀键 `ServerBootstrap` 根本不读（只读 `-ms`），
留着只会让人误判「阈值已配成 5s」。第二个块（含 `mailbox` 子节）保留。

**改写**保留块的头部注释与 `worker-pool-size` 注释：

```hocon
# Vert.x 运行时线程配置（本文件唯一的 vertx 节，勿再另开一个 vertx {} 块 —— HOCON 会静默合并，
# 后出现的键覆盖先出现的，容易出现「配了但没生效」）。
# ⚠️ 只有 -ms 后缀的键会被 ServerBootstrap.buildVertxOptions() 读取，-ns 后缀写了也无效。
vertx {
  # EventLoop 线程数。0 = 使用 Vert.x 默认（2 × CPU 核数）。
  # 本发行版没有常驻 EVENT_LOOP 业务 Actor。池子主要给 gRPC / Redis / Mongo 的 socket I/O
  # 和虚拟线程 Actor 的定时器交接。缩得太小会让这些 I/O 抢同一条线程。
  event-loop-pool-size = 0
  # Worker 线程池：仅服务 WORKER 模型 Verticle（DoGroovyActor / OpsActor）与 executeBlocking。
  # ⚠️ VIRTUAL_THREAD Verticle 不由本池承载 —— Vert.x 5 用 JDK 虚拟线程，carrier 是 ForkJoinPool，
  #    对应旋钮是 -Djdk.virtualThreadScheduler.parallelism，调本值不改变虚拟线程业务的并发度。
  # 0 = 默认 20。
  worker-pool-size = 0
```

（`internal-blocking-pool-size` 及以下各键、`mailbox` 子节原样保留。）

### 5.2 `account/src/main/resources/application.conf`

在 `include "transport.conf"` 之前新增：

```hocon
# Vert.x 运行时线程配置
# 账号服业务全在虚拟线程上（AccountHttpActor 为 VIRTUAL_THREAD 默认模型），
# EventLoop 只承担 socket I/O 与调度交接：HTTP server 每实例 1 条
# （account.http.instances = 4，多实例共享端口由 Vert.x 分摊连接）+ gRPC server 1 条
# + Redis / Mongo / 出站 gRPC 连接若干。默认 2 × CPU 远超实际需要。
vertx {
  # ⚠️ 调大 account.http.instances 时本值需同步 ≥ instances + 4，否则 HTTP 实例共用 loop
  event-loop-pool-size = 8
  # gRPC provider 回调（ProviderFutureProxyFactory.handle）就跑在 EventLoop 上，
  # Vert.x 默认阈值 2s 意味着误写阻塞调用时长期不告警，收紧到 300ms
  max-event-loop-execute-time-ms = 300
  max-worker-execute-time-ms = 60000
  blocked-thread-check-interval-ms = 1000
  warning-exception-time-ms = 5000
}
```

### 5.3 `chat/src/main/resources/application.conf`

同位置新增：

```hocon
# Vert.x 运行时线程配置（说明详见 account/application.conf）
# 聊天服 EventLoop 用量：HttpActor 1 条 + gRPC server 1 条 + Redis / Mongo / 出站若干。
vertx {
  # ⚠️ 若设置 chat.http.instances > 1，本值需 ≥ instances + 3
  event-loop-pool-size = 4
  max-event-loop-execute-time-ms = 300
  max-worker-execute-time-ms = 60000
  blocked-thread-check-interval-ms = 1000
  warning-exception-time-ms = 5000
}
```

## 六、风险与验证

**风险**：仅一处 —— 若 account / chat 跑在核数 ≤ 4 的机器上，`8` / `4` 相比默认反而是略微调大，
属无害；核数 ≥ 8 时是预期收缩。三个服都不改 Java 代码，game 侧属纯清理。

**验证**：

1. 启动后看 `ServerBootstrap` 打的
   `Vert.x 运行时配置: eventLoop=..., worker=..., maxEventLoopExecuteTime=...ms`，
   确认 account=8 / chat=4 / game 仍为 2 × CPU，且 game 阈值仍是 500ms、检测周期 1000ms（与合并前一致）；
2. `jstack` 数 `vert.x-eventloop-thread-*` 线程数对齐；
3. 压测时确认哪几条 loop 真忙 —— 若印证了 §3「入站 gRPC 只占一条 loop」，
   则 gRPC server 多实例化值得单独立项。

## 七、本次未包含（需另行确认）

1. `chat.http-test.instances` 默认 10（`HttpTestActor` 只做 EventBus 回显）—— 是否收敛到 1~2；
2. gRPC server 多实例 Verticle 部署（架构改动，见 §3）；
3. game 场景 tick loop 与 I/O loop 的隔离（如为世界场景单独建 Vertx 实例或专用 EventLoopGroup）。
