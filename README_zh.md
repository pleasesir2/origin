# origin 游戏服务器 🎮

[![JDK Version](https://img.shields.io/badge/JDK-25+-blue)](https://openjdk.org/projects/jdk/25/)
[![Vert.x Version](https://img.shields.io/badge/Vert.x-4.5-red)](https://vertx.io/)
[![Guice](https://img.shields.io/badge/Guice-7.0-green)](https://github.com/google/guice)
[![License](https://img.shields.io/badge/License-Commercial-orange)](LICENSE)

[English](README.md)

下一代基于 **虚拟线程 + Actor 模型** 的高性能 Java 游戏服务器解决方案。

---

## 📖 项目概述

origin 是一个轻量级、高性能的游戏服务器框架，基于 **Vert.x Actor 模型** 和 **JDK 25 虚拟线程** 构建。使用 **Google Guice** 进行依赖注入，通过 **Vert.x 原生 gRPC + etcd** 实现服务间通信和服务发现。

### 设计哲学

> 通过虚拟线程实现 `1:1` 的请求-协程映射，配合 Vert.x Actor 模型的隔离机制，在保持同步编程风格的同时达到更高的并发性能。🔥

---

## 🛠️ 技术选型

| 组件 | 版本 | 职责 |
|--|---------|--|
| OpenJDK | 25+ | 虚拟线程 / 结构化并发 |
| Vert.x Core | 4.5.35 (LTS) | 事件总线 / Actor 模型 / HTTP Server |
| Google Guice | 7.0.0 | 轻量级依赖注入 |
| Lightbend Config | 1.4.3 | HOCON 配置管理 |
| gRPC (Vert.x 原生) | 4.5.x | 跨服 RPC 通讯（HTTP/2，不经 grpc-java 传输） |
| etcd (jetcd) | 0.8.5 | 服务发现 & 配置热更新 |
| LMAX Disruptor | 3.4.4 | 有序任务管线（confirm / task 事件） |
| Netty | 4.1.139.Final | 网络传输（Vert.x 底层） |
| Protobuf | 3.25.5 | 客户端-服务端 & RPC 序列化 |
| MongoDB | — | 文档数据库（vertx-mongo-client） |
| Redis | — | 会话注册表 & 缓存（vertx-redis-client） |
| OpenTelemetry | 1.46.0 (API) | 分布式追踪（SDK 由 Java Agent 提供，Jaeger 后端） |
| Micrometer | 1.14.4 | 指标监控（Prometheus） |
| Log4j2 | 2.24.3 | 异步日志 |
| Groovy | 4.0.27 | 热更新脚本 |

---

## 📁 项目结构

```
origin/
├── common/                # playmore-core — 公共工具层：@AutoBind、指标、GracefulShutdown
├── transport/             # playmore-transport — Vert.x gRPC 传输层、etcd 发现、OTel、路由
├── api/                   # playmore_api — 框架层：Verticle/Actor 基类、RPC 分发、Disruptor、Redis/Mongo/会话
├── gateway/               # 网关服务 — 二进制 WebSocket 入口、连接安全、消息路由
├── game/                  # 游戏服务 — 核心游戏逻辑、PlayerActor、登录与聊天转发
├── account/               # 账号服务 — HTTP 账号/登录/token 服务、热更与运维管理入口
├── chat/                  # 聊天服务 — 聊天模块、消息持久化
├── hotfix/                # 热修复代理 — 通过 Java Agent 实现运行时类重载
├── processor/             # 编译期处理器 — 订阅分发器、挂起检测
├── codegen/               # 代码生成 — 协议 ID 注册表 & playmore.rpc DSL → stub/provider/配置
├── benchmark/             # JMH 基准测试
├── suspension-*/          # 虚拟线程挂起检测（bootstrap / agent / runtime）
├── gm-admin/              # GM 后台（RuoYi 后端 + Vue 前端，独立于服务器集群）
├── tools/                 # IDE 插件、OpenTelemetry agent jar、profiler
└── scripts/               # 中间件启停、源码打包
```

---

## 🏗️ 架构设计

### 服务拓扑

```
                        ┌──────────────┐
       WebSocket        │   Gateway    │
  客户端 ◄────────────► │ (Vert.x WS) │
                        └──────┬───────┘
                               │ Vert.x gRPC + etcd
                               │ (服务发现)
                    ┌──────────┼──────────┬──────────────┐
                    ▼                     ▼              ▼
             ┌─────────────┐      ┌─────────────┐ ┌─────────────┐
             │    Game      │      │    Chat      │ │   Account    │
             │ (PlayerActor)│      │ (ChatData-   │ │ (HTTP 登录/  │
             │              │      │   Actor)     │ │ token/热更)   │
             └─────────────┘      └─────────────┘ └─────────────┘
```

### 消息流转

```
客户端 → [二进制 WebSocket] → Gateway(GateNetComponent)
  → 帧级限流 → 防重放 seq 校验 → AES-GCM 解密
  → [Vert.x gRPC: RpcGameService] → Game(RpcCmdRouter，全服务共用冻结分发表；
                    gRPC event-loop 只做一次查表 + 投递，无业务逻辑）
  → 框架直通（如 EventBus 转发）是同一张表里的条目，就地处理；业务 cmd 继续往下
  → 按 @CmdHandler(route=...) 命名路由在启动期绑定为最终分发目标（RpcDispatchTarget）：
      player           → EventBusCmdHandlerTarget → EXC_PLAYER_EVENT 归并入口_{roleId} → PlayerActor（必达激活）
      player-transient → 同上但不激活（如断线通知）
      login            → EventBusCmdHandlerTarget → LOGIN_INTERNAL_EVENT → LoginActor（begingame，无玩家上下文）
      ops              → VirtualCmdHandlerTarget → game-ops 有界虚拟线程执行域（熔断同步等 Actor 无关控制面）
      broadcast        → publish ShareEvent（如网关下线）
  → [RpcCmdExecutor 在目标虚拟线程构造并执行 Handler] → NetComponent
  → [Vert.x gRPC: RpcGatewayService] → Gateway(forwardMsg2Player)
  → [Vert.x WebSocket] → 客户端
```

### 核心架构特性

- **Actor 模型**：每个玩家隔离在独立的 `PlayerActor`（Verticle）中，确保玩家逻辑单线程串行执行，无共享可变状态。所有 `BaseVerticle` 子类遵循 `*Actor` 命名约定。
- **Vert.x 原生 gRPC + etcd**：服务间通过 Vert.x 原生 gRPC（HTTP/2 多路复用，不经 grpc-java 传输）通信，etcd 提供服务发现、配置热更新和分组路由。RPC 接口由 `playmore.rpc` DSL 声明并代码生成。
- **EventBus 枚举注册制**：所有 EventBus 消费地址经枚举声明，`@Subscribe` 处理器由编译期归并为域 dispatcher。
- **网关安全链路**：帧级限流、防重放（GCM AAD seq）、RSA 握手 + AES-GCM 会话加密、慢客户端背压保护。
- **会话直推**：任意服务仅凭 `roleId` 即可经 Redis 会话注册表推送消息到客户端（`SessionPushComponent`）。
- **Disruptor 管线**：confirm 握手与 task 事件的有序任务管线。
- **4 阶段优雅停服**：Undeploy Verticle → 停服前回调 → 停止 ComponentLifecycle → 关闭 Vert.x。
- **可观测性**：Prometheus 指标（Micrometer，指标名经枚举收口）、OpenTelemetry 追踪（Java Agent，Jaeger 后端）、健康检查端点。

---

## ⚙️ 依赖注入

使用 **Google Guice** 配合自定义 `@AutoBind` 注解 + **ClassGraph** 类路径扫描，实现组件自动注册：

```java
// 普通单例（无可变业务状态）
@AutoBind
public class MyService { ... }

// 生命周期管理组件（参与启停管理）
@AutoBind(lifecycle = true)
public class MyComponent implements ComponentLifecycle<GameOrder> { ... }

// 接口绑定
@AutoBind(bindTo = SomeService.class)
public class SomeServiceImpl implements SomeService { ... }
```

需要特殊初始化的组件（如 `ServerConfig`、`MeterRegistry`、`MongoManager`）通过 Guice Module 中的 `@Provides` 方法注册。

### 安全守则

| 场景 | 做法 |
|------|------|
| 无可变业务状态的工具/服务 | `@AutoBind`（默认单例） |
| 可变业务数据 | 放在 Actor（Verticle）内部 |
| 跨 Actor 共享的可变数据 | 使用独立 Verticle 管理，通过 EventBus 消息交互 |

---

## 🔧 配置管理

所有服务使用 **HOCON 格式**（Lightbend Config），替代 Spring 的 `application.yml`：

```hocon
# game/src/main/resources/application.conf
application.name = "playmore_game"
environment = "test"

treasure {
  game.server.id = 1
  event.group {
    globalEventGroupNum = 2
    playerEventBufferSize = 8192
  }
}
```

---

## 🚀 快速开始

### 环境要求

- **JDK 25** 或更高版本（Maven enforcer 强制校验）
- **Maven 3.8+**
- **MongoDB**（数据持久化）
- **Redis**（会话注册表 & 缓存）
- **etcd**（服务发现）
- Jaeger（可选，分布式追踪后端）

> Windows 下可用 `scripts/middleware-start.ps1` 一键拉起本地 etcd / Redis / MongoDB / MySQL / Jaeger
> （二进制放 `runtime/middleware/` 下，缺失项自动跳过不阻塞）；
> 停止用 `scripts/middleware-stop.ps1`。

### 编译构建

```bash
mvn clean install
```

### 启动服务

按以下顺序启动各服务：

```bash
# 0. 启动中间件（etcd / Redis / MongoDB ...）
powershell -File scripts/middleware-start.ps1

# 1. 启动账号服（HTTP 登录 / token / 热更管理）
java -jar account/target/playmore_account.jar

# 2. 启动网关
java -jar gateway/target/playmore_gateway.jar

# 3. 启动游戏服
java -jar game/target/playmore_game.jar

# 4. 启动聊天服（可选）
java -jar chat/target/playmore_chat.jar
```

### 服务发现配置

服务启动时自动注册到 **etcd**，在 `application.conf` 中配置 etcd 端点：

```hocon
etcd {
  endpoints = ["http://localhost:2379"]
}
```

---

## 📄 许可

把本软件当作商业版使用，必须事先取得开发者 pleasesir2 本人的书面同意，并签订包含合作费用的合作协议。详见 [LICENSE](LICENSE)。
