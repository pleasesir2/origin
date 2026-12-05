# origin Game Server 🎮

[![JDK Version](https://img.shields.io/badge/JDK-25+-blue)](https://openjdk.org/projects/jdk/25/)
[![Vert.x Version](https://img.shields.io/badge/Vert.x-4.5-red)](https://vertx.io/)
[![Guice](https://img.shields.io/badge/Guice-7.0-green)](https://github.com/google/guice)
[![License](https://img.shields.io/badge/License-Commercial-orange)](LICENSE)

[中文文档](README_zh.md)

Next-generation high-performance Java game server solution based on **Virtual Threads + Actor Model**.

---

## 📖 Project Overview

origin is a lightweight, high-performance game server framework built on **Vert.x Actor Model** and **JDK 25 Virtual Threads**. It uses **Google Guice** for dependency injection and **Vert.x native gRPC + etcd** for inter-service communication and service discovery.

### Design Philosophy

> Achieve `1:1` request-to-coroutine mapping through virtual threads, combined with Vert.x Actor model isolation, delivering high concurrency while maintaining a synchronous programming style. 🔥

---

## 🛠️ Tech Stack

| Component | Version | Responsibility |
|--|---------|--|
| OpenJDK | 25+ | Virtual threads / Structured concurrency |
| Vert.x Core | 4.5.35 (LTS) | EventBus / Actor model / HTTP Server |
| Google Guice | 7.0.0 | Lightweight dependency injection |
| Lightbend Config | 1.4.3 | HOCON configuration management |
| gRPC (Vert.x native) | 4.5.x | Cross-service RPC (HTTP/2, no grpc-java transport) |
| etcd (jetcd) | 0.8.5 | Service discovery & config hot-reload |
| LMAX Disruptor | 3.4.4 | Ordered task pipelines (confirm / task events) |
| Netty | 4.1.139.Final | Network transport (underlying Vert.x) |
| Protobuf | 3.25.5 | Client-Server & RPC serialization |
| MongoDB | — | Document database (vertx-mongo-client) |
| Redis | — | Session registry & caching (vertx-redis-client) |
| OpenTelemetry | 1.46.0 (API) | Distributed tracing (SDK via Java Agent, Jaeger backend) |
| Micrometer | 1.14.4 | Metrics (Prometheus) |
| Log4j2 | 2.24.3 | Async logging |
| Groovy | 4.0.27 | Hot-update scripting |

---

## 📁 Project Structure

```
origin/
├── common/                # playmore-core — common utilities, @AutoBind, metrics, GracefulShutdown
├── transport/             # playmore-transport — Vert.x gRPC transport, etcd discovery, OTel, routing
├── api/                   # playmore_api — framework layer: Verticle/Actor bases, RPC dispatch, Disruptor, Redis/Mongo/session
├── gateway/               # Gateway — binary WebSocket entry, connection security, message routing
├── game/                  # Game — core game logic, PlayerActor, login and chat forwarding
├── account/               # Account — HTTP account/login/token service, hotfix & ops management entry
├── chat/                  # Chat — chat module, message persistence
├── hotfix/                # Hot-fix agent — runtime class reloading via Java Agent
├── processor/             # Compile-time processors — subscribe dispatchers, suspension checks
├── codegen/               # Codegen — protocol-id registry & playmore.rpc DSL → stub/provider/config generation
├── benchmark/             # JMH benchmarks
├── suspension-*/          # Virtual-thread suspension detection (bootstrap / agent / runtime)
├── gm-admin/              # GM admin (RuoYi backend + Vue frontend, independent of server cluster)
├── tools/                 # IDE plugin, OpenTelemetry agent jar, profiler
└── scripts/               # middleware start/stop, source packing
```

---

## 🏗️ Architecture

### Service Topology

```
                        ┌──────────────┐
       WebSocket        │   Gateway    │
  Client ◄────────────► │ (Vert.x WS) │
                        └──────┬───────┘
                               │ Vert.x gRPC + etcd
                               │ (Service Discovery)
                    ┌──────────┼──────────┬──────────────┐
                    ▼                     ▼              ▼
             ┌─────────────┐      ┌─────────────┐ ┌─────────────┐
             │    Game      │      │    Chat      │ │   Account    │
             │ (PlayerActor)│      │ (ChatData-   │ │ (HTTP login/ │
             │              │      │   Actor)     │ │  token/hotfix)│
             └─────────────┘      └─────────────┘ └─────────────┘
```

### Message Flow

```
Client → [binary WebSocket] → Gateway(GateNetComponent)
  → frame-level rate limit → anti-replay seq check → AES-GCM decrypt
  → [Vert.x gRPC: RpcGameService] → Game(RpcCmdRouter, shared frozen dispatch table;
                    gRPC event-loop does one lookup then delivers — no business logic)
  → Framework hooks (e.g. EventBus forward) are entries in the same table and are
    handled in place; business cmds continue below
  → Named route from @CmdHandler(route=...) is bound at startup to a final
    dispatch target (RpcDispatchTarget):
      player           → EventBusCmdHandlerTarget → EXC_PLAYER_EVENT merged entry_{roleId} → PlayerActor (must-deliver activation)
      player-transient → same entry, no activation (e.g. disconnect notice)
      login            → EventBusCmdHandlerTarget → LOGIN_INTERNAL_EVENT → LoginActor (begingame, no player context)
      ops              → VirtualCmdHandlerTarget → game-ops bounded virtual-thread execution domain (actor-independent control plane: circuit sync, etc.)
      broadcast        → publish ShareEvent (e.g. gateway offline)
  → [RpcCmdExecutor constructs and runs Handler on the target virtual thread] → NetComponent
  → [Vert.x gRPC: RpcGatewayService] → Gateway(forwardMsg2Player)
  → [Vert.x WebSocket] → Client
```

### Key Architectural Patterns

- **Actor Model**: Each player is isolated in a dedicated `PlayerActor` (Verticle), ensuring single-threaded serial execution of player logic with no shared mutable state. All `BaseVerticle` subclasses follow the `*Actor` naming convention.
- **Vert.x native gRPC + etcd**: Services communicate via Vert.x native gRPC (HTTP/2 multiplexing, no grpc-java transport), with etcd providing service discovery, config hot-reload, and group-based routing. RPC interfaces are declared in the `playmore.rpc` DSL and code-generated.
- **EventBus enum registry**: All EventBus consumption addresses are declared via enums and `@Subscribe` handlers, merged into domain dispatchers at compile time.
- **Gateway security chain**: Frame rate limiting, anti-replay (GCM AAD seq), RSA handshake + AES-GCM session encryption, slow-client backpressure protection.
- **Session push**: Any service can push to a client by `roleId` alone via the Redis session registry (`SessionPushComponent`).
- **Disruptor Pipelines**: Ordered task pipelines for confirm handshake and task events.
- **4-Phase Graceful Shutdown**: Undeploy Verticles → Before-stop callbacks → Stop ComponentLifecycle → Close Vert.x.
- **Observability**: Prometheus metrics via Micrometer (enum-registered names), OpenTelemetry tracing via Java Agent (Jaeger backend), health check endpoints.

---

## ⚙️ Dependency Injection

Uses **Google Guice** with a custom `@AutoBind` annotation + **ClassGraph** classpath scanning for automatic component registration:

```java
// Simple singleton (no mutable business state)
@AutoBind
public class MyService { ... }

// Lifecycle-managed component (participates in startup/shutdown)
@AutoBind(lifecycle = true)
public class MyComponent implements ComponentLifecycle<GameOrder> { ... }

// Interface binding
@AutoBind(bindTo = SomeService.class)
public class SomeServiceImpl implements SomeService { ... }
```

Components requiring special initialization (e.g., `ServerConfig`, `MeterRegistry`, `MongoManager`) are registered via `@Provides` methods in Guice Modules.

---

## 🔧 Configuration

All services use **HOCON format** (Lightbend Config), replacing Spring's `application.yml`:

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

## 🚀 Quick Start

### Prerequisites

- **JDK 25** or higher (enforced by Maven enforcer)
- **Maven 3.8+**
- **MongoDB** (data persistence)
- **Redis** (session registry & caching)
- **etcd** (service discovery)
- Jaeger (optional, distributed tracing backend)

> On Windows, `scripts/middleware-start.ps1` starts local etcd / Redis / MongoDB / MySQL / Jaeger
> in one shot (binaries under `runtime/middleware/`, missing items are skipped gracefully);
> `scripts/middleware-stop.ps1` stops them.

### Build

```bash
mvn clean install
```

### Run

Start services in the following order:

```bash
# 0. Start middleware (etcd / Redis / MongoDB ...)
powershell -File scripts/middleware-start.ps1

# 1. Start Account (HTTP login / token / hotfix management)
java -jar account/target/playmore_account.jar

# 2. Start Gateway
java -jar gateway/target/playmore_gateway.jar

# 3. Start Game Server
java -jar game/target/playmore_game.jar

# 4. Start Chat Server (optional)
java -jar chat/target/playmore_chat.jar
```

### Service Discovery

Services register to **etcd** automatically on startup. Configure etcd endpoints in `application.conf`:

```hocon
etcd {
  endpoints = ["http://localhost:2379"]
}
```

---

## 📄 License

Commercial use requires the prior written consent of the developer (pleasesir2) and a cooperation agreement that includes a cooperation fee. See [LICENSE](LICENSE).
