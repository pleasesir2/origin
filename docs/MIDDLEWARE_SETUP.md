# PlayMore 中间件环境搭建清单（测试环境）

> 本文件仅列出工程运行所依赖的**外部中间件**，不包含工程自身服务（gateway/game/account/chat）的启动。
> 目标：让另一个 AI 或开发者能照此文件从零搭建出一套可用的测试环境。

---

## 一、中间件总览

| # | 中间件 | 最低版本 | 监听端口 | 是否必须 | 用途 |
|---|--------|----------|----------|----------|------|
| 1 | etcd | 3.5+ | 2379 (client), 2380 (peer) | **必须** | 服务注册与发现 |
| 2 | MongoDB | 6.0+ | 27017 | **必须** | 数据持久化 |
| 3 | Redis | 7.0+ | 6379 | **必须** | Token 缓存 / 会话 / 跨服推送 |
| 4 | Jaeger (OTel Collector) | 1.50+ | 4317 (gRPC) / 4318 (HTTP) | 可选 | 分布式追踪（不装不影响启动） |

---

## 二、前置软件要求

| 软件 | 版本 | 说明 |
|------|------|------|
| JDK | **25+**（强制） | 编译和运行工程，pom.xml 有 maven-enforcer-plugin 校验 `[25,)` |
| Maven | 3.8+ | 构建工程 |

---

## 三、各中间件详细搭建步骤

### 3.1 etcd（必须）

**作用**：所有微服务（gateway/game/account/chat）通过 etcd 进行服务注册与发现。

**配置要求**（对应工程 `transport.conf`）：
- Client URL: `http://127.0.0.1:2379`
- 命名空间: `/playmore`
- Lease TTL: 10 秒

**Windows 安装与启动**：
```powershell
# 1. 下载（以 v3.5.17 为例）
# 从 https://github.com/etcd-io/etcd/releases 下载 etcd-v3.5.17-windows-amd64.zip
# 解压到任意目录，如 C:\etcd

# 2. 启动（单节点，测试够用）
cd C:\etcd
.\etcd.exe --name playmore-dev `
  --listen-client-urls http://0.0.0.0:2379 `
  --advertise-client-urls http://127.0.0.1:2379 `
  --listen-peer-urls http://0.0.0.0:2380 `
  --initial-advertise-peer-urls http://127.0.0.1:2380 `
  --initial-cluster "playmore-dev=http://127.0.0.1:2380"
```

**Linux 安装与启动**：
```bash
# 1. 下载
ETCD_VER=v3.5.17
curl -L https://github.com/etcd-io/etcd/releases/download/${ETCD_VER}/etcd-${ETCD_VER}-linux-amd64.tar.gz -o etcd.tar.gz
tar xzf etcd.tar.gz
cd etcd-${ETCD_VER}-linux-amd64

# 2. 启动
./etcd --name playmore-dev \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls http://127.0.0.1:2379
```

**Docker 启动（推荐）**：
```bash
docker run -d --name playmore-etcd \
  -p 2379:2379 -p 2380:2380 \
  quay.io/coreos/etcd:v3.5.17 \
  etcd \
  --name playmore-dev \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls http://127.0.0.1:2379 \
  --listen-peer-urls http://0.0.0.0:2380 \
  --initial-advertise-peer-urls http://127.0.0.1:2380 \
  --initial-cluster "playmore-dev=http://127.0.0.1:2380"
```

**验证**：
```bash
etcdctl endpoint health
# 期望输出: 127.0.0.1:2379 is healthy: successfully committed proposal: took = x.x ms
```

---

### 3.2 MongoDB（必须）

**作用**：存储游戏角色、世界数据、聊天记录、账号数据。

**配置要求**（对应工程 `application.conf`）：
- 连接串: `mongodb://localhost:27017`
- 无需认证（测试环境）
- 应用会自动创建以下数据库，**无需手动建库**：
  - `playmore_game`
  - `playmore_chat`
  - `playmore_account`

**Windows 安装与启动**：
```powershell
# 1. 下载 MSI 安装包: https://www.mongodb.com/try/download/community
#    选择 Windows x64, 版本 7.0+ (或 6.0+)
# 2. 安装时选择 "Complete"，勾选 "Install MongoDB as a Service"
# 3. 安装完成后自动以 Windows 服务启动

# 或手动启动：
mkdir C:\data\mongodb
"C:\Program Files\MongoDB\Server\7.0\bin\mongod.exe" --dbpath C:\data\mongodb --port 27017 --bind_ip 127.0.0.1
```

**Linux 安装与启动**：
```bash
# Ubuntu/Debian
wget -qO - https://www.mongodb.org/static/pgp/server-7.0.asc | sudo apt-key add -
echo "deb [ arch=amd64 ] https://repo.mongodb.org/apt/ubuntu jammy/mongodb-org/7.0 multiverse" | sudo tee /etc/apt/sources.list.d/mongodb-org-7.0.list
sudo apt-get update
sudo apt-get install -y mongodb-org
sudo systemctl start mongod

# 或直接运行：
mkdir -p /data/mongodb
mongod --dbpath /data/mongodb --port 27017 --bind_ip 127.0.0.1 --fork --logpath /var/log/mongod.log
```

**Docker 启动（推荐）**：
```bash
docker run -d --name playmore-mongodb \
  -p 27017:27017 \
  -v playmore-mongo-data:/data/db \
  mongo:7.0
```

**验证**：
```bash
mongosh --eval "db.runCommand({ping:1})"
# 期望输出: { ok: 1 }
```

---

### 3.3 Redis（必须）

**作用**：
- 账号服：Token 签发/校验、单设备互踢反向索引
- 网关：连接确认阶段 Token 校验
- 游戏服：begingame 阶段 Token 二次校验
- 聊天服：会话注册表 + 跨服推送

**配置要求**（对应工程 `application.conf`）：
- 连接串: `redis://127.0.0.1:6379`
- 无密码（测试环境）
- 最大连接池: 32（各服务配置）

**Windows 安装与启动**：
```powershell
# 方案 A: 使用 Memurai（Redis Windows 兼容版）或 tporadowski/redis
# 下载: https://github.com/tporadowski/redis/releases (Redis 5.0.14 for Windows)

# 方案 B（推荐）: 使用 Docker Desktop / WSL2
# 见下方 Docker 方式

# 方案 C: 使用 winget
winget install Redis.Redis
redis-server --port 6379 --bind 127.0.0.1
```

**Linux 安装与启动**：
```bash
# Ubuntu/Debian
sudo apt-get install -y redis-server
sudo systemctl start redis-server

# 或直接运行：
redis-server --port 6379 --bind 127.0.0.1 --daemonize yes
```

**Docker 启动（推荐）**：
```bash
docker run -d --name playmore-redis \
  -p 6379:6379 \
  redis:7-alpine
```

**验证**：
```bash
redis-cli ping
# 期望输出: PONG
```

---

### 3.4 Jaeger / OpenTelemetry Collector（可选）

**作用**：接收各服务的 OTLP gRPC 追踪数据。不启动 Jaeger 时服务正常运行，仅 Agent 侧导出失败产生 warn 日志。

**架构角色澄清**（SDK 单所有者原则，见 `doc/refactor/opentelemetry-tracing-unification-plan.md`）：

| 角色 | 归属 | 说明 |
|------|------|------|
| OTel SDK（TracerProvider / Sampler / Exporter） | **OTel Java Agent**（`-javaagent` 启动参数） | 唯一所有者，应用不内置 SDK |
| 自定义埋点（gRPC 拦截器 / EventBus / Handler / Timer） | 应用代码 | 只依赖 `opentelemetry-api`，经 `GlobalOpenTelemetry` 取 Tracer / Propagator |
| 追踪后端 | Jaeger（本节） | OTLP 4317 接收，16686 UI 查询 |

**服务启动方式**（挂 Agent 才有追踪；不挂则自定义埋点自动退化为 noop，日志无 trace_id 关联，业务无影响）：

```powershell
# Windows（PowerShell 示例）
$env:OTEL_SERVICE_NAME = "game"                     # account / chat / gateway-{id}
# OTLP over HTTP/protobuf（Agent 2.x 默认协议）→ 4318；若用 gRPC → 4317 且必须同时设
#   $env:OTEL_EXPORTER_OTLP_PROTOCOL = "grpc"（端口与协议必须配对，否则 Jaeger 拒收）
$env:OTEL_EXPORTER_OTLP_ENDPOINT = "http://127.0.0.1:4318"
# Jaeger 只收 traces（无 /v1/metrics、/v1/logs 端点），metrics/logs 必须显式关闭，
# 否则每分钟刷 "Failed to export logs ... HTTP 404" WARN
$env:OTEL_METRICS_EXPORTER = "none"
$env:OTEL_LOGS_EXPORTER = "none"
$env:OTEL_TRACES_SAMPLER = "parentbased_traceidratio"
$env:OTEL_TRACES_SAMPLER_ARG = "0.05"               # 有负载环境不要用 1.0

java -javaagent:C:\otel\opentelemetry-javaagent-2.14.0.jar `
  -jar game.jar
```

```bash
# Linux
export OTEL_SERVICE_NAME=game
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_METRICS_EXPORTER=none
export OTEL_LOGS_EXPORTER=none
export OTEL_TRACES_SAMPLER=parentbased_traceidratio
export OTEL_TRACES_SAMPLER_ARG=0.05

java -javaagent:/opt/otel/opentelemetry-javaagent-2.14.0.jar -jar game.jar
```

Agent 下载：https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases
（版本要求 ≥ 2.x；与应用 `opentelemetry-api 1.46` 自动协商，无需锁死同版本。）

> 旧的 `application.conf` 中 `tracing { enabled / exporter-endpoint / sample-ratio }` 块已废弃删除，
> 配置全部迁移到上方的标准 `OTEL_*` 环境变量。

**Span 预算治理**（应用侧降噪，无需 Agent 配置）：
- EventBus 内部事件默认 **propagate-only**（只传播链路不逐事件建 Span）；排障时可在
  `application.conf` 设 `observability.tracing-policy.eventbus-span-mode = "all"` 临时开启。
- 定时器按 `TimerDefine.TraceMode` 逐任务声明：备份 / 熔断广播 / 热更对账等低频关键任务建
  root Span；世界 tick / 玩家存档 / 微批 flush 等高频任务仅指标观测（无 Span）。

**Docker 启动（Jaeger）**：
```bash
docker run -d --name playmore-jaeger \
  -p 4317:4317 \
  -p 4318:4318 \
  -p 16686:16686 \
  jaegertracing/all-in-one:1.57
```

**验证**：
- 服务启动日志出现 `OpenTelemetry 状态: sdkInstalled=true`（Agent 已加载）
- 浏览器打开 `http://localhost:16686`，选择服务名后能检索到 `RpcGameService/cast`、
  `Handler/XxxHandler` 等 Span 即链路通

**如果不想装**：不挂 `-javaagent` 启动即可完全跳过（无需改任何配置）。

---

## 四、端口占用汇总

确保以下端口未被占用：

| 端口 | 中间件 | 协议 |
|------|--------|------|
| 2379 | etcd | HTTP (client API) |
| 2380 | etcd | HTTP (peer) |
| 27017 | MongoDB | TCP |
| 6379 | Redis | TCP |
| 4317 | Jaeger OTLP gRPC（可选） | gRPC |
| 4318 | Jaeger OTLP HTTP/protobuf（可选，Agent 2.x 默认协议） | HTTP |
| 16686 | Jaeger UI (可选) | HTTP |

---

## 五、一键 Docker Compose（推荐）

将以下内容保存为 `docker-compose.yml`，执行 `docker compose up -d` 即可一次性启动所有必须中间件：

```yaml
version: "3.8"

services:
  etcd:
    image: quay.io/coreos/etcd:v3.5.17
    container_name: playmore-etcd
    ports:
      - "2379:2379"
      - "2380:2380"
    command:
      - etcd
      - --name=playmore-dev
      - --listen-client-urls=http://0.0.0.0:2379
      - --advertise-client-urls=http://127.0.0.1:2379
      - --listen-peer-urls=http://0.0.0.0:2380
      - --initial-advertise-peer-urls=http://127.0.0.1:2380
      - --initial-cluster=playmore-dev=http://127.0.0.1:2380
    healthcheck:
      test: ["CMD", "etcdctl", "endpoint", "health"]
      interval: 5s
      timeout: 3s
      retries: 5

  mongodb:
    image: mongo:7.0
    container_name: playmore-mongodb
    ports:
      - "27017:27017"
    volumes:
      - playmore-mongo-data:/data/db
    healthcheck:
      test: ["CMD", "mongosh", "--eval", "db.runCommand({ping:1})"]
      interval: 5s
      timeout: 3s
      retries: 5

  redis:
    image: redis:7-alpine
    container_name: playmore-redis
    ports:
      - "6379:6379"
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5

  # 可选：分布式追踪（不需要可注释掉）
  jaeger:
    image: jaegertracing/all-in-one:1.57
    container_name: playmore-jaeger
    ports:
      - "4317:4317"
      - "16686:16686"

volumes:
  playmore-mongo-data:
```

**启动**：
```bash
docker compose up -d
```

**验证全部就绪**：
```bash
docker compose ps
# 所有服务 STATUS 应为 healthy (jaeger 无 healthcheck 但 running 即可)
```

**停止**：
```bash
docker compose down
# 如需清除数据：docker compose down -v
```

---

## 六、启动顺序

中间件之间的启动顺序无严格依赖，但建议在工程服务启动前确保以下全部就绪：

```
1. etcd       ← 服务发现基础
2. MongoDB    ← 数据层
3. Redis      ← 缓存层
4. Jaeger     ← 可选，最后启动即可
```

---

## 七、测试环境硬件最低要求

| 资源 | 最低配置 |
|------|----------|
| CPU | 2 核 |
| 内存 | 4 GB |
| 磁盘 | 10 GB 可用 |
| 操作系统 | Windows 10+ / Ubuntu 22.04+ / 任何支持 Docker 的系统 |

---

## 八、常见问题

| 问题 | 解决方案 |
|------|----------|
| etcd 启动报端口占用 | `netstat -ano | findstr 2379` 找到占用进程并关闭 |
| MongoDB 连接超时 | 确认 `--bind_ip` 包含 `127.0.0.1`，防火墙放行 27017 |
| Redis 连接被拒 | 确认无 `requirepass` 配置，或连接串加上密码 |
| Docker 端口冲突 | 修改 `docker-compose.yml` 中宿主机端口映射 |
| 工程启动报 etcd 连接失败 | 确认 etcd 已启动且 `transport.conf` 中 endpoints 地址正确 |

### 8.1 分布式追踪故障表

| 现象 | 根因 | 解决方案 |
|------|------|----------|
| 日志里 trace_id 为空 | 未挂 OTel Java Agent（SDK 未安装，自定义埋点退化为 noop） | 正常降级行为；需要追踪则按 §3.4 挂 `-javaagent` 启动 |
| 启动日志 `sdkInstalled=false` | 同上（或 `OTEL_SDK_DISABLED=true`） | 检查启动命令是否带 `-javaagent` |
| Jaeger 里搜不到服务 | ① 未挂 Agent；② `OTEL_EXPORTER_OTLP_ENDPOINT` 指错；③ Jaeger 未启动 | 逐项检查；Agent 未加载时任何 OTel 环境变量都不会生效 |
| 采样率为 1.0 仍看不到 Span | 该 Span 属于降噪策略范围（EventBus propagate-only / Timer METRICS_ONLY） | EventBus 临时开 `observability.tracing-policy.eventbus-span-mode="all"`；Timer 核对 `TimerDefine.TraceMode` |
| Jaeger 里链路树断裂（服务间断链） | 跨端版本不一致：对端进程未升级（只发旧 `x-trace-id` header，无 traceparent） | 升级对端进程；兼容期旧 header 兜底生效但会记 `tracing.legacy.header.fallback` 指标 |
| 每秒 Span 量异常大 | 采样率配置过高，或临时开启了 `eventbus-span-mode=all` 忘记关闭 | 调低 `OTEL_TRACES_SAMPLER_ARG`（0.01~0.05）；关闭 all 模式 |
| OTel 版本冲突类 NoClassDefFound | classpath 上混入了 `opentelemetry-sdk` / `opentelemetry-exporter-otlp` 等实现包 | 应用只允许依赖 `opentelemetry-api`，删除多余实现依赖（transport/pom.xml 已上锁） |
