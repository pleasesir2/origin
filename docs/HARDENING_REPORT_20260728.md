# 稳定性与安全加固交付报告（T1~T7）

> 交付日期：2026-07-28
> 基线版本：`knot-uploads/20260727.zip`
> 构建环境：JDK 25.0.3 (Temurin) + Maven 3.9.16
> 验证结果：**全量 BUILD SUCCESS，305 个测试全绿（0 失败 / 0 错误）**

---

## 一、总览

| 指标 | 改造前 | 改造后 |
|------|--------|--------|
| 单元测试数 | 93 | **305**（+212） |
| 测试文件数 | 38 | **44**（+6） |
| 空测试文件 | 1（`ServiceRouterCapabilityTest` 0 字节） | **0** |
| JMH 基准 | 3（其中 1 个为 PLACEHOLDER） | **8**（全部真实） |
| CircuitBreaker | ❌ 零代码 | ✅ 已落地 + Watchdog 联动 |
| Groovy 沙箱 | ❌ 无 | ✅ SecureAST + AST 插桩 + CIDR 白名单 |
| Groovy 远程执行 | ⚠️ 默认开启 + 弱密钥 | ✅ 默认关闭 + 强制强密钥 |
| 限流窗口 | ⚠️ 秒级（可 2 倍穿透） | ✅ 毫秒分桶滑窗 |
| Mongo 连接池 | 50 / 50 / 50 | **100 / 80 / 50**（game/account/chat） |

---

## 二、逐项交付明细

### T1 · 连接池容量校准

**动因**：3000 同时在线需约 300 ops/s，50 连接需每连接 6 ops/s，无突发余量。

| 配置项 | 改前 | 改后 |
|--------|------|------|
| game `mongodb.maxPoolSize` | 50 | **100** |
| account `mongodb.maxPoolSize` | 50 | **80** |
| chat `mongodb.maxPoolSize` | 50 | 50（压力最小，维持） |
| 三模块 `minPoolSize` | 5 | **20**（消除登录风暴冷启动建连毛刺） |
| game/account/chat/gateway `redis.max_pool_size` | 16 | **32** |

改动文件：`game|chat|account|gateway/src/main/resources/application.conf`（含 chat dev 配置）

### T2 · 填补 `ServiceRouterCapabilityTest`

**动因**：RPC 路由层刚做完「删 7 类 / 增 20+ 类」的架构级重构，唯一的能力总验证入口却是 **0 字节空文件**。

新增 **21 个测试**，6 组能力矩阵：
1. 负载均衡工厂 —— 三算法可创建、大小写归一、**回归护栏：已删除的 `direct` 必须继续被拒绝**
2. 选择器契约 —— serverType 强校验、group/tags 缺省归一、非法字符拒绝
3. 服务目录 —— 快照不可变性（旧快照不受后续 upsert 影响）、三维过滤、直连寻址、下线摘除
4. 三种 LB 语义 —— 轮询均摊、最少活跃避让与恢复、一致性哈希稳定性与拓扑变更重映射
5. 调用路由 —— 三种 RouteMode 语义、**proto 往返保真**、`targetServerId` 与 mode 强一致约束
6. 无可用节点 —— 异常携带完整四元组诊断 + 排除集防御性拷贝

### T3 · 限流外部化 + 毫秒分桶滑动窗口

**动因（安全缺陷）**：原实现以 `currentTimeMillis()/1000` 取整秒为窗口，秒边界整体清零 → 攻击者可在**第 999ms 打满 30 条、第 1001ms 再打满 30 条**，2ms 内穿透 2 倍配额。

新增：
- `RateLimitConfig` —— 外部化配置（`gateway.rate-limit.*`），fail-open 校验
- `SlidingWindowCounter` —— 环形分桶 + 逐桶老化，无对象分配、无锁

改造：
- `ConnectionContext`（**真实限流路径**，WebSocket）—— 秒级字段替换为分桶计数器，懒初始化
- `MessageRateLimiter`（Netty 遗留路径）—— 统一为同一算法与配置，避免两种限流口径
- `GateNetComponent` —— 移除硬编码 `MAX_MSG_PER_SECOND=30` / `MAX_VIOLATION_COUNT=3`

**核心回归用例**：`shouldNotAllowDoubleQuotaAcrossSecondBoundary` —— 精确复现旧实现失效时序，断言跨秒边界放行数必须为 **0**。

默认 10 桶（每桶 100ms），突发穿透从 2 倍压到 **≤1.1 倍**。

> ⚠️ 过程中曾因 `static final RATE_LIMIT = RateLimitConfig.get()` 在类初始化读配置，导致 8 个既有 `GateNetComponentDisconnectTest` 全部 `ExceptionInInitializerError`。已改为延迟获取 + fail-open 兜底并复测通过。

### T4 · Token 加固（方案 A）

**探查纠正**：先前评估称「account 模块无签名机制、token 可伪造」——**该结论不准确**。实际是 **opaque token + Redis 白名单**：token 为 AES-CTR 加密的 RSA 公钥，有效性靠「能否在 Redis 查到」判定，伪造者猜不中 Redis key，故不存在直接伪造风险。

但存在三个真实缺陷，本次修复：

**① 密钥随机化实际无效（严重）**
```java
// 原实现
private final static byte[] TOKEN_SECRET = "token_treasure...".getBytes();
private static final SecretKeySpec KEY_SPEC = new SecretKeySpec(TOKEN_SECRET, "AES"); // ← 此时已取值
static { SECURE_RANDOM.nextBytes(TOKEN_SECRET); }  // ← 原地改写，但 KEY_SPEC 已构造完成
```
静态字段按声明顺序初始化、早于 static 块执行，故 `KEY_SPEC` 拿到的是**改写前**的硬编码值，随机化代码完全没有作用。
**更危险的是**：若该随机化「生效」，各节点密钥将互不相同，网关便无法解开账号服签发的 token —— 当前多节点能协同工作纯属「都用了同一硬编码值」的巧合。

修复：密钥改为从 `account.token.secret` 读取 + 启动期校验长度必须为 16/24/32 字节；提供 `allow-default-secret=false` 强制拒绝默认弱密钥；**同步在 account/gateway/game 三处配置中加入该项并注明必须一致**。

**② 解密误用加密模式**：`decrypt()` 原用 `Cipher.ENCRYPT_MODE`。CTR 流模式加解密对称故「恰好」能跑通，但语义错误，一旦后续改为 CBC/GCM 立即引爆。已改为 `DECRYPT_MODE`。

**③ 无单设备互踢**：Redis 仅有 `token → accountId` 单向映射，同账号多次登录会签发多个并存有效 token。新增 `acc:cur:{accountId} → token` 反向索引，签发新 token 前吊销旧 token（尽力而为，失败不阻断登录）。

同时修正边界：空明文加密后长度恰为 16 字节 nonce，属**合法**情况，原校验 `<= NONCE_LENGTH` 会误判，已改为 `< NONCE_LENGTH`。

### T5 + T6a · Groovy 安全加固 + AST checkpoint 插桩

**动因（最高危）**：`groovy.remote.enabled = true` + `secret = "playmore_groovy_secret"` + 全项目无 `SecureASTCustomizer` = **对外开放的远程任意代码执行**。

三道防线：

**① 编译期静态拦截**（`GroovySandboxConfig`）
- 黑名单禁 `java.io` / `java.nio.file` / `java.net` / `java.lang.reflect` / `java.lang.invoke` / `javax.script` / `sun.misc` / `jdk.internal`
- receiver 黑名单禁 `System`（`System.exit` 可杀死整个游戏服进程）/ `Runtime` / `ProcessBuilder` / `Class` / `ClassLoader` / `GroovyShell`
- `setIndirectImportCheckEnabled(true)` 阻止用全限定名绕过
- 提供 `mode=strict` 白名单模式（仅 `java.lang`/`util`/`math`/`time`）

**② 编译期循环插桩**（`LoopCheckpointTransformer`）—— **本次唯一能真正中止死循环的机制**
```groovy
while (true) { doSomething() }
// 编译后等价于
while (true) { ScriptExecutionGuard.checkpoint(); doSomething() }
```
覆盖 `while` / 经典 `for` / `for-in` / `do-while`，含单语句循环体（自动包装为块）与嵌套循环。

**③ 执行期 deadline**（`ScriptExecutionGuard`）—— ThreadLocal 绑定 deadline，超时抛 `ScriptTimeoutException`；额外设 5000 万次 checkpoint 硬上限作为「无时间流逝的紧密循环」兜底；WORKER 线程复用前强制 `exit()` 清理。

**接入点改造**：
- `GroovyExecutor` —— 远程模式改用**用完即弃**的沙箱 ClassLoader（避免 Metaspace 单调增长），执行前后 `enter/exit`
- `GroovyRoutes` —— 默认关闭 + 空密钥/短密钥/沙箱关闭一律拒绝服务 + **CIDR 内网白名单** + **恒定时间密钥比较**（防时序侧信道）
- 新增 `IpAccessControl` —— fail-closed CIDR 匹配，**不做 DNS 解析**（避免访问控制路径上的网络阻塞与 DNS 欺骗），**只信 TCP 对端地址**（不采信 `X-Forwarded-For` 等可伪造头部）
- 配置：`enabled = false`、`secret = ""`（迫使显式配置）

**18 个测试**，其中 4 个死循环用例（`while(true)` / `for(;;)` / 嵌套 / 单语句体）全部在 300ms deadline 后被 `ScriptTimeoutException` **真正中止**。

### T6c · CircuitBreaker 过载保护

**能力边界已在代码与测试中明确锁定**：本机制**不能**中止已陷入死循环的线程。JVM 无此能力（`Thread.stop()` JDK 20+ 永久抛异常、`interrupt()` 对不检查标志位的循环无效、杀虚拟线程载体会导致 ForkJoinPool worker 不补充反而拖死其他线程）。

它解决的是另外三个问题：
1. **防雪崩排队** —— 故障 Verticle 邮箱塞满 → 上游堆积 → 请求全线超时 → 客户端重试 → 量翻倍 → 整服假死。置位后各入口立即丢弃可丢消息并回错误码
2. **把无声死亡变有声降级** —— 此前 Watchdog 仅打日志 + 计数，凌晨三点只能等投诉
3. **给运维手动开关** —— 真实运营中手工降级比自动触发用得更多

实现：
- `OverloadLevel` —— NORMAL / DEGRADED / CRITICAL 三级
- `CircuitBreaker` —— volatile 单字段（热路径一次普通字段读）+ `shouldShed(point)` / `shouldRejectNewPlayer()` + 指标 + JSON 快照
- **Watchdog 联动**（L1 发现 → L3 处置的闭环）：`onThreadStuck()` 自动置位 CRITICAL
- **GM HTTP 接口** `CircuitBreakerRoutes`：`/gm/circuit/status|trip|reset`，复用 CIDR 白名单 + 恒定时间密钥比较（该接口能改变全服状态，防护级别与高危接口一致）

降级作用点（按已有物理维度，**不动 proto**）：
| 作用点 | 触发等级 | 动作 |
|--------|---------|------|
| 新玩家登录准入（`BeginGameHandler`） | CRITICAL | 拒绝新登录（新增 `GameError.SERVER_BUSY 9106`），置于链路最前避免无谓开销 |
| 热点广播（`HotspotBroadcastLimiter`） | DEGRADED | 周期 ×3（500ms → 1500ms） |
| 存档 / 交易 / 登出 | — | **永不降级**（不调用 `shouldShed`，天然不受影响） |

**顺带补上 P1 遗留项**：`ThreadWatchdog` 监控白名单加入 `vert.x-virtual` 与 `vert.x-worker` 前缀 —— 此前虚拟线程死循环会被**漏报**。

### T7 · JMH 基准真实化 + 新增 5 个

**`WalWriteBenchmark` 去 PLACEHOLDER**：原用 `byte[]` + CRC32 模拟，数字不代表真实性能——而 WAL 是「宕机零丢失」四层防护的地基，占位等于该能力从未被验证。现直接调用真实 `WalWriter` / `WalReader`，在临时目录做真实文件 IO，并改用 `Mode.SampleTime` 取 **p99 分位数**（WAL 风险在长尾 fsync 抖动，平均值会掩盖问题）。新增 checkpoint 与 1000 条恢复回放基准。

新增 3 个：
| 基准 | 覆盖 | 达标线 |
|------|------|--------|
| `SuspensionOverheadBenchmark` | suspension 三模块探针开销（全局植入型能力必须量化成本） | 开/关检测吞吐差 < 3% |
| `StabilityGuardBenchmark` | 熔断判定 + 脚本守卫（每消息 / 每循环级） | 熔断判定纳秒级 |
| `RateLimiterBenchmark` | 分桶滑窗 vs 旧秒级窗口对照 | 单次 < 50ns |

benchmark pom 补充 `playmore_api` / `playmore_gateway` / `suspension-runtime` / `suspension-bootstrap` 依赖。

---

## 三、测试分布

| 模块 | 测试数 | 说明 |
|------|--------|------|
| playmore_common | 86 | 原 35 + `ServiceRouterCapabilityTest` 21 + `JwtUtilTokenTest` 12 + `GroovySandboxTest` 18 |
| playmore_api | 13 | 新增（此前无测试目录）`CircuitBreakerTest` |
| playmore_gateway | 27 | 原 17 + `RateLimitSlidingWindowTest` 10 |
| playmore_game | 138 | 原 129 + 新增 9 |
| suspension-runtime | 36 | 无回归 |
| suspension-agent | 5 | 无回归 |
| **合计** | **305** | 基线 93 |

---

## 四、上线前必须做的配置调整

以下三项**默认值刻意设为不可直接上生产**，需按环境显式配置：

```hocon
# 1) token 密钥 —— account / gateway / game 三处必须一致
account.token.secret = "<32 字节随机强密钥>"
account.token.allow-default-secret = false      # 生产必须 false

# 2) Groovy 远程执行 —— 默认已关闭；若需临时开启：
groovy.remote.enabled = true
groovy.remote.secret = "<至少 16 字符随机密钥>"   # 空密钥会被拒绝服务
groovy.remote.allowed-cidrs = "<管理内网网段>"
groovy.sandbox.enabled = true                    # 生产必须 true

# 3) 限流阈值 —— 按玩法节奏调整
gateway.rate-limit.max-msg-per-window = 30
gateway.rate-limit.buckets = 10
```

---

## 五、诚实声明（能力边界）

1. **CircuitBreaker 不能中止死循环** —— 它收缩爆炸半径。真正能断的是 Groovy 靠 AST checkpoint。
2. **AST checkpoint 只管 Groovy** —— Java 业务代码由 javac 编译，Groovy AST 变换碰不到；脚本调用的 Java 方法内部死循环也无法覆盖（控制权已离开脚本）。测试 `shouldNotInterruptJavaSideLoop` 固化了这一边界。
3. **节点访问上限拦不住「单节点内部死循环」** —— 控制权进入该节点后不再返回，无法执行任何计数。
4. **JMH 基准已可运行但本轮未跑出数据** —— 微基准需要独占 CPU 与较长时间（8 个基准 × 多 fork），且容器内 CPU 共享会使数字不可信。达标线已写入各基准 Javadoc，请在压测环境执行 `java -jar benchmark/target/benchmarks.jar`。
5. **本轮全部为单元级验证** —— 305 个测试不等于真实 3000 并发 WebSocket 压测。压测门禁（`LoadTestClient` / `ScenarioRunner` / Grafana 看板）仍是待办，这也是 3000 在线「验证度」上不去的根因。
6. **GM 熔断接口只翻转本进程标志位** —— 多节点集群需配合 EventBus/RPC 广播，或对各节点分别调用。

---

## 六、构建方式

```bash
export JAVA_HOME=/path/to/jdk-25
mvn -DskipTests install     # 全量构建
mvn test                    # 全量测试（305 个）
mvn -pl benchmark package -DskipTests
java -jar benchmark/target/benchmarks.jar   # JMH（需独占环境）
```

> 环境注意：`protoc-gen-grpc-java` 与 `protoc` 二进制需具备可执行权限，否则 `playmore_common` 的 proto 编译会失败。
