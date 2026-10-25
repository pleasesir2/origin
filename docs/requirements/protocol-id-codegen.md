# 需求文档：端到端 Proto 生成顺带分配协议 ID（cmdId）

> 状态：✅ 已实施（见 `REFACTOR_LOG.md` 索引 41 / 时间线 76）
> 定位：需求/设计文档（非改造日志）
> 日常用法：见 [`docs/protocol-id-usage.md`](../protocol-id-usage.md)
>
> 实施与本文的差异（均为落地时发现的必要修正）：
>
> - §2 的 handler 数量按落地时的实际标注校正；
>   账本里有号但没有 handler 的协议，生成器按设计打 warn。
> - §4 假定 codegen 目录只被 `generate.bat` 的裸 `javac` 编译，但它同时也在 `playmore_game`
>   模块内被 Maven 编译。故 snakeyaml 除了进 `generate.bat` 的 classpath，还要以
>   `provided` 作用域进 `game/pom.xml`（不进 fat jar）。
> - §3.5 第 4 步的"javaType 未变"降级为 warn 并刷新账本：javaType 只是 Java 绑定，
>   不属于线上契约，改 `java_package` 不该被判成撞号级错误。kind 变化与配对 Rs 改指仍 fail。
> - 产物比对忽略换行风格：仓库 `core.autocrlf=true`，逐字节比对会让每次运行都全量重写、
>   并让 `--check` 永远失败。

---

## 1. 背景与需求

目标：**业务作者在 proto 里新增一对 Rq/Rs（或一条 Ntf），跑一次 `generate.bat` 就自动拿到稳定的
协议 ID（cmdId）与可编译的常量**，不必再人肉去某个 `*Cmd.java` 里挑"下一个没被占用的号"。

现状痛点：

- 协议 ID 是**纯手工**维护的 int 常量，例如 `LoginCmd`、`ChatCmd`。新增协议要人肉找空号、人肉保证 RQ 奇数 /
  RS = RQ+1 的约定。
- proto 与 cmdId 之间**没有机器可读的绑定**。`login.proto:22` 写着 `// ==== begingame（1101 / 1102）====`，
  但那只是注释，改了 `LoginCmd` 不会有任何东西提醒你注释已经过期。
- 撞号只有**运行期**才发现：`GameRpcDispatcherComponent` 扫描 `@CmdHandler` 时对重复 `rqCmd`
  仅打一行"已覆盖"日志，生成期/编译期完全无感。
- 散落的魔法数：个别协议号写在业务类的私有常量里，游离在所有编号段之外。
- `generate.bat` 已经是完整的端到端流水线（rpc → proto → protoc → Vert.x stub），
  唯独**不参与协议 ID 这一环**。

明确排除（非目标）：

- 不改网关帧格式、不改 `RpcRequest.cmd_id` 语义、不改 `RpcCmdRouter` 的路由逻辑。
- 不引入 protobuf 自定义 option（`extend google.protobuf.MessageOptions`）——那需要
  Descriptor / ExtensionRegistry 改造，收益不抵成本。
- 不引入 Buf，也不为客户端协议再造一套 DSL；沿用"手写 client proto"的现状。
- 不改 `EventBusForwardCmd.EVENT_BUS_FORWARD_RQ` 的前置钩子语义（各服务 RpcCmdRouter 的
  `EventBusForwardHook`，仍不强制 `@CmdHandler`）。
- **已纳管**：框架控制面（groovy / circuit / eventbus_forward / transport）亦走 proto + 生成器；
  见 `framework_cmd.proto` / `EventBusForwardRq`，catalog 标 `audience=internal`。

## 2. 现状分析（关键事实）

- **RQ/RS 的命名已经天然自洽**，可直接用后缀推导常量名，零改名：

  | proto message | 现有常量 | 推导结果 |
  |---|---|---|
  | `playmore.login.BeginGameRq` | `LoginCmd.BEGIN_GAME_RQ = 1101` | ✅ 一致 |
  | `playmore.login.RoleLoginRq` | `LoginCmd.ROLE_LOGIN_RQ = 1103` | ✅ 一致 |
  | `playmore.chat.client.ChatSendRq` | `ChatCmd.CHAT_SEND_RQ` | ✅ 一致 |

  `login.proto` 与 `LoginCmd`、`chat_client.proto` 与 `ChatCmd`，**逐条对得上**。

- **推送协议的命名要对齐**：常量名由 message 后缀推导。`Ntf` 推导为 `_NTF`，不要再手写 `PUSH_` 前缀。
  内嵌 message 不是独立协议，白名单必须支持**按 message 名精确 include**，否则会白白吃掉号。

- **请求段和推送段必须分开游标**。若请求号一路 `+2` 自增进入推送区间，会和已有推送号撞车。
  聊天请求在 6001 起，推送单独放在 6301~6400（`chat_ntf`）。

- **codegen 是"裸编译"的**：`generate.bat:178` 用 `javac -cp "!PROTOBUF_JAR!"` 单独编译
  `game/src/main/java/org/playmore/game/codegen/` 下的 9 个文件，classpath 只有
  `protobuf-java-3.25.5.jar` 一个 jar；全仓 `pom.xml` **没有** snakeyaml / jackson 依赖。
  → 生成器要读 YAML，必须先把 jar 拉进这条 classpath（`generate.bat:158-166` 已有
  `mvn dependency:get` 按需下载的成熟先例）。

- **`@CmdHandler` 目前是纯人工绑定**：全仓 9 个 handler 标注，其中 6 个引用纳管段常量
  （Login/Chat），3 个引用未纳管的框架常量（`TransportCmd` ×2、`CircuitCmd` ×1，均为
  `rsCmd = 0`）。没有任何机制保证"handler 引用的 rsCmd 真的是这个 rqCmd 的配对"。

## 3. 方案设计

### 3.1 总体流程

```mermaid
flowchart LR
  subgraph inputs [输入]
    Proto["白名单 proto<br/>(含 include 过滤)"]
    SegCfg[protocol-segments.yml]
    Registry[protocol-id-registry.yml]
    Handlers["@CmdHandler 源码"]
  end

  subgraph gen ["generate.bat 新增 Step 4/9"]
    Scan[扫描顶层 message]
    Alloc[比对 registry + 自增分配]
    Check[校验 含 handler 一致性]
    Emit[写出产物]
  end

  subgraph outputs [产物]
    RegOut[更新后的 registry]
    CmdJava["*Cmd.java 常量类"]
    Msgs["ProtocolMessages<br/>cmdId → Parser"]
    Catalog[protocol-catalog.json]
  end

  Proto --> Scan
  SegCfg --> Alloc
  Registry --> Alloc
  Scan --> Alloc
  Alloc --> Check
  Handlers --> Check
  Check --> Emit
  Emit --> RegOut
  Emit --> CmdJava
  Emit --> Msgs
  Emit --> Catalog
```

**核心取舍**：proto 保持手写不动，ID 账本单独放一个可提交的 registry（lockfile 语义）。
自增只发生在"registry 里查不到这条 message"时，因此**已分配的号永不漂移**。

### 3.2 命名与编号规则

**kind 识别（按 message 名后缀）**

| 后缀 | kind | 说明 |
|---|---|---|
| `Rq` | request | 占一个奇数号 |
| `Rs` | response | 不占游标，固定 = 配对 RQ + 1 |
| `Ntf` / `Sync` | notify（服务器 → 客户端单向推送） | 在 ntf 区间内仅分配偶数号（游标落奇数即弃号跳过，逐 2 追加） |

其余后缀的 message 一律忽略（不是协议消息）。

**常量名推导**：`SCREAMING_SNAKE(stem + 后缀)`，其中 stem 去掉前导 `Pb`。

- `BeginGameRq` → `BEGIN_GAME_RQ`（与现状一致）
- `ChatMsgNtf` → `CHAT_MSG_NTF`
- `BatchChatMsgNtf` → `BATCH_CHAT_MSG_NTF`

**RQ/RS 配对**：去掉后缀后 stem 相同即成对。proto 里只有 `Rq` 没有 `Rs` 时，
必须在 segments 配置里显式声明 `noReply`，否则**生成失败**——避免"漏写 Rs"被静默放过。

**编号分配**

- RQ：`cmdId = nextRq`（保证为奇数），随后 `nextRq += 2`；同时把配对 RS 落为 `cmdId + 1`。
- NTF：`cmdId = nextNtf`（保证为偶数），随后 `nextNtf += 2`。存量奇数号一次性迁移：
  旧号打墓碑（`message` 加 `#odd-discarded` 后缀，号不回收），message 重新拿偶数号。
- `0` 保留给"无回包"（`@CmdHandler(rsCmd = 0)`），任何 message 都不得分到 0。
- 越出区间上界 → 生成失败并提示扩段，**不静默溢出到相邻区间**。

### 3.3 段配置（人工维护，低频改）

新建 `codegen/protocol-segments.yml`（**仓库根的 `codegen/` 目录，不放
`src/main/resources`**——这是构建期配置，不该被打进 jar 跟着上线）：

```yaml
version: 1

# 纳管段：参与扫描、自增分配与 Java 常量生成
segments:
  login:
    cmdClass: org.playmore.common.login.LoginCmd
    doc: |
      登录流程命令 ID 常量（cmdId）。
      历史兼容：网关 VertxWebSocketServer.getBeginGameRsCmd() 返回 BEGIN_GAME_RS（1102），
      回包时网关据此把 roleId 绑定到连接。
    rqRange: [1101, 1200]
    protoFiles:
      - path: common/src/main/proto/login.proto

  chat:
    cmdClass: org.playmore.common.chat.ChatCmd
    audience: client
    doc: 聊天命令 ID 常量（cmdId）。Rq/Rs 段 6001 起。
    rqRange: [6001]
    protoFiles:
      - path: common/src/main/proto/chat_client.proto
        include: [ChatSendRq, ChatSendRs]

  chat_ntf:
    cmdClass: org.playmore.common.chat.ChatNtfCmd
    audience: client
    doc: 聊天 → 客户端推送命令 ID 常量（cmdId）。
    ntfRange: [6301, 6400]
    protoFiles:
      - path: common/src/main/proto/chat_client.proto
        include: [ChatMsgNtf, BatchChatMsgNtf, ChatHintNtf, ChatMuteNtf]

  # 框架控制面（audience=internal；旧号 seed，零漂移）
  groovy:
    cmdClass: org.playmore.common.groovy.GroovyCmd
    audience: internal
    rqRange: [9001, 9100]
    protoFiles:
      - path: common/src/main/proto/framework_cmd.proto
        include: [GroovyExecuteRq, GroovyExecuteRs]
  circuit:
    cmdClass: org.playmore.common.circuit.CircuitCmd
    audience: internal
    rqRange: [9101, 9200]
    noReply: [playmore.framework.CircuitStateSyncRq]
    protoFiles:
      - path: common/src/main/proto/framework_cmd.proto
        include: [CircuitStateSyncRq]
  eventbus_forward:
    cmdClass: org.playmore.common.transport.EventBusForwardCmd
    audience: internal
    rqRange: [9201, 9300]
    noReply: [playmore.internal.EventBusForwardRq]
    protoFiles:
      - path: common/src/main/proto/internal.proto
        include: [EventBusForwardRq]
  transport:
    cmdClass: org.playmore.common.transport.TransportCmd
    audience: internal
    rqRange: [9301, 9400]
    noReply: [playmore.framework.ClientClosingRq, playmore.framework.GatewayOfflineRq]
    protoFiles:
      - path: common/src/main/proto/framework_cmd.proto
        include: [ClientClosingRq, GatewayOfflineRq]

# 保留段：当前为空；篱笆由后方 segments 起点承担（仍支持登记未纳管区间）
reserved: {}
```

要点：

- **一个 segment = 一个 Java 常量类 = 一个连续区间 = 一个游标**。推送单独成段，
  从根上消除请求号撞上推送号。
- `protoFiles[].include` 缺省表示"该文件所有后缀命中的顶层 message"；显式给出则只取列出的。
- `audience: client|internal`（缺省 `client`）写入 `protocol-catalog.json`；客户端按 `audience=client` 过滤。
- 框架段已升为纳管 segments（旧 cmdId seed）；`reserved` 可继续登记尚未纳管的占用区间。
- `doc` 会原样写进生成类的 Javadoc，保住现有 `LoginCmd` 里那段网关兼容说明。

### 3.4 Registry（机器写、人 review）

新建 `codegen/protocol-id-registry.yml`：

```yaml
# ⚠️ 自动生成 — 请勿手改 cmdId；新增协议由 ProtocolIdCodeGenerator 分配
version: 1
segments:
  login:
    nextRq: 1105
    entries:
      - message: playmore.login.BeginGameRq
        cmdId: 1101
        kind: rq
        constant: BEGIN_GAME_RQ
        javaType: org.playmore.common.login.proto.BeginGameRq
        pair: playmore.login.BeginGameRs
      - message: playmore.login.BeginGameRs
        cmdId: 1102
        kind: rs
        constant: BEGIN_GAME_RS
        javaType: org.playmore.common.login.proto.BeginGameRs
        pair: playmore.login.BeginGameRq
      # ... RoleLogin 1103 / 1104
  chat_ntf:
    nextNtf: 6310
    entries:
      - message: playmore.chat.client.ChatMsgNtf
        cmdId: 6306
        kind: ntf
        constant: CHAT_MSG_NTF
        javaType: org.playmore.common.chat.client.proto.ChatMsgNtf
```

**稳定性不变量**

1. 同一 `message`（proto package + message 名）一旦写入，`cmdId` **禁止变更**。
2. message 从 proto 里删除 → 条目标记 `tombstone: true`，cmdId **不回收**（堑位，防止客户端
   旧包撞号）。生成 Java 时**不再输出该常量**（而不是保留），让残留引用在编译期立刻暴露；
   同时在类尾输出 `// reserved: 6009 (playmore.chat.client.ChatSubscribeRq, removed)` 注释存档。
3. 重命名 message = 删旧 + 新增，默认拿新号。确需保号必须走显式入口
   `ProtocolIdCodeGenerator --rename <old>=<new>`，禁止静默重绑。
4. 条目按 `cmdId` 升序排列，保证 diff 稳定、便于 review。

**格式与解析**：读取用 snakeyaml（`org.yaml:snakeyaml:2.3`，按 `generate.bat` 现有
`mvn dependency:get` 套路按需下载并加进 codegen classpath）；**写回用自研的确定性 emitter**
而不是 `Yaml.dump`——保证字段顺序、缩进、注释头稳定，避免 lockfile 产生噪声 diff。

### 3.5 生成器

新建 `game/src/main/java/org/playmore/game/codegen/ProtocolIdCodeGenerator.java`，
入口 `main(String projectRoot, [--rename old=new] [--check])`。

流水线：

1. **Load** — 读 segments + registry；校验 segments 自身合法性（区间不重叠、含 reserved）。
2. **Parse proto** — 轻量文本扫描白名单文件，取 `package`、`option java_package`、
   `option java_outer_classname`、`option java_multiple_files`，以及**顶层** `message` 名
   （嵌套 message 不参与）。与现有 `RpcDslParser` 同风格，不引 protobuf AST。
3. **Discover** — 按 §3.2 后缀规则筛出协议消息，按 include 过滤，做 RQ/RS 配对。
4. **Diff & Allocate** — registry 命中则沿用 cmdId（并校验 kind / 配对 / javaType 未变）；
   未命中则自增分配；registry 有而 proto 无则打墓碑。
5. **Validate**（任一失败 → 打印明细并 `exit 1`，中断 `generate.bat`）
   - cmdId 全局唯一，且落在本段区间内；
   - 不与 `reserved` 区间重叠；
   - 常量名在同一 cmdClass 内唯一；
   - RQ 有 RS 或显式 `noReply`；
   - **`@CmdHandler` 一致性**（见 §3.6）。
6. **Emit** — registry、`*Cmd.java`、`ProtocolMessages.java`、`protocol-catalog.json`。

`--check` 模式：只校验不写盘，供 CI 用（配合 `git diff --exit-code` 检测"改了 proto 没跑生成"）。

### 3.6 @CmdHandler 一致性校验

扫描 `game/src/main/java`（可配置多根目录）里的 `@CmdHandler(rqCmd = X.A, rsCmd = Y.B, ...)`，
按常量名反查 registry：

| 情形 | 处理 |
|---|---|
| `rqCmd` 引用纳管段常量，registry 里不存在 | fail |
| `rsCmd` 与 registry 中该 RQ 的配对 RS 不符 | fail |
| `rsCmd = 0` 但该 RQ 未声明 `noReply` | fail |
| 同一 `rqCmd` 被两个 handler 标注 | fail（现状只有运行期一行"已覆盖"日志） |
| 引用仍登记在 `reserved` 的常量类 | 跳过，不校验 |
| registry 里有 RQ 但全仓找不到 handler | warn（可能在其他模块或尚未实现；`EventBusForwardRq` 走前置钩子属预期） |

这一步把"协议号定义"和"协议号使用"在生成期对上账，是本需求相对纯常量生成的主要增量价值。

### 3.7 cmdId → Message 映射类

生成 `common/src/main/java/org/playmore/common/protocol/ProtocolMessages.java`：

```java
// ⚠️ 自动生成代码 — 禁止手动修改！
public final class ProtocolMessages {
    /** cmdId → protobuf Parser（用于按 cmdId 反序列化 payload） */
    public static Parser<? extends Message> parser(int cmdId) { ... }
    /** cmdId → proto 全名（日志 / 监控打点用） */
    public static String messageName(int cmdId) { ... }
    /** cmdId → 常量名（如 BEGIN_GAME_RQ） */
    public static String constantName(int cmdId) { ... }
}
```

Java 类型由 proto option 推导：

- `java_multiple_files = true` → `<java_package>.<Message>`
  （如 `org.playmore.common.login.proto.BeginGameRq`）
- 否则 → `<java_package>.<java_outer_classname>.<Message>`
  （如 `org.playmore.common.chat.proto.ChatOuter.ChatSendRq`）

该类放在 common 模块，引用的 pb 类都是同模块 `protobuf:compile` 产物，编译顺序天然满足
（生成器只写 `.java` 文本，真正编译发生在后续 `mvn compile`）。

### 3.8 Catalog（对外契约 / 文档产物）

生成 `docs/protocol-catalog.json`（**不进 resources**，它目前没有运行期消费方，是给客户端和
文档用的）：

```json
{
  "version": 1,
  "commands": [
    { "cmdId": 1101, "kind": "rq", "segment": "login", "audience": "client",
      "message": "playmore.login.BeginGameRq",
      "javaType": "org.playmore.common.login.proto.BeginGameRq",
      "constant": "BEGIN_GAME_RQ", "pairCmdId": 1102 },
    { "cmdId": 9201, "kind": "rq", "segment": "eventbus_forward", "audience": "internal",
      "message": "playmore.internal.EventBusForwardRq",
      "javaType": "org.playmore.common.internal.proto.EventBusForwardRq",
      "constant": "EVENT_BUS_FORWARD_RQ" }
  ]
}
```

客户端共享约定：以白名单 proto + 本 catalog 为准；客户端消费时过滤 `audience=client`。
框架控制面（`audience=internal`）仍进完整 catalog，供服务端 / 联调。日常用法见
[`docs/protocol-id-usage.md`](../protocol-id-usage.md)。

## 4. 流水线接入

`generate.bat` 在 RPC 生成之后、protobuf 编译之前运行 Protocol ID 生成器（此时 `transport.proto` 已生成，且尚未 `protobuf:compile`）：

```
[1/8] Compiling code generators          ← javac 列表含 ProtocolIdCodeGenerator.java，
                                            classpath 增加 snakeyaml jar
[3/8] RPC code generator
[4/8] Protocol ID code generator
[6/8] mvn protobuf:compile
[7/8] Verify generated files             ← 检查 registry / *Cmd.java / ProtocolMessages
[8/8] Cleanup
```

snakeyaml 按 `generate.bat:158-166` 的既有写法处理：

```bat
set SNAKEYAML_JAR=!LOCAL_REPO!\org\yaml\snakeyaml\2.3\snakeyaml-2.3.jar
if not exist !SNAKEYAML_JAR! call "!MVN_BIN!" -q dependency:get -Dartifact=org.yaml:snakeyaml:2.3 -Denforcer.skip=true
```

`generate.sh` 已严重滞后（与当前 `generate.bat` 完全不对应），
本需求**不去补齐**它，只在脚本顶部加弃用提示指向 `generate.bat`，避免有人误用产出半套代码。

## 5. 存量迁移

| # | 动作 | 影响面 |
|---|---|---|
| 1 | 用现有 `LoginCmd` / `ChatCmd` 常量 seed registry，使首次生成对 RQ/RS **零 diff** | 无 |
| 2 | `LoginCmd.java` / `ChatCmd.java` / `ChatNtfCmd.java` 改为生成产物（同路径覆盖，`doc` 保留原 Javadoc） | handler 引用不变 |

迁移后全仓不再有游离的协议号魔法数。

## 6. 日常开发工作流

1. 在白名单 proto 里新增 `FooBarRq` / `FooBarRs`（或 `FooBarNtf`）。
2. 跑 `generate.bat`（或单独跑 `ProtocolIdCodeGenerator`）。
3. 生成器分配下一对号、更新 registry、刷新 `*Cmd.java` / `ProtocolMessages` / catalog。
4. 写 handler：`@CmdHandler(rqCmd = XxxCmd.FOO_BAR_RQ, rsCmd = XxxCmd.FOO_BAR_RS, route = ...)`。
5. Review 时重点看 registry diff：**只应出现新增条目 + 游标前移**。

禁止事项：手改生成的 `*Cmd.java` / `ProtocolMessages.java`；手改 registry 里已有条目的 `cmdId`；
把墓碑号回收给新协议。

## 7. 校验与测试要求

单测放 `game/src/test/java/org/playmore/game/codegen/ProtocolIdCodeGeneratorTest.java`
（该模块已有 21 个 JUnit 测试，直接复用现有测试基建），用临时目录 fixture proto + registry，
不依赖 Maven proto 插件：

| 用例 | 期望 |
|---|---|
| seed 后重复生成 | registry 与 `*Cmd.java` 零 diff（幂等） |
| 新增一对 Rq/Rs | 拿到下一奇数 + 偶数，`nextRq += 2` |
| 新增一条 Ntf | 在 ntf 区间内拿下一偶数号，`nextNtf += 2` |
| 只加 Rq 不加 Rs 且未声明 noReply | fail |
| 两个文件出现同名 message | fail |
| 手改 registry 造成撞号 | fail |
| 分配触碰区间上界 | fail 并提示扩段 |
| 新段 range 与 reserved 9001~9400 重叠 | fail |
| 删除 message | 打墓碑，常量消失，尾部留 reserved 注释 |
| `--rename old=new` | 旧条目墓碑 + 新条目沿用原 cmdId |
| handler 的 rsCmd 与 registry 配对不符 | fail |
| 同一 rqCmd 两个 handler | fail |
| `chat_client.proto` 只 include 列出的 Ntf | 其余 message 不分配号 |

## 8. 交付物

1. 本需求文档 `docs/requirements/protocol-id-codegen.md`。
2. 配置：`codegen/protocol-segments.yml`、`codegen/protocol-id-registry.yml`。
3. 代码：`ProtocolIdCodeGenerator.java` + `generate.bat` 第 4 步 + `generate.sh` 弃用提示。
4. 生成产物：`LoginCmd` / `ChatCmd` / `ChatNtfCmd`、
   `ProtocolMessages.java`、`docs/protocol-catalog.json`。
5. 迁移改动：业务侧不再保留游离的协议号魔法数。
6. 单测：`ProtocolIdCodeGeneratorTest`。

## 9. 风险与对策

| 风险 | 对策 |
|---|---|
| 多人并行加协议导致 registry 合并冲突 | 条目按 cmdId 排序，冲突时保留双方条目再重跑（只对"无 cmdId 的新 message"分配）；CI 跑 `--check` + `git diff --exit-code` |
| 轻量文本解析漏掉某些 proto 语法 | 只认顶层 message 与几个 option；白名单限定 4 个文件；解析不出 package/option 时 fail 而非猜 |
| 生成覆盖手写 Cmd 类丢失文档 | segments 的 `doc` 字段承载 Javadoc，seed 时把现有注释搬过去 |
| 客户端仍按旧注释里的号对接 | `protocol-catalog.json` 作为唯一对外契约；proto 里过期的编号注释在 seed 时一并清理 |
| snakeyaml 下载失败（离线环境） | 与 protobuf jar 同款兜底：报错并提示手工 `mvn dependency:get` |

## 10. 成功标准

- 新增一对 client Rq/Rs：只改 proto + 跑生成，即可拿到稳定 cmdId 和可编译常量，全程不碰数字。
- 全量重跑 `generate.bat`：已有 message 的 cmdId **一个都不变**。
- 撞号、越界、Rq/Rs 漏配、handler 挂错常量，全部在生成期 fail-fast，而不是等运行期日志。
- 全仓不再存在游离于编号段之外的协议号魔法数。
