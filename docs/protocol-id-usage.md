# 协议 ID（cmdId）使用指南

> 日常开发手册。设计背景见 [`docs/requirements/protocol-id-codegen.md`](requirements/protocol-id-codegen.md)。

---

## 1. 一句话

在白名单 proto 里加 `XxxRq` / `XxxRs`（或 `XxxNtf` / `XxxSync`），跑 `generate.bat`，用生成出的常量写 handler / 推送。**不要手填数字，不要手改 `*Cmd.java`。**

---

## 2. 当前号段与常量类

| 段 | 常量类 | audience | 用途 | 已占用（勿改） | 新协议从哪开始 |
|---|---|---|---|---|---|
| login | `LoginCmd` | client | 登录 Rq/Rs | 1101~1104 | **1105** |
| chat | `ChatCmd` | client | 聊天 Rq/Rs | 6001~6014 | **6015** |
| chat_ntf | `ChatNtfCmd` | client | 聊天推送 | 6302~6308 | **6310** |
| groovy | `GroovyCmd` | internal | Groovy 远程脚本 | 9001~9002 | **9003** |
| circuit | `CircuitCmd` | internal | 熔断状态同步 | 9101 | **9103** |
| eventbus_forward | `EventBusForwardCmd` | internal | EventBus 直通转发 | 9201 | **9203** |
| transport | `TransportCmd` | internal | 传输控制面（closeStatus 归一化） | 9301 / 9303 | **9305** |

全部段均由 `ProtocolIdCodeGenerator` 纳管（含框架控制面）。框架段 proto：

- `common/src/main/proto/framework_cmd.proto`（Groovy / Circuit / Transport）
- `common/src/main/proto/internal.proto` 内 `EventBusForwardRq`（原 `PbEventBusForward`）

### 2.1 客户端共享契约

客户端对接以两份产物为准（proto 日后可外链 / submodule）：

| 产物 | 用法 |
|---|---|
| 白名单 `*.proto`（`login` / `chat_client` 等 `audience=client`） | 消息结构 |
| [`docs/protocol-catalog.json`](protocol-catalog.json) | cmdId ↔ message ↔ constant；**客户端按 `audience=client` 过滤** |

完整 catalog 仍含 `audience=internal` 的框架 cmd，供服务端 / 联调。可选后续再拆 `protocol-catalog.client.json`。

账本（lockfile）：[`codegen/protocol-id-registry.yml`](../codegen/protocol-id-registry.yml)  
段配置（低频改）：[`codegen/protocol-segments.yml`](../codegen/protocol-segments.yml)

---

## 3. 新增一对请求 / 响应（最常见）

### 3.1 改 proto

在对应白名单文件里加消息，**后缀必须是 `Rq` / `Rs`，成对出现**：

```protobuf
// common/src/main/proto/chat_client.proto
message FooBarRq {
    int32 zone_id = 1;
}

message FooBarRs {
    int32 code = 1;
}
```

| 业务 | 改哪个 proto | 生成到哪个类 |
|---|---|---|
| 登录 | `common/src/main/proto/login.proto` | `LoginCmd` |
| 聊天 | `common/src/main/proto/chat_client.proto` | `ChatCmd` |

### 3.2 跑生成

```bat
generate.bat
```

生成器会：

1. 分配下一对奇数 / 偶数（如 chat 段下一对空号）
2. 更新 `codegen/protocol-id-registry.yml`（游标前移）
3. 刷新 `ChatCmd.FOO_BAR_RQ` / `FOO_BAR_RS`
4. 更新 `ProtocolMessages`、`docs/protocol-catalog.json`

### 3.3 写 handler

```java
@CmdHandler(rqCmd = ChatCmd.FOO_BAR_RQ, rsCmd = ChatCmd.FOO_BAR_RS)
public class FooBarHandler extends BasePlayerHandler<FooBarRq, FooBarRs> {
    // ...
}
```

登录无玩家上下文的用 `route`：

```java
@CmdHandler(rqCmd = LoginCmd.BEGIN_GAME_RQ, rsCmd = LoginCmd.BEGIN_GAME_RS, route = GameHandlerRoutes.LOGIN)
```

### 3.4 Review 看什么

只看 registry diff：**应只有新增条目 + `nextRq` / `nextNtf` 前移**。已有条目的 `cmdId` 不许变。

---

## 4. 新增推送（Ntf / Sync）

新推送加在仍存在的段上，例如 `chat_client.proto` 的 `chat_ntf`。

---

## 5. 无回包请求（rsCmd = 0）

只有 `Rq`、没有 `Rs` 时，必须在段配置里声明，否则生成失败：

```yaml
# codegen/protocol-segments.yml
segments:
  chat_rpc:
    noReply:
      - playmore.transport.ChatBroadcastRq
```

handler：

```java
@CmdHandler(rqCmd = ChatRpcCmd.CHAT_BROADCAST_RQ, rsCmd = 0)
```

---

## 6. 命名规则（自动推导）

| proto message | kind | 常量名 |
|---|---|---|
| `BeginGameRq` | rq | `BEGIN_GAME_RQ` |
| `BeginGameRs` | rs | `BEGIN_GAME_RS`（固定 = RQ + 1） |
| `ChatMsgNtf` | ntf | `CHAT_MSG_NTF` |
| `BatchChatMsgNtf` | ntf | `BATCH_CHAT_MSG_NTF` |

其余后缀的 message 一律忽略，不占号。同步类协议统一 `Ntf` 后缀（NTF 仅偶数号，逐 2 追加）。message 名前导 `Pb` 不进入常量名（`PbFooSync` → `FOO_SYNC`）。

---

## 7. 分配策略（你需要知道的约束）

1. **旧号永不改、永不回收**——以 registry 为准。
2. **新号只往高位加**——不回填历史空洞。
3. **上界开放**——`rqRange: [5001]` 表示从 5001 起一直加；撞上后方段起点会自动跳过或停住，**不必手改 hi**。
4. **删协议**——从 proto 去掉 message 再生成：条目标 `tombstone: true`，常量消失（编译期暴露残留引用），号不回收。
5. **改名保号**——默认=删旧+新增（拿新号）。要保号必须显式：

```bat
java -cp build\codegen;^
%USERPROFILE%\.m2\repository\org\yaml\snakeyaml\2.3\snakeyaml-2.3.jar ^
  org.playmore.codegen.ProtocolIdCodeGenerator . ^
  --rename playmore.chat.client.OldRq=playmore.chat.client.NewRq ^
  --rename playmore.chat.client.OldRs=playmore.chat.client.NewRs
```

（通常随 `generate.bat` 第 4 步跑；单独跑时 classpath 需含 snakeyaml。）

---

## 8. 生成器还会帮你拦什么

生成失败（`exit 1`，中断 `generate.bat`）的典型情况：

| 情况 | 处理 |
|---|---|
| 只有 Rq 没有 Rs，且未声明 `noReply` | 补 Rs，或加 `noReply` |
| 同一 `rqCmd` 两个 `@CmdHandler` | 删掉重复标注 |
| handler 的 `rsCmd` 与账本配对不符 | 改成配对的 `*_RS`，或 `0` + `noReply` |
| cmdId 撞号 / 落进他段走廊 | 检查是否手改了 registry |
| 白名单 proto 不存在 | 确认 proto 路径写在段的 `protoFiles` 里 |

仅 **warn**（不失败）：

- 账本有 RQ，全仓找不到 `@CmdHandler`（可能尚未实现；或框架前置钩子如 `EventBusForwardRq`，刻意不走 `@CmdHandler`）

CI 可用只读校验：

```bat
java -cp ... ProtocolIdCodeGenerator . --check
```

配合 `git diff --exit-code` 可检测「改了 proto 没跑生成」。

---

## 9. 禁止事项

| 不要做 | 原因 |
|---|---|
| 手改任一 `*Cmd.java` / `ProtocolMessages`（含框架段 `GroovyCmd` 等） | 下次生成覆盖 |
| 手改 registry 里已有条目的 `cmdId` | 破坏客户端兼容 |
| 把墓碑号回收给新协议 | 旧客户端可能误收 |
| 在 proto 注释里写死协议号当契约 | 以 `protocol-catalog.json` 为准 |
| 用 `generate.sh` | 已弃用，只跑半套；请用 `generate.bat` |

---

## 10. 文件清单

| 路径 | 角色 | 谁改 |
|---|---|---|
| `common/src/main/proto/login.proto` 等 | 协议定义 | 业务作者 |
| `codegen/protocol-segments.yml` | 段 / 白名单 / 冻结空洞 | 低频，架构侧 |
| `codegen/protocol-id-registry.yml` | 账本（lockfile） | **仅生成器** |
| `common/.../LoginCmd.java` 等 | 常量类 | **仅生成器** |
| `common/.../protocol/ProtocolMessages.java` | cmdId → Parser | **仅生成器** |
| `docs/protocol-catalog.json` | 对外契约 | **仅生成器** |
| `codegen/.../ProtocolIdCodeGenerator.java` | 生成器 | 基础设施 |

`generate.bat` 流水线位置：**第 4/8 步**（RpcCodeGenerator 之后、proto 编译之前）。

---

## 11. 最小示例（从头到尾）

```protobuf
// chat_client.proto 末尾追加（并把它加入 chat 段的 include）
message ChatPingRq {
    string text = 1;
}
message ChatPingRs {
    int32 code = 1;
}
```

```bat
generate.bat
```

```java
@CmdHandler(rqCmd = ChatCmd.CHAT_PING_RQ, rsCmd = ChatCmd.CHAT_PING_RS)
public class ChatPingHandler extends BasePlayerHandler<ChatPingRq, ChatPingRs> {
    @Override
    protected ChatPingRs handle(ChatPingRq rq) {
        return ChatPingRs.newBuilder().setCode(0).build();
    }
}
```

预期 registry 新增一对 `playmore.chat.client.ChatPingRq` / `ChatPingRs`，号从 chat 段当前 `nextRq` 往后加。
