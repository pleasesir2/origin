# 需求文档：Handler 请求 PB 框架层绑定 + 线格式去 Any/去反射

> 状态：📋 方案待评审（**未实施，未改动任何代码**）
> 定位：需求/设计文档（非改造日志），实施完成后按 `docs/refactor/` 惯例另写改造记录
> 关联：[`docs/requirements/protocol-id-codegen.md`](protocol-id-codegen.md)（本方案的前置基建）、
> [`docs/rpc-dispatch-redesign-tasks.md`](../rpc-dispatch-redesign-tasks.md)（分发层第三轮改造）

---

## 1. 背景与需求

本文合并处理两个同源问题——**「业务消息体的类型信息该由谁负责」**：

**问题 A（正确性）**：`BaseGatewayHandler#parseRq(Class)`
（`game/src/main/java/org/playmore/game/rpc/handler/BaseGatewayHandler.java:112`）
要求开发者在每个 handler 里自发调用并自己传 `Class`。调用点包括 `ChatSendHandler`、
`RoleLoginHandler`、`BeginGameHandler`。
容易调错、容易漏调，且错法**不会编译报错也不会运行期报错**。

**问题 B（性能）**：`Any` 在本项目里承担的是「接收方已经知道类型」的场景，
它的两项成本——**每条消息 4 次反射方法查找** + **每条消息 ~54 字节冗余 type_url**——
换来的类型信息，`RpcRequest.cmd_id` 已经免费提供了一份。

**目标**：请求 PB 的解析下沉到框架层，做到

1. **扩展性**：新服务（chat 及以后）零额外接线即可获得同一能力；新协议只改 proto + 跑生成器；
2. **性能**：热路径零反射、零字符串比较、去掉冗余拷贝与冗余线上字节；
3. **兼容**：客户端帧格式零改动；服务端可滚动升级，任一阶段可独立回滚。

---

## 2. 现状分析（关键事实）

### 2.1 类型信息在链路上被表达了三遍

一条客户端请求从网关到 handler，"这是什么消息"被独立表达了三次：

| # | 载体 | 位置 | 谁在用 |
|---|---|---|---|
| 1 | 客户端帧头 `cmdId`（4 字节） | `GateNetComponent:249` → `RpcRequest.cmd_id` | `RpcCmdRouter` 查分发表路由 |
| 2 | `Any.type_url` 字符串 | `GateNetComponent:245` `Any.pack(BytesValue.of(...))` | **没有任何人用**（网关回包侧 `VertxWebSocketServerComponent:467` 只用它区分 `BytesValue`） |
| 3 | handler 源码里的 `XxxRq.class` 字面量 | `parseRq(ChatSendRq.class)` | 真正决定反序列化结果 |

三者之间**没有任何机制保证一致**。#1 与 #3 一旦不一致就是静默错误（见 2.3）。

### 2.2 前置基建已经就绪（本方案的关键前提）

第 41 轮改造（协议 ID 端到端生成）已经产出了 `cmdId → Parser` 的**编译期**映射：

```37:65:common/src/main/java/org/playmore/common/protocol/ProtocolMessages.java
    public static Parser<? extends Message> parser(int cmdId) {
        switch (cmdId) {
            case LoginCmd.BEGIN_GAME_RQ: return org.playmore.common.login.proto.BeginGameRq.parser();
            // ... 23 条
            default: return null;
        }
    }
```

这意味着 **#1（cmdId）已经能唯一决定 #3（Java 类型）**，且是 `switch` + 静态字段读取，
零反射、零分配。本方案的全部设计都建立在"把这层已经存在但没人用的映射接进热路径"之上。

同时 `ProtocolIdCodeGenerator` 已具备**生成期**校验 `@CmdHandler` 的能力
（`docs/requirements/protocol-id-codegen.md` §3.6），是本方案 fail-fast 的天然落点。

### 2.3 `parseRq` 的四类风险（按危险程度排序）

**R1（静默数据错误，最危险）**：泛型 `Rq` 与 `@CmdHandler(rqCmd)` 无任何约束关系。

```java
// 这段代码今天可以正常编译、正常启动、正常运行，且不打任何日志
@CmdHandler(rqCmd = ChatCmd.CHAT_SEND_RQ, rsCmd = ChatCmd.CHAT_SEND_RS)
public class ChatSendHandler extends BaseGatewayHandler<BeginGameRq, ChatSendRs> {
    public ChatSendRs response() throws Exception {
        BeginGameRq rq = parseRq(BeginGameRq.class);   // 编译通过：Class<Rq> 与泛型自洽
        ...
    }
}
```

`parseRq(Class<Rq>)` 只保证**参数与泛型自洽**，不保证**泛型与 cmdId 自洽**。
而 proto3 的反序列化是宽容的：字段号对不上就当未知字段丢弃，**不抛异常**。
结果是 handler 拿到一个字段全为默认值的对象，业务照常执行到底。
复制粘贴改 handler 时改了注解忘了改泛型，就会命中这一条。

**R2（漏调）**：不调用 `parseRq` 不是错误，只是"没读请求"。

**R3（重复解析）**：`parseRq` 无幂等保护。走 `BytesValue` 分支时每次调用都重新反射 + 重新解析
（`Any` 的 `cachedUnpackValue` 只缓存外层 `BytesValue`，缓存不到内层业务消息）。

**R4（噪声）**：`InvalidProtocolBufferException` 是受检异常，泄漏到每个 handler 签名上；
`Any(BytesValue)` 与裸 `Any` 的双分支判断在每个 handler 的第一行重复一遍。

### 2.4 `Any` 的真实成本

**反射成本**。`protobuf-java 3.25.5` 的 `Any.unpack(Class)` 实现为
`Internal.getDefaultInstance(clazz)` → `clazz.getMethod("getDefaultInstance")` + `Method.invoke`，
且其内部调用的 `is(clazz)` 会**再做一次**同样的查找。逐条统计当前 `parseRq` 的网关分支：

| 步骤 | 反射次数 | 附带开销 |
|---|:--:|---|
| `payload.is(BytesValue.class)` | 1 | `getTypeNameFromTypeUrl` 子串分配 + `String.equals` |
| `payload.unpack(BytesValue.class)` | 2 | 同上再来一次 + `BytesValue` 对象分配 |
| `clazz.getMethod("parseFrom", ByteString.class).invoke(...)` | 1 | `Method` 防御性拷贝分配 + `InvocationTargetException` 包装路径 |
| **合计** | **4 次 `Class.getMethod` + 4 次 `invoke`** | ~4 次对象分配 + 3 次字符串操作 |

`Class.getMethod` 不是缓存友好的：JDK 内部虽缓存 root `Method`，但每次调用都返回一个
**新的 `Method` 副本**。这是每条客户端请求都要付的固定税。

> 直接回答"Any 是不是只能反射拿 PB 实体、性能是不是低"：
> **`unpack(Class)` 这条 API 只能反射，但 `Any` 本身不强制你走它。**
> `any.getValue()` 就是业务消息的原始序列化字节，配合生成类的静态
> `XxxRq.parser()`（静态字段，非反射）即可零反射还原：
> `XxxRq.parser().parseFrom(any.getValue())`。
> 类型校验也不必反射：`any.getTypeUrl()` 与预先算好的常量字符串比较即可。
> 也就是说 **`Any` 的反射开销 100% 可以规避**；规避之后剩下的成本只有线上字节。

**线上字节成本**。`Any` = `type_url`（string）+ `value`（bytes）：

| 场景 | type_url | 字节开销 | 典型 body | 占比 |
|---|---|:--:|:--:|:--:|
| 网关 → game（`Any(BytesValue)`） | `type.googleapis.com/google.protobuf.BytesValue` | ~53 B | `ChatSendRq` ≈ 25 B | **+212%** |
| game → 网关回包（`Any(业务类型)`） | `type.googleapis.com/playmore.chat.client.ChatSendRs` | ~54 B | 30~200 B | +27% ~ +180% |
| 高频推送（`SessionPushComponent`） | 业务 Ntf 的 type_url | ~54 B | 变长 | 每条固定 +54 B |

3000 CCU × 5 条推送/秒 ≈ 15k msg/s，仅 type_url 一项就是 **~810 KB/s 的纯冗余带宽**，
且这段字符串在接收侧（网关 `extractPayloadBytes`）根本没被用于任何判断以外的用途。
`Any.pack` 还会在**每次调用时**用 `"type.googleapis.com/" + fullName` 拼一个新 `String`。

**拷贝成本**。网关入站 `GateNetComponent:243-251` 对同一份客户端字节做了三次搬运：

```java
ByteString.copyFrom(bytes)          // 拷贝 1：byte[] → ByteString
BytesValue.of(...) → Any.pack(...)  // 拷贝 2：BytesValue 序列化进 Any.value
request.toByteArray()（gRPC 侧）     // 拷贝 3：不可避免
```

回包侧 `RpcCmdExecutor:118` 更极端：

```114:121:api/src/main/java/org/playmore/api/rpc/RpcCmdExecutor.java
    private static RpcResponse toRpcResponse(BaseReturnHandler<?> handler) {
        RpcResponse.Builder builder = RpcResponse.newBuilder().setCode(handler.getRsCode());
        Message rsPb = handler.getRsPb();
        if (rsPb != null) {
            builder.setPayload(ByteString.copyFrom(Any.pack(rsPb).toByteArray()));
        }
        return builder.build();
    }
```

`Any.pack`（拷贝 1）→ `.toByteArray()`（拷贝 2）→ `ByteString.copyFrom`（拷贝 3）→ gRPC 序列化（拷贝 4）。
**四次拷贝，其中三次可以直接删掉。**

### 2.5 已发现的存量不一致（必须先修，否则新方案会踩上去）

`CircuitCmd.CIRCUIT_STATE_SYNC_RQ`（9101）在 registry 里绑定的 Java 类型是
`playmore.framework.CircuitStateSyncRq`（`framework_cmd.proto:38`，**空 message**），
但线上实际传的是 `Any(StringValue(JSON))`（`CircuitStateSyncCodec:42`），
接收侧 `CircuitStateSyncHandler:33` 也是直接读 `packet.getPayload()` 自行解码。

也就是说 **cmdId 与 payload 实际类型今天就是脱节的**。本方案把 "cmdId 决定类型" 变成硬约定，
必须先把这处对齐（见 §6 P0-0），否则 9101 会被解析成空的默认实例而静默丢掉全部状态字段。

---

## 3. 方案选型

### 3.1 请求 PB 的注入方式

| 方案 | 结论 | 理由 |
|---|:--:|---|
| 维持 `parseRq(Class)` + 加文档/Checkstyle 规则 | ❌ | 规则拦不住 R1（泛型与 cmdId 不一致），只是把问题变成"约定" |
| `@CmdHandler` 增加 `rqType = XxxRq.class` 属性 | ❌ | 又多一处需要保持一致的手写事实（第 4 份类型信息），与目标背道而驰 |
| **框架层字段注入**（用户提议：PB 实体放 `BaseRpcHandler`） | ✅ **采纳（作为承载）** | 内存担忧不成立，见 §3.2；但**只做字段注入不够**，还需绑定来源与校验 |
| **抽象方法签名携带请求**（`playerEvent(Rq rq)`） | ✅ **采纳（作为出口）** | 编译器强制接收 → R2 消失；无 `Class` 参数 → 传错无从谈起；单一入口 → R3 消失 |
| 解析类型从 `ProtocolMessages.parser(cmdId)` 取，**注册期**绑定 | ✅ **采纳（作为来源）** | 类型信息回归单一真相（registry）；运行期零反射；新协议自动生效 |
| 泛型 `Rq` 与 registry `javaType` 在**生成期 + 启动期**双重校验 | ✅ **采纳（作为护栏）** | R1 在写完代码的那一刻就暴露，不进运行期 |
| 运行时用反射解析泛型再 `unpack` | ❌ | 把编译期能确定的事推到运行期，方向错误 |

**结论：四者组合**——来源（cmdId→Parser，注册期绑定）+ 承载（框架层字段）+
出口（抽象方法签名）+ 护栏（生成期/启动期校验）。缺任何一环都留有一类错法。

### 3.2 关于"框架层持有 PB 实体会不会浪费内存"

用户的顾虑需要正面回答——**净内存开销约等于零，净分配量是负的**：

1. **字段本身**：`BaseRpcHandler` 上多一个 `Message` 引用（压缩指针 4 字节）+ 一个 `Parser` 引用。
   handler 是**每请求新建、请求结束即垃圾**的短命对象，4~8 字节落在 TLAB 里，无可测量成本。
2. **被引用的对象**：那个 PB 实体在 handler 调 `parseRq` 时**本来也要分配**。不是新增，是移位。
3. **今天其实已经在持有了**：`Any.unpack` 会把结果写进 `Any.cachedUnpackValue`，
   而 `Any` 被 `RpcRequest` 持有、`RpcRequest` 被 `RpcCmdEnvelope` 持有、信封活到 handler 结束。
   换句话说**现状的存活期与新方案完全一致**。
4. **唯一真实的浪费**是"给不读请求的 handler 也解析一遍"。本方案把这个决定**下沉到注册期按 cmdId 决定**
   （`parser == null` → 完全不绑定、不解析），而不是每请求判断。
   `BaseVoidHandler` 系（`ClientDisconnectHandler` / `GatewayOfflineHandler`）与空 message 协议
   因此保持零成本。
5. **反而省了分配**：去掉中间 `BytesValue` 对象、去掉 4 个 `Method` 副本、去掉 type_url 子串。

所以"浪费内存"不构成反对理由；真正需要设计的是**绑定时机**（注册期）与**解析时机**（目标线程、
在异常保护区内），这两点见 §4.1。

### 3.3 线格式：Any vs cmdId 定型

| 方案 | 结论 | 理由 |
|---|:--:|---|
| 保留 `Any`，仅去掉反射（`getValue()` + `parser()`） | ✅ **P0 采纳** | 零线格式改动、零兼容风险，先把 4 次反射摘掉 |
| **新增 `optional bytes body`，cmdId 定型，`Any` 降级为回退** | ✅ **P1 采纳** | 去掉 ~54 B/条与 2 次拷贝；additive 字段，双向兼容 |
| 直接删 `Any payload = 2` 改 `bytes` | ❌ | 同号改类型 = 破坏性变更，滚动升级期间必炸 |
| 全局弃用 `Any`（含 `EventBusForwardRq.payload`） | ❌ | 该处类型**真的是动态的**：没有 cmdId 可依据，`type_url` 本身就是白名单键（`EventBusForwardRegistry:67`）。这是 `Any` 的正确用法，保留 |
| 上 protobuf `oneof` 穷举所有业务类型 | ❌ | 每加一条协议要改 transport.proto；与 codegen 分段自治冲突；`common` 会反向依赖全部业务 proto |

**判定规则（写进架构约定）**：

> **信封上带 `cmd_id` 的地方，类型由 cmdId 决定，用 `bytes`；
> 信封上没有 cmdId、类型确实动态的地方（`EventBusForwardRq.payload`），才用 `Any`。**

---

## 4. 最终设计

### 4.1 请求绑定链路

```mermaid
flowchart TD
  subgraph build ["生成期（ProtocolIdCodeGenerator）"]
    P[proto] --> R[protocol-id-registry.yml]
    R --> PM["ProtocolMessages<br/>cmdId → Parser / defaultInstance"]
    R --> V1{"校验：handler 泛型 Rq<br/>== registry.javaType(rqCmd)?"}
    V1 -->|不一致| F1[生成失败 exit 1]
  end

  subgraph boot ["启动期（AbstractRpcDispatcherComponent）"]
    S["ClassGraph 扫 @CmdHandler"] --> B["HandlerEntry 绑定<br/>Parser = ProtocolMessages.parser(rqCmd)"]
    B --> V2{"再校验一次<br/>（防热更新/手工 register 绕过生成器）"}
    V2 -->|不一致| F2[启动失败 fail-fast]
  end

  subgraph run ["运行期"]
    T["gRPC 线程：RpcCmdRouter 查表 → 投信封"] --> A["目标 Actor 线程：create()<br/>setPacket + bindParser（仅字段赋值）"]
    A --> C["actionBefore(): rq = parser.parseFrom(bodyOf(packet))<br/>零反射，在 try 保护区 + OTel span 内"]
    C --> D["response(Rq rq) → playerEvent(rq)"]
  end

  PM --> B
```

三条不变量：

- **传输线程不解析**：`RpcCmdRouter` 依旧只做 normalize + 查表 + 投递（沿用 D2 约定），
  解析成本落在目标 Actor 自己的虚拟线程上。
- **解析在异常保护区内**：放在 `actionBefore()` 末尾，坏包 → `ex` → `handleInvokeThrowable`
  → `rsCode` → `onCompletion()` 正常回错误码包，**不是**在 `create()` 里抛出去污染执行器。
- **永不给 null**：无 payload 时 `parser.parseFrom(ByteString.EMPTY)` 返回默认实例，
  handler 里不需要判空。

### 4.2 API 形态（handler 视角）

改造前：

```31:36:game/src/main/java/org/playmore/game/rpc/handler/chat/ChatSendHandler.java
    @Override
    public ChatSendRs response() throws Exception {
        ChatSendRq rq = parseRq(ChatSendRq.class);

        return chatClient.send(
```

改造后：

```java
@CmdHandler(rqCmd = ChatCmd.CHAT_SEND_RQ, rsCmd = ChatCmd.CHAT_SEND_RS)
public class ChatSendHandler extends BaseGatewayHandler<ChatSendRq, ChatSendRs> {

    @Override
    public ChatSendRs response(ChatSendRq rq) throws Exception {
        return chatClient.send(rq);
    }
}
```

`throws InvalidProtocolBufferException` 从所有业务签名上消失；`parseRq` 从所有 handler 里消失。

### 4.3 类层次改动（最小侵入，`BaseReturnHandler` 不动）

```
BaseRpcHandler                       ← 新增 rqParser / rqMessage 字段 + bindRequest()
 ├─ BaseVoidHandler                  ← 不变（可通过 rqMessage() 读，按需迁移）
 └─ BaseReturnHandler<Result>        ← 不变
     └─ BaseGatewayHandler<Rq,Result>← 新增 final response() 转发到 response(Rq)；parseRq 标记废弃
         ├─ BasePlayerHandler<Rq,Result> ← response(Rq) → playerEvent(Rq)
         └─ BaseLoginHandler<Rq,Result>  ← response(Rq) → loginEvent(Rq)
```

关键片段（设计示意，非最终代码）：

```java
// BaseRpcHandler（api，框架层承载）
private Parser<? extends Message> rqParser;   // 注册期绑定，运行期只读
private Message rqMessage;

public final void bindParser(Parser<? extends Message> p) { this.rqParser = p; }

/** 在 actionBefore 末尾调用；异常由 run() 的既有 try 捕获 */
protected final void bindRequest() throws InvalidProtocolBufferException {
    if (rqParser != null) {
        rqMessage = rqParser.parseFrom(TransportBody.of(packet));
    }
}

protected final Message rqMessage() { return rqMessage; }
```

```java
// BaseGatewayHandler<Rq, Result>（game，泛型视图）
@SuppressWarnings("unchecked")            // 安全性由 §4.4 的生成期 + 启动期双校验保证
protected final Rq rq() { return (Rq) rqMessage(); }

@Override protected final Result response() throws Exception { return response(rq()); }
protected abstract Result response(Rq rq) throws Exception;

@Deprecated(forRemoval = true)            // 过渡期保留，一律委托到 rq()
protected Rq parseRq(Class<Rq> clazz) { return rq(); }
```

```java
// AbstractRpcDispatcherComponent（api）
// 注册期：
Parser<? extends Message> parser = ProtocolMessages.parser(annotation.rqCmd());
Class<?> declared = HandlerGenerics.resolveRqType(handlerClass);   // 仅启动期反射一次
assertConsistent(declared, annotation.rqCmd(), parser);            // 不一致 → 抛异常中断启动
// 目标线程 create()：
handler.bindParser(entry.rqParser());                              // 一次字段赋值
```

`HandlerGenerics.resolveRqType` 沿 `getGenericSuperclass()` 向上走到
`BaseGatewayHandler` 取第 0 个实参（泛型实参在 class 文件的 Signature 属性里，未被擦除）。
**只在启动期执行一次**；解析不出（原始类型 / 中间层引入新类型变量）时不猜，
按"未绑定 + 生成期 warn"处理，绝不静默绑一个可能错的类型。

### 4.4 双重护栏（本方案对抗 R1 的核心）

**生成期**（扩展 `ProtocolIdCodeGenerator` §3.6 的 handler 校验表）：

| 新增校验 | 结果 |
|---|:--:|
| handler 泛型 `Rq` ≠ registry 中 `rqCmd` 的 `javaType` | **fail**（打印 handler 类名、注解 cmdId、期望类型、实际泛型） |
| handler 声明了具体 `Rq` 泛型但 registry 无该 cmdId | fail |
| 迁移完成后源码里仍出现 `parseRq(` | fail（防回潮的护栏，可用开关关掉） |
| 泛型解析不出（原始类型等） | warn |

生成器还需新增一个产物方法 `ProtocolMessages.defaultInstance(int cmdId)`（返回 `Message`），
供启动期取"该 cmdId 的 Java 类"做比对，避免为此再引入反射。

**启动期**：`AbstractRpcDispatcherComponent.freeze()` 里做同样比对。
生成期能覆盖静态源码，启动期覆盖源码热更新（第 36 轮）与 `register(...)` 手工注册这两条绕过路径。

至此 R1 的三种写错方式（改注解忘改泛型 / 改泛型忘改注解 / 复制粘贴串台）**全部在编译或启动时暴露**。

### 4.5 线格式：`optional bytes body`

```proto
message RpcRequest {
  int64 role_id = 1;
  google.protobuf.Any payload = 2;   // DEPRECATED：过渡期只读不写，P3 转 reserved
  // ...
  RpcRouteMeta route_meta = 10;
  optional bytes body = 11;          // 业务消息体原始序列化字节；类型由 cmd_id 唯一决定
  reserved 9;
}

message GatewayMessage {
  // ... 同样新增 optional bytes body = 11;
}
```

- 用 `optional`（proto3 字段存在性，3.15+ 支持，当前 3.25.5 满足）而非裸 `bytes`：
  才能区分「新格式且 body 恰好为空」（如全默认值的请求序列化为 0 字节）
  与「旧格式没写 body」。裸 `bytes` 两种情况都是 `isEmpty()`，虽然结果恰好等价，
  但**不要让正确性依赖巧合**——这正是 `docs/rpc-dispatch-redesign-tasks.md` B5 批评过的模式。
- 字段号 11 在两个 message 上均空闲（10 是 `route_meta`，`RpcRequest` 的 9 已 reserved）。

**唯一读取入口**（新增 `common` 侧工具类 `TransportBody`，收口所有解包分支）：

```java
public static ByteString of(RpcRequest r) {
    if (r.hasBody()) {                                   // 新格式：直接就是业务字节
        return r.getBody();
    }
    Any any = r.getPayload();                            // 旧格式回退
    if (BYTES_VALUE_TYPE_URL.equals(any.getTypeUrl())) { // 常量 String.equals，非反射
        return BytesValue.parser().parseFrom(any.getValue()).getValue();
    }
    return any.getValue();                               // 直接取 Any.value，跳过 unpack
}
```

回退分支同样**零反射**：`BytesValue.parser()` 是生成类的静态字段，
type_url 判定是与预计算常量的字符串比较。每次走回退分支打一次
`transport.body.legacy_fallback` 指标——这是判断"旧格式是否已经冷掉、能否删除"的唯一依据。

**写入侧**由开关控制（`AppConfig`：`transport.body-v2.enabled`，默认 false → P2 翻 true）：

| 位置 | 现状 | 改后（v2 开启时） |
|---|---|---|
| `GateNetComponent:245` | `Any.pack(BytesValue.of(ByteString.copyFrom(bytes)))` | `setBody(UnsafeByteOperations.unsafeWrap(bytes))` |
| `BaseGatewayHandler:91` / `BaseLoginHandler:68` | `Any.pack(rsPb)` | `setBody(rsPb.toByteString())` |
| `PlayerActor:609/784/953`、`SessionPushComponent:106` | `Any.pack(x)` | `setBody(x.toByteString())` |
| `RpcCmdExecutor:118` | `ByteString.copyFrom(Any.pack(rsPb).toByteArray())` | `rsPb.toByteString()`（三次拷贝 → 一次） |

`UnsafeByteOperations.unsafeWrap` 在网关入站是安全的：`buffer.getBytes(...)`
返回的是我们自己新分配的数组，`CodecUtil.decrypt` 之后也不再被写。
这一处直接消掉客户端字节的 2 次全量拷贝。

### 4.6 顺带清理：`EventBusForward` 的反射（无线格式改动）

`EventBusForwardDispatcher:136` 每条转发消息做一次 `forward.getPayload().unpack(route.payloadClass())`
（= 2 次反射）。而 `EventBusForwardRegistry` 在 **register 时**已经反射过一次拿全名了
（`EventBusForwardRegistry:104-113`）。把 `Parser` 一并在那时算出来存进 `Route` record：

```java
public record Route(Address address, Class<? extends Message> payloadClass, Parser<? extends Message> parser) {}
// 运行期：route.parser().parseFrom(forward.getPayload().getValue())
```

白名单语义完全不变（`lookup` 仍按 `地址名 + type_url` 匹配，匹配成功即证明类型正确），
`Any` 保留（此处类型确实动态）。**纯收益、零风险、可独立合入。**

---

## 5. 兼容性设计

### 5.1 客户端：零感知

`Any` 只存在于**服务端内部 gRPC 跳**。客户端帧格式
（`totalLen|flag|cmdId|body`，`VertxWebSocketServerComponent:483-509`）不动一个字节。
网关出站 `extractPayloadBytes` 无论读新旧格式，写给客户端的都是同一份 body。

### 5.2 服务端：四象限全通

滚动升级期间任意新旧节点组合必须互通。设计上通过「先全体学会读、再逐节点开始写」保证：

| 写方 \ 读方 | 旧节点（只认 `Any`） | 新节点（先 `body` 后 `Any`） |
|---|:--:|:--:|
| 旧节点（写 `Any`） | ✅ 现状 | ✅ 走回退分支 |
| 新节点（写 `body`） | ❌ **禁止出现** | ✅ 走新分支 |

红叉那格由**阶段顺序**排除：P1 只加"读"，全集群升完（且 `legacy_fallback` 指标证明全量仍走旧路）
才在 P2 逐节点翻写开关。开关是 `AppConfig` 热更新项，出问题**无需重新发布即可回滚**。

`optional bytes` 是 additive 变更：旧节点收到带字段 11 的消息会把它当未知字段保留/忽略，
不会解析失败——这是 protobuf 的 wire 兼容基本保证，无需额外处理。

### 5.3 业务代码：`parseRq` 一个版本的过渡期

`parseRq(Class)` 标 `@Deprecated(forRemoval = true)` 并委托到 `rq()`，
所以即便某个 handler 没跟着改也仍然正确（只是拿到的是框架已解析好的同一个对象）。
6 个调用点在同一个 PR 里改完，废弃方法与生成期护栏在下一个版本一起删。

---

## 6. 分阶段实施

每个阶段**独立可上线、独立可回滚**，不存在"改到一半不能发布"的中间态。

### P0-0：对齐 `CircuitStateSyncRq`（前置，必须最先做）

给 `framework_cmd.proto:38` 的空 message 补上真实字段
（`level` / `reason` / `last_trip_millis` / `source`），
`CircuitStateSyncCodec` 从 `Any(StringValue(JSON))` 改为真正的 proto 编解码，
`CircuitStateSyncHandler` 改为读框架注入的 `rqMessage()`。
顺带去掉每次广播一轮 JSON encode/decode。

> 该 codec 当初选 JSON 的理由是"新增 proto 需要跑 generate.bat 全量生成"（`CircuitStateSyncCodec:11-14`），
> 在协议 ID 生成器落地后这个理由已不成立。

**风险**：account 与 game 的滚动升级窗口内编解码不一致 → 沿用 §5.2 同款两阶段
（先双读，再切写），或利用其 fire-and-forget + 周期重播特性接受一个广播周期的降级。

### P0-1：`EventBusForward` 去反射（§4.6）

独立、无线格式改动、无 API 改动。可以先合。

### P0-2：请求绑定（§4.1~§4.4）——本需求主体

线格式**完全不动**，仍读 `Any`，但读法换成 `TransportBody.of()`（零反射）+
`ProtocolMessages.parser(cmdId)`。同时完成：

1. `BaseRpcHandler` 字段与 `bindRequest()`；
2. `AbstractRpcDispatcherComponent` 注册期绑定 + 启动期校验；
3. `BaseGatewayHandler` / `BasePlayerHandler` / `BaseLoginHandler` 签名改造；
4. 6 个 handler 调用点迁移；
5. `ProtocolIdCodeGenerator` 生成期校验 + `ProtocolMessages.defaultInstance` 产物；
6. `GameError` 新增 `PROTOCOL_DECODE_ERROR`，`HandlerUtil.resolveErrorCode`
   识别 `InvalidProtocolBufferException`（当前会落到 `UNKNOWN_ERROR`）。

**收益**：R1~R4 全部消除；每请求省 4 次反射 + 4 次 `Method` 分配。**风险**：仅限进程内，无跨节点契约变化。

### P1：线格式加 `optional bytes body`，只读不写

proto 加字段、`TransportBody.of()` 加新分支、加 `legacy_fallback` 指标。
写入侧全部保持 `Any`。**本阶段线上行为零变化**，目的是让全集群先具备读新格式的能力。

### P2：逐节点翻写开关

按 `gateway → game → chat` 顺序翻 `transport.body-v2.enabled`。
观测 `legacy_fallback` 指标归零、`game_request_timer` 与出口带宽下降。
任一异常→翻回开关（秒级、无需发布）。

### P3：清理（下一个版本）

删 `parseRq`、删 `MsgUtil` 中已无调用方的 `unpackPayload/extractPayloadBytes`、
`payload = 2` 转 `reserved 2;`、删 `Any` 写入分支与开关、生成期护栏转为强制。

---

## 7. 性能预算与验证口径

**不接受"看起来更快"作为验收标准**，每项都要有前后对比数据：

| 指标 | 来源 | 预期方向 | 备注 |
|---|---|---|---|
| 单次请求解码耗时 | 新增 JMH 用例（`parseRq` 旧路径 vs `parser(cmdId)` 新路径） | 显著下降 | 主要来自 4 次 `Class.getMethod` 的消除；具体倍数以实测为准，不预设 |
| `game_request_timer`（已存在，`BaseGatewayHandler:53`） | Micrometer | 持平或微降 | 解码占单请求比重小，不应期待大幅变化 |
| 每请求分配字节 | JFR / async-profiler alloc | 下降 | 去掉 `BytesValue` 对象、`Method` 副本、type_url 子串 |
| gRPC 出口字节数 | 网关/游戏服网络指标 | P2 后每条 -~54 B | 小消息占比越高收益越明显 |
| `transport.body.legacy_fallback` | 新增计数器 | P2 后归零 | 删除旧分支的**唯一**依据 |
| `rpc.handler.bind_error` | 新增计数器 | 恒为 0 | 非零说明有坏包或类型漂移 |

诚实的预期：**解码路径的相对提升很大（去掉了全部反射），但它在单请求总耗时里的绝对占比很小**。
本方案的主要收益应记在「正确性 + 带宽 + GC 压力」上，而不是 RT。

---

## 8. 测试要求

沿用现有 JUnit 基建（`api` / `game` 模块）：

**绑定与校验**（新增 `api/src/test/java/.../rpc/dispatch/HandlerRequestBindingTest.java`）

| 用例 | 期望 |
|---|---|
| 注册一个泛型与 `rqCmd` 一致的 handler | 启动成功，`HandlerEntry.rqParser` 非空 |
| 泛型与 `rqCmd` 不一致 | `freeze()` 抛异常，异常信息含两边类型全名 |
| `rqCmd` 不在 registry（如自定义框架 cmd） | 不绑定，不报错，handler 正常执行 |
| payload 为空 | `rq()` 返回默认实例（**非 null**） |
| payload 为畸形字节 | `rsCode == PROTOCOL_DECODE_ERROR`，回一个错误码包，**不抛到执行器** |
| `BaseVoidHandler` 子类 | `rqParser == null`，全程零解析 |
| 源码热更新后手工 `register` 了不一致的 handler | 重建分发表时 fail-fast |

**线格式兼容**（新增 `TransportBodyTest`）

| 用例 | 期望 |
|---|---|
| 新写 `body` → 新读 | 往返一致 |
| 旧写 `Any(BytesValue)` → 新读 | 往返一致，`legacy_fallback` +1 |
| 旧写 `Any(业务类型)` → 新读 | 往返一致（走 `getValue()` 分支） |
| 新写 `body` 且 body 为空（全默认值消息） | `hasBody()==true`，走新分支，不误入回退 |
| 新写 `body` 的 `RpcRequest` 用旧版 proto 类解析 | 不抛异常（未知字段忽略） |

**回归**：现有用 `Any.pack(rq)` 构造请求的测试，
迁移后**必须不改动即通过**——它正是"旧格式仍可读"的活体证明。
`EventBusForwardRequestsTest` / `EventBusForwardHookTest` 不受影响（`Any` 保留）。

**生成器**：`ProtocolIdCodeGeneratorTest` 增加泛型一致性校验的正反用例。

---

## 9. 风险与对策

| 风险 | 等级 | 对策 |
|---|:--:|---|
| `CircuitStateSyncRq` 的 cmdId/类型脱节被新约定放大 | **高** | P0-0 前置修复；修完前不给 9101 绑定 parser |
| 滚动升级期新节点先写了 `body`，旧节点读不到 | 高 | 阶段强制分离（P1 只读 / P2 才写）+ 配置开关秒级回滚 + `legacy_fallback` 指标把关 |
| 泛型解析在某些继承形态下拿不到实参 | 中 | 拿不到就不绑定（退化为现状）+ 生成期 warn；**绝不猜类型** |
| 一次性改 6 个 handler 签名引入笔误 | 中 | `parseRq` 保留为委托方法 → 即使漏改也正确；编译器强制新签名 |
| `UnsafeByteOperations.unsafeWrap` 包装了会被复用的数组 | 中 | 仅用于网关入站这一处**新分配且此后只读**的数组；代码注释写明约束，其余位置一律用 `copyFrom` |
| 生成期新增校验挡住存量代码，阻塞开发 | 低 | 新校验先以 warn 上线一个迭代，确认零告警后再转 fail |
| `PROTOCOL_DECODE_ERROR` 被恶意客户端刷 | 低 | 该错误码走既有回包路径；网关侧已有限流（`GateNetComponent:130/162`），另加指标观测 |

---

## 10. 交付物

1. 本需求文档；实施后按惯例补 `docs/refactor/` 改造记录并登记 `REFACTOR_LOG.md` 索引。
2. **proto**：`transport.proto` 新增 `optional bytes body = 11`（×2 message）；
   `framework_cmd.proto` 的 `CircuitStateSyncRq` 补字段。
3. **api**：`BaseRpcHandler`（绑定字段 + `bindRequest`）、`AbstractRpcDispatcherComponent`
   （注册期绑定 + 双校验）、`RpcCmdExecutor`（回包去三次拷贝）、
   `EventBusForwardRegistry`/`Dispatcher`（Route 内缓存 Parser）、
   `GameError` + `HandlerUtil`（协议解码错误码）、新增 `TransportBody`。
4. **game**：`BaseGatewayHandler` / `BasePlayerHandler` / `BaseLoginHandler` 签名改造；
   6 个 handler 迁移；`CircuitStateSyncHandler` 迁移。
5. **gateway**：`GateNetComponent` 入站写 `body`（含 `unsafeWrap`）、
   `VertxWebSocketServerComponent.extractPayloadBytes` 改走 `TransportBody`。
6. **codegen**：`ProtocolIdCodeGenerator` 新增泛型一致性校验 +
   `ProtocolMessages.defaultInstance(int)` 产物。
7. **测试**：§8 全部用例。
8. **配置**：`transport.body-v2.enabled` 开关 + 3 个新指标。

## 11. 明确不做

- 不改客户端帧格式、不改 `cmd_id` 语义、不改 `RpcCmdRouter` 路由逻辑。
- 不动 `EventBusForwardRq.payload` 的 `Any`（该处类型真动态，是 `Any` 的正确用法）。
- 不引入 protobuf 自定义 option、不升级 protobuf 版本、不引入 Buf。
- 不改 `RpcResponse` 的 `oneof` 结构（`payload` 字段语义由 P2/P3 收敛，字段本身不动）。
- 不做「handler 池化复用」——handler 短命对象由 TLAB 承担，池化会重新引入跨请求可变状态。
