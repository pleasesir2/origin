# 消息分发重构 + 必达激活泛化 任务清单

> 第三轮分发层改造（待评审后执行）。前置：`docs/rpc-static-codegen-tasks.md`（D2 Provider 去单例已完成，
> `GsEngine` 由 `GameMessageSinkImpl` 委托调用）。
>
> 本轮不动 wire 协议、不动 proto、不动 gateway/account 发送侧。

## 背景与目标

`GsEngine.dispatchGatewayMessage` 目前是一条顺序特殊判断链，混了四种正交关注点：

| 分支 | 关注点 | 执行线程 | 目标 |
| --- | --- | --- | --- |
| `closeStatus != 0` | 传输控制面 | gRPC event-loop → PlayerActor / 广播 | `handleCloseMessage` switch |
| `cmdId == CircuitCmd.CIRCUIT_STATE_SYNC_RQ` | 运维控制面 | **gRPC event-loop 直接执行业务** | `CircuitStateSyncApplier` |
| `cmdId == EventBusForwardCmd.EVENT_BUS_FORWARD_RQ` | 框架直通 | gRPC event-loop | `EventBusForwardDispatcher` |
| 其余 | 业务 | PlayerActor 虚拟线程 | `EXC_PLAYER_EVENT_{roleId}` |

它们唯一的共同点是「从同一个 gRPC 入口进来」，却被写成了同一段 `if` 链，且**目标地址硬编码为 PlayerActor**。
后果不是审美问题，而是已经出了两个静默丢消息的线上级缺陷（见「现存缺陷」）。

**目标**：

1. 「这条消息在哪个线程、哪个 Actor 上执行」变成 handler 注册期声明的元数据，`GsEngine` 退化为查表 + 投递；
2. 必达激活（按需加载 Actor）从「只认 roleId 的单例 `PlayerActivator`」泛化为「按 Actor 域注册的 SPI」，
   让 chat 的 ChatPlayerActor、公会、房间等未来 Actor 家族复用同一套机制；
3. 传输线程（gRPC event-loop）上不再出现任何业务逻辑。

## 现存缺陷（本轮顺带修复，均为「路由/地址规则散落在配置与调用点」的同源问题）

### B0. `components.conf` 类名错误 → **整条 cmd 分发链失效**（P0，最高优先）

- `game/src/main/resources/components.conf:14` 写的是 `org.playmore.game.rpc.GameRpcDispatcher`，
  实际类名是 **`GameRpcDispatcherComponent`**；
- `ComponentManager.instantiate:141-144` 捕获 `ClassNotFoundException` 后只 `log.error` 并返回 `null`，
  调用方 `loadAndStart:83-85` 见 null 就 `continue` —— **静默跳过，不是 fail-fast**；
- 于是该组件从未进入 `startedComponents`，`afterStart()` 从不执行，`autoRegister("org.playmore.game")`
  从不运行，`handlerMap` **恒为空**；
- 而 `GsEngine` 里的 `AppContext.getBean(GameRpcDispatcherComponent.class)` 因 `@AutoBind` 仍能拿到
  一个 Guice 单例，所以不会 NPE —— 只会让**全部 7 个 `@CmdHandler`**（1101/1103/5001/5003/5005/5101/5201）
  都走进 `未找到 cmdId: {} 对应的 handler` 分支。

> 也就是说客户端目前**任何**业务消息都到不了 handler，不只是登录。这条必须最先修。

### B1. begingame 路由分支丢失 + LoginActor 从未部署（P0）

即使修好 B0，登录链路还有两处独立断点：

**B1-a 路由分支丢失**：

- `GateNetComponent.dispatchToGameServer:244` 对未绑定 roleId 的连接填 `setRoleId(0)`；
- `BaseLoginHandler:21-22` 与 `LoginActor:17-18` 的 javadoc 都声明「`GsEngine` 通过
  `instanceof BaseLoginHandler` 路由到 `LOGIN_ADDRESS`」，但 `GsEngine.dispatchGatewayMessage`
  **已无此分支**；
- 实际行为：`BEGIN_GAME_RQ` 撞进 `roleId <= 0` 分支 → 打一条 `收到无效的 gateway 消息` 后 return。

**B1-b `LoginActor` 从未部署**：全仓检索无任何 `deployVerticle(LoginActor …)` / `new LoginActor(`
调用点，`components.conf` 里也没有它（它是 Verticle 不是 Component，本就不该在那个清单里，但也没有别的部署器）。
`login.verticle.instances` 这个配置项只存在于 javadoc 里，没有任何代码读取。
所以就算恢复了 B1-a 的路由分支，`login.dispatch` 上依然没有 consumer，消息照样丢。

> 这正是「路由规则写在调用点 if 链 + 组件清单字符串」的代价：删分支、写错类名、漏部署，
> 三种失误都不会编译报错，只会静默丢消息。B0 甚至连一条 `WARN` 都不给业务侧。

### B2. 停服 ACK 存档全员失败（P0）

- `PlayerManagerComponent:464` 发到 `VertxUtil.buildAddress(PlayerEvent.SAVE_AND_ACK, roleId)`
  = `playerevent_save_and_ack_{roleId}`；
- 但 `SAVE_AND_ACK` 由**归并 consumer** 处理（`PlayerActor$$SubscribeDispatcher.dispatch` 的
  `case SAVE_AND_ACK`，consumer 注册在 `eventbusentry_player_internal_event_{roleId}`），
  且需要 `eventAddress` header 才能路由；
- 实际行为：该地址无 consumer → 每个玩家 `NO_HANDLERS` → `停服存档失败` 逐条报错，
  重试 2 轮后全部计为 failed。数据靠 `PlayerActor.stop()` 里的 `saveNow()` 兜底，但停服 ACK 协议形同虚设。

### B3. `PlayerEvent` javadoc 与实现不一致（B2 的成因）

`PlayerEvent:16-18` 声明 `EXC_PLAYER_EVENT` / `CLIENT_DISCONNECT` / `SAVE_AND_ACK` 是
「专用地址（`register` + 直发），不经归并」。实际三者都在生成的 dispatcher 的归并 switch 里，
`BaseVerticle.register()` 只注册了一个归并入口 consumer，没有任何专用地址 consumer。

### B4. `call` 路径回包契约不成立

`PlayerActor.playerEvent` 返回 `void` → 归并 consumer `event.reply(rs)` 回的是 `null`，
而 `GsEngine.futureMessage` 把它 `(Future<T>)` 强转后交给 `GameMessageSinkImpl.call` 当
`Future<RpcResponse>` 返回给 gRPC。调用方拿到的是 `null` body。

### B5. 必达激活的地址启发式不可靠

`VertxUtil.parsePlayerRoleId` 取地址最后一个 `_` 之后的子串 `Long.parseLong` 当 roleId，
注释自己承认「世界场景 sceneId 同为数字，touch 未命中无副作用」——正确性靠巧合而非设计。
任何以数字结尾的地址带上必达标记都会被当成玩家去激活。

## 设计决策

### D1. 路由声明：命名路由 + 启动期注册（已采纳）

`@CmdHandler` 增加 `route` 属性，缺省 `"player"`（现有全部业务 handler 零改动）：

```java
@CmdHandler(rqCmd = LoginCmd.BEGIN_GAME_RQ, rsCmd = LoginCmd.BEGIN_GAME_RS, route = "login")
public class BeginGameHandler extends BaseLoginHandler<BeginGameRq, BeginGameRs> { }
```

api 新增（`org.playmore.api.rpc.route`）：

```java
public interface HandlerRoute {
    String name();
    Address address();                  // 目标域事件地址
    String targetId(RpcRequest rq);      // 实例后缀；null = 无后缀（固定地址 / round-robin）
    boolean mustDeliver();               // 是否需要投递前激活目标 Actor
}

public final class HandlerRouteRegistry {   // name → HandlerRoute，启动期注册，之后只读
    public static void register(HandlerRoute route);
    public static HandlerRoute lookup(String name);
}
```

game 启动期注册四条：

| route | address | targetId | mustDeliver | 说明 |
| --- | --- | --- | --- | --- |
| `player` | `PlayerEvent.EXC_PLAYER_EVENT` | `roleId` | true | 缺省路由，客户端业务消息 |
| `player-transient` | `PlayerEvent.EXC_PLAYER_EVENT` | `roleId` | **false** | 不值得为它把 Actor 从存档拉起来的消息（断线通知） |
| `login` | `LoginEvent.EXC_LOGIN_CMD` | null | false | 无玩家上下文（begingame） |
| `ops` | `OpsEvent.EXC_OPS_CMD` | null | false | 运维控制面（熔断同步、GM） |

**为什么不用 api 里的 `RouteTarget` 枚举**：chat 未来要加 `"chatPlayer"`，用枚举就得改 api 模块并让
所有服务重新编译；命名路由让各服务在自己的 Module/Component 里注册，api 不感知具体域。
代价是丢了编译期校验 —— 用 **fail-fast 补偿**：`GameRpcDispatcherComponent.afterStart()`
扫描时若 `route` 未注册，直接抛异常让进程起不来（对齐上一轮「sink 绑定缺失则 Guice 启动失败」的原则）。

**由「部署方」注册路由，而不是由某个集中的注册中心**：B1-b（`LoginActor` 从未部署，
但代码和文档都假设它在）说明「路由存在」和「目标真的在跑」是两件事，光有注册表并不能防这类失误。
约定 `login` 路由由 LoginActor 的部署器在 `deployVerticle` 成功回调里注册、`ops` 由 OpsActor
部署器注册，就让二者变成同一件事：**没部署 ⇒ 路由未注册 ⇒ 启动期 fail-fast（任务 8）**，
而不是运行期静默丢消息。

> `mustDeliver` 必须是**每条路由自己的属性**：为了处理一条断线通知而把已被 TTL 淘汰的 PlayerActor
> 从 Mongo 拉起来再登出是纯浪费。现状 `handleClientDisconnect` 用 `sendEvent`（非必达）是对的，
> 这个语义差异必须在新模型里保住，故有 `player-transient`。

### D2. EventBus 载荷：传不可变 `RpcRequest`，在目标 Actor 线程创建并执行 handler（已采纳）

现状：gRPC event-loop 上 `newInstance()` 出 handler → `setPacket` → 把**可变 handler 对象**
经 `InJvmMessageCodec`（零拷贝＝直接传引用）投给 PlayerActor 虚拟线程 `run()`。

改为投递不可变信封：

```java
public record RpcCmdEnvelope(int rqCmd, int rsCmd, RpcRequest request) { }
```

（`rsCmd` 来自注册表元数据，不在 `RpcRequest` 里，故需要信封而不能只传 `RpcRequest`。）

目标侧统一执行器：

```java
public final class RpcCmdExecutor {                 // 在 Actor / Verticle 自己的线程上调用
    public static Object execute(RpcCmdEnvelope env);   // 查工厂 → new handler → initCmd/setPacket → run()
}
```

收益：

- 跨线程的是不可变 proto，正确性不再只依赖 EventBus 的 happens-before（现状一旦引入重试/重复投递就会
  踩共享可变状态）；
- handler 构造 + OTel span 的成本落在 Actor 自己的虚拟线程上，不占用所有玩家共享的 gRPC event-loop；
- mailbox 溢出被 Vert.x 静默丢弃时（`maxBufferedMessages` 默认 256），日志能打出 cmdId/roleId，
  而不是一个 handler 对象的 `toString`。

配套拆分 `GameRpcDispatcherComponent`：`lookup(cmdId) → HandlerEntry`（传输线程，纯查表）
与 `create(entry, request)`（Actor 线程，反射构造）。

### D3. 线程模型：传输线程只做路由，控制面进虚拟线程 Verticle（已采纳）

- **gRPC event-loop 的唯一职责**：`normalize` → `lookup(cmdId)` → `HandlerRouteRegistry.lookup(route)`
  → 计算 targetId → 投递。禁止任何业务逻辑、禁止阻塞调用。
- 新增 `OpsActor`（`ThreadingModel.VIRTUAL_THREAD`，实例数 `ops.verticle.instances` 默认 1），
  承接 `route="ops"`。这样控制面 handler 可以放心查 Mongo/Redis —— 现状 `CircuitStateSyncApplier`
  的类注释里写着「线程安全靠这个动作只有一次 volatile 写」，是个隐性约束，下一个控制面消息就会踩坑。
- **`LoginActor` / `OpsActor` 统一改成归并域 Verticle**：新增 `EventBusEntry.LOGIN_INTERNAL_EVENT`
  / `OPS_INTERNAL_EVENT`，新增 `LoginEvent` / `OpsEvent` 两个 `InternalAddress` 枚举（各一个常量），
  `@Subscribe` 加 `loginEvent()` / `opsEvent()` 两个属性。
  **已确认 `SubscribeCodegenProcessor.extractAddresses:748` 泛化遍历注解属性，无需改注解处理器。**
  收益：`LoginActor` 现在手写的 `localConsumer` + traceId 恢复 + try/catch 兜底（`LoginActor:42-61`）
  全部由 `BaseVerticle` 的归并 consumer 统一提供（含慢消息指标 + OTel span），删掉这段重复代码。
- 不引入 `route="inline"`（gRPC 线程内联执行）。真有零成本控制面需求时再单独评审，
  默认不给「在传输线程上跑业务」开口子。

### D4. 控制面消息归一：`closeStatus` → 保留段 cmdId

`closeStatus` 是与 `cmdId` 平行的第二套判别字段，本身就是特例来源。做**接收侧归一化**，
不改 proto、不改 gateway 发送侧：

- 新增 `common/.../transport/TransportCmd`（编号段 **9301~9310**，紧邻 `EventBusForwardCmd` 9201~9210）：
  `CLIENT_CLOSING_RQ = 9301`、`GATEWAY_OFFLINE_RQ = 9303`（沿用「请求奇数」约定）；
- 入口 `RpcCmdRouter.normalize(RpcRequest)`：`closeStatus != 0` 时按 `SocketStatus` 映射成对应 cmdId
  （`CLIENT_CLOSING=2` / `GATEWAY_SERVER_CLOSING=1`），未知值打告警 + 指标后丢弃（行为同现状）；
- 之后就是两个普通 handler：
  - `ClientDisconnectHandler`，`route="player-transient"`，body 搬 `GsEngine.handleClientDisconnect`；
  - `GatewayOfflineHandler`，`route="broadcast"`（publish `ShareEvent.GATEWAY_SERVER_OFFLINE`，
    无 targetId、无 must-deliver）。

### D5. `EventBusForwardCmd.EVENT_BUS_FORWARD_RQ` 保留为框架前置钩子，**不**套进 cmd handler 机制

理由：它的 payload 是转发信封而非业务 pb，目标地址由信封内容（`eventAddress` + `targetId`）决定
而非由 cmdId 决定，且 `call` 路径要返回 `Future<RpcResponse>`。硬塞进 `HandlerRoute` 会让接口长出
一个「地址来自 payload」的特例，得不偿失。落地形态：`RpcCmdRouter` 里一条**显式命名的**
`PreDispatchHook`，注释写明「这是框架直通，不是业务 cmd」，而不是一条裸 `if`。

### D6. 必达激活泛化：按 Actor 域注册的 SPI（第 2 个问题的正解）

`PlayerActivator`（单个全局 `volatile` Holder + 只认 `long roleId`）→

```java
public interface ActorActivator {
    /** @return true=已就绪可投递；false=目标不存在（存档缺失） */
    Future<Boolean> ensureActive(String targetId, MultiMap hints);
}

public final class ActorActivatorRegistry {          // 域入口 Address → ActorActivator
    public static void register(Address domainEntry, ActorActivator activator);
    public static ActorActivator lookup(String domainName);
}
```

- 必达消息头从 `mustDeliver=1` 扩展为 `mustDeliver=1` + `activationDomain=<域入口 name()>`
  + `activationTarget=<id>`；
- **域可自动推导**：`InternalAddress.internalEventAddress()` 返回的就是 Actor 家族归并入口
  （`EventBusEntry.PLAYER_INTERNAL_EVENT`），正好当 key。业务方调
  `sendEventMustDeliver(address, targetId, msg, hints)` 时无需指定域名；
- `PlayerActivationInterceptor` → 更名 `ActorActivationInterceptor`：读 header 取域 → 查注册表 →
  `ensureActive`。**彻底删掉 `VertxUtil.parsePlayerRoleId`**，不再解析地址（修 B5）；
- 未注册的域自动退化为普通投递（gateway/account/chat 的现有行为不变）；
- `hints` 用 `MultiMap` 而非 `PbChannelId`：player 域自己从 hints 里取 `channelId` /
  `gatewayServerId`，chat 域可以塞自己的上下文，api 层不为某个域的参数长字段。
  保留 `sendEventMustDeliver(long roleId, Address, Object, PbChannelId)` 便捷重载，调用点零改动。

### D7. 激活/注册表泛型化（让 chat 接入是三十行而不是复制两个类）

`PlayerActivationService`（在途去重 → 查存档 → deploy → 注册索引）与 `PlayerManagerComponent`
（caffeine LRU/TTL 索引 + 淘汰即 undeploy + 停服 ACK 存档）里没有一行逻辑与「玩家」本质相关。抽出：

- `AbstractActorActivator<K>`：`ensureActive` 模板（`touch` 命中 → 返回；未命中 →
  `ConcurrentHashMap` 在途去重 → `loadSnapshot(K)` → `createActor(K, snapshot)` → `deployVerticle`
  → `registry().add`），抽象方法三个；
- `ActorRegistry<K>`：caffeine 索引 + `ExpirePolicy` + 淘汰 undeploy + `touch/add/remove/getDeploymentId`
  + 泛化的停服 ACK 存档（地址 = 域入口 + targetId，顺便修 B2）。

`PlayerActivationService` / `PlayerManagerComponent` 改为其子类，行为不变。

## 任务清单

### M0：P0 缺陷止血（独立可发布，不依赖后续重构）

- [x] **0-a. 修 B0（全部 cmd 分发失效）**：`components.conf:14` 改为
      `org.playmore.game.rpc.GameRpcDispatcherComponent`；启动日志确认出现
      `@CmdHandler 自动扫描完成, 共注册 7 个 Handler`。
- [x] **0-b. 让配置错误 fail-fast**：`ComponentManager.instantiate` 的 `ClassNotFoundException`
      分支改为抛异常（组件清单里写了名字就必须存在，静默跳过是比崩溃更坏的失败模式）；
      同理 `未实现 ComponentLifecycle 接口` 分支。这条是 B0 之所以能长期潜伏的根因。
- [x] **1-a. 修 B1-a（登录路由）**：`GsEngine.dispatchGatewayMessage` 在 `roleId <= 0` 判断**之前**
      恢复 `instanceof BaseLoginHandler → sendEvent(LoginActor.LOGIN_ADDRESS, handler)` 分支
      （带 traceId header）。这是临时补丁，M2 落地后由路由表取代。
- [x] **1-b. 修 B1-b（LoginActor 部署）**：新增部署点，
      读 `login.verticle.instances`（默认 1）以 `DeployVerticleOptions`（VIRTUAL_THREAD）部署；
      在 `GrpcTransportComponent` 启动**之前**完成，避免刚开服的 begingame 落空。
- [x] **2. 修 B2（停服存档）**：`PlayerManagerComponent.saveAllPlayersWithAckSingleAttempt` 改用
      `VertxUtil.futureRequestEvent(PlayerEvent.SAVE_AND_ACK, null, String.valueOf(roleId))`
      （走归并入口 + `eventAddress` header），删掉手拼 `buildAddress` 的写法。
- [x] **3. 修 B3（文档失真）**：更正 `PlayerEvent` javadoc —— 三个所谓「专用地址」实际全走归并入口；
      顺带在 `Address`/`InternalAddress` javadoc 里写明「禁止用 `buildAddress` 手拼 `InternalAddress`
      的收发地址，一律走 `VertxUtil.sendEvent/requestEvent`」。
- [ ] **4. 回归**：begingame → rolelogin → 聊天端到端连通（验证 handler 全部可达）；
      `mvn -T1C compile`；停服存档日志无 `NO_HANDLERS`；启动日志无 `组件类不存在`。

### M1：路由基础设施（api，纯新增，无行为变化）

- [x] **5. `HandlerRoute` + `HandlerRouteRegistry`**（`api/.../rpc/route/`）：接口与注册表，注册表
      启动后只读（`ConcurrentHashMap` + 启动完成后不再写）。
- [x] **6. `@CmdHandler` 增加 `route`**（`api/.../annotation/CmdHandler.java`），`default "player"`。
- [x] **7. `RpcCmdEnvelope` + `RpcCmdExecutor`**（`api/.../rpc/`）：不可变信封 + 目标线程侧统一执行器
      （查工厂 → 构造 → `initCmd`/`setPacket` → `run()` → 返回结果供 request/reply 用）。
- [x] **8. `GameRpcDispatcherComponent` 拆分**：`dispatch(RpcRequest)` → `lookup(cmdId)`（传输线程查表）
      + `create(entry, request)`（Actor 线程构造）；`afterStart()` 扫描时校验每个 handler 的 `route`
      已注册，未注册直接抛异常（fail-fast）。

### M2：域 Verticle 与路由注册（game）

- [x] **9. 新增域地址**：`EventBusEntry` 加 `LOGIN_INTERNAL_EVENT` / `OPS_INTERNAL_EVENT`；
      新增 `LoginEvent`（`EXC_LOGIN_CMD`）/ `OpsEvent`（`EXC_OPS_CMD`）枚举；`@Subscribe` 加
      `loginEvent()` / `opsEvent()` 属性（**处理器无需改动**，已核对 `extractAddresses`）。
- [x] **10. `LoginActor` 改归并域**：删掉手写 `localConsumer` + traceId 恢复 + try/catch，
      改为 `@Subscribe(loginEvent = EXC_LOGIN_CMD) Object execCmd(RpcCmdEnvelope env)` →
      `RpcCmdExecutor.execute(env)`；`LOGIN_ADDRESS` 常量删除。
- [x] **11. 新增 `OpsActor`**（`game/.../server/ops/`，VIRTUAL_THREAD，`ops.verticle.instances`
      默认 1）：`@Subscribe(opsEvent = EXC_OPS_CMD)` → `RpcCmdExecutor.execute(env)`；
      在启动装配里部署。
- [x] **12. `PlayerActor.playerEvent` 换签名**：`(BaseRpcHandler) → (RpcCmdEnvelope)`，内部
      `RpcCmdExecutor.execute(env)`，`setPlayerActor(this)` 由 executor 通过
      `VertxUtil.actor()` 注入（`BasePlayerHandler.response()` 已经是这个取法，保持一致）。
- [x] **13. 注册路由，且由部署方注册**：`player` / `player-transient` / `broadcast` 在 game 组件启动期注册；
      `login` / `ops` 分别在 LoginActor / OpsActor 的 `deployVerticle` 成功回调里注册，
      使「未部署」等价于「路由未注册」→ 被任务 8 的 fail-fast 拦住（针对 B1-b 那类失误）。

### M3：GsEngine 收敛为路由器

- [x] **14. 新增 `TransportCmd`**（common，9301~9310）+ `RpcCmdRouter.normalize`：`closeStatus` →
      cmdId 映射，未知值告警 + 指标。
- [x] **15. 控制面 handler 化**：
      - `ClientDisconnectHandler`（`route="player-transient"`，搬 `handleClientDisconnect`）；
      - `GatewayOfflineHandler`（`route="broadcast"`，搬 `handleGatewayOffline`）；
      - `CircuitStateSyncHandler`（`route="ops"`，`CircuitStateSyncApplier.apply` 挪进 `action()`，
        原类退役）。
- [x] **16. `EventBusForward` 显式化**：各服务 `*RpcCmdRouter` 经 `EventBusForwardHook`（cast/call 两路），
      注释写清它为何不是业务 cmd。
- [x] **17. `GsEngine` 收敛**：`dispatchGatewayMessage` / `futureMessage` 变成对 `RpcCmdRouter` 的
      两行委托；类退化为纯胶水或直接删除、由 `GameMessageSinkImpl` 直接调 `RpcCmdRouter`。
- [x] **18. 修 B4（call 回包契约）**：定义 request/reply 契约 —— `RpcCmdExecutor.execute` 对
      `BaseReturnHandler` 返回 `RpcResponse`，归并 consumer 原样 `reply`；`GameMessageSinkImpl.call`
      去掉 `(Future<T>)` 强转。

### M4：必达激活泛化

- [x] **19. `ActorActivator` + `ActorActivatorRegistry`**（`api/.../actor/`）替代 `PlayerActivator`；
      保留 `PlayerActivator` 为 `@Deprecated` 适配壳一个版本，避免一次性改所有调用点。
- [x] **20. `VertxUtil` 必达入口泛化**：新增 `activationDomain` / `activationTarget` header；
      `sendEventMustDeliver(Address, String targetId, Object, MultiMap hints)` 为主签名，
      保留 player 便捷重载；`futureRequestEventMustDeliver` 同步改造。
- [x] **21. `PlayerActivationInterceptor` → `ActorActivationInterceptor`**：按 header 域查注册表；
      **删除 `VertxUtil.parsePlayerRoleId`**（修 B5）；指标名从 `player.must_deliver.*` 泛化为
      `actor.must_deliver.*` 并带 `domain` tag（Grafana 面板需同步）。
- [x] **22. 抽 `AbstractActorActivator<K>` / `ActorRegistry<K>`**，`PlayerActivationService`
      / `PlayerManagerComponent` 改为子类，行为不变（含 `ExpirePolicy`、预热、停服 ACK 存档）。
- [x] **23. game 注册域**：`ActorActivatorRegistry.register(EventBusEntry.PLAYER_INTERNAL_EVENT, ...)`，
      替换 `PlayerManagerComponent.start()` 里的 `PlayerActivator.Holder.set`。

### M5：验证与文档

- [x] **24. 单测**：`HandlerRouteRegistry` fail-fast；`RpcCmdRouter.normalize` 的 closeStatus 映射；
      `ActorActivationInterceptor` 的域命中/未注册退化/激活失败仍 `next()` 三条路径；
      `RpcCmdExecutor` 对 `BaseReturnHandler` / 无回包 handler 的返回值契约。
- [ ] **25. 端到端回归**：begingame → rolelogin → 聊天（`route="player"`）；
      客户端断线（`player-transient`，验证**不会**把已淘汰 Actor 拉起来）；网关下线广播；
      account 下发熔断同步（验证已不在 gRPC 线程执行）；EventBus 直通 cast/call；停服 ACK 存档。
- [ ] **26. 压测对比**：改造前后 gRPC event-loop 占用与 P99（D2 把 handler 构造挪出传输线程，
      预期 event-loop 占用下降），数据留档到本文档。
- [x] **27. 文档**：更新 `README*.md` 的分发链路图（`GsEngine → EXC_PLAYER_EVENT` 已不准确）；
      本文件补执行记录；新增「如何给一个新 Actor 家族接入必达激活」的 chat 示例段落。

## 明确不做

- 不改 wire 协议、不改 `transport.proto`（`close_status` 字段保留，只在接收侧归一化）；
- 不改 gateway / account 的发送侧代码；
- 不把 `EventBusForwardCmd.EVENT_BUS_FORWARD_RQ` 塞进 cmd handler 机制（D5）；
- 不引入 `route="inline"`（不给「传输线程跑业务」开口子，D3）；
- 不改 `@CmdHandler` 的扫描方式（ClassGraph 运行期扫描保留，静态化另案）；
- 不动 `BaseRpcHandler` 的 OTel span / MDC / `onClientMsgBegin/End` 生命周期语义。

## 风险与备注

- **M2 任务 12 是行为敏感点**：`PlayerActor.playerEvent` 换签名后，`InJvmMessageCodec` 传的是
  record 而非 handler 实例。需确认 `EventBusPayloadProcessor`（如果它校验 payload 类型）接受
  `RpcCmdEnvelope`。
- **热更兼容**：`@Subscribe` 新增属性会改变生成的 `$$SubscribeDispatcher`，热更包需与新
  processor 版本一致编译；M2 上线需全量重启而非热更。
- **指标改名**（任务 21）会断开现有 Grafana 面板与告警规则，需同步改 dashboard；
  或保留双写一个版本过渡。
- **mailbox 背压未解决**：`maxBufferedMessages` 溢出仍是 Vert.x 静默丢弃。本轮只让日志可诊断
  （D2），「`call` 路径 mailbox 满时回业务错误码而不是超时」留作后续单独任务。
- **`route` 字符串拼错只在启动期暴露**（任务 8 的 fail-fast），比枚举弱。若后续觉得不够，
  可加一个 `@CmdHandler` 的编译期校验处理器（processor 模块已有四个处理器，成本可控）。

## 待确认

- `OpsActor` 是否顺带承接 GM 消息（`GmEvent` / `BaseGmCmdProcessor` 目前走另一条路），
  还是保持两套？
- `ActorRegistry<K>` 的 K 是否统一约束为 `long`（现有玩家/场景都是数字 id），
  还是留泛型给 chat 的字符串房间 id？泛型更通用但地址拼接要多一次 `toString`。

## 执行记录（2026-07-30 落地）

### 已完成的偏差/补充说明

- **B0~B5 全部修复**（M0），且 `ComponentManager` 的配置错误改为 fail-fast（B0 根因）。
- **`EventBusPayloadProcessor` 白名单补充**（风险节第 1 条确认）：该校验器存在且拒绝 record 类型，
  已把 `org.playmore.api.rpc.RpcCmdEnvelope` 加入 `ALLOWED_TYPES`
  （字段为 int/int/不可变 proto，满足线程安全要求）。
- **`VertxUtil.checkInternalAddress` 顺带修正**：原实现校验的是归并入口 `EventBusEntry`
  （`Address` 接口默认 `hasUniqueAddress()=true`），导致无后缀归并域（Groovy/Http/Login/Ops）
  的发送侧会被误判为「缺少唯一标识」。已改为以事件枚举自身声明的 `hasUniqueAddress()` 为准，
  这是无后缀归并域（`route="login"/"ops"`）能走通的前提。
- **指标双写未做**：`player.must_deliver.*` → `actor.must_deliver.*`（带 domain tag），
  Grafana 面板需同步（风险节已述，上线前处理）。
- **任务 26（压测对比）未执行**：需部署环境，留待上线前在压测环境补数据。
- **任务 4 / 25（端到端回归）未执行**：需部署环境（Mongo/Redis/etcd/gateway 全链路）；
  本轮验证范围为 `mvn -T1C compile` 全量编译 + 全量单测 142 个全过（含新增 15 个）。
- **`PlayerActivator` 保留为 `@Deprecated` 适配壳**（桥接到 `ActorActivatorRegistry` player 域），
  一个版本后删除。

## M6：分发层通用化（2026-07-30 追加落地）

> 起因：D5 落地形态是「每个服务的 `*RpcCmdRouter` 里写一行 `EventBusForwardHook.tryCast`」，
> 于是 chat 复制了一份 game 的路由器骨架。新服务接入要靠抄，抄漏那一行不会编译报错，
> 只会运行期静默拒绝转发 —— 与 B0/B1 同类的失败模式。

### D8. 框架直通与业务 cmd 合并进<b>同一张冻结分发表</b>

`api/.../rpc/dispatch/`：

| 类 | 职责 |
| --- | --- |
| `RpcDispatchTarget` | 一个 cmdId 的分发目标，只有两种实现 |
| `RpcDispatchHook` | 框架直通（payload 非业务 pb / 地址来自载荷 / 就地处理），带 `cmdId()` |
| `RpcDispatchHooks` | 内置钩子清单（当前：`EventBusForwardHook`）。**新增框架直通的唯一改动点** |
| `CmdHandlerTarget` | 业务 cmd 投递（原 game `RpcCmdRouter.deliver`），持有已解析的 `HandlerRoute` |
| `CmdDispatchTable` | cmdId → target 冻结表，构建器预置全部框架钩子，撞号 fail-fast |
| `FrozenIntMap<V>` | 开放寻址冻结表，查表零装箱零分配 |
| `RpcCmdRouter` | 全服务共用入口：`normalize` → 查表 → `cast/call` |
| `AbstractRpcDispatcherComponent` | `@CmdHandler` 扫描 + 路由注册 + 冻结分发表 + 工厂 SPI |

**次序变更**：原先 `FORWARD 钩子 → normalize → 查表`，现为 `normalize → 查表`。
转发消息的 `closeStatus` 恒为 0，`normalize` 对其是恒等变换，语义等价；
好处是控制面消息（断线 / 网关下线）也走与业务消息完全一致的单一路径。

**热路径开销对比**（每条消息，gRPC event-loop 上）：

| 步骤 | 改造前 | 改造后 |
| --- | --- | --- |
| 框架钩子判别 | 每服务一次 if（新增钩子线性增长） | 并入查表，0 |
| 取分发器 | `AppContext.getBean`（Guice 单例查找） | 0（静态表） |
| cmdId → handler | `ConcurrentHashMap<Integer,_>`（每次装箱一个 Integer） | `FrozenIntMap`，零装箱 |
| route 名 → `HandlerRoute` | `ConcurrentHashMap<String,_>` 字符串哈希 | 0（启动期解析成引用） |
| handler 工厂查表（Actor 线程） | 装箱查 CHM | `FrozenIntMap`，零装箱 |

### 落地清单

- [x] 新增上表 8 个类；`EventBusForwardHook` 由静态 `tryCast/tryCall` 改为 `RpcDispatchHook` 单例，
      登记进 `RpcDispatchHooks` 内置清单 —— 各服务不再需要任何接线代码。
- [x] 删除 `game.rpc.RpcCmdRouter` 与 `chat.rpc.ChatRpcCmdRouter`；两侧 Sink 直接调 `api` 路由器。
- [x] `GameRpcDispatcherComponent` 改为 `AbstractRpcDispatcherComponent` 子类（剩 3 个覆写方法）；
      新增同形的 `ChatRpcDispatcherComponent` + chat `components.conf` 一行。
- [x] fail-fast 从「扫描时校验 route」移到「冻结分发表时校验」，覆盖手动注册路径；
      业务 cmd 与框架直通撞号同样在构建期抛异常。
- [x] 未安装分发表时缺省为 `CmdDispatchTable.frameworkOnly()` —— 新服务即使没接 `@CmdHandler`，
      EventBus 直通也是通的（不再取决于有没有抄那行 if）。
- [x] 单测：`FrozenIntMapTest`(4) / `CmdDispatchTableTest`(4) / `RpcCmdRouterTest`(8，含原
      `RpcCmdRouterNormalizeTest` 的四条 closeStatus 用例) / `EventBusForwardHookTest`(4)；
      `mvn -T1C test` 全绿。
- [ ] 端到端回归与压测同任务 25/26，仍需部署环境。

### 如何给一个新 Actor 家族接入必达激活（chat 示例）

假设 chat 要加 `ChatPlayerActor`（按 roleId 激活）：

1. **定义域地址与事件**（api）：`EventBusEntry` 加 `CHAT_PLAYER_INTERNAL_EVENT`，
   新建 `ChatPlayerEvent implements InternalAddress`（`hasUniqueAddress()=true`，后缀 = roleId）。
2. **实现激活器**（chat）：继承 `AbstractActorActivator<Long, DeployContext>`，实现三个特化方法
   （`loadSnapshot` 查 chat 存档 / `createActor` 构造 ChatPlayerActor / `registry`）
   与两个适配方法（`parseKey` / `contextFromHints`）。
3. **建索引**（chat）：`new ActorRegistry<>(maxSize, ttlSeconds, ExpirePolicy.TIMED, "chatPlayer", eviction)`，
   或直接让管理组件 `extends ActorRegistry<Long>`。
4. **注册域**（chat 启动期）：
   `ActorActivatorRegistry.register(EventBusEntry.CHAT_PLAYER_INTERNAL_EVENT, chatActivationService)`。
5. **发送侧**：`VertxUtil.sendEventMustDeliver(ChatPlayerEvent.X, String.valueOf(roleId), msg, hints)` ——
   激活域从 `internalEventAddress()` 自动推导，`ActorActivationInterceptor` 按域查表完成激活。

接入方不需要再写拦截器/in-flight 去重/索引淘汰逻辑（≈30 行特化代码）。
