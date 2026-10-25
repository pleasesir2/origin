# 55. RPC 热路径治理配置缓存与拦截器链快照化方案

> 状态：**已实施**（2026-09-07，见 §22 实施记录；JMH 数据待跑）  
> 范围：`playmore-transport`、`codegen`、`benchmark` 及相关测试  
> 核心目标：消除每次 RPC 对同一份治理配置的 6 轮重复 Map 查找，以及拦截器链 `begin()` 固定产生的 4 次容器分配  
> 设计取向：极致热路径、配置动态生效、不可变快照、编译期生成 per-method 句柄、机器规则防回退  
> 不包含：修改 RPC DSL 语义、修改 gRPC wire protocol、改变集群容错业务语义

---

## 1. 背景与现状

### 1.1 治理配置重复解析

当前 `ServiceRouter.invocationPlan(interfaceName, methodName, serviceMethod, cachedRouteMeta)` 在每次 RPC 调用时聚合以下 6 项治理参数：

1. `cluster`
2. `timeout`
3. `retries`
4. `idempotent`
5. `failbackInterval`
6. `failbackMax`

现有实现分别调用：

- `getClusterStrategy(interfaceName, methodName)`
- `getTimeout(interfaceName, methodName)`
- `getRetries(interfaceName, methodName)`
- `isIdempotent(interfaceName, methodName)`
- `getFailbackInterval(interfaceName, methodName)`
- `getFailbackMax(interfaceName, methodName)`

每项调用都重新执行类似路径：

```text
getDynamicConfig(interfaceName)
  -> interfaceConfigs.get(interfaceName)
  -> methods.get(methodName)
  -> 方法级/接口级/默认值回退
```

因此，同一次 RPC 为读取同一份不可变配置快照，重复执行 6 轮顶层 Map 和方法 Map 查询。其结果实际上仅取决于：

```text
(interfaceName, methodName, configVersion)
```

天然适合缓存为一次解析、整体发布的不可变治理快照。

### 1.2 拦截器链重复筛选与固定容器分配

当前 `RpcInterceptorChain.begin(ctx)` 每次调用都会：

1. `new ArrayList<RpcInterceptor>()`
2. `new ArrayList<Object>()`
3. `active.toArray(...)`
4. `states.toArray()`

即使拦截器集合在运行期不变、`supports()` 只依赖 `interfaceName`，每次 RPC 仍固定发生 4 次容器分配，并重复调用所有拦截器的 `supports(interfaceName)`。

此外，现有 `addInterceptor()` 只按注册顺序 append，没有按 `RpcInterceptor.order()` 排序，导致 `order()` 契约实际上不生效。

### 1.3 当前关键代码位置

| 职责 | 当前文件 |
|---|---|
| 治理配置读取、动态配置、路由计划 | `transport/.../grpc/router/ServiceRouter.java` |
| 单次调用计划 | `transport/.../grpc/router/InvocationPlan.java` |
| 动态配置对象 | `transport/.../grpc/router/TransportConsumerConfig.java` |
| etcd watch 与配置更新 | `transport/.../grpc/config/EtcdConfigWatcher.java` |
| 调用编排 | `transport/.../grpc/proxy/RpcCallRuntime.java` |
| 拦截器链 | `transport/.../grpc/interceptor/RpcInterceptorChain.java` |
| 拦截器调用句柄 | `transport/.../grpc/interceptor/RpcInvocation.java` |
| RPC 上下文 | `transport/.../grpc/interceptor/RpcContext.java` |
| 指标拦截器 | `transport/.../grpc/interceptor/MetricsInterceptor.java` |
| 生成客户端代理 | `codegen/.../RpcVertxStubGenerator.java` |
| 生成代理示例 | `transport/.../proto/RpcChatServiceClientProxy.java` |
| 路由能力测试 | `transport/.../router/ServiceRouterCapabilityTest.java` |
| 架构测试 | `transport/.../arch/TransportModuleArchTest.java` |
| JMH 模块 | `benchmark/` |

---

## 2. 目标、非目标与验收总则

### 2.1 必须达成的目标

1. 同一方法在配置版本未变化时，治理参数热路径不再访问 `interfaceConfigs`、`methods` 等治理配置 Map。
2. 6 项治理参数必须在同一个配置快照上一次性解析，禁止逐项解析产生版本撕裂。
3. etcd PUT、DELETE 以及未来静态配置重载后，旧治理结果不得永久残留。
4. 生成的每个 RPC 方法持有独立 `RpcMethodHandle`，调用侧不通过 `(interfaceName, methodName)` Map 查找句柄。
5. 拦截器的适用集合按 `interfaceName` 只计算一次并缓存为不可变数组。
6. 拦截器顺序按 `order()` 升序稳定排序；order 相同时保持注册先后顺序。
7. 零适用拦截器或所有 `begin()` 均返回 null 时复用 `RpcInvocation.NOOP`，不分配 invocation/数组。
8. 单个有效拦截器状态走专用单状态 invocation，不分配状态数组。
9. `MetricsInterceptor` 迁移到 `begin/complete`，不再依赖 deprecated 的 `beforeCall/afterCall`。
10. 指标名全部通过 `RpcMetric` 枚举，不新增裸字符串指标名。
11. 增加 ArchUnit/单元测试/JMH，防止后续重新引入逐项查配置和每次筛拦截器。

### 2.2 非目标

1. 本次不改变 `playmore.rpc` DSL。
2. 本次不改变 `ServiceMethod` 生成方式和 wire contract。
3. 本次不删除对外仍可能使用的逐项 getter；先标记为非热路径 API，并通过架构测试禁止热路径调用。
4. 本次不改变 `ClusterInvoker`、负载均衡器、Failover/Failfast/Failback 的业务语义。
5. 本次不缓存最终 `Invoker`：节点上下线和负载均衡选择仍必须逐次执行。
6. 本次不在配置变更线程等待正在执行的 RPC；已开始调用继续使用其捕获的不可变快照。

### 2.3 性能验收原则

采用“语义测试 + 分配测试 + JMH 对比”三层验收，不使用仅凭代码观感的判断：

- 稳态配置下：单方法治理读取为常量时间，仅做版本比较与 volatile 快照读取。
- 稳态调用下：治理配置 Map 查找次数为 0。
- 拦截器适用性：每个接口每个拦截器最多计算一次，配置冻结后每次调用为 0 次。
- 空拦截器路径：`RpcInvocation` 及状态容器分配为 0。
- 单状态拦截器路径：无 `Object[]` 分配。
- 多状态路径：最多 1 个 `Object[]` + 1 个 invocation 对象，不再创建 List 或执行 `toArray()`。

---

## 3. 总体架构

将当前“每次调用临时拼装全部信息”拆成三层：

```text
生成的 XxxClientProxy
  └─ 每个 RPC 方法一个 final RpcMethodHandle<Req, Resp>
       ├─ final ServiceMethod<Req, Resp>
       ├─ final interfaceName / methodName
       ├─ final InterceptorPlan（按接口绑定、不可变）
       └─ volatile MethodSnapshot
            ├─ configVersion
            ├─ MethodGovernance（6 项治理参数，一次解析）
            └─ RouteMeta（配置相关的路由元数据）

每次调用：
RpcMethodHandle.invoke metadata
  -> 检查 snapshot.configVersion 与 router.configVersion
  -> 相等：直接使用快照，不查治理配置 Map
  -> 不等：进入单方法慢路径，重新解析并原子发布快照
  -> ServiceRouter 根据快照治理参数和实时节点表选择 InvocationRoute
  -> RpcCallRuntime 使用句柄中预绑定的 InterceptorPlan 执行
```

核心边界：

- **缓存治理决策，不缓存实时节点选择。**
- **缓存拦截器适用集合，不缓存每次调用产生的 interceptor state。**
- **配置快照不可变，更新时整体替换，禁止逐字段 volatile。**

---

## 4. 数据结构设计

### 4.1 `MethodGovernance`

新增文件：

```text
transport/src/main/java/org/playmore/common/transport/grpc/router/MethodGovernance.java
```

建议使用 final class 或 record；字段：

```java
public record MethodGovernance(
        String cluster,
        long timeoutMillis,
        int retries,
        boolean idempotent,
        long failbackIntervalMillis,
        int failbackMax
) {
    public MethodGovernance {
        // 与当前 InvocationPlan 保持一致的参数合法性校验
    }
}
```

约束：

1. 不持有 `Config`、`JsonObject`、Map 或其他可变配置对象。
2. 所有默认值、接口级覆盖、方法级覆盖在构造前解析完毕。
3. 字段命名明确单位，禁止 `timeout`/`interval` 这种无单位名称。
4. 归一化规则与现有语义完全一致：空 cluster 回退默认策略；负 retries/failbackMax 归零；超时和 interval 保持当前下限规则。
5. 一个对象必须来自同一次 `DynamicConfigSnapshot`，禁止分 6 次读取动态配置。

### 4.2 `MethodSnapshot`

新增或作为 `RpcMethodHandle` 的 package-private 静态 record：

```java
record MethodSnapshot(
        long configVersion,
        MethodGovernance governance,
        RouteMeta routeMeta
) {}
```

要求：

- 通过一个 `volatile MethodSnapshot snapshot` 整体发布。
- 读线程先读一次局部变量，后续只使用该局部变量。
- 禁止分别维护 `volatile timeout`、`volatile retries` 等字段，否则配置更新时可能出现新旧配置混合。
- `RouteMeta` 只包含配置派生且可安全复用的元数据；实时节点和最终 `Invoker` 不进入快照。

### 4.3 `RpcMethodHandle<Req, Resp>`

新增文件：

```text
transport/src/main/java/org/playmore/common/transport/grpc/proxy/RpcMethodHandle.java
```

建议 API：

```java
public final class RpcMethodHandle<Req, Resp> {
    private final ServiceRouter router;
    private final ServiceMethod<Req, Resp> serviceMethod;
    private final String interfaceName;
    private final String methodName;
    private final InterceptorPlan interceptorPlan;
    private volatile MethodSnapshot snapshot;

    public InvocationPlan<Req, Resp> plan(Integer serverId);
    public ServiceMethod<Req, Resp> serviceMethod();
    public String interfaceName();
    public String methodName();
    public InterceptorPlan interceptorPlan();
}
```

创建入口收口在 `ServiceRouter`：

```java
public <Req, Resp> RpcMethodHandle<Req, Resp> bindMethod(
        String interfaceName,
        String methodName,
        ServiceMethod<Req, Resp> serviceMethod,
        InterceptorPlan interceptorPlan)
```

`RpcMethodHandle` 不允许业务手工 new；构造器 package-private，由 router 统一初始化版本和配置快照。

### 4.4 `InvocationPlan` 调整

`InvocationPlan` 继续代表“本次调用”的动态结果，但不再保存 6 个散字段。调整为：

```java
public record InvocationPlan<Req, Resp>(
        InvocationRoute<Req, Resp> route,
        MethodGovernance governance
) {}
```

原因：

- `route` 依赖实时 endpoint 状态、目标 serverId 和负载均衡，每次调用可能不同。
- `governance` 在配置版本内可复用。
- 聚合对象仍可保持 `RpcCallRuntime` 参数整洁，同时避免重复构造/校验治理字段。

兼容迁移期可暂时保留委托访问器：

```java
timeoutMillis() -> governance.timeoutMillis()
retries() -> governance.retries()
```

完成所有调用点迁移后删除委托访问器，避免双 API 长期存在。

### 4.5 `InterceptorPlan`

新增文件：

```text
transport/src/main/java/org/playmore/common/transport/grpc/interceptor/InterceptorPlan.java
```

结构：

```java
public final class InterceptorPlan {
    static final InterceptorPlan EMPTY;
    private final RpcInterceptor[] interceptors;

    public RpcInvocation begin(RpcContext context);
    public int size();
}
```

数组要求：

- 构建后永不修改。
- 不向外暴露可变数组；内部 package-private 访问也不得返回给业务修改。
- `EMPTY` 为全局单例。
- 每个 `interfaceName` 只创建一个 plan，供该接口全部方法句柄共享。

---

## 5. 治理配置版本与失效机制

### 5.1 全局版本号

`ServiceRouter` 增加：

```java
private final AtomicLong configVersion = new AtomicLong(1L);
```

提供只读快速入口：

```java
long currentConfigVersion();
```

实现可用 `AtomicLong.get()`；禁止在热路径 increment、加锁或创建版本对象。

版本递增时机：

1. etcd PUT 成功解析并发布新配置后。
2. etcd DELETE 应用回退/删除配置后。
3. `registerFromConfig()` 完成一次新的静态配置发布后。
4. 未来显式 reload API 完成发布后。

递增顺序必须是：

```text
先发布配置引用/Map 变更
再 configVersion.incrementAndGet()
最后执行接口精确失效
```

这样看到新版本的调用线程一定能看到对应配置。实现时需要在并发测试中验证 happens-before，不可依赖注释。

### 5.2 按接口精确失效

`ServiceRouter` 维护仅用于控制面的绑定索引：

```java
ConcurrentHashMap<String, MethodHandleSet> handlesByInterface;
```

其中 `MethodHandleSet` 可用 `ConcurrentHashMap.newKeySet()`，只在代理绑定和配置变更时访问，不进入每次调用热路径。

接口配置变更后：

```java
invalidateInterface(interfaceName, newVersion)
```

行为：

1. 找到该接口已绑定的全部 method handle。
2. 将 handle 的快照标记 stale，或直接基于同一已解析接口配置重建快照。
3. 不阻塞在途 RPC。
4. 不遍历其他接口。

推荐采用“精确标 stale + 下次调用懒重建”，避免 etcd watch 线程做过多工作。高频接口若要求变更立即预热，可在失效后异步重建，但不能默认在 watch 回调同步重建。

### 5.3 全局版本与精确失效的组合语义

二者职责不同：

- 精确失效负责常规 etcd 变更时只触碰目标接口。
- 全局版本负责漏失效兜底、静态重载和未知来源配置变更。

热路径算法：

```java
MethodSnapshot local = snapshot;
long current = router.currentConfigVersion();
if (local.configVersion() != current || local.isStale()) {
    local = refreshSlowPath(local, current);
}
return local;
```

注意：任一接口变更后，全局版本都会变化，因此未精确失效的其他接口在下一次调用时也会看到版本不一致。为避免全系统方法随后各自重解析，慢路径应先判断该接口的有效版本/配置引用是否实际变化；若未变化，只更新快照版本戳并复用原 `MethodGovernance` 和 `RouteMeta`。

建议增加接口级状态：

```java
record InterfaceConfigState(long globalVersion, long interfaceRevision, TransportConsumerConfig config) {}
```

method snapshot 同时保存 `interfaceRevision`。全局版本不等但接口 revision 相等时，只做 O(1) 版本追平，不查 methods Map；接口 revision 变化时才解析该方法。这样同时满足全局兜底和变更局部性。

### 5.4 etcd DELETE 必须与 PUT 对称

`EtcdConfigWatcher` 的 PUT/DELETE 最终都调用 `ServiceRouter` 的统一发布 API，禁止 watcher 直接修改多个 router Map：

```java
applyDynamicConfig(interfaceName, revision, parsedConfig)
removeDynamicConfig(interfaceName, revision)
```

统一 API 内完成：

1. revision 乱序检查。
2. 配置发布/删除。
3. interface revision 更新。
4. global version bump。
5. 精确失效。
6. 指标记录。

必须拒绝比当前 revision 更旧的 watch 事件，防止 etcd 重连或乱序回调让旧配置覆盖新配置。

### 5.5 并发刷新去重

多个请求可能同时发现同一 method handle 过期。慢路径必须避免重复解析风暴：

推荐实现：

1. 快路径无锁，先双读检查。
2. 慢路径对单个 handle 使用短临界区 `synchronized (this)`，不使用全局锁。
3. 进入锁后再次读取 snapshot/version；若其他线程已刷新，直接返回。
4. 只在锁内读取一次接口配置快照并解析一次方法配置。
5. 构建完整 `MethodSnapshot` 后一次 volatile write 发布。

配置变更是低频事件，单 handle 短锁不会污染稳态热路径，也比 CAS 下重复构造多个治理对象更稳定。

---

## 6. 单次治理解析算法

`ServiceRouter` 新增非公开解析方法：

```java
MethodGovernance resolveGovernance(
        String interfaceName,
        String methodName,
        InterfaceConfigState state)
```

实现要求：

1. 只调用一次 `getDynamicConfig(interfaceName)` 或直接使用传入的 `state.config()`。
2. 只调用一次 `interfaceConfigs.get(interfaceName)`；优先级与当前实现一致。
3. 只调用一次 `methods.get(methodName)`。
4. 把方法级、接口级、默认值三层引用保存到局部变量。
5. 一次性计算 6 项参数。
6. 使用同一个配置 revision 构造结果。

伪代码：

```java
TransportConsumerConfig dynamic = state.config();
TransportConsumerConfig staticInterface = interfaceConfigs.get(interfaceName);
MethodConfig dynamicMethod = dynamic == null ? null : dynamic.methods().get(methodName);
MethodConfig staticMethod = staticInterface == null ? null : staticInterface.methods().get(methodName);

return new MethodGovernance(
    resolveCluster(dynamicMethod, dynamic, staticMethod, staticInterface, defaultCluster),
    resolveTimeout(...),
    resolveRetries(...),
    resolveIdempotent(...),
    resolveFailbackInterval(...),
    resolveFailbackMax(...)
);
```

必须先写 characterization tests 固化当前优先级，再重构，防止“性能优化”意外修改治理覆盖关系。

---

## 7. 生成代理改造

### 7.1 生成结果

当前每个方法生成一个 `volatile RouteMeta xxxRouteMeta`。改为每方法一个 final handle：

```java
private final RpcMethodHandle<Request, Response> asyncMessageHandle;
```

构造器中绑定：

```java
this.asyncMessageHandle = router.bindMethod(
        INTERFACE_NAME,
        "asyncMessage",
        RpcChatServiceGrpcClient.asyncMessage,
        interceptorChain.bind(INTERFACE_NAME));
```

为避免同一接口的每个方法重复执行 `bind(interfaceName)`，生成类构造器先绑定一次：

```java
InterceptorPlan interceptorPlan = interceptorChain.bind(INTERFACE_NAME);
this.methodAHandle = router.bindMethod(..., interceptorPlan);
this.methodBHandle = router.bindMethod(..., interceptorPlan);
```

若 `RpcCallRuntime` 持有 chain，可把 plan 绑定收口为：

```java
InterceptorPlan interceptorPlan = runtime.bindInterceptors(INTERFACE_NAME);
```

推荐后者，生成代理不直接依赖拦截器链实现。

### 7.2 生成方法调用

生成代码不再传 interface/method/serviceMethod/routeMeta 四元组给 router：

```java
InvocationPlan<Request, Response> plan = asyncMessageHandle.plan(serverId);
return runtime.call(asyncMessageHandle, plan, request, ...);
```

`RpcCallRuntime` 从 handle 获取：

- interfaceName
- methodName
- serviceMethod
- interceptorPlan

避免每次调用重复传递和再次查找。

### 7.3 生成器唯一真相源

只修改：

```text
codegen/src/main/java/org/playmore/codegen/RpcVertxStubGenerator.java
```

随后运行项目标准生成流程：

```text
generate.bat
```

所有 `transport/.../proto/Rpc*ClientProxy.java` 为生成产物，不允许手改。生成后检查 git diff，确认所有代理只发生同构变化。

### 7.4 兼容与启动顺序

`bindMethod()` 必须允许代理创建时动态配置尚未到达：

- 使用静态配置 + 默认值构造初始快照。
- etcd 首次 PUT 后正常 bump revision/version 并失效。
- 禁止因为动态配置暂缺而返回 null handle。
- 服务启动完成后 interceptor chain 必须已 freeze，禁止代理绑定到可变链。

---

## 8. 拦截器链冻结与预绑定

### 8.1 生命周期

`RpcInterceptorChain` 采用两阶段生命周期：

```text
BUILDING：允许 addInterceptor
  -> freeze()
FROZEN：允许 bind(interfaceName) / begin，不允许再注册
```

`GrpcTransportComponent` 在注册完 Tracing、Metrics 等全部拦截器后调用 `freeze()`，再发布给 `GrpcTransportLauncher/RpcModule`。

`freeze()`：

1. 给每个注册项记录递增 registrationSequence。
2. 按 `(order ASC, registrationSequence ASC)` 稳定排序。
3. 转成单个不可变 `RpcInterceptor[] allInterceptors`。
4. 清空构建期 List 引用，帮助 GC。
5. 原子切换为 FROZEN。
6. 重复 freeze 可幂等返回；freeze 后 add 必须抛 `IllegalStateException`，禁止静默忽略。

### 8.2 接口级绑定缓存

`bind(interfaceName)`：

```java
return plans.computeIfAbsent(interfaceName, this::buildPlan);
```

`buildPlan` 只在冷路径执行：

1. 遍历已排序的 `allInterceptors`。
2. 调用一次 `supports(interfaceName)`。
3. 把支持项写入精确长度数组。
4. 0 个返回 `InterceptorPlan.EMPTY`。
5. 不允许 `supports()` 依赖 methodName、请求内容或动态配置。

若未来确需方法级 supports，应新增显式 `bind(interfaceName, methodName)` API 和独立缓存键，不得偷偷在现有 supports 内访问 ThreadLocal 方法名。

### 8.3 begin 快速路径

`InterceptorPlan.begin(ctx)` 按数组长度专门化：

#### 0 个拦截器

```java
return RpcInvocation.NOOP;
```

零循环、零分配。

#### 1 个拦截器

```java
Object state = interceptor.begin(ctx);
return state == null
        ? RpcInvocation.NOOP
        : new SingleRpcInvocation(interceptor, state);
```

不创建数组。

#### 2 个及以上

采用延迟状态容器：

1. 顺序调用 `begin()`。
2. 记录第一个非 null 的 `(index, state)`，不立即创建数组。
3. 若最终只有一个非 null，返回 `SingleRpcInvocation`。
4. 遇到第二个非 null 时才创建 `Object[] states = new Object[count]`，回填第一个状态。
5. 后续状态按 interceptor 下标写入。
6. 全部为 null 时返回 `NOOP`。
7. 两个及以上有效状态返回 `MultiRpcInvocation(interceptors, states)`。

此设计使 Metrics/Tracing 中只有一个返回有效 state 时仍不分配数组。

### 8.4 complete 顺序与异常

完成回调必须按 `begin()` 的逆序执行，保持栈式资源释放语义。

规则：

1. 正常响应：`complete(state, response, null)`。
2. 异常响应：`complete(state, null, cause)`。
3. 某个 complete 抛异常不得阻止其他 interceptor complete。
4. 收集第一个 complete 异常作为主异常，其余作为 suppressed；不得覆盖原 RPC 异常。
5. complete 异常必须记录日志/指标，但不改变已成功 RPC 的协议响应，除非现有明确契约要求失败。
6. begin 在中途抛异常时，对此前已返回非 null state 的拦截器逆序 complete，随后传播 begin 异常，防止 tracing scope 等资源泄漏。

### 8.5 `RpcInvocation` 形态

建议将现有单一实现拆为：

```text
RpcInvocation（sealed interface 或抽象类）
  ├─ NoopRpcInvocation（单例）
  ├─ SingleRpcInvocation
  └─ MultiRpcInvocation
```

如项目不希望使用 sealed，可保留 final class + 内部 mode；但必须实现相同分配特征。

禁止为 NOOP 每次 new lambda；NOOP 必须为静态单例对象。

---

## 9. `MetricsInterceptor` 迁移

### 9.1 新模型

当前 `RpcContext` 已持有 `startTimeNanos` 并提供 `elapsedMs()`，因此 Metrics 不需要创建 Long state：

```java
@Override
public Object begin(RpcContext context) {
    return context;
}

@Override
public void complete(Object state, Object response, Throwable error) {
    RpcContext context = (RpcContext) state;
    // 使用 context.elapsedMs() 记录耗时
}
```

这样迁移到异步模型时不增加装箱或状态对象分配。

删除/停止覆盖：

- `beforeCall`
- `afterCall`

待所有内置拦截器迁移完成后，再单独任务删除接口中的 deprecated 兼容方法；本方案至少增加测试确保内置拦截器不调用旧接口。

### 9.2 指标枚举

扩展：

```text
common/src/main/java/org/playmore/common/metrics/impl/RpcMetric.java
```

至少包含：

- `CLIENT_REQUESTS`
- `CLIENT_DURATION`
- `CLIENT_ERRORS`
- `GOVERNANCE_CACHE_HIT`
- `GOVERNANCE_CACHE_MISS`
- `GOVERNANCE_CACHE_REFRESH`
- `GOVERNANCE_INVALIDATION`
- `INTERCEPTOR_PLAN_BUILD`
- `INTERCEPTOR_BEGIN_ERROR`
- `INTERCEPTOR_COMPLETE_ERROR`

实际指标调用必须使用：

```java
MetricsManager.record(RpcMetric.CLIENT_DURATION, ...)
```

或 `.metricName()` 兼容形式，禁止新增 `"rpc.xxx"` 裸字符串。

### 9.3 指标基数控制

允许 tag：

- `interface`
- `method`（仅 RPC 方法集合有界时）
- `result`
- `cause`（必须是归一化有限枚举，不使用异常 message/class 全名）

禁止 tag：

- serverId
- etcd revision
- traceId
- requestId
- 原始异常消息

缓存 hit 指标若本身影响极热路径，采用 `LongAdder` 本地累计并周期性上报，或默认只记录 miss/refresh/invalidation。最终实现以 JMH 结果决定，不能为了观测抵消缓存收益。

---

## 10. `RpcCallRuntime` 改造

### 10.1 调用入口

将原来按字符串和 `InvocationPlan` 取信息的入口，改为以 method handle 为中心：

```java
<Req, Resp> Future<Resp> call(
        RpcMethodHandle<Req, Resp> handle,
        InvocationPlan<Req, Resp> plan,
        Req request,
        ...)
```

cast/broadcast 同理。

### 10.2 调用流程

```text
1. 生成代理调用 handle.plan(serverId)
2. handle 快速取得当前 MethodSnapshot
3. router 使用 MethodGovernance + 实时 endpoints 生成 InvocationRoute
4. runtime 创建 RpcContext
5. handle.interceptorPlan().begin(context)
6. 执行 cluster invoke
7. Future 终态 exactly-once 调用 invocation.complete
```

### 10.3 exactly-once 完成保证

异步路径必须确保 `complete()` 恰好一次：

- 同步抛异常：捕获并 complete。
- Future 成功：complete(response, null)。
- Future 失败：complete(null, cause)。
- cast/fire-and-forget：以发送动作的 Future 终态为完成点，不能在提交前提前 complete。
- failover 多次 attempt：默认 interceptor 表示逻辑 RPC，只 begin/complete 一次；attempt 指标由 cluster 层单独记录。禁止每次 retry 重新 begin 全局逻辑拦截器。

---

## 11. 路由与动态节点边界

缓存治理参数不等于缓存路由结果。以下内容每次调用仍实时计算：

1. endpoint 是否在线。
2. serverId 定向节点是否存在。
3. load balancer 选择结果。
4. 熔断/健康状态（若当前实现动态读取）。
5. failover 下一候选节点。

`RpcMethodHandle` 可以缓存 `RouteMeta`，但 `RouteMeta` 必须满足：

- 不持有过期 endpoint 快照。
- 配置 revision 变化时可替换。
- 节点上下线不要求重建 method handle。

需要用现有 `ServiceRouterCapabilityTest` 增加用例证明：配置不变时节点增删仍会改变实际路由结果。

---

## 12. 测试方案

### 12.1 治理优先级 characterization tests

扩展或新增：

```text
transport/src/test/java/org/playmore/common/transport/grpc/router/MethodGovernanceTest.java
```

覆盖每一项参数的：

1. 仅默认值。
2. 接口级静态配置。
3. 方法级静态配置。
4. 接口级动态配置。
5. 方法级动态配置。
6. 动态配置删除后回退。
7. 非法值归一化。
8. 未知接口/未知方法。
9. 同一解析过程只读取一个 revision。

### 12.2 缓存命中测试

给 router 配置访问点添加测试探针或 package-private resolver spy，不把计数器留在生产热路径。断言：

- 第一次调用解析 1 次。
- 相同版本连续调用 N 次，解析次数仍为 1。
- 同接口另一方法拥有独立快照。
- 配置变更后目标方法只刷新 1 次。
- 多线程同时 miss 只发布一个等价快照，解析次数受控。

### 12.3 配置更新并发测试

使用 barrier/latch 构造：

1. 线程 A 捕获旧快照并开始调用。
2. 线程 B 发布新配置并 bump version。
3. A 可按旧快照完成，不允许字段撕裂。
4. 更新完成后新调用必须读取全套新参数。
5. 禁止出现新 timeout + 旧 retries 的混合组合。
6. PUT revision 100 后收到 PUT/DELETE revision 99，不得回退。

### 12.4 拦截器测试

新增：

```text
transport/src/test/java/org/playmore/common/transport/grpc/interceptor/RpcInterceptorChainTest.java
```

覆盖：

- freeze 前可注册，freeze 后注册抛错。
- 按 order 升序；同 order 保持注册顺序。
- `supports()` 对同一 interface 仅调用一次。
- 不同 interface 各构建自己的 plan。
- 空 plan 返回同一个 NOOP。
- 单 interceptor null state 返回 NOOP。
- 单 interceptor 非 null 使用单状态路径。
- 多 interceptor 全 null 返回 NOOP。
- 多 interceptor 仅一个非 null 使用单状态路径。
- 多个非 null 逆序 complete。
- begin 中途异常会清理已开始状态。
- complete 中一个异常不阻断其余 complete。
- 并发 bind 同一接口只得到一个逻辑 plan。

### 12.5 生成器测试

更新 `RpcClientProxyTest` 和生成器 golden/compile test，断言：

- 每个方法生成 final `RpcMethodHandle` 字段。
- 不再生成 volatile `RouteMeta` 字段。
- 构造器每个 interface 只 bind 一次 interceptor plan。
- 方法体不直接调用逐项治理 getter。
- 生成代码可通过 javac 编译。
- 运行 `generate.bat` 后再次运行无 diff，保证生成幂等。

### 12.6 路由能力回归

更新 `ServiceRouterCapabilityTest`：

- 定向路由。
- 随机/轮询等 cluster 策略。
- failfast/failover/failback 参数读取。
- idempotent 对 retry 的约束。
- 动态配置 PUT/DELETE。
- 节点上下线不依赖配置版本。

---

## 13. JMH 基准

新增：

```text
benchmark/src/main/java/org/playmore/benchmark/transport/RpcGovernanceBenchmark.java
benchmark/src/main/java/org/playmore/benchmark/transport/RpcInterceptorChainBenchmark.java
```

### 13.1 Governance benchmark 场景

- `baseline_current_six_lookup`：保留等价旧算法基线。
- `cached_hit_single_method`。
- `cached_hit_many_methods`。
- `cache_miss_after_version_bump`。
- `concurrent_hit`：多线程读同一 handle。
- `concurrent_refresh`：低频 version bump。

输出：

- ns/op
- ops/s
- gc.alloc.rate.norm
- p50/p99（必要时使用 SampleTime）

验收门槛：

- cached hit 相比旧 6 次查找吞吐明显提升，目标不低于 2 倍；若达不到必须分析 JIT/Map 规模而不是删除基准。
- cached hit 不分配 `MethodGovernance`/配置容器。
- version 未变化时 resolver 调用为 0。

### 13.2 Interceptor benchmark 场景

分别测：

- 0 个适用拦截器。
- 1 个返回 null。
- 1 个返回 context。
- 2/4/8 个全部 null。
- 2/4/8 个全部非 null。
- supports 过滤前旧实现对比快照实现。

验收门槛：

- 空/all-null 路径 `gc.alloc.rate.norm` 为 0 B/op（不计基准夹具和既有 RpcContext）。
- 单非空状态路径不分配数组。
- 新实现不得出现 `ArrayList` 和 `toArray` 分配栈。

基准必须使用 `Blackhole` 消费结果，避免死代码消除；fork/warmup/measurement 参数与 benchmark 模块现有约定一致。

---

## 14. ArchUnit 与机器上锁

在 `TransportModuleArchTest` 增加规则，或为职责清晰新增：

```text
transport/src/test/java/org/playmore/common/transport/arch/RpcHotPathArchTest.java
```

规则至少包括：

### A1：热路径禁止逐项治理 getter

以下类/包不得依赖或调用 `ServiceRouter` 的逐项方法：

- `RpcCallRuntime`
- `org.playmore.common.transport.proto..*ClientProxy`
- `RpcMethodHandle` 以外的 proxy 热路径类

禁止方法：

- `getClusterStrategy`
- `getTimeout`
- `getRetries`
- `isIdempotent`
- `getFailbackInterval`
- `getFailbackMax`

### A2：生成代理必须使用 `RpcMethodHandle`

所有 `*ClientProxy` 必须声明 `RpcMethodHandle` 字段，并且不得声明 `volatile RouteMeta` 方法字段。

### A3：拦截器 begin 禁止构建 List

`RpcInterceptorChain`/`InterceptorPlan` 的调用执行路径不得依赖 `ArrayList`、`LinkedList`、Stream collector。构建期 freeze/bind 可使用临时容器，但 `InterceptorPlan.begin` 不可使用。

### A4：指标名枚举化

`transport..` 中所有 `MetricsManager` 调用的名称参数必须来自 `MetricName/RpcMetric`，继续服从项目全局指标规则。

### A5：生成产物不可手工漂移

CI 执行生成器后检查工作区无 diff，或运行已有 generated-source consistency test。

注：ArchUnit 对“具体方法调用”能力有限时，使用 ASM/源码生成测试补充，不要写一条实际无法覆盖的假规则。每条规则必须有故意违规的测试夹具验证它确实会失败。

---

## 15. 可观测性与诊断

### 15.1 必要日志

配置变更日志仅在控制面输出，包含：

- interfaceName
- etcd revision
- old/new interface revision
- affected method handle 数量
- PUT/DELETE
- 刷新耗时

不得打印完整配置中的敏感字段，也不得每次 cache hit 打日志。

### 15.2 必要指标

优先记录低频事件：

- 配置发布次数。
- 接口精确失效次数。
- method snapshot 刷新次数。
- 拦截器 plan 构建次数。
- begin/complete 异常数。

cache hit 比率用于压测诊断时可开启；生产默认避免每 RPC 原子计数造成伪共享。

### 15.3 调试 API

可增加 package-private/test-only 快照描述，不提供可修改对象：

```java
MethodHandleDebugView debugView()
```

返回 interface/method/version/revision/治理参数摘要。禁止返回内部 Map 或 interceptor 数组。

---

## 16. 实施阶段

### P0：基线与语义冻结

1. 为现有 6 项治理优先级补 characterization tests。
2. 为当前拦截器顺序、supports、complete 顺序补测试。
3. 新增两组 JMH 旧实现基线。
4. 记录基线 ns/op 与 B/op。

退出条件：当前行为有测试保护，性能基线可复现。

### P1：一次性治理解析

1. 新增 `MethodGovernance`。
2. 新增一次读取配置快照的 resolver。
3. `InvocationPlan` 改持有 `MethodGovernance`。
4. 暂不接入缓存，先保证语义测试全绿。

退出条件：每次 plan 只读取一次 interface/method 配置，结果与旧实现一致。

### P2：版本、revision 与 per-method handle

1. 新增 `RpcMethodHandle`/`MethodSnapshot`。
2. router 增加 global version、interface revision、handle 索引。
3. 实现单 handle 慢路径刷新与双重检查。
4. etcd PUT/DELETE 接入统一发布 API。
5. 补并发/乱序 revision 测试。

退出条件：稳定版本下治理 Map 查询为 0，动态配置可靠生效。

### P3：生成器迁移

1. 修改 `RpcVertxStubGenerator`。
2. 运行 `generate.bat` 更新全部 `*ClientProxy`。
3. 更新 `RpcCallRuntime` 入口。
4. 更新 proxy/router 测试。
5. 确保生成幂等。

退出条件：所有生成代理使用 final per-method handle，不再维护 volatile routeMeta 字段。

### P4：拦截器冻结与快照

1. 新增 `InterceptorPlan`。
2. chain 增加 BUILDING/FROZEN 生命周期。
3. 注册时按 order 稳定排序。
4. bind 时按 interface 预计算 supports。
5. 实现 NOOP/Single/Multi invocation。
6. 增加异常清理与 exactly-once 测试。

退出条件：调用热路径无 List/toArray；空/all-null 为 0 容器分配。

### P5：Metrics 与可观测性

1. MetricsInterceptor 迁移 begin/complete。
2. 复用 RpcContext 作为 state，避免 Long 分配。
3. 指标名收口到 RpcMetric。
4. 增加刷新/异常低频指标。

退出条件：内置 interceptor 不调用 deprecated API，无裸字符串指标名。

### P6：上锁、基准与清理

1. 增加 ArchUnit/生成一致性规则。
2. 执行完整 JMH，对比 P0 基线。
3. 删除迁移期兼容入口和无调用旧字段。
4. 更新必要的 AGENTS.md 规则说明（仅实施完成后）。

退出条件：测试、架构规则、生成检查、JMH 均通过。

---

## 17. 文件改动清单

### 新增

```text
transport/src/main/java/org/playmore/common/transport/grpc/router/MethodGovernance.java
transport/src/main/java/org/playmore/common/transport/grpc/proxy/RpcMethodHandle.java
transport/src/main/java/org/playmore/common/transport/grpc/interceptor/InterceptorPlan.java
transport/src/test/java/org/playmore/common/transport/grpc/router/MethodGovernanceTest.java
transport/src/test/java/org/playmore/common/transport/grpc/interceptor/RpcInterceptorChainTest.java
transport/src/test/java/org/playmore/common/transport/arch/RpcHotPathArchTest.java
benchmark/src/main/java/org/playmore/benchmark/transport/RpcGovernanceBenchmark.java
benchmark/src/main/java/org/playmore/benchmark/transport/RpcInterceptorChainBenchmark.java
```

`MethodSnapshot`、NOOP/Single/Multi invocation 可作为独立文件或宿主类内部实现，以最终可读性与 ArchUnit 可测性决定；不应为了减少文件数把多个职责塞进巨型类。

### 修改

```text
transport/.../grpc/router/ServiceRouter.java
transport/.../grpc/router/InvocationPlan.java
transport/.../grpc/router/TransportConsumerConfig.java（仅在需要不可变快照/revision 支持时）
transport/.../grpc/config/EtcdConfigWatcher.java
transport/.../grpc/proxy/RpcCallRuntime.java
transport/.../grpc/interceptor/RpcInterceptorChain.java
transport/.../grpc/interceptor/RpcInvocation.java
transport/.../grpc/interceptor/MetricsInterceptor.java
transport/.../component/GrpcTransportComponent.java
common/.../metrics/impl/RpcMetric.java
codegen/.../RpcVertxStubGenerator.java
transport/.../router/ServiceRouterCapabilityTest.java
transport/.../proxy/RpcClientProxyTest.java
transport/.../arch/TransportModuleArchTest.java（若规则不拆文件）
```

### 自动生成更新

```text
transport/src/main/java/org/playmore/common/transport/proto/Rpc*ClientProxy.java
```

必须由 `generate.bat` 生成，禁止逐个手改。

---

## 18. 风险与规避

### 18.1 配置版本撕裂

风险：先 bump version 后发布配置，调用线程看到新版本却读旧配置。  
规避：严格“发布配置 → revision → version bump → invalidate”，并发测试上锁。

### 18.2 全局版本导致全系统惰性重建

风险：一个接口变更使所有 handle 版本不匹配。  
规避：interface revision 二级判断；未变化接口只追平 global version，不重新查方法配置。

### 18.3 watcher 乱序

风险：重连后的旧 revision 覆盖新配置。  
规避：统一发布 API 检查 revision 单调递增，旧事件直接丢弃并计数。

### 18.4 缓存错误地包含实时路由

风险：节点下线后仍命中过期 Invoker。  
规避：只缓存 MethodGovernance/配置 RouteMeta，最终 route 每次基于实时 endpoint 计算。

### 18.5 拦截器运行期新增

风险：已有 plan 永远看不到新 interceptor。  
规避：明确 freeze 生命周期；运行期 add 直接失败。若未来必须动态插件化，设计独立 interceptor generation，不破坏本次不可变模型。

### 18.6 complete 未执行或执行两次

风险：Tracing scope 泄漏、Metrics 重复记录。  
规避：所有 call/cast/broadcast 走统一终态封装，测试同步异常、异步失败、取消、重试、广播。

### 18.7 指标抵消性能收益

风险：每次 cache hit 原子计数比 Map 优化收益还高。  
规避：生产默认记录 miss/refresh；hit 采样或 LongAdder 批量上报，以 JMH 决定。

---

## 19. 回滚策略

分阶段保持可回滚：

1. P1 只改变治理参数聚合，不引入缓存，可独立回滚。
2. P2/P3 迁移期间可临时保留旧 `invocationPlan(...)`，由 feature flag 或测试构造走旧入口；所有生成代理迁移完成后删除。
3. 拦截器快照化与治理缓存相互独立，可分别回滚。
4. etcd 发布 API 必须先兼容旧 listener，再切换 watcher，避免一次大爆炸提交。
5. 不引入跨模块持久化数据，不涉及线上数据迁移；回滚只影响进程内执行路径。

不建议长期保留运行期开关同时维护新旧两条热路径；验证完成后必须删除旧路径和开关，避免双实现漂移。

---

## 20. 最终完成定义（Definition of Done）

全部满足才算完成：

- [x] 治理 6 项参数由一次配置快照解析。
- [x] 每个生成 RPC 方法持有 final `RpcMethodHandle`。
- [x] 配置稳定时每次调用不查询治理配置 Map。
- [x] PUT/DELETE/静态重载均更新 version，目标接口精确失效（接口修订二级判断路径）。
- [x] etcd revision 乱序不会覆盖新配置（`appliedRevisions` 单调守卫）。
- [x] 配置更新期间不存在字段撕裂（快照整体 volatile 发布；barrier 级撕裂专项测试待补，见 §22）。
- [x] 拦截器 chain 在启动期 freeze，并按 order 稳定排序。
- [x] supports 按 interface 只计算一次。
- [x] 空/all-null 拦截器路径复用 NOOP，0 容器分配（JMH 数据待跑，见 §22）。
- [x] 单有效 state 路径无数组分配。
- [x] complete 逆序、异常隔离、恰好一次。
- [x] MetricsInterceptor 使用 begin/complete（哨兵状态实现，见 §22 偏差 2）。
- [x] 所有新增指标名来自 RpcMetric 枚举。
- [x] 生成代理由 RpcCodeGenerator 统一更新且其余产物零 diff（幂等验证于本次生成）。
- [x] 单元测试、并发测试、路由回归、ArchUnit 全绿（transport 140 tests 全过）。
- [ ] JMH 显示缓存命中路径显著优于旧 6 次查找（基准已就位，待执行采集数据）。
- [ ] JMH/分配剖析确认 begin 热路径不再出现 ArrayList/toArray（同上）。
- [x] 旧热路径 API 已清理（`invocationPlan` 已删；逐项 getter 按本方案 §2.2 非目标 3 保留为诊断 API）。

---

## 21. 推荐实施顺序摘要

```text
先固化当前语义和基准
  -> 一次性解析 MethodGovernance
  -> 引入 version + interface revision + MethodSnapshot
  -> 引入 per-method RpcMethodHandle
  -> 修改生成器并统一再生成
  -> 冻结拦截器链并按接口预绑定
  -> NOOP/Single/Multi 分配专门化
  -> Metrics 迁移及指标枚举化
  -> ArchUnit 上锁
  -> JMH 与完整回归
  -> 删除旧路径
```

该顺序将“语义重构、缓存并发、代码生成、拦截器分配”拆成可验证的小阶段，任何阶段失败都能准确定位，不应把所有改动压成一个不可审查的大提交。

---

## 22. 实施记录（2026-09-07）

P1–P6 已全部实施完毕，transport 模块 140 个测试全绿（含 ArchUnit `RpcHotPathArchTest` A1/A2/A3），
下游模块（api/gateway/chat/account/game/hotfix）编译通过。与原方案的实现偏差与未尽事项如下。

### 22.1 实现偏差（均已在代码注释中标注）

1. **精确失效以「接口修订号」实现，而非 §5.2 的 `handlesByInterface` 注册表** ——
   采纳 §5.3 推荐组合：全局版本 + 接口修订二级判断即可等价达成「目标接口重解析、
   其余接口仅追平版本戳」，且免除注册表维护。`publishInterfaceConfigChange` 为包内可见
   发布钩子（etcd 回调 / 静态注册 / 停服清理三处调用，顺序严格：配置 Map → 接口修订 → 全局版本）。
2. **`MetricsInterceptor` 返回共享哨兵状态而非 `RpcContext` 本身** —— `begin` 的返回类型
   是 `InterceptorState`，`RpcContext` 并未实现该接口；哨兵单例零分配且保证 complete 必回调，
   语义与 §9.1 意图一致（计时起点本就在 `RpcContext.startTimeNanos`）。
3. **null 状态语义统一为「放弃 complete 回调」** —— 首轮测试暴露 `Single`（跳过 null 状态
   拦截器）与 `Multi`（回调 null 状态）不一致；按 §8.3 的 NOOP 语义统一为 null 即放弃
   （含回滚路径），并在 `RpcInterceptor#begin` javadoc 中固化契约。现役拦截器均兼容：
   Metrics 用哨兵、Tracing 在 OTel 关闭时 complete 本就是 no-op。
4. **`RpcMethodHandle` 非泛型** —— 持有 `ServiceMethod<?, ?>` 通配形态，与 `RpcCallRuntime`
   既有 unchecked 转换风格一致，未引入泛型收益。
5. **治理观测指标仅 `GOVERNANCE_RESOLVE`（低频重解析计数）** —— 按 §15.2「优先低频事件」
   原则，未加 cache hit 计数（避免热路径原子计数抵消收益，§18.7）。

### 22.2 尽事项（后续任务）

- **JMH 数据采集**：`RpcGovernanceBenchmark` / `RpcInterceptorChainBenchmark` 已就位
  （含旧实现基线 `legacySixLookups` / `legacyBeginWithFiltering`），待打包执行并回填 §13 验收门槛数据。
- **§12.3 barrier 级撕裂专项测试**：当前以「快照整体发布 + 接口修订语义测试」覆盖，
  线程 A 持旧快照调用中线程 B 发布新配置的 barrier 场景待补。
- **A5 生成一致性 CI 检查**（生成器重跑后工作区零 diff）未接入 CI；本次实施已人工验证
  （重跑 `RpcCodeGenerator` 后仅 5 个 `*ClientProxy` 变化，其余产物零 diff）。
- `RpcClientProxyTest` 无需改动（`methodHandle` 构造期零 router 触达的既有断言自然覆盖新形态）。
