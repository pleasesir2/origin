# 49 — 聊天链路可靠性与一致性加固方案（16 项缺陷闭环）

> **状态**：待实施（方案已评审，4 个决策点已裁决）
> **前置文档**：`44-chat-stateless-architecture-and-implementation.md`、`45-chat-private-blacklist-full-stack-plan.md`、
> `46-chat-broadcast-batch-merge-plan.md`、`47-rpc-virtual-thread-execution-domain-plan.md`、`48-grpc-provider-common-ingress-and-chat-sink-plan.md`
> **改动范围**：`chat` / `game` / `common` / `api` / `h5-client`；Redis 键布局属**数据契约变更**
> **开发者裁决（2026-08-28）**：
> | # | 决策点 | 裁决 |
> |---|---|---|
> | Q1 | CROSSSLOT / 分片落地层级 | **A：只做 Cell hash tag 键布局**（发布 Lua 严格单 slot；多 Redis 实例路由留接口不实现） |
> | Q2 | 键布局变更的数据过渡 | **A：一次性切换**（停服窗口，热态 Stream 弃用，mid 由 Mongo 水位重建） |
> | Q3 | reorder buffer 默认策略 | **A：默认开启，窗口 10ms**（按 expectedMid 推进，超时缺口发 Hint） |
> | Q4 | “丢 1 条自动恢复”测试落点 | **A：纯 Java 侧**（客户端缺口检测抽成纯函数模块 + Java 镜像驱动端到端测试，不引前端测试栈） |

---

## §0 阅读指引

### 0.1 本文档怎么用

这是**可直接执行的施工图**：每项缺陷给出「现状取证（文件:行）→ 根因 → 落地设计（含代码/Lua 全文）→ 配置 → 指标 → 测试 → 验收断言」。执行者不需要再做设计决策。若发现现状与取证不符（代码已被改动），以 §1 不变式为准重新推导，并在 `REFACTOR_LOG.md` 记录偏差。

### 0.2 缺陷编号与阶段

| 编号 | 缺陷 | 阶段 | 危害 |
|---|---|---|---|
| D1 | lane 满时静默丢弃，客户端无法补洞 | **P0** | 消息永久丢失 |
| D2 | 同频道只保证入队顺序，不保证 mid 全序 | **P0** | 乱序上屏 |
| D3 | Gateway 离线 N 次全表扫描（且当前实际未生效） | **P0** | CPU 尖刺 / 索引泄漏 / 玩家不下线 |
| D4 | 归档删除异步链未串联 | **P0** | 归档队列无限累积 |
| D5 | 关闭归档仍持续生产 | **P0** | 无限积压 → Redis OOM |
| D6 | Redis Cluster 跨槽 | **P1** | Cluster 下发布 100% 失败 |
| D7 | 频道 mid 无恢复闭环（`rebuild-lock-ttl-ms` 未接入） | **P1** | mid 重编号 → 客户端永久错乱 |
| D8 | 会话 ZSET 无 100 条裁剪 | **P1** | key 无界膨胀 |
| D9 | 本地 latestMid 缓存实际无界 | **P1** | 堆增长 |
| D10 | 已读水位无零下界 / 无单调 | **P1** | 未读数错乱 |
| D11 | 黑名单异常与并发语义 | **P1** | 错误放行 |
| D12 | 黑名单 read-modify-write | **P1** | 超限写入 / 计数漂移 |
| D13 | 迟到 CLEAR 覆盖更高版本缓存 | **P1** | 错误放行，最长持续到 TTL |
| D14 | 黑名单列表把故障伪装成空成功 | **P0**（改动极小） | 客户端误判 |
| D15 | Chat 执行域容量与下游池不匹配 | **P0**（改配置） | 故障放大 |
| D16 | Fanout Lane 无生命周期与配置化 | **P1** | 停机丢消息 / 线程泄漏 |
| B1~B6 | 附带发现的「声明未接入」缺陷（§4.17） | P0/P1/P3 | 降级手段名存实亡 |

**阶段边界**：P0 = 正确性与线上止血（不含键布局变更，无需停服）；P1 = 结构加固（含数据契约变更，需停服窗口）；P3 = backlog。

### 0.3 执行前置

```bash
cmd /c C:\nodejs\codegraph.cmd sync    # 代码地图保鲜（改动前后各一次）
generate.bat                            # 本方案改了 playmore.rpc（ChatBroadcastRq.mid），必须重生成
mvn -q -pl common,api,transport,chat,game -am test
```

### 0.4 强制遵守的项目规则（AGENTS.md）

1. **指标名必须走枚举**（`ChatMetric` / `GatewayMetric`），禁止裸字符串；新增常量见 §7。
2. **EventBus 地址走枚举 + `@Subscribe`**，载荷限「基础类型 / String / JsonObject / protobuf / RpcCmdEnvelope」。本方案不新增 EventBus 事件。
3. **`BaseVerticle` 子类以 `Actor` 结尾**：本方案不新增 Verticle。
4. **RPC 契约唯一真相源是 `common/src/main/resources/playmore.rpc`**；`transport.proto` 与 `Rpc*` 生成类禁止手改。
5. **Caffeine 约束（`CacheUsageArchTest` R1）**：除 `AsyncLoadCache` 外禁止 `Cache.get(key, loader)`。D9 只用 `getIfPresent`/`put`，合规。
6. **组件生命周期**：实现 `ComponentLifecycle` + `@AutoBind`，在 `{module}/src/main/resources/components.conf` 登记（顺序即启动顺序，停止逆序）。

---

## §1 不变式（改造后必须成立，全部对应可执行断言）

| # | 不变式 | 守护机制 |
|---|---|---|
| **I1 可自愈** | 客户端对任一频道的视图最终收敛为连续 mid 序列 | 服务端「或推送、或 Hint」+ 客户端「发现缺口 → 拉历史」（D1） |
| **I2 有序** | 同频道推送 mid 单调不降；窗口内纠正乱序，纠正不了转 Hint | lane per-ck reorder buffer（D2） |
| **I3 归档至少一次** | 进入 arch 的 entry 必然落库成功后才 `XACK`+`XDEL`；关闭归档 = 不生产也不消费 | compose 串联 + 生产侧总开关（D4/D5） |
| **I4 mid 单调** | mid 严格递增，跨 meta 丢失也不回退 | epoch + 三源水位重建 + safety gap（D7） |
| **I5 单 slot** | 每个 Lua 触达的 key 同 hash slot | Cell hash tag + `ChatKeySlotTest` 静态断言（D6） |
| **I6 版本单调** | 黑名单缓存 `v` 不回退，`curVer > newVer` 一律丢弃 | 统一版本裁决 Lua + Mongo 条件更新（D11/D12/D13） |

**非目标**：多 Redis 实例 Cell 路由（Q1=A）、世界频道降采样（B5 backlog）、租约批量定序灰度、引入前端测试框架（Q4=A）。

---

## §2 现状取证

### 2.1 D1 — lane 满静默丢弃

`game/.../playerservice/chat/ChatFanoutIndex.java:289-301`

```java
if (lanes[laneIdx].offer(new FanoutTask(rq, System.nanoTime()))) {
    queueDepth.incrementAndGet();
} else {
    MetricsManager.increment(ChatMetric.FANOUT_REJECTED);
    log.warn("[chat-fanout] Lane 队列已满（lane={}），丢弃广播 ck={}, msgId={}", ...);
}
```

**根因**：丢弃只记指标与日志，**无任何面向客户端的信号**。客户端 `stores/chat.ts:112-126` 只做 mid/uid 去重，不检测缺口；`session.ts:419-424` 已有 `onChatHint` 钩子、`chatBus.ts:76-85` 已有 `emitHint`，但**全链路无一处消费**（`views/` 只订阅 `chatBus.onMsg`）。⇒ 丢 1 条 = 永久空洞。`LANE_CAPACITY=512`，风暴下极易触发。

### 2.2 D2 — 不保证 mid 全序

`ChatFanoutIndex.java:337-361` 仅在**同一批 drain 内**排序（`msgs.sort(comparingLong(ChatMsg::getMid))`）。跨批乱序无人纠正：多 chat 实例并发发布（mid 由 Redis `HINCRBY` 全序分配），经不同 gRPC 连接/event-loop 到达 game，入队顺序 ≠ mid 顺序，批边界一切开就永久乱序。类注释声称「Lane 哈希保证 mid 单调的到达顺序」——**哈希只保证串行处理，不保证到达顺序**，注释与事实不符。

### 2.3 D3 — Gateway 离线（比报告更严重：当前完全没生效）

- `PlayerActor.java:419-426`：`@Subscribe(shareEvent = ShareEvent.GATEWAY_SERVER_OFFLINE)` → `ChatFanoutIndex.removeGateway(...)`。
- `ChatFanoutIndex.removeGateway:251-270` 是三视图全表扫描。`PlayerActor` 是**每玩家一个 Verticle** ⇒ 3000 在线 = 3000 次全表扫描。
- **追加取证**：`GatewayShutdownNotifier.java:33-40` 发 `RpcRequest{fromServerId=gatewayId, closeStatus=GATEWAY_SERVER_CLOSING, routeMeta=all(GAME)}` → `Cast`；`RpcCmdRouter.normalize:122-140` 归一为 `TransportCmd.GATEWAY_OFFLINE_RQ`；`route():83-88` 查 `CmdDispatchTable`。全仓 grep：**没有任何 handler 注册 `GATEWAY_OFFLINE_RQ`**，`GameHandlerRoutes.BROADCAST:36` 无引用，也没有任何代码 `publishEvent(ShareEvent.GATEWAY_SERVER_OFFLINE, ...)`。

⇒ 当前实际行为 = `未找到 cmdId 对应的分发目标` warn + `RpcMetric.ROUTER_UNKNOWN_CMD` 后丢弃；`PlayerActor.onGatewayOffline` 是**死代码**。所以现状同时有两个缺陷：① 网关下线后索引不清、玩家不下线（**现在就漏**）；② 一旦按注释实现 broadcast 路由立刻退化成 N 次扫描（潜在）。本方案一次性解决。

### 2.4 D4 — 归档异步链未串联

`ChatArchiveActor.java:257-259` / `:270-274` / `:306-307`：

```java
return streamOps.xack(ARCHIVE_STREAM, group, entryIds)
        .map(v -> streamOps.xdel(ARCHIVE_STREAM, ids))   // ← 嵌套 Future，外层不等待
        .map(v -> entryIds.size());
```

`map` 把 `Future` 当普通值包进外层 ⇒ `XDEL` 变 fire-and-forget（时序无保证、失败无人知）。而 lag 指标基于 `XLEN`（统计 Stream 内全部 entry，与 ACK 无关）⇒ XDEL 不生效则 **lag 永不下降**，系统长期卡在「积压超限」并持续丢公共频道归档。

### 2.5 D5 — 关闭归档仍生产

消费侧 `ChatArchiveActor.consume():170-172` 读 `chat.archive.enabled`；生产侧 `ChatChannelStore.publish():114,134` 恒传 `KEYS[6]=chat:arch` 与 `archiveFlag='1'`，**完全不看开关**，`chat_publish.lua:70-73` 照写 ⇒ 「Mongo 故障临时关归档」这个运维动作反而变成故障放大器。

### 2.6 D6 — CROSSSLOT

`ChatChannelStore.publish():108-115` 的 6 个 KEYS 分属 ≥4 个 slot：

```
KEYS[1] chat:ch:{wd:1001}:m   tag=wd:1001
KEYS[2] chat:ch:{wd:1001}:s   tag=wd:1001
KEYS[3] chat:rate:12345:1     无 tag
KEYS[4] chat:mute:12345       无 tag
KEYS[5] chat:idem:12345:c-x   无 tag
KEYS[6] chat:arch             无 tag
```

⇒ Cluster 直接 `CROSSSLOT`，发布全失败。另有键布局重复定义：`ChatSessionStore.metaKeyOf():54-56` 手写了一份 `"chat:ch:{" + ck + "}:m"`。

### 2.7 D7 — mid 无恢复闭环

- `chat_publish.lua:51` `HINCRBY meta mid 1`：meta 被 TTL 过期 / 驱逐 / 主从切换丢失后从 0 开始 ⇒ **mid 从 1 重编号**。
- meta TTL 真实存在：`publish():101-103` 计算 `metaTtl = retainSeconds*1000 + 1 天`，Lua `:61` `PEXPIRE` ⇒ 长期沉默频道必然过期。
- `chat.rebuild-lock-ttl-ms = 10000`（`chat/application.conf:72`）**全仓无引用**。

**后果**：客户端本地水位 500、服务端重新从 1 发号 ⇒ 新消息 mid 恒小于本地水位 ⇒ 永久不上屏；归档 `(ck, mid)` 出现重复对，历史分页错乱。

### 2.8 D8~D10

- **D8**：`ChatSessionStore.onNewMessage():61-76` 只有 `ZADD` + `PEXPIRE`，无 `ZREMRANGEBYRANK`；滚动 TTL + 每次发言续期 ⇒ `chat:plist:{roleId}` 随私聊对象数单调增长。
- **D9**：`ChatChannelStore.java:63` 是裸 `ConcurrentHashMap`；`latestMid():334-355` 过期条目仅在再次访问同 key 时 remove；`chat.local-cache.max-size=2048` **无人读取**。私聊 ck 基数 = 玩家对数 ⇒ 只增不减。
- **D10**：`markRead():326-331` = `latestMid()` + `hSet(min(readMid, latest))`。缺零下界（负数写入 → unread 虚高）、缺单调（旧请求乱序回退水位）、非原子（`latestMid` 走 200ms 缓存 ⇒ clamp 上界可能**大于**真实 mid，与注释声称的「只会收得更紧」相反）。

### 2.9 D11~D14 — 黑名单

- **D12**：`ChatBlockStore.add():148-172` 先 `readDoc` 判 `contains` / `size >= limit` 再 `applyMongo` 写；两个并发 ADD 都读到 99 ⇒ 都写 ⇒ 101 个。`MutateResult.ok(ids.size() + 1)` 是**旧快照推算值**。`applyMongo():260-267` 还要「更新后重读版本」（多一次往返，期间可能读到别人的版本）。
- **D13**：`chat_block_write.lua:10-16` clear 分支 `DEL` + `HSET v` **不比较当前版本**。时序：`add(v=6)` 先到（缓存 v=6, `m:target=1`），`clear(v=5)` 后到 ⇒ 缓存被重建为「v=5 空集合且完整」⇒ `chat_block_check.lua` 返回 0（未拉黑）⇒ **错误放行**，且非墓碑（无 `p`）**不回源**，最长持续到 TTL（30 天）。
- **D14**：`list():246-250` `.otherwise(t -> List.of())` ⇒ `ChatBlockService.blockList():98-108` 照常 `code=OK` ⇒ Mongo 不可用时客户端收到「黑名单为空，成功」。
- **D11**：以上三者的语义总和。

### 2.10 D15 / D16

- **D15**：`chat/transport.conf` 全文**无 `transport.grpc.virtual-execution` 段** ⇒ `RpcExecutionSettings.load():66-69` 取默认 `max-active=4096 / max-queued=8192 / max-queue-wait=100ms`；而下游 Mongo `maxPoolSize=50`、Redis `max_pool_size=32`（`chat/application.conf:102,152`）⇒ 慢查询时可堆积 12288 个在途请求。
- **D16**：`ChatFanoutIndex.java:88-97` 构造函数直接起 16 条虚拟线程；`LANE_COUNT/LANE_CAPACITY/MAX_BATCH` 硬编码（`:70-75`）；无 `stop()`/drain/`accepting` 开关；`chat.batch.window-ms`/`max-batch` 配置无人读取。

---

## §3 四个横切基座

### 3.1 基座 A：`ChatKeys` —— Redis 键布局唯一真相源（D6/D7/D8/D9/D10）

新增 `common/src/main/java/org/playmore/common/chat/ChatKeys.java`（放 common 是因为 `game` 侧 `ChatGuard` 也要用 mute/rate key，而 game 不依赖 chat 模块；纯字符串工具，不引依赖，符合 core 模块约束）。

**新键布局**：

| 用途 | 新 key | hash tag |
|---|---|---|
| 频道 meta | `chat:{c7}:ch:wd:1001:m` | `c7` |
| 热态 Stream | `chat:{c7}:ch:wd:1001:s` | `c7` |
| 幂等占位 | `chat:{c7}:idem:12345:c-abc` | `c7` |
| 归档队列（per-cell） | `chat:{c7}:arch` | `c7` |
| mid 重建单飞锁 | `chat:{c7}:rebuild:wd:1001` | `c7` |
| 限流 | `chat:{u:12345}:rate:1` | `u:12345` |
| 禁言 | `chat:{u:12345}:mute` | `u:12345` |
| 会话列表 | `chat:{u:12345}:plist` | `u:12345` |
| 黑名单缓存 | `chat:{u:12345}:blk` | `u:12345` |
| Cell 配置指纹 | `chat:cfg:cell-count` | — |

**关键性质**：发布 Lua 的 4 个 KEYS 全在同一 cell tag ⇒ **永不 CROSSSLOT**（I5）；限流/禁言按 role tag 分组，与频道 key 解耦（代价：非 `preValidated` 路径多 1 次 RTT，见 §4.6）。

```java
package org.playmore.common.chat;

/**
 * 聊天 Redis 键布局唯一真相源（docs/refactor/49 §3.1）。
 * <p>
 * <b>Cell 分片</b>：频道相关 key 统一带 {@code {cN}} hash tag（N = fnv1a32(ck) & (cellCount-1)），
 * 使「单频道的全部 key 落同一 slot」⇒ 发布 Lua 在 Redis Cluster 下也是单 slot 原子操作；
 * 不同频道散布到 cellCount 个 slot（Cluster 天然均衡，单实例部署无行为差异）。
 * <p>
 * ⚠️ 本类输出是<b>线上数据契约</b>：格式变更等同数据迁移（SOP 见 §10）。
 * ⚠️ cellCount 必须全 chat 实例一致：启动期由 ChatCellConfig 写入/校验 {@code chat:cfg:cell-count}，
 *    不一致直接 fail-fast（防「一半实例写 c7、一半写 c19」的分裂）。
 * ⚠️ legacy 逃生开关：{@code chat.cell.enabled=false} 退回 doc/44 旧布局，用于切换失败一键回滚。
 */
public final class ChatKeys {

    public static final int DEFAULT_CELL_COUNT = 32;

    private ChatKeys() {
    }

    /** 校验并归一 cellCount（2 的幂且 ∈[1,1024]，否则回退默认） */
    public static int normalizeCellCount(int configured) {
        return (configured >= 1 && configured <= 1024 && Integer.bitCount(configured) == 1)
                ? configured : DEFAULT_CELL_COUNT;
    }

    /** FNV-1a 32 位（跨语言可复算：运维脚本用同算法定位 key，见 §12.5 Python 版） */
    public static int fnv1a32(String s) {
        int h = 0x811c9dc5;
        for (int i = 0; i < s.length(); i++) {
            h ^= s.charAt(i) & 0xff;      // ck 只含 ASCII（ChannelKey.SCOPE_PATTERN 白名单）
            h *= 0x01000193;
        }
        return h;
    }

    public static int cellOf(String ck, int cells) {
        return (fnv1a32(ck) & 0x7fffffff) & (cells - 1);
    }

    public static String cellTag(String ck, int cells) {
        return "c" + cellOf(ck, cells);
    }

    // ===== 频道域（cell tag）=====
    public static String channelMeta(String ck, int cells, boolean cell) {
        return cell ? "chat:{" + cellTag(ck, cells) + "}:ch:" + ck + ":m" : "chat:ch:{" + ck + "}:m";
    }

    public static String channelStream(String ck, int cells, boolean cell) {
        return cell ? "chat:{" + cellTag(ck, cells) + "}:ch:" + ck + ":s" : "chat:ch:{" + ck + "}:s";
    }

    public static String idem(String ck, long roleId, String token, int cells, boolean cell) {
        return cell ? "chat:{" + cellTag(ck, cells) + "}:idem:" + roleId + ":" + token
                : "chat:idem:" + roleId + ":" + token;
    }

    /** 归档队列：cell 模式下 per-cell（与频道 key 同 slot ⇒ 发布 Lua 可原子投递） */
    public static String archiveStream(int cellIdx, boolean cell) {
        return cell ? "chat:{c" + cellIdx + "}:arch" : "chat:arch";
    }

    public static String archiveStreamOf(String ck, int cells, boolean cell) {
        return archiveStream(cellOf(ck, cells), cell);
    }

    public static String rebuildLock(String ck, int cells, boolean cell) {
        return cell ? "chat:{" + cellTag(ck, cells) + "}:rebuild:" + ck : "chat:rebuild:" + ck;
    }

    // ===== 玩家域（role tag）=====
    public static String rate(long roleId, String kindCode, boolean cell) {
        return cell ? "chat:{u:" + roleId + "}:rate:" + kindCode : "chat:rate:" + roleId + ":" + kindCode;
    }

    public static String mute(long roleId, boolean cell) {
        return cell ? "chat:{u:" + roleId + "}:mute" : "chat:mute:" + roleId;
    }

    public static String plist(long roleId, boolean cell) {
        return cell ? "chat:{u:" + roleId + "}:plist" : "chat:plist:" + roleId;
    }

    public static String block(long roleId, boolean cell) {
        return cell ? "chat:{u:" + roleId + "}:blk" : "chat:blk:" + roleId;
    }

    public static String cellConfigKey() {
        return "chat:cfg:cell-count";
    }
}
```

**接入点改造（消除重复定义）**：

| 文件 | 改法 |
|---|---|
| `chat/.../channel/ChannelKey.java` | `metaKey()` / `streamKey()` 委托 `ChatKeys`；新增 `archiveKey()` / `rebuildKey()` / `idemKey(roleId, token)` |
| `chat/.../store/ChatSessionStore.java:54-56` | 删私有 `metaKeyOf`，改 `ChatKeys.channelMeta(...)`；`plistKey` → `ChatKeys.plist(...)` |
| `chat/.../store/ChatBlockStore.java:338-340` | `key(owner)` → `ChatKeys.block(...)` |
| `game/.../chat/ChatGuard.java:37,128` | 删 `MUTE_KEY`，改 `ChatKeys.mute(roleId, cellEnabled)`（**game 与 chat 的 `chat.cell.enabled` 必须同值**，见 §6/§10） |
| `chat/.../store/ChatChannelStore.java:46` | 删 `ARCHIVE_STREAM` 常量，改 `ChatKeys.archiveStreamOf(...)` |

新增 `chat/.../channel/ChatCellConfig.java`（启动期读一次并缓存，避免每次发布解析 HOCON）：

```java
/** 启动期一致性校验：SETNX chat:cfg:cell-count；已存在且不等 ⇒ 抛异常阻止启动 */
public static void verifyOrFailFast(RedisManagerComponent redis) {
    if (!enabled()) {
        return;
    }
    String key = ChatKeys.cellConfigKey();
    Response setnx = Future.await(redis.getApi().setnx(key, String.valueOf(count())));
    if (setnx != null && setnx.toInteger() == 1) {
        return;                                   // 首次写入
    }
    String remote = Future.await(redis.get(key));
    if (remote != null && Integer.parseInt(remote) != count()) {
        throw new IllegalStateException("chat.cell.count 与集群既有布局不一致: local=" + count()
                + ", cluster=" + remote + "（变更等同数据迁移，见 docs/refactor/49 §10）");
    }
}
```

### 3.2 基座 B：Lane 状态机 —— 批 + 重排 + Hint 三合一（D1/D2/D16/B4）

lane 循环从「`take()` → drain → 立即扇出」改为 **`poll(timeout)` 驱动的状态机**：

```
                       ┌──── lane 私有状态（无锁，仅 lane 线程访问）────────────────────┐
                       │ channels: LinkedHashMap<ck, ChannelState>（accessOrder LRU）  │
                       │   ChannelState { expectedMid, pending:TreeMap<mid,ChatMsg>,   │
                       │                  deadlineNanos, lastTouchNanos, broadcastAll }│
                       │ pendingHints: Map<HintKey, maxMid>                            │
                       └───────────────────────────────────────────────────────────────┘
 fanout(rq) ──offer──▶ [有界队列]
   │ 失败                                    ┌───────── lane 虚拟线程 ─────────┐
   └▶ hintInbox[lane].merge(ck, mid, max)    │ 1. wait = min(缺口deadline,     │
      （ConcurrentHashMap，event-loop 侧写）  │        hint flush) - now        │
                                             │ 2. poll(wait) + drainTo         │
                                             │ 3. ingest：非6301 直发；        │
                                             │    6301 → pending               │
                                             │ 4. emitReady：连续段 → 6302 一帧│
                                             │ 5. flushExpired：超时/超限 →    │
                                             │    强制下发 + Hint              │
                                             │ 6. flushHints：drain inbox →    │
                                             │    合并成 6303 单帧             │
                                             │ 7. evictIdle：LRU / 5min 清理    │
                                             └─────────────────────────────────┘
```

要点：
- **Hint 由 lane 线程发送**（不是 event-loop、不新起线程）：lane 一定在运行（队列满只说明它忙），每轮至多间隔 `hint-flush-ms` 就 flush ⇒ Hint 不会因队列满而发不出。
- **同 ck 的消息帧与 Hint 帧在同一 lane 串行** ⇒ 不会出现「Hint 早于它描述的消息」。
- **首见 ck 不判缺口**：`expectedMid` 初始化为首批最小 mid（登录/重连不会把整段历史当缺口）。
- **迟到旧 mid**（`mid < expectedMid`）丢弃并计 `FANOUT_DUPLICATE`。
- `hint-mode.enabled=true`（B4，L3 降级）时 `ingest` 不投 pending，直接转 Hint ⇒ 全频道切拉模式一行开关生效。

### 3.3 基座 C：进程唯一控制面 —— gateway 离线（D3）

```
gateway 优雅停机 ──Cast(closeStatus=GATEWAY_SERVER_CLOSING, all(GAME))──▶ 每个 game 进程
        RpcCmdRouter.normalize → GATEWAY_OFFLINE_RQ → CmdDispatchTable
                                     ▼
   ┌──── GatewayOfflineHandler（route="ops"，进程唯一，虚拟执行域直接执行）────┐
   │ ① GatewayOfflineDedup.tryBegin(gwId)         ← 幂等窗口 30s              │
   │ ② ChatFanoutIndex.removeGatewayAndCollect()  ← 单次扫描 + 返回受影响连接  │
   │ ③ GatewayOfflineNotifier.enqueue(victims)    ← 立即返回，不占执行域 slot  │
   └──────────────────────────────────────────────────────────────────────────┘
                                     │ vertx timer 分片（200 条 / 20ms）
                                     ▼
        VertxUtil.sendEvent(PlayerEvent.CLIENT_DISCONNECT, rq, roleId)  ← 非必达
                                     ▼
        PlayerActor.handleClientDisconnect（已有：完整 channelId 比对 → 离场 + 登出）
```

**为什么复用 `CLIENT_DISCONNECT` 而不新增事件**：`PlayerActor.handleClientDisconnect:489-521` 已具备我们需要的全部语义 —— 完整 channelId 比对（顶号安全）、`isOnline()` 幂等、场景 best-effort 离场、`dealAfterLogOut()`。新增事件等于复制一份下线流程（双份维护 + 漂移风险）。载荷 `RpcRequest` 是 protobuf，符合载荷白名单。

### 3.4 基座 D：中间件语义测试双层策略

`chat` 模块**当前无 `src/test` 目录**，项目无 testcontainers/embedded-redis（root pom 只有 JUnit 4.13.2 + ArchUnit 1.4.1）。确立**双层测试**（不新增依赖）：

| 层 | 覆盖 | 手法 | 无中间件 |
|---|---|---|---|
| **L1 编排层** | Future 编排、参数装配、状态机、分支判定 | 手写 Fake（项目风格见 `PlayerActorKickDisconnectTest` 的 `FakeDisconnect`）：`FakeScriptCache` 捕获 `(script, keys, argv)`、`FakeStreamOps` 记录调用序与可控 `Promise` | 全部运行 |
| **L2 语义层** | Lua 真实语义、Mongo 条件更新并发语义 | 真连本地 Redis(6379, DB15) / Mongo(27017)，随机前缀 key / 随机库名 + `@After` 清理 | `Assume.assumeTrue` 自动 skip |

**DoD**：中间件可达时 L2 必须全绿；提交者需在 PR / `REFACTOR_LOG.md` 贴出 L2 本机运行结果。

---

## §4 逐项落地设计

### 4.1 D1 — lane 拒绝 → 合并 Hint → 客户端补洞

#### 4.1.1 服务端（game）

**Step 1**：`playmore.rpc` 给 `ChatBroadcastRq` 加 `mid`（拒绝路径零解析开销），改完跑 `generate.bat`：

```diff
 message ChatBroadcastRq {
     string ck            = 1;
     int32  cmd_id        = 2;
     bytes  body          = 3;
     int64  msg_id        = 4;
     int64  exclude_role  = 5;
     bool   broadcast_all = 6;
+    int64  mid           = 7;  // 频道内序号（docs/refactor/49 D1：lane 拒绝时的 Hint 水位来源）
     RpcRouteMeta route_meta = 10;
 }
```

`chat/.../fanout/ChatFanout.java:110-116` 同步填充 `.setMid(ntf.getMsg().getMid())`。

**Step 2**：`ChatFanoutIndex.fanout` 拒绝路径不再静默：

```java
private static final String REJECT_LANE_FULL = "lane_full";
private static final String REJECT_STOPPED = "stopped";

/** 跨线程 Hint 收件箱：每 lane 一个（event-loop 写、lane 线程 drain） */
private ConcurrentHashMap<HintKey, Long>[] hintInbox;

private record HintKey(String ck, boolean broadcastAll) {
}

public void fanout(ChatBroadcastRq rq) {
    if (lanes == null) {                       // 组件未启动（配置漏登记）：快速失败，不 NPE
        MetricsManager.increment(ChatMetric.FANOUT_REJECTED, "reason", "not_started");
        return;
    }
    int laneIdx = laneOf(rq.getCk());
    if (!accepting) {
        rejectAndHint(rq, laneIdx, REJECT_STOPPED);
        return;
    }
    if (lanes[laneIdx].offer(new FanoutTask(rq, System.nanoTime()))) {
        queueDepth.incrementAndGet();
    } else {
        rejectAndHint(rq, laneIdx, REJECT_LANE_FULL);
    }
}

/**
 * 丢弃广播但保证客户端可自愈（docs/refactor/49 D1）：
 * 按 (ck, broadcastAll) 合并记录最大 mid，由 lane 线程在 hint-flush 窗口内下发一条 6303。
 * 合并语义 = 同频道连续丢 N 条只发 1 条 Hint（客户端一次 history 补全整段缺口）。
 */
private void rejectAndHint(ChatBroadcastRq rq, int laneIdx, String reason) {
    MetricsManager.increment(ChatMetric.FANOUT_REJECTED, "reason", reason);
    long mid = rq.getMid() > 0 ? rq.getMid() : parseMidFromBody(rq);   // 兼容老 chat（无 mid 字段）
    if (mid > 0) {
        hintInbox[laneIdx].merge(new HintKey(rq.getCk(), rq.getBroadcastAll()), mid, Math::max);
    }
    log.warn("[chat-fanout] 丢弃广播（{}）ck={}, mid={}, msgId={}", reason, rq.getCk(), mid, rq.getMsgId());
}
```

**Step 3**：lane 线程 flush（与 D2 超时 Hint 共用出口）：

```java
/** Hint 下发：drain 收件箱 + 本地缺口 Hint，合并后每 (ck, broadcastAll) 一帧 6303 */
private void flushHints(int laneIdx, LaneState st, long now) {
    if (now < st.nextHintFlushNanos) {
        return;
    }
    st.nextHintFlushNanos = now + cfg.hintFlushNanos();
    for (var it = hintInbox[laneIdx].entrySet().iterator(); it.hasNext(); ) {
        var e = it.next();
        st.pendingHints.merge(e.getKey(), e.getValue(), Math::max);
        it.remove();                    // ConcurrentHashMap 弱一致迭代 + remove：并发写入安全
    }
    if (st.pendingHints.isEmpty()) {
        return;
    }
    for (var e : st.pendingHints.entrySet()) {
        HintKey k = e.getKey();
        ByteString body = ChatHintNtf.newBuilder()
                .setCk(k.ck()).setLatestMid(e.getValue()).build().toByteString();
        fanoutToGateways(k.ck(), k.broadcastAll(), ChatNtfCmd.CHAT_HINT_NTF, body, 0L);
        MetricsManager.increment(ChatMetric.FANOUT_HINT_SENT, "reason", "merged");
    }
    st.pendingHints.clear();
}
```

#### 4.1.2 客户端（h5-client）

新增纯函数模块 `h5-client/src/game/chatGapDetector.ts`（无 Vue/Pinia 依赖，便于 Java 镜像验证）：

```ts
/**
 * 聊天缺口检测与补洞决策（docs/refactor/49 D1/D2 客户端侧）。
 *
 * ⚠️ 算法镜像：game/src/test/java/org/playmore/game/domain/logic/playerservice/chat/
 *              ChatGapRecoverySimTest.SimGapDetector —— 两处必须逐条对应（§8.6 同步清单）。
 *
 * contiguous —— 本地「连续已收」水位（拉历史的 sinceMid）
 * seen       —— 已收但尚未连续的 mid（缺口填补后逐步并入 contiguous）
 */
export interface GapAction {
  fetch: boolean
  sinceMid: string
  reason: 'gap' | 'hint' | 'none' | 'throttled'
}

const NONE: GapAction = { fetch: false, sinceMid: '0', reason: 'none' }

interface ChState { contiguous: bigint; seen: Set<string>; lastFetchAt: number; inflight: boolean }

let minFetchIntervalMs = 1000     // 与服务端 chat.history.rate-ms 对齐（S3 防补洞风暴）
let inflightTimeoutMs = 3000      // 请求视为丢失的兜底窗口
let seenLimit = 1024              // seen 上界（超限强制重同步，防永久空洞卡水位）

const states = new Map<string, ChState>()

function advance(st: ChState): void {
  for (;;) {
    const next = (st.contiguous + 1n).toString()
    if (!st.seen.has(next)) return
    st.seen.delete(next)
    st.contiguous += 1n
  }
}

function maybeFetch(st: ChState, reason: 'gap' | 'hint', now: number): GapAction {
  if (st.inflight && now - st.lastFetchAt < inflightTimeoutMs) {
    return { fetch: false, sinceMid: st.contiguous.toString(), reason: 'throttled' }
  }
  if (now - st.lastFetchAt < minFetchIntervalMs) {
    return { fetch: false, sinceMid: st.contiguous.toString(), reason: 'throttled' }
  }
  st.lastFetchAt = now
  st.inflight = true
  return { fetch: true, sinceMid: st.contiguous.toString(), reason }
}

export const chatGapDetector = {
  configure(o: { minFetchIntervalMs?: number; inflightTimeoutMs?: number; seenLimit?: number }): void {
    if (o.minFetchIntervalMs !== undefined) minFetchIntervalMs = o.minFetchIntervalMs
    if (o.inflightTimeoutMs !== undefined) inflightTimeoutMs = o.inflightTimeoutMs
    if (o.seenLimit !== undefined) seenLimit = o.seenLimit
  },

  /** 收到推送消息（单条 / 批内逐条） */
  onIncoming(ck: string, mid: string, now: number = Date.now()): GapAction {
    const m = BigInt(mid)
    if (m <= 0n) return NONE
    const st = states.get(ck)
    if (!st) {
      // 首见频道：以本条为水位起点，不判缺口（否则登录时整段历史都被当洞）
      states.set(ck, { contiguous: m, seen: new Set(), lastFetchAt: 0, inflight: false })
      return NONE
    }
    if (m <= st.contiguous) return NONE                 // 重复 / 迟到旧消息
    st.seen.add(mid)
    advance(st)
    if (st.seen.size > seenLimit) {
      let max = st.contiguous
      for (const s of st.seen) { const v = BigInt(s); if (v > max) max = v }
      st.seen.clear()
      const before = st.contiguous
      st.contiguous = max                               // 放弃逐洞追踪（永久空洞收敛）
      return before === max ? NONE : maybeFetch(st, 'gap', now)
    }
    if (m > st.contiguous + 1n) return maybeFetch(st, 'gap', now)
    return NONE
  },

  /** 收到 6303 Hint（服务端丢弃 / 重排超时的水位提示） */
  onHint(ck: string, latestMid: string, now: number = Date.now()): GapAction {
    const m = BigInt(latestMid)
    if (m <= 0n) return NONE
    let st = states.get(ck)
    if (!st) {
      st = { contiguous: 0n, seen: new Set(), lastFetchAt: 0, inflight: false }
      states.set(ck, st)
      return maybeFetch(st, 'hint', now)                // 首见 + 服务端有水位 ⇒ 拉最近一页
    }
    if (m > st.contiguous) return maybeFetch(st, 'hint', now)
    return NONE
  },

  /** 历史回包：结束在途 + 推进水位（仍有洞时下次推送/Hint 会再触发） */
  onHistory(ck: string, mids: string[]): void {
    const st = states.get(ck)
    if (!st) return
    st.inflight = false
    for (const mid of mids) {
      if (BigInt(mid) > st.contiguous) st.seen.add(mid)
    }
    advance(st)
  },

  watermark(ck: string): string {
    return (states.get(ck)?.contiguous ?? 0n).toString()
  },

  reset(): void {
    states.clear()
  }
}
```

**接线**（`h5-client/src/views/ServerView.vue` 的 session hooks，与既有 `chatBus` 并存）：

```ts
const fetchGap = (ck: string, sinceMid: string) => {
  const kind = kindOfCk(ck)
  if (!kind) return
  // 私聊需要 peer；公共频道 targetId 由服务端权威填充（game 覆盖 zoneId/allianceId）
  const targetId = kind === ChatKind.PRIVATE ? chatStore.peerOfCk(ck) : '0'
  session.fetchChatHistory({ kind, targetId }, sinceMid, 50)
}

onChatMsg: (msg) => {
  chatBus.emitMsg(msg)
  const a = chatGapDetector.onIncoming(msg.ck, msg.mid)
  if (a.fetch) fetchGap(msg.ck, a.sinceMid)
},
onChatBatch: (msgs, dropped) => {
  chatBus.emitBatch(msgs, dropped)
  for (const m of msgs) {
    const a = chatGapDetector.onIncoming(m.ck, m.mid)
    if (a.fetch) { fetchGap(m.ck, a.sinceMid); break }      // 同批只触发一次
  }
},
onChatHint: (ck, latestMid) => {
  chatBus.emitHint(ck, latestMid)
  const a = chatGapDetector.onHint(ck, latestMid)
  if (a.fetch) fetchGap(ck, a.sinceMid)
},
onChatHistory: (rs) => {
  chatStore.onHistory(rs.ck, rs.msgs)
  chatGapDetector.onHistory(rs.ck, rs.msgs.map((m) => m.mid))
}
```

`stores/chat.ts` 的 `reset()` 内追加 `chatGapDetector.reset()`。

#### 4.1.3 配置 / 指标 / 测试 / 验收

- 配置：`chat.fanout.hint-flush-ms = 100`（game 侧）
- 指标：`FANOUT_REJECTED`（新增 tag `reason`）、`FANOUT_HINT_SENT`（tag `reason`）
- 测试：`ChatFanoutHintTest`（L1）、`ChatGapRecoverySimTest`（端到端，§8.5）
- **验收**：① lane 容量设 2 灌 10 条 ⇒ **恰好 1 条** 6303 且 `latestMid` = 最大丢弃 mid；② 端到端「丢第 5 条」⇒ SimClient 在 ≤2 个周期内追平且无洞；③ 连续丢 100 条 ⇒ history 请求次数 ≤ ⌈耗时/1000ms⌉（节流生效）。

### 4.2 D2 — 频道内 reorder buffer（默认开 10ms）

```java
/** lane 私有状态（无锁：仅 lane 虚拟线程访问） */
private static final class LaneState {
    /** accessOrder=true ⇒ 天然 LRU，超过 reorder-max-channels 淘汰最久未用 */
    final LinkedHashMap<String, ChannelState> channels = new LinkedHashMap<>(256, 0.75f, true);
    final Map<HintKey, Long> pendingHints = new HashMap<>();
    long nextHintFlushNanos;
}

private static final class ChannelState {
    long expectedMid = -1L;                        // -1 = 未初始化（首见频道不判缺口）
    final TreeMap<Long, ChatMsg> pending = new TreeMap<>();
    long deadlineNanos;                            // 0 = 当前无缺口
    long lastTouchNanos;
    boolean broadcastAll;
}
```

lane 主循环（**替换** `laneLoop:100-121`）：

```java
private void laneLoop(int idx) {
    final LaneState st = new LaneState();
    final List<FanoutTask> batch = new ArrayList<>(cfg.maxBatch());
    while (!Thread.currentThread().isInterrupted()) {
        try {
            long now = System.nanoTime();
            long waitNanos = computeWait(st, now);       // min(缺口 deadline, hint flush) - now
            FanoutTask first = waitNanos <= 0
                    ? lanes[idx].poll()
                    : lanes[idx].poll(waitNanos, TimeUnit.NANOSECONDS);
            if (first != null) {
                batch.add(first);
                lanes[idx].drainTo(batch, cfg.maxBatch() - 1);
                queueDepth.addAndGet(-batch.size());
                MetricsManager.record(ChatMetric.FANOUT_QUEUE_WAIT,
                        Duration.ofNanos(System.nanoTime() - batch.getFirst().enqueueNanos()));
                ingest(st, batch);
                batch.clear();
            }
            now = System.nanoTime();
            emitReady(st, now);
            flushExpired(st, now);
            flushHints(idx, st, now);
            evictIdle(st, now);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.error("[chat-fanout] lane={} 循环异常", idx, e);
        }
    }
    finalDrain(idx, st);      // 停机：把 buffer 内消息尽力下发（不发 Hint —— 消息本身已发出）
}

private void ingest(LaneState st, List<FanoutTask> tasks) {
    boolean hintMode = AppConfig.getBoolean("chat.hint-mode.enabled", false);   // B4：L3 降级
    for (FanoutTask t : tasks) {
        ChatBroadcastRq rq = t.rq();
        if (rq.getCmdId() != ChatNtfCmd.CHAT_MSG_NTF) {
            // 防御路径：非 6301 原样单发（当前 chat 侧只发 6301）
            fanoutToGateways(rq.getCk(), rq.getBroadcastAll(), rq.getCmdId(), rq.getBody(), rq.getMsgId());
            continue;
        }
        ChatMsg msg;
        try {
            msg = ChatMsgNtf.parseFrom(rq.getBody()).getMsg();
        } catch (Exception e) {
            log.warn("[chat-fanout] body 解析失败跳过 ck={}, msgId={}", rq.getCk(), rq.getMsgId(), e);
            continue;
        }
        if (hintMode) {
            st.pendingHints.merge(new HintKey(rq.getCk(), rq.getBroadcastAll()), msg.getMid(), Math::max);
            continue;
        }
        ChannelState cs = st.channels.computeIfAbsent(rq.getCk(), k -> new ChannelState());
        cs.broadcastAll = rq.getBroadcastAll();
        cs.lastTouchNanos = t.enqueueNanos();
        if (cfg.reorderEnabled() && cs.expectedMid >= 0 && msg.getMid() < cs.expectedMid) {
            MetricsManager.increment(ChatMetric.FANOUT_DUPLICATE);      // 迟到旧 mid：丢弃
            continue;
        }
        cs.pending.put(msg.getMid(), msg);
        reorderBuffered.incrementAndGet();
    }
}

/** 连续段下发：从 expectedMid 起把 pending 里连续的 mid 一次成帧 */
private void emitReady(LaneState st, long now) {
    for (var entry : st.channels.entrySet()) {
        ChannelState cs = entry.getValue();
        if (cs.pending.isEmpty()) {
            continue;
        }
        if (cs.expectedMid < 0) {
            cs.expectedMid = cs.pending.firstKey();          // 首见：以最小 mid 起步
        }
        if (!cfg.reorderEnabled()) {                         // 关闭重排 = 旧行为（批内排序后立即发）
            List<ChatMsg> all = new ArrayList<>(cs.pending.values());
            reorderBuffered.addAndGet(-cs.pending.size());
            cs.expectedMid = cs.pending.lastKey() + 1;
            cs.pending.clear();
            emit(entry.getKey(), cs, all, now);
            continue;
        }
        List<ChatMsg> out = new ArrayList<>();
        while (!cs.pending.isEmpty() && cs.pending.firstKey() <= cs.expectedMid) {
            var e = cs.pending.pollFirstEntry();
            reorderBuffered.decrementAndGet();
            if (e.getKey() < cs.expectedMid) {
                MetricsManager.increment(ChatMetric.FANOUT_DUPLICATE);
                continue;
            }
            out.add(e.getValue());
            cs.expectedMid = e.getKey() + 1;
        }
        if (!out.isEmpty()) {
            emit(entry.getKey(), cs, out, now);
        }
        // 仍有 pending ⇒ 有缺口：首次发现时起算 deadline（不因新消息重置，防缺口被无限拖延）
        if (cs.pending.isEmpty()) {
            cs.deadlineNanos = 0;
        } else if (cs.deadlineNanos == 0) {
            cs.deadlineNanos = now + cfg.reorderWindowNanos();
        }
    }
}

/** 缺口超时 / pending 超限：强制下发 + Hint（客户端以本地连续水位补洞） */
private void flushExpired(LaneState st, long now) {
    for (var entry : st.channels.entrySet()) {
        ChannelState cs = entry.getValue();
        if (cs.pending.isEmpty()) {
            continue;
        }
        boolean expired = cs.deadlineNanos != 0 && now >= cs.deadlineNanos;
        boolean overflow = cs.pending.size() >= cfg.reorderMaxPending();
        if (!expired && !overflow) {
            continue;
        }
        List<ChatMsg> out = new ArrayList<>(cs.pending.values());
        reorderBuffered.addAndGet(-cs.pending.size());
        long maxMid = cs.pending.lastKey();
        cs.pending.clear();
        cs.deadlineNanos = 0;
        cs.expectedMid = maxMid + 1;
        emit(entry.getKey(), cs, out, now);
        MetricsManager.increment(ChatMetric.FANOUT_REORDER_TIMEOUT, "cause", expired ? "window" : "overflow");
        st.pendingHints.merge(new HintKey(entry.getKey(), cs.broadcastAll), maxMid, Math::max);
    }
}

/** 成帧下发（沿用 doc/46 的 BatchChatMsgNtf 单份 body 路径） */
private void emit(String ck, ChannelState cs, List<ChatMsg> msgs, long now) {
    MetricsManager.record(ChatMetric.FANOUT_BATCH_SIZE, msgs.size());
    MetricsManager.record(ChatMetric.FANOUT_REORDER_DELAY,
            Duration.ofNanos(Math.max(0, now - cs.lastTouchNanos)));
    ByteString body = BatchChatMsgNtf.newBuilder().addAllMsgs(msgs).setDropped(0).build().toByteString();
    fanoutToGateways(ck, cs.broadcastAll, ChatNtfCmd.BATCH_CHAT_MSG_NTF, body, msgs.getFirst().getUid());
}

/** LRU + 空闲淘汰：私聊频道基数极大必须封顶；淘汰前先把 pending 发出去（不丢消息） */
private void evictIdle(LaneState st, long now) {
    long idleNanos = TimeUnit.MINUTES.toNanos(5);
    st.channels.entrySet().removeIf(e ->
            now - e.getValue().lastTouchNanos > idleNanos && e.getValue().pending.isEmpty());
    while (st.channels.size() > cfg.reorderMaxChannels()) {
        var oldest = st.channels.entrySet().iterator().next();      // accessOrder ⇒ 首个最久未用
        ChannelState cs = oldest.getValue();
        if (!cs.pending.isEmpty()) {
            List<ChatMsg> out = new ArrayList<>(cs.pending.values());
            reorderBuffered.addAndGet(-cs.pending.size());
            cs.pending.clear();
            emit(oldest.getKey(), cs, out, now);
        }
        st.channels.remove(oldest.getKey());
    }
}
```

- 配置：`chat.fanout.reorder.{enabled=true, window-ms=10, max-pending=64, max-channels=4096}`
- 指标：`FANOUT_REORDER_TIMEOUT`（tag `cause`）、`FANOUT_REORDER_BUFFERED`(gauge)、`FANOUT_REORDER_DELAY`、`FANOUT_DUPLICATE`
- **验收**：① `3,1,2` 同批 ⇒ 一帧、顺序 `1,2,3`；② `1` 后 `3`（缺 2）⇒ 窗口内不发 3，补投 2 后立即发 `2,3` 且**不发 Hint**；③ `1`、`3` 后静默 ⇒ 超时发 3 **且** `Hint(3)`，`expectedMid=4`；④ pending 达上限 ⇒ 立即 flush（`cause=overflow`）；⑤ 频道数超限 ⇒ 淘汰前 pending 已下发；⑥ `enabled=false` ⇒ 行为等价改造前。

### 4.3 D3 — 一次扫描 + 精确通知 PlayerActor

`game/src/main/java/org/playmore/game/rpc/handler/transport/GatewayOfflineHandler.java`：

```java
/**
 * 网关实例整体离线（docs/refactor/49 D3）。
 * <p>
 * <b>为什么 route="ops"</b>：网关下线是<b>进程级</b>控制面事件，索引清理只需做一次。
 * 改造前挂在 PlayerActor 的 @Subscribe 上（每玩家一个 Verticle ⇒ N 次全表扫描），
 * 且实际从未生效（无 handler 注册 GATEWAY_OFFLINE_RQ，信封被 RpcCmdRouter 丢弃）。
 * <p>
 * <b>Actor 无关证明</b>（doc/48 §10.2.1）：只读写 ChatFanoutIndex（ConcurrentHashMap）与去重表（CAS）；
 * 不读写任何 Actor 内存状态（玩家下线经 EventBus 投递到各自 PlayerActor 执行）；
 * 幂等边界自带（gatewayServerId + 30s 窗口）；action 内无 Future.await()。
 */
@Log4j2
@CmdHandler(rqCmd = TransportCmd.GATEWAY_OFFLINE_RQ, rsCmd = 0, route = GameHandlerRoutes.OPS)
public class GatewayOfflineHandler extends BaseVoidHandler implements ActorIndependentRpcHandler {

    @Override
    protected void action() {
        int gatewayServerId = packet.getFromServerId();
        if (gatewayServerId <= 0) {
            log.warn("[gateway-offline] 无效 gatewayServerId, cmdId={}", packet.getCmdId());
            return;
        }
        long window = AppConfig.getLong("chat.gateway-offline.dedup-window-ms", 30_000L);
        if (!GatewayOfflineDedup.tryBegin(gatewayServerId, window)) {
            MetricsManager.increment(GatewayMetric.OFFLINE_EVENT, "result", "deduped");
            log.info("[gateway-offline] 重复事件已忽略 gatewayId={}", gatewayServerId);
            return;
        }
        MetricsManager.increment(GatewayMetric.OFFLINE_EVENT, "result", "applied");
        long start = System.nanoTime();
        List<ChatFanoutIndex.RoleChannel> victims =
                AppContext.getBean(ChatFanoutIndex.class).removeGatewayAndCollect(gatewayServerId);
        MetricsManager.increment(ChatMetric.FANOUT_GATEWAY_CLEANED, victims.size());
        AppContext.getBean(GatewayOfflineNotifier.class).enqueue(gatewayServerId, victims);
        log.info("[gateway-offline] gatewayId={} 清理完成: 连接 {} 个, 扫描 {}us",
                gatewayServerId, victims.size(), (System.nanoTime() - start) / 1000);
    }
}
```

`GatewayOfflineDedup`（幂等窗口）：

```java
public final class GatewayOfflineDedup {

    private static final ConcurrentHashMap<Integer, Long> LAST_HANDLED = new ConcurrentHashMap<>();

    private GatewayOfflineDedup() {
    }

    /** @return true = 本次应执行；false = 窗口内重复 */
    public static boolean tryBegin(int gatewayServerId, long windowMs) {
        long now = System.currentTimeMillis();
        Long applied = LAST_HANDLED.merge(gatewayServerId, now,
                (old, fresh) -> fresh - old < windowMs ? old : fresh);
        return applied == now;          // merge 结果 == now ⇒ 本次写入生效
    }

    public static void reset() {        // 测试 / GM 复位
        LAST_HANDLED.clear();
    }
}
```

`GatewayOfflineNotifier`（分片通知，`@Singleton`）：

```java
/**
 * 网关离线 → 逐玩家下线通知（分片限流，docs/refactor/49 D3）。
 * 复用 PlayerEvent.CLIENT_DISCONNECT（PlayerActor 已有完整 channelId 比对 + 幂等 + 离场 + 登出）；
 * 非必达投递：Actor 已被 TTL 淘汰即丢弃（不为下线把玩家从存档拉起来）。
 */
@Singleton
public class GatewayOfflineNotifier {

    private final Queue<PendingNotify> queue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean draining = new AtomicBoolean();

    private record PendingNotify(int gatewayServerId, long roleId, String channelId) {
    }

    public void enqueue(int gatewayServerId, List<ChatFanoutIndex.RoleChannel> victims) {
        for (var v : victims) {
            queue.add(new PendingNotify(gatewayServerId, v.roleId(), v.channelId()));
        }
        if (draining.compareAndSet(false, true)) {
            drainSlice();
        }
    }

    private void drainSlice() {
        int batch = AppConfig.getInt("chat.gateway-offline.notify-batch", 200);
        long intervalMs = AppConfig.getLong("chat.gateway-offline.notify-interval-ms", 20L);
        int sent = 0;
        PendingNotify n;
        while (sent < batch && (n = queue.poll()) != null) {
            RpcRequest rq = RpcRequest.newBuilder()
                    .setCmdId(TransportCmd.CLIENT_CLOSING_RQ)
                    .setRoleId(n.roleId())
                    .setFromServerId(n.gatewayServerId())
                    .setChannelId(PbChannelId.newBuilder()
                            .setChannelId(n.channelId())
                            .setGatewayServerId(n.gatewayServerId())
                            .build())
                    .build();
            VertxUtil.sendEvent(PlayerEvent.CLIENT_DISCONNECT, rq, String.valueOf(n.roleId()));
            sent++;
        }
        if (sent > 0) {
            MetricsManager.increment(GatewayMetric.OFFLINE_NOTIFIED, sent);
        }
        if (queue.isEmpty()) {
            draining.set(false);
            return;
        }
        TracedTimer.setTimer(VertxHolder.vertx, intervalMs, TimerDefine.GatewayOfflineNotify, null,
                id -> drainSlice());
    }
}
```

> `TimerDefine.GatewayOfflineNotify` 需在 `common/.../transport/util/TimerDefine.java` 新增。若 `TracedTimer` 无单次 `setTimer` API，则用 `VertxHolder.vertx.setTimer` 并在注释说明原因。

`ChatFanoutIndex` 单次扫描 API（**替换** `removeGateway:251-270`）：

```java
/** 受影响连接（gateway 离线通知用） */
public record RoleChannel(long roleId, String channelId) {
}

/**
 * gateway 整体离线：一次遍历完成「清索引 + 收集受影响玩家」（docs/refactor/49 D3）。
 * 改造前只清不收集（玩家下线无从触发），且被 N 个 PlayerActor 各调一次。
 */
public List<RoleChannel> removeGatewayAndCollect(int gatewayServerId) {
    if (gatewayServerId <= 0) {
        return List.of();
    }
    List<RoleChannel> victims = new ArrayList<>();
    for (var it = channelByRole.entrySet().iterator(); it.hasNext(); ) {
        var e = it.next();
        if (e.getValue().gatewayServerId() == gatewayServerId) {
            victims.add(new RoleChannel(e.getKey(), e.getValue().channelId()));
            it.remove();
        }
    }
    for (Set<ChannelId> conns : byRoom.values()) {
        conns.removeIf(c -> c.gatewayServerId() == gatewayServerId);
    }
    byConn.keySet().removeIf(c -> c.gatewayServerId() == gatewayServerId);
    byRoom.values().removeIf(Set::isEmpty);
    log.info("[chat-fanout] gateway {} 离线清理: 移除在线条目 {} 个", gatewayServerId, victims.size());
    return victims;
}
```

**死代码清理**：

| 文件 | 动作 |
|---|---|
| `game/.../PlayerActor.java:410-426` | **删除** `onGatewayOffline` 及相关 import |
| `api/.../eventbus/event/impl/ShareEvent.java` | `GATEWAY_SERVER_OFFLINE` 保留 + 墓碑注释：「已退役（docs/refactor/49 D3）：改由 GatewayOfflineHandler（route="ops"）进程唯一处理，无订阅者，勿新增使用」 |
| `game/.../rpc/route/GameHandlerRoutes.java:36` | `BROADCAST` 常量删除或注释说明（进程级控制面统一走 ops） |
| `ChatFanoutIndex.removeGateway(int)` | 保留为 `@Deprecated` 薄封装，一个迭代后删除 |

**崩溃兜底（P3）**：`GatewayShutdownNotifier` 只在优雅停机时发通知；`kill -9` / 宿主宕机无人通知。方案：game 侧 `GatewayLivenessComponent` 通过 `EtcdServiceRegistry.watch("gateway", NodeChangeListener)` 的 `onNodeRemoved(NodeKey)` 合成同一处理（复用 Dedup + Notifier）。**待确认**：`NodeKey` 是否携带 `serverId`（否则需 `ServiceInstance` 元数据映射）。P3 立项时先验证。

- 配置：`chat.gateway-offline.{dedup-window-ms=30000, notify-batch=200, notify-interval-ms=20}`
- 指标：`GatewayMetric.OFFLINE_EVENT`（tag `result`）、`OFFLINE_NOTIFIED`、`ChatMetric.FANOUT_GATEWAY_CLEANED`
- **验收**：① 同 gwId 连发 5 次 ⇒ 扫描**恰好 1 次**、`deduped` 计数 4；② 3000 在线（3 网关各 1000）触发 gw#2 ⇒ 只清 1000、其余 2000 不受影响、通知 1000 条、分片 5 次、单次扫描 < 50ms（断言放宽 200ms 防 CI 抖动）；③ 通知携带的 channelId 与索引记录完全一致；④ **顶号安全**：玩家在 gw#1 有新连接、gw#2 有旧连接 ⇒ gw#2 离线**不得**下线该玩家。

### 4.4 D4 — 归档 ACK/DEL 串联

```java
/**
 * ACK + DEL 串联（docs/refactor/49 D4）。
 * <p>
 * <b>为什么必须 compose</b>：map 会把 Future<Response> 当普通值包进外层 ⇒ XDEL 变 fire-and-forget。
 * 而 lag 基于 XLEN（与 ACK 状态无关）⇒ XDEL 不生效则 lag 永不下降，长期卡在「积压超限」。
 * <p>
 * <b>失败语义</b>：本批已落库成功，ACK/DEL 失败只导致重复投递（_id=uid upsert 幂等吸收），
 * 故不向上抛（否则 drain 循环中断），但必须计数 + error 日志（lag 不降的唯一解释）。
 */
private Future<Void> ackAndDelete(String stream, List<String> entryIds) {
    if (entryIds.isEmpty()) {
        return Future.succeededFuture();
    }
    String[] ids = entryIds.toArray(String[]::new);
    return streamOps.xack(stream, group, entryIds)
            .compose(v -> streamOps.xdel(stream, ids))
            .<Void>mapEmpty()
            .recover(t -> {
                MetricsManager.increment(ChatMetric.ARCHIVE_ACK_FAILED, "op", "ack_del");
                log.error("[archive] XACK/XDEL 失败（entry 将重投，幂等由 _id=uid 保证）stream={}, n={}",
                        stream, entryIds.size(), t);
                return Future.succeededFuture();
            });
}
```

三处替换：

```diff
- return streamOps.xack(...).map(v -> streamOps.xdel(...)).map(v -> entryIds.size());
+ return ackAndDelete(stream, entryIds).map(v -> entryIds.size());              // 脏数据分支

- return streamOps.xack(...).map(a -> streamOps.xdel(...)).map(x -> ops.size());
+ return checkpoint(maxMidByCk)                                                 // D7 水位 checkpoint
+         .compose(v -> ackAndDelete(stream, entryIds))
+         .map(v -> ops.size());                                                // 正常分支

- streamOps.xack(...).onSuccess(v -> streamOps.xdel(...));
+ ackAndDelete(stream, dropIds);                                                // degradeIfFlood 分支
```

另补 `ARCHIVE_REDELIVER`：`XAUTOCLAIM` 接管条数计入（持续非零 = ACK 链路有问题）。

- 测试：`ChatArchiveDrainChainTest`（L1：`FakeStreamOps` 用未完成 `Promise` 断言「外层 Future 在 XDEL 完成后才 complete」+ 调用序）
- **验收**：① 三条路径调用序均为 `xack → xdel` 且外层完成晚于 `xdel`；② `xack` 失败 ⇒ 外层**成功**（不中断循环）+ `ARCHIVE_ACK_FAILED=1` + error 日志；③ `xdel` 失败同上。

### 4.5 D5 — 归档生产侧总开关 + 背压

**开关语义表**（写入配置注释与运维手册）：

| `archive.enabled` | `archive.produce-enabled` | 生产 | 消费 | 用途 |
|---|---|---|---|---|
| true | true（默认继承） | ✅ | ✅ | 正常 |
| **false** | 继承 false | ❌ | ❌ | Mongo 故障：只保热态（消息过期即丢，运维须知情） |
| true | false | ❌ | ✅ | **排空模式**（先停生产再排空存量） |
| false | true | — | — | **非法**：`log.error` 并按 (false,false) 处理 |

```java
public final class ChatArchiveSwitch {

    private ChatArchiveSwitch() {
    }

    public static boolean consumeEnabled() {
        return AppConfig.getBoolean("chat.archive.enabled", true);
    }

    /** 生产开关：默认继承总开关；非法组合归一为关并告警 */
    public static boolean produceEnabled() {
        boolean master = consumeEnabled();
        boolean produce = AppConfig.getBoolean("chat.archive.produce-enabled", master);
        if (!master && produce) {
            log.error("[archive] 非法组合：archive.enabled=false 但 produce-enabled=true"
                    + " ⇒ 会导致 chat:*:arch 无限积压，已按 false 处理");
            return false;
        }
        return produce;
    }

    /** 生产侧背压上限（0 = 不限） */
    public static long maxStreamLen() {
        return AppConfig.getLong("chat.archive.max-stream-len", 200_000L);
    }
}
```

`ChatChannelStore.publish` 传参：

```diff
- kind.archived() ? "1" : "0"
+ (kind.archived() && ChatArchiveSwitch.produceEnabled()) ? "1" : "0",
+ String.valueOf(ChatArchiveSwitch.maxStreamLen()),
+ kind == ChannelKind.PRIVATE ? "1" : "0"
```

Lua 侧背压见 §12.1 ⑥ 段：非私聊在 `XLEN(arch) > maxLen` 时跳过投递并返回 `archived='skip'`；私聊永不跳过（R8）。Java 按返回值计 `ARCHIVE_PRODUCE_SKIPPED`。

- 测试：`ChatArchiveSwitchTest`（纯函数四组合）、`ChatPublishArgvTest`（L1）、`ChatLuaSemanticsTest#archive_backpressure`（L2）
- **验收**：① `enabled=false` 连发 100 条 ⇒ `XLEN` **保持 0**；② `enabled=true, produce=false` ⇒ 不新增且存量被消费到 0；③ 非法组合归一 + error 日志；④ 背压时公共频道 `skip`、私聊 `1`。

### 4.6 D6 — Cell hash tag（单 slot 原子）

发布路径拆分：

```
改造前（1 RTT，6 keys / ≥4 slots）：chat_publish.lua[meta, stream, rate, mute, idem, arch]
改造后：
  ① preValidated=true（game 通道，≈99.9%）：chat_publish.lua[meta, stream, idem, arch]  ← 全 {cN}，1 RTT
  ② preValidated=false（GM/非 game）：chat_guard.lua[rate, mute]（全 {u:R}）→ chat_publish.lua  ← 2 RTT（低频）
```

```java
public Future<PublishOutcome> publish(ChannelKey ck, ChatPublishRq rq, long uid) {
    long roleId = rq.getSender().getRoleId();
    ChannelKind kind = ck.kind();
    Future<PublishOutcome> guarded = rq.getPreValidated()
            ? Future.succeededFuture(null)                 // game 已校验：跳过兜底层
            : guard(roleId, kind);                          // 返回非 null 即已被拒
    return guarded.compose(rejected -> rejected != null
            ? Future.succeededFuture(rejected)
            : publishInternal(ck, rq, uid, false));
}

/** 兜底禁言 + 限流（role slot 单 key 组）——顺带修复「限流剩余冷却恒为 0」（B1） */
private Future<PublishOutcome> guard(long roleId, ChannelKind kind) {
    List<String> keys = List.of(
            ChatKeys.rate(roleId, kind.code(), ChatCellConfig.enabled()),
            ChatKeys.mute(roleId, ChatCellConfig.enabled()));
    return scripts.eval(guardLua(), keys,
                    List.of(String.valueOf(System.currentTimeMillis()),
                            String.valueOf(kind.rateIntervalMs())))
            .map(resp -> switch ((int) resp.get(0).toLong()) {
                case -1 -> PublishOutcome.rejected(GameError.CHAT_FORBIDDEN);
                case -2 -> PublishOutcome.rateLimited(resp.get(1).toLong());   // 真实 PTTL
                default -> null;
            });
}
```

`publishInternal` 的 KEYS/ARGV **顺序必须与 §12.1 Lua 头注释逐一对应**（任何插入字段都要同步改两侧注释）。

静态 slot 断言（把 I5 变成可执行测试）`chat/src/test/java/org/playmore/chat/channel/ChatKeySlotTest.java`：

```java
/** Redis Cluster slot（CRC16-XMODEM + hash tag 提取，与 Redis 实现一致） */
static int slotOf(String key) {
    int start = key.indexOf('{');
    if (start >= 0) {
        int end = key.indexOf('}', start + 1);
        if (end > start + 1) {
            key = key.substring(start + 1, end);
        }
    }
    return crc16(key.getBytes(StandardCharsets.US_ASCII)) & 16383;
}

@Test
public void publish_lua_keys_are_in_same_slot() {
    for (String ck : List.of("wd:1001", "sy:1001", "al:88", "pm:1001-2002", "rg:1001-3", "cs:9")) {
        Set<Integer> slots = Set.of(
                slotOf(ChatKeys.channelMeta(ck, 32, true)),
                slotOf(ChatKeys.channelStream(ck, 32, true)),
                slotOf(ChatKeys.idem(ck, 12345L, "c-abc", 32, true)),
                slotOf(ChatKeys.archiveStreamOf(ck, 32, true)));
        assertEquals("发布 Lua 的 KEYS 必须同 slot, ck=" + ck, 1, slots.size());
    }
}

@Test public void guard_lua_keys_are_in_same_slot() { /* rate + mute 同 {u:roleId} */ }
@Test public void cell_distribution_is_balanced() { /* 10 万私聊 ck → 32 cell，最大/最小桶比 < 1.5 */ }
```

- **验收**：① `ChatKeySlotTest` 全绿；② 有 Cluster 环境时跑通发布链路无 `CROSSSLOT`；③ `grep -rn "chat:ch:{" --include=*.java --include=*.lua` 只在 `ChatKeys`（legacy 分支）命中 —— 定义点唯一。

### 4.7 D7 — mid 恢复闭环

**meta 字段扩展**：`epoch`（重编号世代，从 1）、`bmid`（本世代基线，排障用），其余不变。

```
publish → chat_publish.lua
   │ HEXISTS meta.mid == 0 ?
   ├─ 否 → 正常 HINCRBY
   └─ 是 → {-4,'NEED_REBUILD'} → ChatMidRepairService.ensureBaseline(ck)
        ┌──────────────────────────────────────────────────────────────┐
        │ ① SET rebuildLock token NX PX rebuild-lock-ttl-ms            │
        │   ├─ 成功（单飞 owner）                                       │
        │   │   ② baseline = max(checkpoint.mid,   ← chat_channel_meta │
        │   │                    streamMax.mid,    ← XREVRANGE 1       │
        │   │                    coldMax.mid)      ← chat_msg 兜底      │
        │   │             + safety-gap（默认 100）                      │
        │   │   ③ chat_mid_rebuild.lua: HSETNX mid; HINCRBY epoch      │
        │   │   ④ chat_unlock.lua（比较 token 后 DEL）                  │
        │   └─ 失败 → 等 rebuild-wait-ms × retries，每次先 HEXISTS 复查  │
        └──────────────────────────────────────────────────────────────┘
           就绪 → 重试 publish 一次；未就绪 → CHAT_CHANNEL_REBUILDING
```

**三源取 max 的必要性**：`checkpoint` 由归档消费者按批 `$max` 更新（滞后 ≤ 一个归档周期，覆盖绝大多数场景）；`streamMax` 覆盖「meta 丢了但 Stream 还在」；`coldMax`（`chat_msg` 按 `(ck,mid)` 索引 `sort mid desc limit 1`）是 checkpoint 被误删的兜底（**仅前两源都为 0 时才查**）；`safety-gap` 覆盖「已发布但既未归档也不在 Stream」的窗口。

> ⚠️ 代价是 mid 出现空洞 ⇒ **客户端必须容忍空洞**：`chatGapDetector` 的 `seenLimit` 强制跳跃兜底**必须实现**，否则重建空洞会让客户端反复拉历史。测试 `ChatGapRecoverySimTest#permanent_hole_converges` 覆盖。

```java
@Singleton
public class ChatMidRepairService {

    /** 本节点重建 token（serverId + 启动时间，便于 GM 定位是谁在重建） */
    private final String nodeToken = ServerIdAllocator.serverId() + ":" + System.currentTimeMillis();

    /** @return 就绪后的 mid 水位；未能就绪时 Future 失败（调用方转 CHAT_CHANNEL_REBUILDING） */
    public Future<Long> ensureBaseline(ChannelKey ck) {
        long start = System.nanoTime();
        String lockKey = ck.rebuildKey();
        long lockTtl = AppConfig.getLong("chat.rebuild-lock-ttl-ms", 10_000L);
        return redis.setNxPx(lockKey, nodeToken, lockTtl)
                .compose(locked -> locked ? rebuildAsOwner(ck, lockKey) : waitForOther(ck))
                .onSuccess(mid -> MetricsManager.record(ChatMetric.MID_REBUILD_DURATION,
                        Duration.ofNanos(System.nanoTime() - start)));
    }

    private Future<Long> rebuildAsOwner(ChannelKey ck, String lockKey) {
        return Future.all(checkpointMid(ck), streamMaxMid(ck))
                .compose(cf -> {
                    long known = Math.max((Long) cf.resultAt(0), (Long) cf.resultAt(1));
                    return known > 0 ? Future.succeededFuture(known) : coldMaxMid(ck);
                })
                .compose(known -> {
                    long baseline = known + AppConfig.getLong("chat.mid.rebuild-safety-gap", 100L);
                    return scripts.eval(rebuildLua(), List.of(ck.metaKey()),
                                    List.of(String.valueOf(baseline), String.valueOf(metaTtlMs(ck))))
                            .map(resp -> {
                                long created = resp.get(0).toLong();
                                long mid = resp.get(1).toLong();
                                MetricsManager.increment(ChatMetric.MID_REBUILD,
                                        "result", created == 1 ? "locked" : "noop");
                                log.warn("[mid-repair] 水位重建 ck={}, baseline={}, mid={}, epoch={}",
                                        ck, baseline, mid, resp.get(2).toLong());
                                return mid;
                            });
                })
                .eventually(() -> scripts.eval(unlockLua(), List.of(lockKey), List.of(nodeToken)));
    }

    // waitForOther：每 rebuild-wait-ms 复查 HEXISTS meta.mid，最多 rebuild-wait-retries 次；
    //   就绪 → HGET mid（计 result=waited）；耗尽 → failedFuture（计 result=failed）
}
```

`ChatChannelStore` 接住 `-4`：

```java
case -4 -> retryOnce
        ? Future.succeededFuture(PublishOutcome.rejected(GameError.CHAT_CHANNEL_REBUILDING))
        : midRepair.ensureBaseline(ck)
                .compose(mid -> publishInternal(ck, rq, uid, true))       // 只重试一次
                .otherwise(t -> PublishOutcome.rejected(GameError.CHAT_CHANNEL_REBUILDING));
```

checkpoint（零热路径成本，挂在归档落库后）：

```java
/** 按批聚合各频道最大 mid → chat_channel_meta（$max upsert，1 次往返；失败仅告警） */
private Future<Void> checkpoint(Map<String, Long> maxMidByCk) {
    if (maxMidByCk.isEmpty()) {
        return Future.succeededFuture();
    }
    long now = System.currentTimeMillis();
    List<BulkOperation> ops = new ArrayList<>(maxMidByCk.size());
    maxMidByCk.forEach((ck, mid) -> {
        long retain = retainSecondsOf(ck);
        JsonObject update = new JsonObject()
                .put("$max", new JsonObject().put("mid", mid))
                .put("$set", new JsonObject().put("u", now)
                        // TTL 比消息保留期多 7 天（水位要比消息活得久，重建才有依据）
                        .put("expireAt", new Date(now + (retain > 0 ? retain : 3 * 86400L) * 1000L
                                + 7 * 86400_000L)));
        ops.add(BulkOperation.createUpdate(new JsonObject().put("_id", ck), update).setUpsert(true));
    });
    return mongo.bulkWriteWithOptions(COLLECTION_CHANNEL_META, ops,
                    new BulkWriteOptions().setOrdered(false))
            .<Void>mapEmpty()
            .recover(t -> {
                MetricsManager.increment(ChatMetric.ARCHIVE_CHECKPOINT_FAILED);
                log.warn("[archive] checkpoint 失败（重建退化为 stream/cold 兜底）: {}", t.getMessage());
                return Future.succeededFuture();
            });
}
```

新增 Mongo 索引（`chat/application.conf` 的 `mongodb.indexes`）：`chat_channel_meta` 的 `expireAt` TTL 索引（`expire-after-seconds = 0`）。

- 配置：`chat.mid.{rebuild-safety-gap=100, rebuild-wait-ms=20, rebuild-wait-retries=5}` + **复活** `chat.rebuild-lock-ttl-ms`
- 错误码：`GameError.CHAT_CHANNEL_REBUILDING(8015, "频道恢复中，请稍后重试")`
- 指标：`MID_REBUILD`（tag `result=locked/noop/waited/failed`）、`MID_REBUILD_DURATION`、`ARCHIVE_CHECKPOINT_FAILED`
- **验收**：① 删 meta 后发布成功且新 mid ≥ 旧 mid + gap（**不回退**）、`epoch`+1；② 两实例并发（meta 缺失）⇒ 只有一个 `locked`、另一个 `waited`，mid 不重复；③ 持锁进程崩溃 ⇒ 锁 TTL 到期后其他实例可重建；④ `HSETNX` 语义：已被他人重建 ⇒ `noop`；⑤ 归档一批后 `chat_channel_meta.mid` = 该批最大 mid（`$max` 不回退）。

### 4.8 D8 — 会话 ZSET 裁剪（ZADD + ZREMRANGEBYRANK + PEXPIRE 原子）

```java
/**
 * 新私聊消息 → 双方会话列表刷新（docs/refactor/49 D8）。
 * <p>
 * 单 key Lua（ZADD + 裁剪 + 续期一次原子完成）；lo/hi 属不同 slot ⇒ 必须分两次调用，不可合并。
 * <b>裁剪语义</b>：只裁「会话列表条目」，消息与未读水位都在 meta/Stream/Mongo 上不受影响；
 * 被裁掉的最旧会话在对方再次发言时（ZADD）自然回到列表。
 */
public void onNewMessage(ChannelKey ck, long ts) {
    String member = ck.canonical();
    int maxSessions = AppConfig.getInt("chat.session.max-sessions", 100);
    long ttlMs = AppConfig.getLong("chat.session.ttl-days", 30L) * 86_400_000L;
    Future.all(touch(ck.minRole(), member, ts, maxSessions, ttlMs),
                    touch(ck.maxRole(), member, ts, maxSessions, ttlMs))
            .onFailure(t -> {
                MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "plist_touch");
                log.warn("[onNewMessage] 会话列表更新失败 ck={}", ck, t);
            });
}

private Future<Void> touch(long roleId, String member, long ts, int maxSessions, long ttlMs) {
    return scripts.eval(plistTouchLua(),
                    List.of(ChatKeys.plist(roleId, ChatCellConfig.enabled())),
                    List.of(String.valueOf(ts), member,
                            String.valueOf(maxSessions), String.valueOf(ttlMs)))
            .map(resp -> {
                long trimmed = resp == null ? 0 : resp.toLong();     // Lua 返回被裁条数
                if (trimmed > 0) {
                    MetricsManager.increment(ChatMetric.SESSION_TRIMMED, trimmed);
                }
                return (Void) null;
            });
}
```

Lua 全文见 §12.4。

- 配置：`chat.session.{max-sessions=100, ttl-days=30}`；指标：`SESSION_TRIMMED`
- 测试：`ChatSessionTouchArgvTest`（L1）、`ChatLuaSemanticsTest#plist_trim`（L2）
- **验收**：灌 150 个会话 ⇒ `ZCARD` **恰好 100**、保留 score 最大的 100 个、TTL 被刷新、`SESSION_TRIMMED` 累计 50。

### 4.9 D9 — 本地 latestMid 缓存有界化

```java
/**
 * 本地只读水位缓存（C5，docs/refactor/49 D9）。
 * <p>
 * ⚠️ 只用 getIfPresent / put —— 禁止 Cache.get(key, loader)（CacheUsageArchTest R1：
 *    同步加载会对同 key 并发调用者 park，占 TaskQueue 名额）。
 * ⚠️ max-size / ttl-ms 是<b>启动期参数</b>（Caffeine 构建期固定）；运行期只能用
 *    chat.local-cache.enabled 关闭（关闭时同时 invalidateAll，保证排障不读旧值）。
 */
private final Cache<String, Long> localMidCache = Caffeine.newBuilder()
        .maximumSize(AppConfig.getInt("chat.local-cache.max-size", 2048))
        .expireAfterWrite(Duration.ofMillis(AppConfig.getLong("chat.local-cache.ttl-ms", 200L)))
        .build();

public Future<Long> latestMid(ChannelKey ck) {
    boolean cacheEnabled = AppConfig.getBoolean("chat.local-cache.enabled", true);
    if (!cacheEnabled) {
        if (localMidCache.estimatedSize() > 0) {
            localMidCache.invalidateAll();
        }
    } else {
        Long hit = localMidCache.getIfPresent(ck.canonical());
        if (hit != null) {
            MetricsManager.increment(ChatMetric.CACHE_HIT, "layer", "local");
            return Future.succeededFuture(hit);
        }
        MetricsManager.increment(ChatMetric.CACHE_MISS, "layer", "local");
    }
    return redis.hGet(ck.metaKey(), "mid")
            .map(s -> s == null ? 0L : Long.parseLong(s))
            .onSuccess(mid -> {
                if (cacheEnabled) {
                    localMidCache.put(ck.canonical(), mid);
                }
            });
}
```

组件启动时注册 gauge：`MetricsManager.gauge(ChatMetric.CACHE_LOCAL_SIZE, localMidCache, c -> (double) c.estimatedSize())`。

- 指标：`CACHE_MISS`、`CACHE_LOCAL_SIZE`(gauge)；测试：`ChatLocalMidCacheTest`（L1）
- **验收**：写入 5000 个不同 ck ⇒ `estimatedSize() ≤ 2048×1.1`；`enabled=false` ⇒ 缓存清空且每次回源。

### 4.10 D10 — 已读水位（原子 + 零下界 + 单调 + 上界钳制）

公式（Lua 内实现）：`newRead = max(oldRead, max(0, min(requestRead, latestMid)))`

```java
/** 已读上报结果（省掉改造前的第二次 unread 查询） */
public record ReadOutcome(long readMid, int unread) {
}

public Future<ReadOutcome> markRead(ChannelKey ck, long roleId, long readMid) {
    return scripts.eval(markReadLua(), List.of(ck.metaKey()),
                    List.of(String.valueOf(roleId), String.valueOf(readMid),
                            String.valueOf(metaTtlMs(ck))))
            .map(resp -> {
                long newRead = resp.get(0).toLong();
                long unread = resp.get(1).toLong();
                String clamp = resp.get(2).toString();      // none/negative/above_latest/regress
                if (!"none".equals(clamp)) {
                    MetricsManager.increment(ChatMetric.READ_CLAMPED, "reason", clamp);
                }
                return new ReadOutcome(newRead, (int) unread);
            });
}
```

调用方 `ChatMessageSinkImpl.markRead():194-201`：

```diff
- Future.await(channelStore.markRead(ck, request.getRoleId(), request.getReadMid()));
- int unread = Future.await(sessionStore.unread(ck, request.getRoleId()));
+ ChatChannelStore.ReadOutcome outcome =
+         Future.await(channelStore.markRead(ck, request.getRoleId(), request.getReadMid()));
+ int unread = outcome.unread();
```

（`ChatSessionStore.unread` 保留，供会话列表等路径使用。）

- 指标：`READ_CLAMPED`（tag `reason`）；测试：`ChatMarkReadArgvTest`（L1）、`ChatLuaSemanticsTest#mark_read_monotonic`（L2）
- **验收**（L2 断言表）：

| 场景 | mid | oldRead | request | 期望 newRead | reason |
|---|---|---|---|---|---|
| 正常推进 | 100 | 50 | 80 | 80 | none |
| 负数 | 100 | 50 | -5 | 50 | negative |
| 超上界 | 100 | 50 | 999 | 100 | above_latest |
| 回退 | 100 | 80 | 30 | 80 | regress |
| 乱序（80 后到 30） | 100 | 0 | 80→30 | 80 | regress |

### 4.11 D11/D12 — 黑名单原子写（Mongo 条件更新，返回权威文档）

**为什么不用事务**：单文档（`_id = owner`）内的「上限判断 + 幂等判断 + 成员变更 + 版本递增」可用一条 `findOneAndUpdate` 的条件过滤器完成，**无需副本集/事务**（部署门槛更低、延迟更小）。

```java
private static final JsonObject PROJ_IDS_V = new JsonObject().put("ids", 1).put("v", 1);

public Future<MutateResult> add(long owner, long target, String name, boolean byGm) {
    return addAttempt(owner, target, name, byGm, 0);
}

private Future<MutateResult> addAttempt(long owner, long target, String name, boolean byGm, int attempt) {
    int limit = maxSize();
    long now = System.currentTimeMillis();
    // 条件过滤器：① 尚未包含 target（幂等）② 未超上限（GM 跳过）
    JsonObject query = new JsonObject()
            .put("_id", owner)
            .put("ids", new JsonObject().put("$ne", target));
    if (!byGm) {
        // 数组长度 < limit ⇔ 下标 limit-1 处无元素。必须用标准谓词：
        // $expr 不允许出现在 upsert 查询谓词中（MongoDB code 224 QueryFeatureNotAllowed）
        query.put("ids." + (limit - 1), new JsonObject().put("$exists", false));
    }
    JsonObject update = new JsonObject()
            .put("$addToSet", new JsonObject().put("ids", target))
            .put("$set", new JsonObject()
                    .put("nm." + target, new JsonObject()
                            .put("n", name == null ? "" : name).put("t", now).put("s", 1))
                    .put("u", now))
            .put("$inc", new JsonObject().put("v", 1L));
    if (byGm) {
        update.getJsonObject("$inc").put("gm", 1);
    }
    return findOneAndUpdate(query, update, true)
            .compose(doc -> doc != null
                    ? applyAndSync(owner, doc, target, "add")
                    : classifyAddMiss(owner, target, name, byGm, attempt, limit))
            // upsert 撞已存在文档（filter 不匹配）⇒ E11000：走判定分支，不是无脑重试
            .recover(t -> isDuplicateKey(t)
                    ? classifyAddMiss(owner, target, name, byGm, attempt, limit)
                    : Future.failedFuture(t))
            .onFailure(t -> {
                MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "block_add");
                log.error("[block-add] 失败 owner={} target={}", owner, target, t);
            });
}

/** 未匹配的三种可能：幂等命中 / 超限 / 并发竞态（重试） */
private Future<MutateResult> classifyAddMiss(long owner, long target, String name,
                                             boolean byGm, int attempt, int limit) {
    return readDoc(owner, PROJ_IDS_V).compose(cur -> {
        List<Long> ids = idsOf(cur);
        long ver = cur == null ? 0L : cur.getLong("v", 0L);
        if (ids.contains(target)) {
            return Future.succeededFuture(MutateResult.ok(ids.size(), ver));       // 幂等
        }
        if (!byGm && ids.size() >= limit) {
            return Future.succeededFuture(MutateResult.fail("LIMIT", ids.size()));
        }
        if (attempt < AppConfig.getInt("chat.block.write-retries", 2)) {
            MetricsManager.increment(ChatMetric.BLOCK_WRITE_CONFLICT, "op", "add");
            return addAttempt(owner, target, name, byGm, attempt + 1);              // 竞态：重试
        }
        return Future.succeededFuture(MutateResult.fail("CONFLICT", ids.size()));
    });
}

/** 解除拉黑（无 upsert；未匹配 = 不在名单 ⇒ NOT_FOUND） */
public Future<MutateResult> remove(long owner, long target, boolean byGm) {
    long now = System.currentTimeMillis();
    JsonObject query = new JsonObject().put("_id", owner).put("ids", target);
    JsonObject update = new JsonObject()
            .put("$pull", new JsonObject().put("ids", target))
            .put("$unset", new JsonObject().put("nm." + target, ""))
            .put("$set", new JsonObject().put("u", now))
            .put("$inc", new JsonObject().put("v", 1L));
    if (byGm) {
        update.getJsonObject("$inc").put("gm", 1);
    }
    return findOneAndUpdate(query, update, false)
            .compose(doc -> doc != null
                    ? applyAndSync(owner, doc, target, "remove")
                    : readDoc(owner, PROJ_IDS_V)
                            .map(cur -> MutateResult.fail("NOT_FOUND", idsOf(cur).size())));
}

/** 清空（upsert；权威版本来自返回文档） */
public Future<MutateResult> clear(long owner, boolean byGm) {
    long now = System.currentTimeMillis();
    JsonObject update = new JsonObject()
            .put("$set", new JsonObject()
                    .put("ids", new JsonArray()).put("nm", new JsonObject()).put("u", now))
            .put("$inc", new JsonObject().put("v", 1L));
    if (byGm) {
        update.getJsonObject("$inc").put("gm", 1);
    }
    return findOneAndUpdate(new JsonObject().put("_id", owner), update, true)
            .compose(doc -> applyAndSync(owner, doc, 0L, "clear"));
}

private Future<JsonObject> findOneAndUpdate(JsonObject query, JsonObject update, boolean upsert) {
    return mongoClient().findOneAndUpdateWithOptions(COLLECTION, query, update,
            new FindOptions().setFields(PROJ_IDS_V),
            new UpdateOptions().setUpsert(upsert).setReturningNewDocument(true));
}

/** 用更新后的权威文档同步缓存并组装返回值（删除原「更新后重读版本」：省 1 次往返 + 消除读错版本） */
private Future<MutateResult> applyAndSync(long owner, JsonObject doc, long target, String op) {
    List<Long> ids = idsOf(doc);
    long newVer = doc == null ? -1L : doc.getLong("v", -1L);
    return syncCache(owner, newVer, target, op).map(v -> MutateResult.ok(ids.size(), newVer));
}
```

`MutateResult` 扩展为 `record MutateResult(boolean ok, String reason, int total, long version)`（`fail` 时 version = -1）。`ChatBlockService.block` 错误码映射新增：

```diff
 GameError code = switch (r.reason()) {
     case "LIMIT" -> GameError.CHAT_BLOCK_FULL;
     case "NOT_FOUND" -> GameError.CHAT_BLOCK_NOT_FOUND;
+    case "CONFLICT" -> GameError.SERVER_IS_BUSY;        // 可重试语义
     default -> GameError.SERVER_EXCEPTION;
 };
```

- 配置：`chat.block.write-retries = 2`；指标：`BLOCK_WRITE_CONFLICT`（tag `op`）
- 测试：`BlockUpdateSpecTest`（L1：断言 query/update JSON 结构）、`BlockConcurrencyMongoTest`（L2 真 Mongo）
- **验收**（L2，每场景循环 ≥200 次）：① 同 target 并发双 ADD ⇒ `ids` 只 1 个、`v` 只 +1、两次都 ok；② 99 位 + 两个不同 target 并发 ⇒ 恰好 1 成功、1 个 `LIMIT`、终态 100；③ ADD/CLEAR 并发 ⇒ `v` 严格单调、终态自洽；④ GM 在 100 位仍可 ADD 且 `gm`+1；⑤ 返回 `total` 恒等于**更新后**文档的 `ids.size()`。

### 4.12 D13 — 缓存版本统一裁决（含 CLEAR）

`chat_block_write.lua` 重写为「先裁决版本、再按 op 分支」（全文见 §12.6）：

| 条件 | 动作 | 返回 |
|---|---|---|
| `curVer > newVer` | **忽略旧写**（仅续期） | `stale` |
| `curVer == newVer` | 已应用（重复 sync）⇒ 仅续期 | `noop` |
| `op == clear` 且 `curVer < newVer` | `DEL` + `HSET v=newVer`（空集合且完整） | `incr` |
| `op ∈ {add,remove}`、非墓碑、`curVer == newVer-1` | 增量维护成员 + `HSET v` | `incr` |
| 其他（版本不连续 / 未加载 / 墓碑） | `HSET v` + `HSET p=1`（墓碑，读侧必回源） | `tomb` |

Java 侧对 `stale` 计数：

```java
return scripts.eval(writeLua(), List.of(key(owner)), argv)
        .compose(resp -> {
            if ("stale".equals(String.valueOf(resp))) {
                MetricsManager.increment(ChatMetric.BLOCK_CACHE_STALE, "op", op);
                log.info("[block-cache] 忽略迟到旧写 owner={} op={} newVer={}", owner, op, newVer);
            }
            return Future.<Void>succeededFuture();
        })
        .recover(...);   // 既有逻辑：失败即删 key，收敛到回源
```

- 指标：`BLOCK_CACHE_STALE`（tag `op`）；测试：`ChatLuaSemanticsTest#block_write_version_arbitration`（L2）
- **验收**：① `add(v=6)` 先到、`clear(v=5)` 后到 ⇒ 返回 `stale`，缓存**仍含 target**、`v` 仍 6；② `clear(v=7)` ⇒ 清空、`v=7`、**无 `p` 标记**；③ `add(v=8)` ⇒ `incr`；`add(v=10)`（跳版本）⇒ `tomb`；④ 重复 `add(v=8)` ⇒ `noop`（改造前会白丢缓存打墓碑）。

### 4.13 D14 — 列表故障不得伪装成功

```diff
 public Future<List<BlockEntry>> list(long owner, int limit) {
     return readDoc(owner, new JsonObject().put("ids", 1).put("nm", 1))
             .map(doc -> { ... })
-            .otherwise(t -> {
-                MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "block_list");
-                log.error("[block-list] 失败 owner={}", owner, t);
-                return List.of();
-            });
+            .onFailure(t -> {                       // 只记录，不吞：失败必须传播
+                MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "block_list");
+                log.error("[block-list] 失败 owner={}", owner, t);
+            });
 }
```

**语义边界（写入注释）**：文档不存在 ⇒ 正常空列表 + `code=OK`；存储故障 ⇒ `code=SERVER_EXCEPTION`（基础设施错误**不得**降级为合法空结果）；`fail-open` 只作用于**判定路径** `isBlocked`（`BlockGuard:66+` 的 `recover`），**不适用于列表**。

客户端 `stores/chat.ts:setBlockList` 已有 `if (rs.code !== GAME_OK) return`，语义正确，无需改动。

- 测试：`BlockListFailurePropagationTest`（L1）
- **验收**：Mongo 抛错 ⇒ `store.list()` failed ⇒ `blockList()` 返回 `SERVER_EXCEPTION`；客户端 `blockedIds` **保持原值不被清空**。

### 4.14 D15 — chat 执行域容量校准

`chat/src/main/resources/transport.conf` 在 `transport { ... }` 内追加：

```hocon
  # ==================== 虚拟线程执行域容量（docs/refactor/49 D15）====================
  # ⚠️ 不配置 = 框架默认 max-active=4096 / max-queued=8192，远超 chat 下游承载
  #    （Mongo maxPoolSize=50、Redis max_pool_size=32）⇒ 故障时堆积上万在途请求，
  #    放大超时、内存与恢复风暴。以下为初始建议值，必须按压测校准（方法见 §4.14.2）。
  grpc {
    virtual-execution {
      max-active     = 128      # ≈ 目标QPS × P99延迟(s)（Little's Law）
      max-queued     = 256      # = 2 × max-active（吸收 1 个 RTT 的突发）
      max-queue-wait = 50ms     # 排队超过即拒（快速失败优于雪崩）
      shutdown-grace = 10s
    }
  }
```

**§4.14.2 校准方法（必须执行并把结果写回配置注释）**：
1. 基线：单实例、`max-active` 临时设 512，用 `benchmark` 模块灌 publish（世界频道，`preValidated=true`）；记录饱和 QPS 与 P99（含 Redis / Mongo 各自 P99）。
2. 计算：`max-active ≈ 目标QPS × P99(秒)`。例：2000 QPS × 40ms = 80，取 1.5 倍余量 ⇒ **128**。
3. 约束：`max-active ≤ min(mongo.maxPoolSize, redis.max_pool_size) × 4`（经验系数：单请求平均 ≤4 次下游往返且互相重叠）⇒ 32×4 = **128** 上限。
4. 判据：注入 Mongo 500ms 延迟 ⇒ 在途稳定在 `max-active`、拒绝率上升但**内存平稳、恢复 < 30s**。

配置守卫测试 `chat/src/test/java/org/playmore/chat/config/ChatExecutionCapacityGuardTest.java`：

```java
@Test
public void chat_execution_domain_must_be_explicitly_sized() {
    RpcExecutionSettings s = RpcExecutionSettings.load();      // 读 chat 的 transport.conf
    assertTrue("chat 必须显式配置 max-active（禁止框架默认 4096）", s.maxActive() < 1024);
    int mongoPool = AppConfig.getInt("mongodb.maxPoolSize", 50);
    int redisPool = AppConfig.getInt("redis.max_pool_size", 32);
    assertTrue("max-active 不得超过 min(下游池) × 4",
            s.maxActive() <= Math.min(mongoPool, redisPool) * 4);
    assertTrue("max-queued 应为 max-active 的 1~4 倍",
            s.maxQueued() >= s.maxActive() && s.maxQueued() <= s.maxActive() * 4);
    assertTrue("排队等待上限应 ≤ 200ms", s.maxQueueWaitMs() <= 200);
}
```

- **验收**：守卫测试全绿；压测报告（QPS / P99 / 拒绝率 / 恢复时间）贴入 PR。

### 4.15 D16 — Lane 生命周期与配置化

`game/src/main/java/org/playmore/game/component/chat/ChatFanoutComponent.java`：

```java
/**
 * 聊天扇出 Lane 生命周期（docs/refactor/49 D16）。
 * 改造前：16 条虚拟线程在 ChatFanoutIndex 构造函数里直接启动，无 stop / drain / 重启保护，
 * Lane 数、容量、批上限硬编码 ⇒ 容器优雅停机会遗留线程并丢弃队列中的消息。
 */
@Log4j2
@AutoBind
public class ChatFanoutComponent implements ComponentLifecycle {

    private final ChatFanoutIndex index;

    @Inject
    public ChatFanoutComponent(ChatFanoutIndex index) {
        this.index = index;
    }

    @Override
    public String name() {
        return "chat-fanout";
    }

    @Override
    public void start() {
        index.startLanes(ChatFanoutIndex.LaneConfig.fromAppConfig());
        log.info("[start] ==================== ChatFanoutComponent 启动完成: {} ====================",
                index.laneConfig());
    }

    @Override
    public void beforeStop() {
        index.stopAccepting();      // 先停接收（此后 fanout 转 Hint），再由 stop() 排空
    }

    @Override
    public void stop() {
        index.stopLanes();
    }
}
```

`game/src/main/resources/components.conf`（**必须在 `GameRpcDispatcherComponent` / `NetComponent` 之后**——依赖路由与 gateway client）：

```diff
   {class = "org.playmore.game.component.net.NetComponent"}
+  # 聊天扇出 Lane（生命周期化：启动建线程、停机 drain，docs/refactor/49 D16）
+  {class = "org.playmore.game.component.chat.ChatFanoutComponent"}
   {class = "org.playmore.game.component.backup.DataBackupComponent"}
```

`ChatFanoutIndex` 生命周期 API：

```java
public record LaneConfig(int lanes, int capacity, int maxBatch,
                         boolean reorderEnabled, long reorderWindowNanos,
                         int reorderMaxPending, int reorderMaxChannels,
                         long hintFlushNanos, long drainTimeoutMs) {

    public static LaneConfig fromAppConfig() {
        int lanes = AppConfig.getInt("chat.fanout.lanes", 16);
        if (Integer.bitCount(lanes) != 1 || lanes < 1 || lanes > 256) {
            log.warn("[chat-fanout] chat.fanout.lanes={} 非法（须 2 的幂且 ∈[1,256]），回退 16", lanes);
            lanes = 16;
        }
        return new LaneConfig(lanes,
                AppConfig.getInt("chat.fanout.lane-capacity", 512),
                AppConfig.getInt("chat.fanout.max-batch", 64),
                AppConfig.getBoolean("chat.fanout.reorder.enabled", true),
                TimeUnit.MILLISECONDS.toNanos(AppConfig.getLong("chat.fanout.reorder.window-ms", 10L)),
                AppConfig.getInt("chat.fanout.reorder.max-pending", 64),
                AppConfig.getInt("chat.fanout.reorder.max-channels", 4096),
                TimeUnit.MILLISECONDS.toNanos(AppConfig.getLong("chat.fanout.hint-flush-ms", 100L)),
                AppConfig.getLong("chat.fanout.drain-timeout-ms", 2000L));
    }
}

/** 启动 Lane（幂等：已启动则忽略；测试可反复启停） */
public synchronized void startLanes(LaneConfig config) {
    if (accepting) {
        return;
    }
    this.cfg = config;
    this.lanes = new BlockingQueue[config.lanes()];
    this.hintInbox = new ConcurrentHashMap[config.lanes()];
    this.laneThreads = new Thread[config.lanes()];
    for (int i = 0; i < config.lanes(); i++) {
        lanes[i] = new ArrayBlockingQueue<>(config.capacity());
        hintInbox[i] = new ConcurrentHashMap<>();
        final int idx = i;
        laneThreads[i] = Thread.ofVirtual().name("chat-fanout-lane-" + i).start(() -> laneLoop(idx));
    }
    accepting = true;
    MetricsManager.gauge(ChatMetric.FANOUT_QUEUE_DEPTH, queueDepth, AtomicLong::get);
    MetricsManager.gauge(ChatMetric.FANOUT_REORDER_BUFFERED, reorderBuffered, AtomicLong::get);
    MetricsManager.gauge(ChatMetric.FANOUT_LANE_ALIVE, this, ChatFanoutIndex::aliveLaneCount);
}

public void stopAccepting() {
    accepting = false;
}

/**
 * 停机：停接收 → 限时 drain（队列 + reorder buffer 排空）→ interrupt → join。
 * 语义是「宁可少发几条也不能卡住停机」，超时计数用于容量告警。
 */
public synchronized void stopLanes() {
    accepting = false;
    if (laneThreads == null) {
        return;
    }
    long deadline = System.currentTimeMillis() + cfg.drainTimeoutMs();
    while (System.currentTimeMillis() < deadline
            && (queueDepth.get() > 0 || reorderBuffered.get() > 0)) {
        try {
            Thread.sleep(20);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            break;
        }
    }
    if (queueDepth.get() > 0 || reorderBuffered.get() > 0) {
        MetricsManager.increment(ChatMetric.FANOUT_DRAIN_TIMEOUT);
        log.warn("[chat-fanout] drain 超时: queue={}, reorder={}（剩余丢弃，客户端可拉历史补齐）",
                queueDepth.get(), reorderBuffered.get());
    }
    for (Thread t : laneThreads) {
        t.interrupt();
    }
    for (Thread t : laneThreads) {
        try {
            t.join(200);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
    laneThreads = null;
    log.info("[chat-fanout] Lane 已全部停止");
}

public int aliveLaneCount() {
    Thread[] ts = laneThreads;
    if (ts == null) {
        return 0;
    }
    int alive = 0;
    for (Thread t : ts) {
        if (t.isAlive()) {
            alive++;
        }
    }
    return alive;
}
```

**注意**：保留 `ChatFanoutIndex` 的包私有构造器（Guice `@Singleton`），但**移除构造器内的线程启动与 gauge 注册**（迁到 `startLanes`）；`fanout()` 在未启动时快速失败并计 `reason=not_started`（见 §4.1.1）。

- 配置：`chat.fanout.*`（§6）；旧 `chat.batch.{window-ms,max-batch}` 标墓碑（B6）
- 指标：`FANOUT_DRAIN_TIMEOUT`、`FANOUT_LANE_ALIVE`(gauge)、`FANOUT_REORDER_BUFFERED`(gauge)、`FANOUT_REJECTED` 新增 tag `stopped/not_started`
- **验收**：① `start` 后 `aliveLaneCount()==lanes`、`stop` 后 `==0`；② stop 期间 `fanout()` 计 `reason=stopped` 且产生 Hint（不静默）；③ 队列内 100 条在 drain 超时前**全部下发**；④ 人为阻塞下发 ⇒ 超时计数 1 且停机总耗时 ≤ `drain-timeout-ms + 300ms`；⑤ `start→stop→start` 重复 10 次无线程泄漏。

### 4.16 迁移期兼容与回滚开关（D6/D7）

| 开关 | 默认 | 语义 |
|---|---|---|
| `chat.cell.enabled` | `true` | false ⇒ `ChatKeys` 全部退回 doc/44 旧布局（**一键回滚**，前提旧 key 未删）。**game 与 chat 必须同值** |
| `chat.cell.count` | `32` | 变更等同数据迁移；启动期与 `chat:cfg:cell-count` 校验，不一致 fail-fast |

**回滚顺序**：① 停 chat；② 两侧 `chat.cell.enabled=false`；③ 起 chat；④ 旧 meta 仍在（迁移时不删）⇒ mid 从旧水位继续，客户端无感。

### 4.17 附带缺陷（B 系列：声明未接入 / 语义漂移）

| 编号 | 问题 | 取证 | 修复 | 阶段 |
|---|---|---|---|---|
| **B1** | 限流剩余冷却恒为 0 | `chat_publish.lua:38` 返回 `{-2,0,...}`，`ChatChannelStore:146` 把它当 `cdMs` | `chat_guard.lua` 返回真实 `PTTL`（§12.2） | P1（随 D6） |
| **B2** | `chat.publish.enabled`（L4）无人读取 | 全仓仅 doc + conf 命中 | `ChatPublishService` 入口判定，返回 `SERVER_IS_BUSY` + `PUBLISH_REJECTED(reason=publish_disabled)` | **P0** |
| **B3** | `chat.history.rate-ms`（S3）无人读取 | 同上 | `game/.../ChatGuard.historyAllowed(roleId)` + `ChatHistoryHandler` 调用，超频 `CHAT_COOLDOWN`。**D1 客户端主动补洞后这是必需护栏** | **P0** |
| **B4** | `chat.hint-mode.enabled`（L3）无人读取 | 同上 | `ChatFanoutIndex.ingest` 判定（§4.2 已含） | P1 |
| **B5** | `chat.world.max-rate`（L2 降采样）无人读取；`dropped` 恒 0 | `ChatFanoutIndex:356` | **本次不做**（需优先级模型，doc/44 §10.6.2）。conf 里标注 `# 未接入（docs/refactor/49 B5 backlog）` 防运维误用 | P3 |
| **B6** | `chat.batch.{window-ms,max-batch}` 无人读取（实为硬编码 64） | `ChatFanoutIndex:75` | 统一到 `chat.fanout.max-batch`，旧键标墓碑 | P1（随 D16） |

```java
// B2：ChatPublishService.publish 入口
if (!AppConfig.getBoolean("chat.publish.enabled", true)) {
    MetricsManager.increment(ChatMetric.PUBLISH_REJECTED, "reason", "publish_disabled", "side", "chat");
    return Future.succeededFuture(ChatPublishRs.newBuilder()
            .setCode(GameError.SERVER_IS_BUSY.getCode())
            .setClientMsgId(rq.getClientMsgId())
            .build());
}

// B3：game/.../chat/ChatGuard
private final Map<Long, Long> lastHistoryTs = new ConcurrentHashMap<>();

/** 历史拉取节流（S3：同 roleId 最小间隔，防客户端补洞风暴打爆 chat 读路径） */
public boolean historyAllowed(long roleId) {
    long interval = AppConfig.getLong("chat.history.rate-ms", 1000L);
    if (interval <= 0) {
        return true;
    }
    long now = System.currentTimeMillis();
    Long last = lastHistoryTs.get(roleId);
    if (last != null && now - last < interval) {
        MetricsManager.increment(ChatMetric.PUBLISH_REJECTED, "reason", "history_rate", "side", "game");
        return false;
    }
    lastHistoryTs.put(roleId, now);
    return true;
}
// 清理：登出钩子 remove(roleId)（与 removeChannelIfCurrent 同处）+ 每 5 分钟扫描清理 >10 分钟未活跃条目
```

---

## §5 文件清单

### 5.1 新增

| 路径 | 说明 | 关联 |
|---|---|---|
| `common/.../chat/ChatKeys.java` | Redis 键布局唯一真相源 | D6 |
| `chat/.../channel/ChatCellConfig.java` | cell 配置缓存 + 启动期一致性校验 | D6 |
| `chat/.../store/ChatMidRepairService.java` | mid 重建闭环 | D7 |
| `chat/.../store/ChatArchiveSwitch.java` | 归档开关纯函数 | D5 |
| `chat/src/main/resources/lua/chat_guard.lua` | 兜底禁言 + 限流（role slot） | D6/B1 |
| `chat/src/main/resources/lua/chat_mid_rebuild.lua` | `HSETNX mid` + epoch | D7 |
| `chat/src/main/resources/lua/chat_unlock.lua` | 比较 token 后删锁 | D7 |
| `chat/src/main/resources/lua/chat_mark_read.lua` | 已读水位原子钳制 | D10 |
| `chat/src/main/resources/lua/chat_plist_touch.lua` | 会话 ZSET 原子 ZADD+裁剪+续期 | D8 |
| `game/.../component/chat/ChatFanoutComponent.java` | Lane 生命周期 | D16 |
| `game/.../rpc/handler/transport/GatewayOfflineHandler.java` | 进程唯一网关离线处理 | D3 |
| `game/.../playerservice/chat/GatewayOfflineDedup.java` | 事件幂等窗口 | D3 |
| `game/.../playerservice/chat/GatewayOfflineNotifier.java` | 分片下线通知 | D3 |
| `h5-client/src/game/chatGapDetector.ts` | 客户端缺口检测（纯函数） | D1/D2 |
| 测试（§8） | `chat/src/test/**`（新建）、`game/src/test/**` | 全部 |

### 5.2 修改

| 路径 | 改动摘要 | 关联 |
|---|---|---|
| `common/src/main/resources/playmore.rpc` | `ChatBroadcastRq` 加 `int64 mid = 7`，跑 `generate.bat` | D1 |
| `common/.../metrics/impl/ChatMetric.java` | 新增 21 个常量（§7.1） | 全部 |
| `common/.../metrics/impl/GatewayMetric.java` | 新增 `OFFLINE_EVENT` / `OFFLINE_NOTIFIED`（+ 补 `metricName()`） | D3 |
| `common/.../transport/util/TimerDefine.java` | 新增 `GatewayOfflineNotify` | D3 |
| `api/.../exception/GameError.java` | 新增 `CHAT_CHANNEL_REBUILDING(8015)` | D7 |
| `api/.../redis/RedisManagerComponent.java` | 若无 `setNxPx(key,val,ttlMs)` 则新增薄封装 | D7 |
| `chat/.../channel/ChannelKey.java` | key 生成委托 `ChatKeys` + `archiveKey/rebuildKey/idemKey` | D6 |
| `chat/.../store/ChatChannelStore.java` | 发布拆分、Caffeine、markRead 走 Lua、-4 重建重试、归档开关传参 | D5/D6/D7/D9/D10 |
| `chat/.../store/ChatSessionStore.java` | 删 `metaKeyOf`；`onNewMessage` 走 Lua 裁剪 | D6/D8 |
| `chat/.../store/ChatBlockStore.java` | 条件更新重写、`list` 传播失败、key 走 `ChatKeys` | D11/D12/D14/D6 |
| `chat/.../service/ChatBlockService.java` | `CONFLICT` 映射 | D12 |
| `chat/.../service/ChatPublishService.java` | B2 开关 | B2 |
| `chat/.../verticle/ChatArchiveActor.java` | per-cell 轮询 + 自适应退避、`ackAndDelete` compose、checkpoint、`ARCHIVE_STATUS` 返回 per-cell 明细 | D4/D5/D6/D7 |
| `chat/.../component/ChatDataComponent.java` | 启动期 `ChatCellConfig.verifyOrFailFast` + 归档开关合法性校验 | D5/D6 |
| `chat/src/main/resources/lua/chat_publish.lua` | 重写（§12.1） | D5/D6/D7 |
| `chat/src/main/resources/lua/chat_block_write.lua` | 重写（§12.6） | D13 |
| `chat/src/main/resources/application.conf` | 新增/修订配置 + 墓碑标注 + `chat_channel_meta` 索引 | 全部 |
| `chat/src/main/resources/transport.conf` | 执行域容量 | D15 |
| `game/.../playerservice/chat/ChatFanoutIndex.java` | 生命周期 + reorder + Hint + 配置化 + `removeGatewayAndCollect` | D1/D2/D3/D16 |
| `game/.../playerservice/chat/ChatGuard.java` | mute key 走 `ChatKeys`；新增 `historyAllowed` | D6/B3 |
| `game/.../rpc/handler/chat/ChatHistoryHandler.java` | 调 `historyAllowed`，超频 `CHAT_COOLDOWN` | B3 |
| `game/.../PlayerActor.java` | **删除**网关离线 handler | D3 |
| `api/.../eventbus/event/impl/ShareEvent.java` | `GATEWAY_SERVER_OFFLINE` 墓碑注释 | D3 |
| `game/src/main/resources/components.conf` | 登记 `ChatFanoutComponent` | D16 |
| `game/.../rpc/route/GameHandlerRoutes.java` | `BROADCAST` 注释/删除 | D3 |
| `chat/.../fanout/ChatFanout.java` | `setMid(...)` | D1 |
| `h5-client/src/views/ServerView.vue` | 接线 detector | D1/D2 |
| `h5-client/src/stores/chat.ts` | `reset()` 内 `chatGapDetector.reset()` | D1 |

### 5.3 生成物（禁止手改，跑 `generate.bat`）

`transport/src/main/proto/transport.proto`、`transport/.../proto/Rpc*`、各模块 `transport-generated.conf`、`docs/rpc-catalog.md`。

---

## §6 配置全量（差异视图）

### 6.1 `chat/src/main/resources/application.conf`

```hocon
chat {
  # ==================== Cell 键布局（docs/refactor/49 D6）====================
  cell {
    # true = 新布局（频道 key 带 {cN} hash tag，发布 Lua 单 slot / Cluster 兼容）
    # false = 回滚 doc/44 旧布局（一键逃生；game 侧 chat.cell.enabled 必须同值）
    enabled = true
    # 2 的幂，∈[1,1024]；⚠️ 变更等同数据迁移（§10），启动期与 chat:cfg:cell-count 校验
    count = 32
  }

  archive {
    enabled = true                # 总开关（false = 不生产也不消费，D5）
    # produce-enabled = true      # 仅排空模式显式设 false（enabled=true + produce=false）
    max-stream-len = 200000       # 生产侧背压：非私聊超限跳过（私聊永不跳过）
    lag-degrade = true
    batch-size = 200
    group = "arch-cg"
    poll-interval-ms = 100
    poll-max-backoff-ms = 1000    # per-cell 空读自适应退避上限（D6）
  }

  # mid 恢复闭环（D7）
  rebuild-lock-ttl-ms = 10000     # 重建单飞锁 TTL（本次真正接入）
  mid {
    rebuild-safety-gap = 100      # 重建基线安全余量（覆盖未归档/未入热态窗口）
    rebuild-wait-ms = 20
    rebuild-wait-retries = 5
  }

  local-cache {                   # D9：max-size 本次真正生效
    enabled = true
    ttl-ms = 200                  # ⚠️ 启动期参数（Caffeine 构建期固定），热更需重启
    max-size = 2048               # ⚠️ 同上
  }

  session {                       # D8
    max-sessions = 100
    ttl-days = 30
  }

  block {
    enabled = true
    max-size = 100
    cache-mode = "version"
    cache-ttl-days = 30
    fail-open = true              # ⚠️ 只作用于判定路径 isBlocked；list 故障一律报错（D14）
    name-max-len = 24
    mongo-timeout-ms = 800
    inflight-cache-ms = 1000
    inflight-cache-size = 10000
    write-retries = 2             # D12：条件更新竞态重试次数
  }

  # ===== 风暴降级 =====
  hint-mode { enabled = false }   # L3 切拉模式（B4：本次接入）
  publish   { enabled = true }    # L4 拒绝新发言（B2：本次接入）
  history   { rate-ms = 1000 }    # S3 历史节流（B3：本次接入，game 侧生效）
  world     { max-rate = 50 }     # ⚠️ 未接入（B5 backlog）——勿依赖
  # batch { window-ms / max-batch } —— 墓碑：从未接入，已由 chat.fanout.* 取代（B6）

  sensitive { enabled = false, words = "" }
  lease { enabled = false, segment-size = 64, ttl-ms = 5000, renew-ahead-ms = 1500 }
}

# mongodb.indexes 追加：
# { collection = "chat_channel_meta", name = "idx_chat_channel_meta_expireAt",
#   keys = { expireAt = 1 }, expire-after-seconds = 0 }
```

### 6.2 `game/src/main/resources/application.conf`

```hocon
chat {
  # 与 chat 服**必须同值**（ChatGuard 的 mute key 布局依赖它，D6）
  cell { enabled = true }

  # 历史拉取节流（S3，B3）——客户端补洞的护栏
  history { rate-ms = 1000 }

  # ==================== 扇出 Lane（D1/D2/D16）====================
  fanout {
    lanes = 16                  # 2 的幂；同频道恒定路由（串行）
    lane-capacity = 512
    max-batch = 64              # 取代旧硬编码 MAX_BATCH（B6）
    hint-flush-ms = 100         # 丢弃/超时 Hint 的合并下发窗口
    drain-timeout-ms = 2000     # 停机排空上限
    reorder {
      enabled = true            # 频道内 mid 重排（D2）
      window-ms = 10            # 缺口等待窗口（建议 5~20ms）
      max-pending = 64          # 单频道待重排上限（超限立即 flush + Hint）
      max-channels = 4096       # lane 内跟踪频道数上限（LRU 淘汰）
    }
  }

  # 网关离线处理（D3）
  gateway-offline {
    dedup-window-ms = 30000
    notify-batch = 200
    notify-interval-ms = 20     # 3000 在线 ≈ 300ms 完成
  }
}
```

### 6.3 `chat/src/main/resources/transport.conf`

见 §4.14（`transport.grpc.virtual-execution` 块）。

---

## §7 指标与告警

### 7.1 `ChatMetric` 新增常量（追加到枚举末尾）

```java
    /** 扇出 Hint 下发数（tag: reason=merged/reorder_timeout）—— 持续非零说明扇出容量不足 */
    FANOUT_HINT_SENT("chat.fanout.hint.sent"),
    /** 重排缓冲中的消息数（gauge）—— 稳态应接近 0 */
    FANOUT_REORDER_BUFFERED("chat.fanout.reorder.buffered"),
    /** 重排超时（tag: cause=window/overflow）—— 持续非零说明乱序严重或窗口过小 */
    FANOUT_REORDER_TIMEOUT("chat.fanout.reorder.timeout"),
    /** 消息在重排缓冲的停留时长 —— P99 应 < reorder.window-ms × 2 */
    FANOUT_REORDER_DELAY("chat.fanout.reorder.delay"),
    /** 迟到重复 mid 丢弃数 —— 突增说明上游重投 */
    FANOUT_DUPLICATE("chat.fanout.duplicate"),
    /** 停机排空超时次数 —— 非零即复查 lane 容量与 gateway 健康 */
    FANOUT_DRAIN_TIMEOUT("chat.fanout.drain.timeout"),
    /** 存活 Lane 线程数（gauge）—— 应恒等于 chat.fanout.lanes */
    FANOUT_LANE_ALIVE("chat.fanout.lane.alive"),
    /** 网关离线清理的索引条目数 */
    FANOUT_GATEWAY_CLEANED("chat.fanout.gateway.cleaned"),
    /** 本地水位缓存未命中（tag: layer=local） */
    CACHE_MISS("chat.cache.miss"),
    /** 本地水位缓存条目数（gauge）—— 应 ≤ chat.local-cache.max-size */
    CACHE_LOCAL_SIZE("chat.cache.local.size"),
    /** 频道 mid 重建（tag: result=locked/noop/waited/failed）—— failed 非零即告警 */
    MID_REBUILD("chat.mid.rebuild"),
    /** mid 重建耗时 —— P99 > 200ms 说明三源查询过慢 */
    MID_REBUILD_DURATION("chat.mid.rebuild.duration"),
    /** 单 cell 归档积压最大值（gauge）—— 暴露热点 cell */
    ARCHIVE_LAG_MAX("chat.archive.lag.max"),
    /** 归档 XACK/XDEL 失败（tag: op）—— 非零即告警（lag 不降的唯一解释） */
    ARCHIVE_ACK_FAILED("chat.archive.ack.failed"),
    /** 归档水位 checkpoint 失败 —— 影响重建精度（有兜底，非致命） */
    ARCHIVE_CHECKPOINT_FAILED("chat.archive.checkpoint.failed"),
    /** 生产侧背压跳过归档（tag: kind）—— 私聊永不出现 */
    ARCHIVE_PRODUCE_SKIPPED("chat.archive.produce.skipped"),
    /** 归档重投条数（XAUTOCLAIM 接管）—— 持续非零说明 ACK 链路异常 */
    ARCHIVE_REDELIVER("chat.archive.redeliver"),
    /** 会话列表裁剪条数 */
    SESSION_TRIMMED("chat.session.trimmed"),
    /** 已读水位被钳制（tag: reason=negative/above_latest/regress） */
    READ_CLAMPED("chat.read.clamped"),
    /** 黑名单条件更新竞态重试（tag: op） */
    BLOCK_WRITE_CONFLICT("chat.block.write.conflict"),
    /** 黑名单缓存拒绝迟到旧写（tag: op）—— 证明版本裁决在生效（D13） */
    BLOCK_CACHE_STALE("chat.block.cache.stale"),
```

### 7.2 `GatewayMetric` 新增

```java
    /** 网关离线事件（tag: result=applied/deduped） */
    OFFLINE_EVENT("gateway.offline.event"),
    /** 网关离线触发的玩家下线通知条数 */
    OFFLINE_NOTIFIED("gateway.offline.notified"),
```

> ⚠️ `GatewayMetric` 当前只重写 `toString()` 而**未实现 `metricName()`**。新增常量时顺带补 `@Override public String metricName() { return name; }`，与 `ChatMetric` 对齐（既有小瑕疵，一并修掉）。

### 7.3 告警规则（Prometheus 表达式建议）

| 告警 | 表达式（简写） | 级别 |
|---|---|---|
| 扇出丢弃 | `rate(chat_fanout_rejected_total[5m]) > 0` | P1 |
| Hint 持续下发 | `rate(chat_fanout_hint_sent_total[5m]) > 1` | P2 |
| 重排超时 | `rate(chat_fanout_reorder_timeout_total[5m]) > 1` | P2 |
| Lane 线程缺失 | `chat_fanout_lane_alive != 16` | P0 |
| 归档 ACK 失败 | `rate(chat_archive_ack_failed_total[5m]) > 0` | P0 |
| 归档积压 | `chat_archive_lag > 10000` 或 `chat_archive_lag_max > 5000` | P1 |
| mid 重建失败 | `rate(chat_mid_rebuild_total{result="failed"}[5m]) > 0` | P0 |
| mid 重建发生 | `rate(chat_mid_rebuild_total{result="locked"}[1h]) > 0` | P1（说明 meta 丢过） |
| 缓存越界 | `chat_cache_local_size > 2500` | P2 |
| 黑名单迟到写 | `rate(chat_block_cache_stale_total[5m]) > 0` | P2 |
| 执行域拒绝 | 复用 doc/47 执行域指标（拒绝率 > 1%） | P1 |

---

## §8 测试计划

### 8.1 测试支撑（新增）

`chat/src/test/java/org/playmore/chat/support/RedisTestSupport.java`：

```java
/** L2 语义测试支撑：本地 Redis 可达才跑（不可达自动 skip，不引入新依赖） */
public final class RedisTestSupport {

    public static final String HOST = System.getProperty("test.redis.host", "127.0.0.1");
    public static final int PORT = Integer.getInteger("test.redis.port", 6379);
    public static final int DB = Integer.getInteger("test.redis.db", 15);

    /** 可达性探测（200ms 超时，避免 CI 卡住） */
    public static boolean reachable() {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(HOST, PORT), 200);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    /** 随机 key 前缀（并行隔离；@After 用 SCAN + DEL 清理，禁止 FLUSHDB） */
    public static String prefix() {
        return "t" + UUID.randomUUID().toString().substring(0, 8) + ":";
    }
}
```

`MongoTestSupport`：同款（27017 探测 + 随机库名 `playmore_chat_test_{uuid}` + `@After` dropDatabase）。所有 L2 测试首行 `Assume.assumeTrue("需要本地 Redis", RedisTestSupport.reachable());`。

### 8.2 L1 清单（无中间件依赖，CI 必跑）

| 测试类 | 模块 | 覆盖 | 关键断言 |
|---|---|---|---|
| `ChatFanoutHintTest` | game | D1 | 队列满 ⇒ 恰好 1 帧 6303 且 `latestMid`=最大丢弃 mid；同 ck 合并 |
| `ChatFanoutReorderTest` | game | D2 | §4.2 六条断言 |
| `ChatFanoutLifecycleTest` | game | D16 | §4.15 五条断言 |
| `ChatFanoutIndexRemoveGatewayTest` | game | D3 | 三视图一致性 + 空频道回收 + 返回集合准确 |
| `GatewayOfflineHandlerIdempotentTest` | game | D3 | 5 次事件 ⇒ 1 次扫描、`deduped`=4 |
| `GatewayOfflineScaleTest` | game | D3 | 3000 在线注入；只清目标网关；分片数与耗时；顶号安全 |
| `ChatGapRecoverySimTest` | game | D1/D2 端到端 | §8.5 |
| `ChatKeySlotTest` | chat | D6/I5 | 各 Lua KEYS 同 slot + cell 分布均衡 |
| `ChatPublishArgvTest` | chat | D5/D6/D7 | KEYS/ARGV 顺序与开关映射（`FakeScriptCache`） |
| `ChatArchiveSwitchTest` | chat | D5 | 四组合 + 非法组合归一 |
| `ChatArchiveDrainChainTest` | chat | D4 | `xack→xdel` 序 + 外层等待 + 失败不中断 |
| `ChatArchiveCellPollTest` | chat | D6 | 覆盖全部 cell；空读退避递增；有数据即恢复 |
| `ChatMidRepairTest` | chat | D7 | 三源取 max + gap；持锁/等待/超时三分支 |
| `ChatPublishRebuildRetryTest` | chat | D7 | `-4` ⇒ 重建 + 重试一次；二次 `-4` ⇒ `CHAT_CHANNEL_REBUILDING` |
| `ChatLocalMidCacheTest` | chat | D9 | 5000 写入后 size ≤ 2048×1.1；关闭即清空 |
| `ChatMarkReadArgvTest` | chat | D10 | 参数装配 + `ReadOutcome` 映射 |
| `ChatSessionTouchArgvTest` | chat | D8 | 两侧各调一次 + `maxSessions` 传参 |
| `BlockUpdateSpecTest` | chat | D12 | query/update JSON（`$ne`/`"ids.<limit-1>" $exists false`/GM 跳过 limit） |
| `BlockListFailurePropagationTest` | chat | D14 | 故障传播 ⇒ `SERVER_EXCEPTION` |
| `ChatExecutionCapacityGuardTest` | chat | D15 | 容量与下游池比例约束 |
| `ChatHistoryRateLimitTest` | game | B3 | 1s 内第二次 ⇒ `CHAT_COOLDOWN` |

### 8.3 L2 清单（需本地 Redis / Mongo，不可达 skip）

| 测试#方法 | 覆盖 | 关键断言 |
|---|---|---|
| `ChatLuaSemanticsTest#publish_single_slot_and_sequence` | D6/D7 | 连续发布 mid 严格 +1；epoch 稳定 |
| `#publish_need_rebuild` | D7 | 删 meta ⇒ `-4`；重建后 mid ≥ baseline |
| `#mid_rebuild_hsetnx` | D7 | 两次重建只有首次 `created=1`；epoch 只 +1 |
| `#archive_backpressure` | D5 | 超限后公共频道 `skip`、私聊 `1` |
| `#guard_rate_limit_pttl` | B1 | 第二次发言返回真实剩余毫秒 ∈ (0, interval] |
| `#mark_read_monotonic` | D10 | §4.10 五行断言表 |
| `#plist_trim` | D8 | 150 会话 ⇒ ZCARD=100 且保留最新 |
| `#block_write_version_arbitration` | D13 | §4.12 四条时序断言 |
| `BlockConcurrencyMongoTest#double_add_same_target` | D12 | 幂等：v 只 +1 |
| `#concurrent_add_at_limit_99` | D12 | 恰好 1 成功 + 1 LIMIT，终态 100 |
| `#add_clear_race` | D11/D12 | v 单调 + 终态自洽（200 次循环） |

### 8.4 故障注入 / 压测清单

| 场景 | 手法 | 期望 |
|---|---|---|
| 3000 在线 + 网关离线 | `GatewayOfflineScaleTest` + 预发真实 kill 一台 gateway | 清理一次、1000 玩家下线、扫描 < 50ms |
| lane 打满 | 压测 5000 msg/s 到单频道 | 丢弃有 Hint、客户端补洞成功、无静默丢失 |
| Redis meta 丢失 | 手动 `DEL` meta / 主从切换 | mid 不回退（`MID_REBUILD{locked}`=1），客户端无错乱 |
| Mongo 500ms 延迟 | tc netem / 慢查询注入 | 在途稳定在 `max-active`、内存平稳、恢复 < 30s |
| 归档关闭 24h | `archive.enabled=false` | `XLEN` 恒 0 |
| 停机排空 | `kill -TERM` game | drain 完成、`FANOUT_DRAIN_TIMEOUT=0`、线程归零 |

### 8.5 端到端「丢 1 条自动恢复」（Q4 裁决 A）

`game/src/test/java/org/playmore/game/domain/logic/playerservice/chat/ChatGapRecoverySimTest.java`：

```java
/**
 * 端到端「丢 1 条后自动恢复」（docs/refactor/49 D1/D2 验收）。
 * <p>
 * 组成：真实 ChatFanoutIndex（lane 容量 2，强制触发丢弃）
 *      FakeGatewayClient  —— 捕获 BatchGatewayMessage，解 6302/6303 投给 SimClient
 *      SimGapDetector     —— chatGapDetector.ts 的 Java 镜像（§8.6 同步清单）
 *      FakeHistoryService —— 按 (ck, sinceMid) 返回权威消息（模拟 chat 侧 history）
 * 断言：任意丢弃/乱序序列下，SimClient 本地视图最终 = 权威序列（无洞、无乱序）。
 */
public class ChatGapRecoverySimTest {

    /** ===== chatGapDetector.ts 的 Java 镜像（改任一侧必须同步）===== */
    static final class SimGapDetector {
        // contiguous / seen / lastFetchAt / inflight；
        // onIncoming / onHint / onHistory / advance / maybeFetch / seenLimit 强制跳跃 逐行对应 TS
    }

    @Test public void single_message_dropped_recovers_via_hint() { }
    @Test public void out_of_order_arrival_is_reordered_without_history() { }   // 3,1,2 ⇒ 无 history 请求
    @Test public void reorder_timeout_triggers_hint_and_history() { }
    @Test public void burst_drop_hundred_messages_recovers_with_throttle() { }
    @Test public void permanent_hole_converges() { }                            // mid 重建空洞不卡水位
    @Test public void duplicate_delivery_is_idempotent() { }
}
```

### 8.6 双实现同步清单（TS ↔ Java 镜像）

改动任一侧必须逐行核对，PR 描述里打勾：

| 行为 | TS 位置 | Java 镜像 |
|---|---|---|
| 首见频道不判缺口 | `onIncoming` 的 `!st` 分支 | `SimGapDetector.onIncoming` |
| `mid <= contiguous` 视为重复 | `onIncoming` 早退 | 同名方法 |
| `advance()` 连续推进 | `advance` | `advance` |
| `seenLimit` 超限强制跳跃 | `onIncoming` 尾部 | 同 |
| Hint 首见 ⇒ `sinceMid=0` | `onHint` 的 `!st` 分支 | 同 |
| 节流 `minFetchIntervalMs` | `maybeFetch` | 同 |
| 在途窗口 `inflightTimeoutMs` | `maybeFetch` | 同 |
| `onHistory` 结束在途 + 推进 | `onHistory` | 同 |

---

## §9 阶段划分与 DoD

### P0（止血，1 迭代内）—— D1, D2, D3, D4, D5, D14, D15, B2, B3

**为什么这些进 P0**：D1/D2 直接决定「消息会不会永久丢/乱」；D3 现在就在漏（网关下线索引不清、玩家不下线）；D4/D5 会把运维降级动作变成故障放大器；D14/D15 改动极小但危害直接。**P0 不含 Redis 键布局变更 ⇒ 无需停服窗口**。

DoD：
1. §8.2 中 D1/D2/D3/D4/D5/D14/D15/B2/B3 相关 L1 测试全绿；
2. `ChatGapRecoverySimTest` 6 个用例全绿；
3. `GatewayOfflineScaleTest`（3000 在线注入）通过；
4. 预发真实 kill 一台 gateway：索引清理 1 次、玩家下线数 = 该网关连接数、无异常日志；
5. 压测报告（QPS / P99 / 拒绝率 / 恢复时间）贴 PR；
6. `REFACTOR_LOG.md` 记录变更与验证结果。

### P1（结构加固，需停服窗口）—— D6, D7, D8, D9, D10, D11, D12, D13, D16, B1, B4, B6

DoD：
1. §8.2 全部 L1 绿；§8.3 全部 L2 在本地中间件上绿（结果贴 PR）；
2. `ChatKeySlotTest` 绿（I5 上锁）；
3. 迁移 SOP（§10）在预发**完整演练一次**并记录耗时与观察项；
4. 灰度：先 1 台 chat + 1 台 game，观察 30 分钟（`MID_REBUILD` / `FANOUT_HINT_SENT` / `ARCHIVE_LAG` / 执行域拒绝率）再全量；
5. 回滚演练：`chat.cell.enabled` 切回 false 验证可用（旧 key 保留期内）。

### P3（backlog，明确不做）

| 项 | 不做的原因 | 立项前置 |
|---|---|---|
| B5 世界频道降采样（`chat.world.max-rate` + `dropped`） | 需要消息优先级模型（doc/44 §10.6.2），单独设计 | 先定优先级枚举与丢弃顺序 |
| 网关崩溃 etcd 兜底（`GatewayLivenessComponent`） | 需确认 `NodeKey` 是否携带 `serverId` | 验证 `EtcdServiceRegistry.watch` 回调携带的元数据 |
| 多 Redis 实例 Cell 路由 | Q1 裁决只做键布局；路由需改 `api` 模块 `RedisManagerComponent` 支持 N client | 5000 服容量规划立项时启动 |

---

## §10 上线 SOP（一次性切换，Q2 裁决 A）

> 仅 P1 需要。预计停服窗口 **10~20 分钟**。全程双人复核。

### 10.1 前置（T-1 天）

1. 预发完成一次完整演练，记录每步耗时；
2. 确认 `chat` / `game` 两侧 `chat.cell.enabled` / `chat.cell.count` 已同步下发（**任何不一致都会导致 key 分裂**）；
3. 备份：`mongodump` 导出 `chat_msg` / `chat_block`；`redis-cli --rdb` 快照；
4. 迁移脚本（§12.5）在预发跑通。

### 10.2 切换步骤

| # | 动作 | 校验 |
|---|---|---|
| 1 | `chat.publish.enabled=false`（热更，B2 已接入）冻结发言 | 客户端发言收 `SERVER_IS_BUSY`；`PUBLISH_REJECTED{reason=publish_disabled}` 上升 |
| 2 | 归档排空：触发 `ChatEvent.ARCHIVE_DRAIN`（GM）或等 `XLEN(chat:arch)==0` | `ARCHIVE_LAG` 归 0 |
| 3 | 停 `chat` 全部实例（建议同窗口重启 `game`） | 进程退出、无 pending |
| 4 | 跑迁移脚本：`SCAN chat:ch:{*}:m` → `HGET mid` → `chat_channel_meta` `$max` upsert | 输出「频道数 / 最大 mid」量级符合预期；抽查 5 个频道对账 |
| 5 | **不删旧 key**（保留 7 天作为回滚依据，仅记录 key 数量） | — |
| 6 | 部署新版 `chat` + `game`（`chat.cell.enabled=true`、`count=32`） | 启动日志出现 `chat:cfg:cell-count` 校验通过；`ChatFanoutComponent` 启动完成 |
| 7 | `chat.publish.enabled=true` 放开发言 | 首条消息触发 `MID_REBUILD{result=locked}`（**预期**），mid ≥ 迁移水位 + 100 |
| 8 | 冒烟：世界/联盟/私聊各 3 条 + 拉历史 + 已读上报 + 拉黑三操作 | 上屏顺序正确、历史含冷态、未读数正确 |
| 9 | 观察 30 分钟 | `FANOUT_REJECTED=0`、`ARCHIVE_ACK_FAILED=0`、`ARCHIVE_LAG` 正常下降、执行域拒绝率 < 0.1% |

### 10.3 回滚（任一步失败）

① `chat.publish.enabled=false`；② 停 `chat` + `game`；③ 两侧 `chat.cell.enabled=false`；④ 起服（旧版本或新版本 legacy 布局皆可，`ChatKeys` legacy 分支等价旧代码）；⑤ 放开发言 —— 旧 meta 未删，mid 从旧水位继续，**客户端无感**。

### 10.4 收尾（T+7 天）

确认无回滚需求后删旧 key：`chat:ch:{*}:m|s`、`chat:arch`、`chat:rate:*`、`chat:mute:*`、`chat:plist:*`、`chat:blk:*` 分批 `UNLINK`（**禁止 `KEYS`**，禁止一次性大批删除）。

---

## §11 风险与回滚开关

| 风险 | 概率 | 影响 | 缓解 | 逃生开关 |
|---|---|---|---|---|
| reorder 引入额外延迟 | 中 | +≤10ms | 窗口默认 10ms；无缺口时连续段立即下发（零额外延迟） | `chat.fanout.reorder.enabled=false` |
| Hint 风暴（扇出容量长期不足） | 低 | 补洞打爆 history | B3 服务端节流 + 客户端 1s 去抖 + 单飞 | `chat.hint-mode.enabled=true`（彻底切拉，反而更省） |
| 键布局切换失败 | 中 | 聊天不可用 | 旧 key 保留 7 天 + legacy 分支 | `chat.cell.enabled=false` |
| cell 数配置不一致 | 低 | mid 分裂（严重） | 启动期 `chat:cfg:cell-count` fail-fast | —（设计上不可能带病运行） |
| mid 重建产生空洞 | 高（预期） | 客户端反复补洞 | `seenLimit` 强制跳跃 + gap 有界 | 调小 `chat.mid.rebuild-safety-gap` |
| Mongo 条件更新性能 | 低 | 黑名单写变慢 | 单文档 `_id` 定位 + 低频；省掉原「更新后重读」 | `chat.block.write-retries=0` |
| 执行域收紧后拒绝上升 | 中 | 高峰少量 `SERVER_IS_BUSY` | 按 §4.14.2 压测校准；拒绝优于雪崩 | 上调 `max-active`（≤ 下游池 ×4） |
| 停机 drain 拖长发布 | 低 | +2s | `drain-timeout-ms` 有界 | 调小 `drain-timeout-ms` |

---

## §12 附录

### 12.1 `chat_publish.lua`（新版全文）

```lua
-- chat_publish.lua v2 —— 写路径（docs/refactor/49 §4.5/§4.6/§4.7）
-- ⚠️ 单 slot 契约：KEYS 全部带同一 cell hash tag {cN}（ChatKeys 保证）；
--    兜底禁言/限流已移出到 chat_guard.lua（role slot），本脚本不再触达 role 域 key。
--
-- KEYS[1] = meta    chat:{cN}:ch:<ck>:m
-- KEYS[2] = stream  chat:{cN}:ch:<ck>:s
-- KEYS[3] = idem    chat:{cN}:idem:<roleId>:<clientMsgId | u+uid>
-- KEYS[4] = arch    chat:{cN}:arch
--
-- ARGV[1]  = now(ms)        ARGV[2]  = hotSize(XADD MAXLEN ~)
-- ARGV[3]  = metaTtlMs      ARGV[4]  = roleId
-- ARGV[5]  = content        ARGV[6]  = msgType
-- ARGV[7]  = extraJson      ARGV[8]  = idemTtlMs
-- ARGV[9]  = ck(canonical)  ARGV[10] = uid(snowflake)
-- ARGV[11] = side(私聊 1/2；0=非私聊)
-- ARGV[12] = senderName     ARGV[13] = portrait     ARGV[14] = frame
-- ARGV[15] = archiveFlag('1'=投递；'0'=跳过：不归档频道 或 生产开关关)
-- ARGV[16] = archMaxLen(0=不限；生产侧背压上限)
-- ARGV[17] = isPrivate('1'=私聊，永不因背压跳过归档)
-- ARGV[18] = leaseToken('' = 无租约，默认逐条模式)
-- ARGV[19] = presetMid(租约模式的本地预扣号)
--
-- 返回 {status, mid, tag, epoch, archived}
--   { 1, mid,    'OK',           epoch, '1'|'0'|'skip' }  成功
--   { 0, oldMid, 'DUP',          epoch, '0' }             幂等命中（重投）
--   {-3, 0,      'FENCED',       0,     '0' }             租约 fencing 失败
--   {-4, 0,      'NEED_REBUILD', 0,     '0' }             meta 缺失 ⇒ 调用方重建后重试

local now = tonumber(ARGV[1])

-- ① 幂等（客户端重投可能落到任意 chat 实例，不可省）
local dup = redis.call('GET', KEYS[3])
if dup then
    local ep = tonumber(redis.call('HGET', KEYS[1], 'epoch') or '0')
    return {0, tonumber(dup), 'DUP', ep, '0'}
end

-- ② meta 存在性（mid 恢复闭环）：mid 缺失（TTL 过期/驱逐/主从切换/新频道）
--    ⇒ 交由 ChatMidRepairService 以「checkpoint / stream / cold 三源取 max + gap」重建后重试；
--      绝不在此裸 HINCRBY（那会让 mid 从 1 重新编号）
if redis.call('HEXISTS', KEYS[1], 'mid') == 0 then
    return {-4, 0, 'NEED_REBUILD', 0, '0'}
end

-- ③ 定序（唯一定序点，房间内严格单调）
local mid
if ARGV[18] ~= '' then
    if redis.call('HGET', KEYS[1], 'lease') ~= ARGV[18] then
        return {-3, 0, 'FENCED', 0, '0'}
    end
    mid = tonumber(ARGV[19])
    if mid <= tonumber(redis.call('HGET', KEYS[1], 'mid')) then
        return {-3, 0, 'FENCED', 0, '0'}      -- 预扣号已被超越：拒写（水位只进不退）
    end
    redis.call('HSET', KEYS[1], 'mid', mid)
else
    mid = redis.call('HINCRBY', KEYS[1], 'mid', 1)
end
local epoch = tonumber(redis.call('HGET', KEYS[1], 'epoch') or '1')

-- ④ meta 摘要 / 首次创建时间 / 私聊双方昵称快照 / TTL
redis.call('HSET', KEYS[1], 'lts', now, 'lc', string.sub(ARGV[5], 1, 40))
redis.call('HSETNX', KEYS[1], 'cts', now)
if tonumber(ARGV[11]) > 0 then
    local s = ARGV[11]
    redis.call('HSET', KEYS[1], 'n' .. s, ARGV[12], 'p' .. s, ARGV[13], 'f' .. s, ARGV[14])
end
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[3]))

-- ⑤ 热态 Stream（近似裁剪 O(1)）；ep 随消息落盘，便于事后分辨重编号区间
redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[2], '*',
        'mid', mid, 'r', ARGV[4], 'rn', ARGV[12], 'c', ARGV[5], 't', ARGV[6],
        'e', ARGV[7], 'ts', ARGV[1], 'u', ARGV[10], 'ep', epoch)
redis.call('PEXPIRE', KEYS[2], tonumber(ARGV[3]))

-- ⑥ 归档投递（至少一次）+ 生产侧背压
--    archiveFlag='0'：不归档频道（SYSTEM）或生产总开关关闭（D5）
--    背压：非私聊在 XLEN > archMaxLen 时跳过（私聊永不丢，R8）
local archived = '0'
if ARGV[15] == '1' then
    local skip = false
    local maxLen = tonumber(ARGV[16])
    if maxLen > 0 and ARGV[17] ~= '1' then
        if redis.call('XLEN', KEYS[4]) > maxLen then
            skip = true
        end
    end
    if skip then
        archived = 'skip'
    else
        redis.call('XADD', KEYS[4], '*', 'ck', ARGV[9], 'mid', mid, 'u', ARGV[10],
                'r', ARGV[4], 'rn', ARGV[12], 'c', ARGV[5], 't', ARGV[6],
                'ts', ARGV[1], 'e', ARGV[7], 'ep', epoch)
        archived = '1'
    end
end

-- ⑦ 幂等占位
redis.call('SET', KEYS[3], mid, 'PX', tonumber(ARGV[8]))
return {1, mid, 'OK', epoch, archived}
```

### 12.2 `chat_guard.lua`（新增）

```lua
-- chat_guard.lua —— 兜底禁言 + 限流（docs/refactor/49 §4.6，仅 preValidated=false 路径）
-- ⚠️ 单 slot：两个 KEYS 都带 {u:<roleId>} tag
-- KEYS[1] = chat:{u:R}:rate:<kindCode>      KEYS[2] = chat:{u:R}:mute
-- ARGV[1] = now(ms)                          ARGV[2] = rateIntervalMs（0=跳过限流）
-- 返回 {1,0,'OK'} / {-1,0,'MUTED'} / {-2,remainMs,'RATE_LIMITED'}
--   ⚠️ remainMs 是真实 PTTL —— 改造前恒返回 0，客户端拿不到冷却剩余（B1）
local now = tonumber(ARGV[1])

local mute = redis.call('GET', KEYS[2])
if mute and tonumber(mute) > now then
    return {-1, 0, 'MUTED'}
end

local interval = tonumber(ARGV[2])
if interval > 0 then
    if redis.call('SET', KEYS[1], '1', 'NX', 'PX', interval) == false then
        local pttl = redis.call('PTTL', KEYS[1])
        if pttl < 0 then pttl = 0 end
        return {-2, pttl, 'RATE_LIMITED'}
    end
end
return {1, 0, 'OK'}
```

### 12.3 `chat_mid_rebuild.lua` / `chat_unlock.lua`（新增）

```lua
-- chat_mid_rebuild.lua —— 频道水位重建（docs/refactor/49 §4.7）
-- KEYS[1] = meta     ARGV[1] = baseline mid     ARGV[2] = metaTtlMs
-- 返回 {created(1=本次重建/0=已存在), mid, epoch}
-- ⚠️ 必须 HSETNX：并发重建下水位只进不退（他人已重建则本次不覆盖）
local created = redis.call('HSETNX', KEYS[1], 'mid', ARGV[1])
if created == 1 then
    redis.call('HINCRBY', KEYS[1], 'epoch', 1)        -- 不存在时从 0 起 ⇒ 首个世代 = 1
    redis.call('HSET', KEYS[1], 'bmid', ARGV[1], 'brt', redis.call('TIME')[1])
end
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
return {created,
        tonumber(redis.call('HGET', KEYS[1], 'mid')),
        tonumber(redis.call('HGET', KEYS[1], 'epoch') or '1')}
```

```lua
-- chat_unlock.lua —— 单飞锁释放（比较 token，防误删他人锁）
-- KEYS[1] = lock key    ARGV[1] = token
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
```

### 12.4 `chat_mark_read.lua` / `chat_plist_touch.lua`（新增）

```lua
-- chat_mark_read.lua —— 已读水位（docs/refactor/49 §4.10）
-- 公式：newRead = max(oldRead, max(0, min(requestRead, latestMid)))
-- KEYS[1] = meta
-- ARGV[1] = roleId    ARGV[2] = requestRead    ARGV[3] = metaTtlMs
-- 返回 {newRead, unread, clampReason}
local mid = tonumber(redis.call('HGET', KEYS[1], 'mid') or '0')
local field = 'read:' .. ARGV[1]
local cur = tonumber(redis.call('HGET', KEYS[1], field) or '0')
local req = tonumber(ARGV[2])
local reason = 'none'

if req < 0 then
    req = 0
    reason = 'negative'
end
if req > mid then
    req = mid
    reason = 'above_latest'
end
local newRead = cur
if req > cur then
    newRead = req
elseif req < cur then
    reason = 'regress'                    -- 单调保护：旧请求乱序到达不得回退水位
end

redis.call('HSET', KEYS[1], field, newRead)
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[3]))
local unread = mid - newRead
if unread < 0 then unread = 0 end
return {newRead, unread, reason}
```

```lua
-- chat_plist_touch.lua —— 私聊会话列表刷新（docs/refactor/49 §4.8）
-- KEYS[1] = chat:{u:R}:plist
-- ARGV[1] = score(lts)   ARGV[2] = member(ck)   ARGV[3] = maxSessions(0=不裁剪)   ARGV[4] = ttlMs
-- 返回 被裁剪条数
redis.call('ZADD', KEYS[1], ARGV[1], ARGV[2])
local trimmed = 0
local maxN = tonumber(ARGV[3])
if maxN > 0 then
    local size = redis.call('ZCARD', KEYS[1])
    if size > maxN then
        -- score 升序 ⇒ rank 0 最旧；删掉多出来的最旧 (size - maxN) 个
        trimmed = redis.call('ZREMRANGEBYRANK', KEYS[1], 0, size - maxN - 1)
    end
end
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[4]))
return trimmed
```

### 12.5 迁移脚本（cell 数切换时全量搬键）

> **可交付脚本：`scripts/migrations/migrate_chat_keys.py`**（三轮评审 P1：已落入源码树，
> 纳入发布清单；本代码块为设计快照，以源码树文件为准）。

```python
#!/usr/bin/env python3
"""
docs/refactor/49 §10.2 步骤 4：旧布局频道水位 → chat_channel_meta（checkpoint）
用法: python migrate_chat_mid.py --redis 127.0.0.1:6379 --mongo mongodb://127.0.0.1:27017 \
             --db playmore_chat [--apply]
依赖: redis-py + pymongo（仅运维机安装）
"""
import argparse, re
import redis
from pymongo import MongoClient, UpdateOne

FNV_OFFSET, FNV_PRIME, MASK = 0x811c9dc5, 0x01000193, 0xffffffff

def fnv1a32(s: str) -> int:            # 与 ChatKeys.fnv1a32 逐位一致（校验新 key 落点）
    h = FNV_OFFSET
    for ch in s.encode('ascii'):
        h = ((h ^ ch) * FNV_PRIME) & MASK
    return h

def cell_of(ck: str, cells: int) -> int:
    return (fnv1a32(ck) & 0x7fffffff) & (cells - 1)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--redis'); ap.add_argument('--mongo'); ap.add_argument('--db')
    ap.add_argument('--cells', type=int, default=32); ap.add_argument('--apply', action='store_true')
    a = ap.parse_args()
    host, port = a.redis.split(':')
    r = redis.Redis(host=host, port=int(port), decode_responses=True)
    col = MongoClient(a.mongo)[a.db]['chat_channel_meta']
    pat = re.compile(r'^chat:ch:\{(.+)\}:m$')
    ops, scanned = [], 0
    for key in r.scan_iter(match='chat:ch:{*}:m', count=500):      # SCAN，绝不用 KEYS
        m = pat.match(key)
        if not m:
            continue
        ck, mid = m.group(1), r.hget(key, 'mid')
        if not mid:
            continue
        scanned += 1
        ops.append(UpdateOne({'_id': ck}, {'$max': {'mid': int(mid)}}, upsert=True))
        print(f'{ck}\tmid={mid}\tnew_cell=c{cell_of(ck, a.cells)}')
        if a.apply and len(ops) >= 500:
            col.bulk_write(ops, ordered=False); ops.clear()
    if a.apply and ops:
        col.bulk_write(ops, ordered=False)
    print(f'channels={scanned}, applied={a.apply}')

if __name__ == '__main__':
    main()
```

### 12.5.1 私聊参与者字段回填（二轮评审 P1：`chat_msg.pr` 旧数据迁移）

`pr:[lo,hi]` 只在新归档时写入；已有 Mongo 私聊记录无法被 `{pr: roleId}` 命中
（会话列表 Mongo 重建将漏掉历史会话）。**上线前执行本幂等迁移**（可重复跑）。

> **可交付脚本：`scripts/migrations/migrate_chat_msg_pr.py`**（三轮评审 P1：已落入源码树
> 并工程化——dry-run 统计 / `_id` 游标断点续跑（进度文件自动续跑）/ `--sleep-ms` 限速 /
> bulk 失败逐条降级重试并记录 `.failed.log` / 完成后写 `chat_migration_meta` 版本标记
> （发布清单与自动验收断言锚点）；本代码块为精简快照，以源码树文件为准）。

```python
#!/usr/bin/env python3
"""
docs/refactor/49 二轮评审 P1：chat_msg 私聊参与者字段（pr）回填
用法: python migrate_chat_msg_pr.py --mongo mongodb://127.0.0.1:27017 --db playmore_chat [--apply]
幂等: 只处理 {ck: /^pm:/, pr: {$exists: false}} 的文档；已回填的跳过。
"""
import argparse, re
from pymongo import MongoClient, UpdateOne

PM = re.compile(r'^pm:(\d+)-(\d+)$')

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--mongo'); ap.add_argument('--db'); ap.add_argument('--apply', action='store_true')
    a = ap.parse_args()
    col = MongoClient(a.mongo)[a.db]['chat_msg']
    ops, scanned, bad = [], 0, 0
    # 只扫缺 pr 的私聊文档（部分完成索引可用 idx_chat_msg_ck_mid 前缀 ck^=pm:）
    for doc in col.find({'ck': {'$regex': '^pm:'}, 'pr': {'$exists': False}},
                        {'_id': 1, 'ck': 1}, batch_size=1000):
        m = PM.match(doc['ck'])
        if not m:
            bad += 1
            continue
        scanned += 1
        ops.append(UpdateOne({'_id': doc['_id']},
                             {'$set': {'pr': [int(m.group(1)), int(m.group(2))]}}))
        if a.apply and len(ops) >= 500:
            col.bulk_write(ops, ordered=False); ops.clear()
    if a.apply and ops:
        col.bulk_write(ops, ordered=False)
    print(f'pm_docs={scanned}, malformed_ck={bad}, applied={a.apply}')

if __name__ == '__main__':
    main()
```

> 验收：跑完后 `db.chat_msg.countDocuments({ck: /^pm:/, pr: {$exists: false}})` 应为 0；
> 抽查 `db.chat_msg.find({pr: <某玩家>}).sort({ts:-1}).limit(1)` 命中其最新私聊。

### 12.6 `chat_block_write.lua`（新版全文）

```lua
-- chat_block_write.lua v2 —— 黑名单写后缓存维护（docs/refactor/49 §4.12 / D13）
-- KEYS[1] = chat:{u:owner}:blk
-- ARGV[1] = newVer（Mongo findOneAndUpdate 返回的权威 v）
-- ARGV[2] = target roleId（clear 传 '0'）
-- ARGV[3] = op: 'add' | 'remove' | 'clear'
-- ARGV[4] = ttlMs
-- 返回 'incr'（增量/重建成功）| 'tomb'（打墓碑，读侧回源）| 'stale'（忽略迟到旧写）| 'noop'
local key, newVer, target, op, ttl = KEYS[1], tonumber(ARGV[1]), ARGV[2], ARGV[3], ARGV[4]
local cur = redis.call('HGET', key, 'v')
local curVer = -1
if cur then curVer = tonumber(cur) end

-- ① 统一版本裁决（改造前 clear 分支直接 DEL+HSET 不比较版本 ⇒ 迟到 clear 会把新版缓存
--    清成旧的空集合，产生错误放行且不回源，最长持续到 TTL —— 本段就是修复点）
if curVer > newVer then
    redis.call('PEXPIRE', key, ttl)
    return 'stale'
end
if curVer == newVer then
    redis.call('PEXPIRE', key, ttl)          -- 该版本已应用（重复 sync）
    return 'noop'
end

-- ② clear：重建为「空且完整」的缓存（版本对齐、无墓碑 ⇒ 判定可直接命中）
if op == 'clear' then
    redis.call('DEL', key)
    redis.call('HSET', key, 'v', newVer)
    redis.call('PEXPIRE', key, ttl)
    return 'incr'
end

-- ③ add / remove：仅当「已加载 + 非墓碑 + 版本连续」时做增量维护
local partial = redis.call('HGET', key, 'p')
if cur and partial ~= '1' and curVer == newVer - 1 then
    if op == 'add' then
        redis.call('HSET', key, 'm:' .. target, '1')
    else
        redis.call('HDEL', key, 'm:' .. target)
    end
    redis.call('HSET', key, 'v', newVer)
    redis.call('PEXPIRE', key, ttl)
    return 'incr'
end

-- ④ 版本不连续 / 未加载 / 已是墓碑 ⇒ 打墓碑（读侧必回源）
redis.call('HSET', key, 'v', newVer)
redis.call('HSET', key, 'p', '1')
redis.call('PEXPIRE', key, ttl)
return 'tomb'
```

### 12.7 key 布局对照表（迁移排障用）

| 用途 | 旧 key（doc/44） | 新 key（本方案） |
|---|---|---|
| 频道 meta | `chat:ch:{wd:1001}:m` | `chat:{c7}:ch:wd:1001:m` |
| 热态 Stream | `chat:ch:{wd:1001}:s` | `chat:{c7}:ch:wd:1001:s` |
| 幂等占位 | `chat:idem:12345:c-abc` | `chat:{c7}:idem:12345:c-abc` |
| 归档队列 | `chat:arch`（单条） | `chat:{c7}:arch`（per-cell，32 条） |
| 重建锁 | —（未实现） | `chat:{c7}:rebuild:wd:1001` |
| 限流 | `chat:rate:12345:1` | `chat:{u:12345}:rate:1` |
| 禁言 | `chat:mute:12345` | `chat:{u:12345}:mute` |
| 会话列表 | `chat:plist:12345` | `chat:{u:12345}:plist` |
| 黑名单缓存 | `chat:blk:12345` | `chat:{u:12345}:blk` |

> `c7` 由 `fnv1a32("wd:1001") & 31` 得出，可用 §12.5 的 Python 函数复算定位。

### 12.8 错误码新增

```java
    CHAT_CHANNEL_REBUILDING(8015, "频道恢复中，请稍后重试"),
```

（`CONFLICT` 复用既有 `SERVER_IS_BUSY`；`CHAT_BLOCK_RATE_LIMIT(8014)` 已存在，本方案未新增黑名单频控。）

### 12.9 客户端协议影响面

| 协议 | 变化 | 客户端动作 |
|---|---|---|
| `6303 ChatHintNtf` | **语义扩展**：不再只是 L3 降级信号，也用于「丢弃 / 重排超时」的缺口提示 | 必须消费（`chatGapDetector.onHint`） |
| `6302 BatchChatMsgNtf` | 无字段变化；服务端保证批内 mid 升序、跨批尽力有序 | 逐条 `onIncoming` 做缺口检测 |
| `CHAT_HISTORY_RQ/RS` | 无变化 | 补洞复用（`sinceMid` = 本地连续水位） |
| `CHAT_READ_RQ/RS` | 无字段变化；`unread` 现在来自 Lua 原子计算 | 无需改动 |
| `CHAT_SEND_RS` | `code` 可能新增 `8015`（频道恢复中）/ `SERVER_IS_BUSY`（L4 降级） | 提示可重试（沿用既有 `gameErrorText` toast） |

### 12.10 验收 checklist（提交前逐项打勾）

**正确性**
- [ ] I1：`ChatGapRecoverySimTest` 全绿（含 `permanent_hole_converges`）
- [ ] I2：`ChatFanoutReorderTest` 六条断言全绿
- [ ] I3：`ChatArchiveDrainChainTest` + `archive.enabled=false` 时 `XLEN` 恒 0
- [ ] I4：删 meta 后 mid 不回退（L2 `#publish_need_rebuild`）
- [ ] I5：`ChatKeySlotTest` 全绿
- [ ] I6：L2 `#block_write_version_arbitration` + `BlockConcurrencyMongoTest` 全绿

**工程规范**
- [ ] 所有新增指标均来自 `ChatMetric` / `GatewayMetric` 枚举（`grep -n 'MetricsManager\.\(counter\|increment\|record\|gauge\|timer\)("' chat game` 无裸字符串新增）
- [ ] 未新增 EventBus 事件；`GatewayOfflineHandler` 实现 `ActorIndependentRpcHandler` 且通过 `VirtualHandlerArchTest`
- [ ] `playmore.rpc` 改完已跑 `generate.bat`，生成物未手改
- [ ] Caffeine 只用 `getIfPresent`/`put`（`CacheUsageArchTest` 绿）
- [ ] `ChatFanoutComponent` 已登记 `components.conf` 且顺序正确
- [ ] 死代码已删（`PlayerActor.onGatewayOffline` / 两个 Actor 空 handler），`ShareEvent.GATEWAY_SERVER_OFFLINE` 已加墓碑注释
- [ ] `mvn -pl common,api,transport,chat,game -am test` 全绿（含全部 ArchUnit）

**运维**
- [ ] `chat` / `game` 的 `chat.cell.enabled` 同值；`chat.cell.count` 与集群指纹一致
- [ ] 压测报告已贴（QPS / P99 / 拒绝率 / 恢复时间）
- [ ] 迁移脚本预发演练记录已贴
- [ ] 告警规则（§7.3）已配置进监控系统
- [ ] `REFACTOR_LOG.md` 已追加本次变更记录与偏差说明

