# 46 —— 聊天广播 game 侧批量合并（lane drain → BatchChatMsgNtf/6302）

> 状态：已实施（S1/S2 代码完成、编译通过，2026-08-27；S3 联调验证待执行）
> 前置：doc/refactor/44（chat 无状态化）、doc/refactor/45（私聊黑名单）
> 日期：2026-08-27

## 1. 背景与问题

广播链路现状（doc 44 落地形态）：

```
chat ChatFanout.broadcast
  └─ 每次发言 1 条 ChatBroadcastRq{cmd_id=6301, body=ChatMsgNtf 字节} → game（fire-and-forget）
game ChatFanoutIndex.laneLoop（16 lane，同 ck 串行）
  └─ doFanout 逐条执行：索引快照 O(C) → excludeRole 过滤 → gateway 分组 O(C)
       → 每 gateway 一次 BatchGatewayMessage{channelList(全量订阅者), 单份 body}
gateway batchAsyncMessage → client（C×N 下行帧）
```

逐条扇出的浪费（C = 频道订阅连接数，N = 消息速率）：

- **channelList 重复传输**：C=10000 时每条消息 ~160KB 的订阅者列表冗余；100 msg/s ≈ **16MB/s 纯列表开销**（消息体本身仅几百字节）；
- **索引快照 + gateway 分组 + protobuf 构造在 lane 循环里逐条重复**（每条 O(C)）；
- **每消息每 gateway 一次 RPC**，gRPC 调用次数 = N × 网关数；
- 客户端收 C×N 帧。

协议位早已预留而未使用：`BatchChatMsgNtf`（6302，chat_client.proto L110，doc 44 §10.6.2 S1 扩散防护）、
`ChatNtfCmd.BATCH_CHAT_MSG_NTF` 常量、客户端 6302 解码（session.ts L380）与 `chatBus.emitBatch`
逐条复用去重路径（chatBus.ts L52）——**两端就绪，缺 game 侧生产逻辑**。

## 2. 决策记录（已裁决，2026-08-27）

| # | 决策点 | 裁决 | 理由 |
|---|--------|------|------|
| D1 | 合并触发策略 | **纯 drain**（take 首条 → 非阻塞 drainTo 空或上限） | 无积压时零额外延迟（单条立即发）；有积压时天然合大批；自适应，无 per-lane 定时器复杂度。doc 44 §10.6.2 原案的 50ms 固定窗口会给每条消息加常量延迟，仅在高密度低积压的窄区间多赚合并率，不值 |
| D2 | 协议路径 | **统一 6302**（单条消息也发 1 元素批） | 客户端广播只处理一个 cmdId，代码路径单一；解包重打包开销 ~µs 级可忽略。6301 保留给私聊单播（unicastPair，不在本次范围） |
| D3 | 发送者本人过滤 | **不过滤，靠客户端 uid 去重** | 服务端零拆批复杂度。客户端已双重兜底：`chat.ts onMessage` mid+uid 去重（L107-110，注释明确覆盖"自己消息已由推送通道到达"）；`onSendOk` uid 去重（L127-130）。世界未读计数 `senderRoleId !== self` 判定（L103）也不会被自己消息误增 |

## 3. 合并点论证：为什么是 game

| 候选 | 结论 | 原因 |
|------|------|------|
| chat | ✗ | 无状态多实例（doc 44 §5.6.4-L2"任意实例服务任意请求"），聚合窗口引入实例本地状态即破坏该性质 |
| gateway | ✗ | 零业务纯转发（用户裁决的架构约束），不认识频道/订阅语义 |
| **game** | ✓ | 手握订阅索引（ChatFanoutIndex 三视图）+ lane 同频道串行消费，是唯一同时具备「目标集合」与「聚合时机」的进程 |

## 4. 设计详案

### 4.1 lane 消费改造：take → drain 批消费

```java
private static final int MAX_BATCH = 64;   // 批上限：防巨帧（ChatMsg 均值 ~200-500B，64 条 ≈ 32KB 内）

private void laneLoop(int idx) {
    BlockingQueue<FanoutTask> lane = lanes[idx];
    List<FanoutTask> batch = new ArrayList<>(MAX_BATCH);
    while (true) {
        try {
            batch.add(lane.take());                     // 阻塞等首条（空闲时 park）
            lane.drainTo(batch, MAX_BATCH - 1);         // 非阻塞收割：到空或上限
            queueDepth.addAndGet(-batch.size());
            MetricsManager.record(ChatMetric.FANOUT_QUEUE_WAIT,   // 记批首（最老任务）等待时延
                    Duration.ofNanos(System.nanoTime() - batch.get(0).enqueueNanos()));
            doFanoutBatched(batch);
            batch.clear();
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
        catch (Exception e) { log.error("[chat-fanout] lane={} 批扇出异常", idx, e); }
    }
}
```

- `ArrayBlockingQueue.drainTo` 单锁批量搬运，天然原子；
- 单条场景（队列空）= take 后 drainTo 收 0 条 → 1 元素批，零额外延迟（D1/D2 语义）。

### 4.2 分组键：`(ck, broadcastAll, cmdId)`

同一条 lane 承载多个 ck（`hash(ck) & 15`，频道数 > 16 时必然混布），合并只能同组同目标集：

- **ck**：不同频道订阅者集合不同；
- **broadcastAll**：SYSTEM 公告目标 = 全部在线连接，与频道订阅集不同，即便 ck 相同也不可混；
- **cmdId**：见 §4.5。

### 4.3 装批（6301 → 6302）

```java
// 分组内 cmdId == ChatNtfCmd.CHAT_MSG_NTF 时：
List<ChatMsg> msgs = group.rqs.stream()
        .map(rq -> ChatMsgNtf.parseFrom(rq.getBody()).getMsg())   // 解包：ChatMsgNtf{msg} → ChatMsg
        .sorted(Comparator.comparingLong(ChatMsg::getMid))        // 批内按 mid 排序（增强，见 §4.6）
        .toList();
byte[] body = BatchChatMsgNtf.newBuilder()
        .addAllMsgs(msgs)
        .setDropped(0)                                            // 降采样是独立 feature，本次恒 0
        .build()
        .toByteArray();
fanoutToGateways(group.ck, group.broadcastAll, ChatNtfCmd.BATCH_CHAT_MSG_NTF, body, group.rqs);
```

- 装批成本：每条一次 proto parse（~µs）+ 一次批序列化，对比 channelList ÷N 的收益可忽略；
- `BatchChatMsgNtf` / `ChatMsgNtf` / `ChatMsg` 均在 `org.playmore.common.chat.client.proto`（common 模块，game 可直接依赖）。

### 4.4 扇出：去掉 excludeRole 过滤（D3）

`fanoutToGateways` = 现 `doFanout` 的步骤 1/3/4 原样迁移，**删除步骤 2（senderChannel 排除）**：

- targets 全量下发（发送者也会收到含自己消息的批，客户端 `onMessage` 的 mid+uid 双去重兜底）；
- "无接收者"告警条件从 `delivered == 0` 简化为 `targets.isEmpty()`（"仅发送者本人在线"不再是异常态）；
- `ChatBroadcastRq.exclude_role` 字段保留（协议兼容），game 侧不再消费——注释标注退役原因与 D3 裁决。

### 4.5 非 6301 cmdId 的防御路径

`ChatBroadcastRq.cmd_id` 协议上声明 6301~6304，当前 chat 侧仅发 6301（ChatFanout L112）。合并逻辑
**仅对 6301 批化**；其余 cmdId 分组内逐条原样走现有单条扇出（`ChatHintNtf`/`ChatMuteNtf` 未来若走
广播通道不受影响，语义安全）。

### 4.6 顺序语义

- **批间**：lane 同 ck 串行不变（drain 不改变消费顺序）；
- **批内**：mid 排序是增强——多 chat 实例并发发布的消息经 gRPC 到 game 可能乱序到达 lane，
  装批时排序顺便修复（mid 是 Lua per-channel 单调，同频道内全序）；
- **跨 gRPC 调用乱序**（批 A 先发、批 B 后发但网络重排）为**既有语义**（现状逐条调用同样存在），
  合并不劣化不承诺修复；客户端按到达序展示，缺口由 mid 去重 + 历史拉取兜底（L3）。

## 5. 改动清单

| 文件 | 改动 |
|------|------|
| `game/.../playerservice/chat/ChatFanoutIndex.java` | laneLoop 批消费；新增 `doFanoutBatched`（分组/装批/排序）与 `fanoutToGateways`（现 doFanout 迁移 + 去 excludeRole）；`doFanout` 退役或降级为非 6301 兜底 |
| `common/.../metrics/impl/ChatMetric.java` | 新增 `FANOUT_BATCH_SIZE("chat.fanout.batch.size")` |
| `docs/refactor/46-chat-broadcast-batch-merge-plan.md` | 本文档 |

**零改动**：proto（BatchChatMsgNtf 已就绪）、`playmore.rpc` DSL、chat 侧 `ChatFanout`（仍逐条发
6301 帧，合并职责全在 game）、gateway、h5-client（§1 已列就绪证据）。

## 6. 指标与观测

| 指标 | 变化 | 观测点 |
|------|------|--------|
| `chat.fanout.batch.size`（新增，timer/summary） | 每批消息数分布 | P50=1 且 P99 小 → 无积压；压测时上移即合并生效 |
| `chat.fanout.targets` | **语义从每消息变为每批**一次 increment（tag: mode 不变） | 同等消息量下调用次数应下降 ~N 倍 |
| `chat.fanout.queue.wait` | 记批首（最老）任务等待时延 | 语义近似不变（最老等待即瓶颈信号） |
| `chat.fanout.queue.depth` / `rejected` | 不变 | 合并后消费提速，深度应下降 |

## 7. 风险与兼容

| 风险 | 评估与对策 |
|------|-----------|
| 客户端兼容 | 无：h5-client 是唯一客户端，6302 解码 + `emitBatch` 逐条走 `emitMsg`（复用水位/去重语义）已上线 |
| 巨帧 | MAX_BATCH=64 上限（~32KB），channelList 才是大头且正是被 ÷N 优化的部分 |
| body 解析失败 | 理论不发生（chat 侧生成）；防御：单条跳过 + warn（含 msgId 便于对账） |
| 发送者收己消息 | 预期行为（D3）：客户端双去重兜底；未读计数不受影响（§2 D3） |
| exclude_role 语义残留 | 字段保留不消费；chat 侧照填（观测用），文档标注 |

## 8. 验证方式

1. **功能**：game/chat/gateway 联调，连发多条发言 → 抓客户端收帧：单条场景 = 6302 单元素批；
   高频场景 = 单帧多消息；发送者本人消息不重复上屏（uid 去重生效）；
2. **观测**：`chat.fanout.batch.size` 有分布、`chat.fanout.targets` 总量较改造前等比下降；
   `queue.depth` 平稳、`rejected` 为 0；
3. **压测**：万人订阅 + 100 msg/s 持续 5min → game→gateway RPC 速率 ≈ 网关数 × 批速率（而非 ×消息速率），
   gateway 下行帧数 ≈ C × 批速率。

## 9. 实施步骤

- S1：`ChatMetric` 增加 `FANOUT_BATCH_SIZE`；
- S2：`ChatFanoutIndex` laneLoop 批消费 + `doFanoutBatched` / `fanoutToGateways` 改造（含类头 javadoc 更新）；
- S3：联调验证（§8 三组），完成后本文档状态改「已实施」。
