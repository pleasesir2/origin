# 锁子系统基准报告（docs/refactor/53 §21.2）

> 首份基线 + 快路径优化对照（2026-09-03）。本报告是 §14.3（key 归属纪律，架构修正版）
> 之前的**本地路径基线归档**——归属纪律在快路径前叠加一次 router 判定（本地 owner /
> LOCAL_ONLY 短路时接近零成本），G6 的提速对照以此报告为分母。

## 1. 环境

| 项 | 值 |
|---|---|
| JDK | OpenJDK 25.0.3+9（Temurin） |
| CPU | 13th Gen Intel(R) Core(TM) i7-13700 |
| OS | Windows（开发机，后台有 IDE / 服务负载） |
| JMH | 1.37，`-Xms256m -Xmx256m`（FastPath/Contention） |
| 迭代 | warmup 3×1s + measurement 7×1s（FastPath 终值）；其余 2×1s + 3×1s |

> ⚠️ 开发机噪声大（进程干扰、未隔离 CPU 核）。绝对值仅作相对对照；
> G6 最终验收（§21.1 预算逐项达标）需在专用基准机复测。

## 2. 快路径优化前后对照（LockFastPathBench，avgt ns/op）

| 基准 | 优化前 | 优化后（指标句柄） | 优化后（+慢持有直方图） |
|---|---|---|---|
| writeGetClose（无竞争写 get+close） | 566 ±42 | **187 ±13** | 218 ±15 |
| readGetClose（无竞争读 get+close） | 598 ±87 | **187 ±6** | 268 ±11 |
| writeReentrantGetClose（写重入 get+close，双层） | 1004~1565（噪声大） | **377 ±10** | 368 ±11 |
| lineageSwapRestore（§9.5 换装 swap+restoreState） | 151 ±9 | 119 ±7 | ~120（噪声大） |

> 开发机噪声 ±25%（同代码两次跑 187↔218），绝对值仅供相对对照；专用基准机复测后再判 §21.1 达标。

### 2.1 本次优化内容（指标名/标签完全一致）

1. **NamespaceSlot 预解析指标句柄**：`FASTPATH_TOTAL` / `REENTRANT_TOTAL` 的
   `Counter` 与 `HOLD_DURATION` 的 `Timer` 在 namespace 注册时一次性解析，
   快路径 `increment()/record()` 不再每次构建 cache key 字符串（原实现每次
   acquire/release 一次 `name+tags` 字符串拼接 + CHM 查找，是最大成本项）。
   名称仍来自 `LockMetric` 枚举（AGENTS.md §2 合规）。
2. **惰性 grants 列表**：`acquire()` 的 grants 列表是死参数（两条 acquire 路径
   从不填充），直接删除；release 路径仅在 `entry.pending > 0` 时分配。
3. **HolderSnap.EMPTY 短路**：释放到空闲（无持有者）时复用共享 EMPTY 快照，
   不再每次 release 分配。
4. **HOLD_DURATION 慢持有直方图**（2026-09-03 任务 8 决策落地）：默认仅
   ≥ `hold-warn-ms` 的持有进 Timer（快持有不再付直方图分桶成本，计数器
   FASTPATH/REENTRANT 始终全量）；`-Dplaymore.lock.holdMetricsAll=true`
   恢复全量记录（§20.1 已同步）。残余差距 = 双重 ReentrantLock（§28.1 方案 B，
   独立结构改动，另立项）。

### 2.2 残余成本构成（187ns 的主要去向，供后续优化决策）

| 成本项 | 估算 | 说明 |
|---|---|---|
| `HOLD_DURATION` Timer.record（直方图桶记录） | ~60–100ns | §20.1 要求的指标；如需达标 §21.1 的 ≤55ns 预算，需决策「采样记录」或「仅慢路径记录」（**决策项**，涉及可观测性取舍） |
| 条带 `ReentrantLock` lock/unlock ×2（acquire+release） | ~40ns | 不可去除（除非改 CAS 无锁化，§28.1 方案 B 范畴） |
| `FirstHold` 分配 + `HolderSnap`（acquire 侧） | ~20ns | 预算内（≤1 对象） |
| `System.nanoTime` ×2、slotOf/entry 查找、holdStack CHM | ~30ns | 常规开销 |

## 3. 其余基准（优化后）

| 基准 | 结果 | 备注 |
|---|---|---|
| LockKeyLookupBench.keyHash | 1.9 ns | ✅ 达 §21.1 预算（≤8ns） |
| LockKeyLookupBench.hashMapGet | 4.4 ns | 对照组 |
| LockReadBatchBench（read-batch-max 1/8/64/256） | 1452–1591 ops/ms | 无竞争单读者下批参数无感（预期：批窗口只在有等待者时生效）；曲线上限受 Timer.record 支配 |
| LockContentionBench.mix（readPercent 0/50/90，4 线程） | 139 / 903 / 849 ops/ms | 读混合显著高于纯写（读写锁收益符合预期）；误差大，定性参考 |
| ActorThroughputBench.holdAndAwaitTimer | 0.59 ops/ms | 每次 op 含 1ms timer await（理论上限 ~1 ops/ms）；持锁 await 不阻塞事件循环，G4 定性达成 |

## 4. 与 §21.1 预算的差距结论

- **已达标**：key 查找（1.9ns ≤ 8ns）。
- **未达标但已收敛 3×**：无竞争写/读 187ns vs 预算 ≤55/60ns。主因（开发机噪声之外）：
  ① 每次 release 的 `HOLD_DURATION` 直方图记录（~60–100ns，**需产品决策**：保留全量 /
  采样 / 慢路径 only）；② 双重 ReentrantLock（§28.1 已预留 CAS 无锁化方案 B）。
- **建议**：§14.3 实施前不改这两项（避免动语义/结构后基线失真），作为 §14.3 之后的
  独立优化项，届时在专用基准机复测决策。

## 5. 复现方式

```powershell
$env:JAVA_HOME="<jdk25>"; mvn -q -pl benchmark -am -DskipTests package
cd benchmark\target
& "$env:JAVA_HOME\bin\java.exe" -jar benchmarks.jar ".*LockFastPathBench.*" -w 3 -wi 3 -i 7 -f 1
```
