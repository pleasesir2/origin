# 需求文档:持锁作用域内挂起(synchronized × 合法挂起点)—— 编译期结构检测

> 状态:✅ 方案已评审,待实施
> 定位:需求/设计文档(非改造日记)
> 关联:`docs/requirements/eventbus-blocking-compile-check.md`(前置方案,已落地;其 §8 非目标中
> 「synchronized 静态识别」一项由本方案解禁)、`docs/concurrency-guidelines.md`(§二 锁规范)、
> `processor/.../SuspensionCheckProcessor.java`(复用载体)

---

## 1. 背景与需求

目标:**EventBus handler(`@Subscribe` / `@ExternalSubscribe`)调用链上,任何「合法挂起点」
出现在持锁(monitor)作用域内 → 编译期报告。**

### 1.1 为什么要禁(问题机理)

`Future.await` 本身是合规挂起(经 `WorkerTaskQueue.suspend` 交还调度名额,邮箱能取下一任务)。
问题出在**持锁期间挂起**的连锁反应:

1. 任务 A 持 monitor → await 远端应答(名额已让出,邮箱继续取任务);
2. 任务 B 出队后需要同一 monitor → 在 monitor 上 park——**这是裸 park,不走 Vert.x 挂起通道**,
   占住自己的执行名额直到锁释放;
3. 若 A 等的应答需要本 Actor 处理某条消息,而名额被锁-park 任务占满(或该消息排在等锁任务之后)
   → 循环等待,**死锁**。

即使不死锁,持锁 await 也意味着锁被远程往返时延放大持有(其他 Actor/线程白排队)。
`docs/concurrency-guidelines.md` §二规则 3 已把它列为硬约束,但当前守门主力是运行期
(`CoroutineLock`/`CoroutineSync` + suspension-agent),**编译期为空白**;且 agent 未加载时
运行期检测是 NOOP(fail-open),存在「环境没挂 agent → 无人检测」的窗口。

### 1.2 已确认的设计决策

| 决策项 | 结论 |
|---|---|
| 实现载体 | 扩展现有 `SuspensionCheckProcessor` 的 `BlockingCallScanner`,不新建处理器 |
| 适用模式 | **仅 EventBus 模式**;`@NonSuspending` 模式 await 本就在黑名单,启用只会重复报告 |
| 作用域来源 | ① `synchronized` 块(`SynchronizedTree`)② `synchronized` 方法修饰符 ③ 跨方法传递 |
| 检测目标 | 「合法挂起点」表:`io.vertx.core.Future#await` + `VertxUtil#requestEvent`(FQN 字符串匹配) |
| lambda 口径 | **词法穿透**(定义在锁内、延迟执行的挂起 lambda 也报;误报走豁免通道) |
| 扩展机制 | 新增编译选项 `-ASuspensionCheck.awaitpoint=owner#method,...`(与 `blocking` 同型) |
| severity | 复用 `-ASuspensionCheck.eventbus.severity`,**不新增选项**(与 EventBus 规则同进退) |
| 豁免通道 | 沿用 `@SuppressSuspensionCheck(reason)`,自动继承,零额外代码 |
| pom 影响 | 零(`@AutoService` 自动注册已覆盖全部业务模块) |

---

## 2. 锁形态覆盖矩阵(回答「只查 synchronized 吗?ReentrantLock 呢?」)

| 锁形态 | 检测方式 | 覆盖状态 |
|---|---|---|
| `synchronized` 块/方法 内挂起 | **本方案**(结构检测:作用域 × 挂起点) | 本方案补上 |
| `ReentrantLock` / j.u.c `Lock.lock()` / `lockInterruptibly()` | **已在两张黑名单**(表 A + EventBus 表,父类型 `Lock` 匹配)——handler 链内**出现即报**,不区分锁内是否 await | ✅ 已覆盖,口径更严(直接禁用) |
| `ReadWriteLock` / `StampedLock` 的 `readLock()/writeLock().lock()` | 返回的 `Lock` 视图调用 `lock()` 时经父类型匹配命中黑名单 | ✅ 覆盖 |
| `tryLock()` 无参/带超时 | 不在黑名单(非阻塞/限时) | 保守放行 |
| `CoroutineLock` / `CoroutineSync`(项目规范锁) | 不在黑名单(获取不裸 park);锁内挂起靠运行期 `SuspensionScope`(strict 解锁时抛异常 / lenient 出指标) | 运行期覆盖;编译期词法范围检测列为方案 B,暂不做 |
| `Object.wait`(monitor 上等待) | 已在黑名单(两表都含) | ✅ 覆盖 |

**结论**:j.u.c 锁类 API 已被黑名单以「出现即报」覆盖,无需 lock/unlock 配对分析
(配对需流分析:try/finally、提前 return、异常路径,假阴/假阳都高,收益为零)。
本方案专注 synchronized 正因为它是唯一「黑名单不可见」(非方法调用形态)的锁。

---

## 3. 需求详述

### FR-1 持锁作用域(三来源)

| # | 来源 | 判定方式 |
|---|---|---|
| S1 | `synchronized` 块 | 重写 `visitSynchronized(SynchronizedTree)`:扫描块内子树期间置位 `inLockScope`,退出恢复(`prev` 暂存保证嵌套块恢复正确) |
| S2 | `synchronized` 方法修饰符 | 入口/递归构造 scanner 时读 `MethodTree.getModifiers().getFlags().contains(SYNCHRONIZED)` → 初始 `inLockScope=true` |
| S3 | **跨方法传递** | 递归子 scanner 继承调用方 `inLockScope`(覆盖 `synchronized { helper(); }` 而 `helper()` 内 await 的最常见形态);被调方法自身 `synchronized` 修饰符(S2)在此处合并判断 |

### FR-2 合法挂起点表(表 C)

| owner FQN | 方法 | 入表理由 |
|---|---|---|
| `io.vertx.core.Future` | `await` | 唯一合法等待(EventBus 模式下) |
| `org.playmore.api.util.VertxUtil` | `requestEvent` | 项目同步等待入口,内部 await;跨模块二进制场景源码不可见,必须按 FQN 收口 |

**不入表**(说明):`futureRequestEvent` 返回 Future 由调用方 await(await 处自会命中);
`sendEvent` fire-and-forget 不挂起。

匹配方式:owner FQN 精确匹配(不递归父类型——静态方法调用 owner 即声明类,
Future.await/VertxUtil.requestEvent 均无子类遮蔽场景)。

**检测规则**:EventBus 扫描路径上,`inLockScope == true` 时命中表 C(含追加项)→ 按
`eventbusSeverity` 报告,文案:

```
持锁(synchronized)期间禁止挂起:await 挂起时 monitor 仍被持有,后续任务会在 monitor 上
裸 park 占住调度名额,可致邮箱停滞/死锁(request 请挪到锁外,锁内只做内存操作)
```

**与黑名单互斥,无重复报告**:`Future.await` 已从 EventBus 表剔除、`requestEvent` 不在黑名单,
两类规则不可能同时命中同一调用点。

### FR-3 检查序(插入位置)

现有 `handleInvocation` 序列变更为:

1. 反射/动态代理 → 「未知」告警(不变);
2. 黑名单匹配 → 报告(不变);
3. **持锁作用域内挂起**(本方案新增,插在黑名单后、record 跳过前);
4. record 方法体不递归(Trapezoid 规避,不变);
5. 项目内方法递归(不变,但子 scanner 构造增加锁状态传参)。

### FR-4 扩展选项

| 选项 | 取值 | 默认 | 说明 |
|---|---|---|---|
| `SuspensionCheck.awaitpoint` | `owner#method,...` | 空 | 追加合法挂起点(锁作用域检测用),如未来的 `DbUtil#syncQuery`。**新增项目同步等待入口不改处理器源码**,业务模块 pom `<compilerArgument>` 追加一项即可 |

选项解析复用 `OPT_BLOCKING` 的 `owner#method` 语法,抽公共静态方法
`parseOwnerMethods(String, Map)`,`extraBlocking` 一并迁移(消除重复代码,单一解析点)。

### FR-5 与两模式的关系

| | `@NonSuspending` 模式 | EventBus 模式 |
|---|---|---|
| 锁作用域检测 | **不启用**(await 任何位置都已报 ERROR) | 启用 |
| 四参构造器(原路径) | 行为零改动(`checkLockScope=false`) | — |

---

## 4. 详细设计(代码级,单文件)

全部落在 `SuspensionCheckProcessor.java`,预计 +120 行:

1. **常量**:`OPT_AWAITPOINT`、`SUSPENSION_POINTS`(表 C)、`LOCK_SUSPEND_REASON`(文案);
   `getSupportedOptions()` 注册 `OPT_AWAITPOINT`;
2. **字段**:`extraSuspensionPoints`;`init()` 调 `parseOwnerMethods` 填充(与 extraBlocking 同型);
3. **`BlockingCallScanner`**:
   - 新增 `private final boolean checkLockScope;`(模式开关)
   - 新增 `private boolean inLockScope;`(可变,扫描期置位/恢复;命名通用,
     **预留方案 B(CoroutineLock.withLock 词法范围)复用同一状态位**)
   - 参数化构造器追加 `checkLockScope, initialLockScope` 两参;四参构造器委托传 `false,false`;
   - 重写 `visitSynchronized`:置位 → `super` → finally 恢复 `prev`(嵌套正确性,零分配);
4. **`handleInvocation`**:按 FR-3 插入 3) 检查段;递归段子 scanner 构造传
   `checkLockScope, inLockScope || calleeTree SYNCHRONIZED`;
5. **`checkEventBusMethod`** 入口:读入口方法修饰符定 `entryLockScope`;
6. **`matchesSuspensionPoint(TypeElement, String)`**:表 C + `extraSuspensionPoints` 两次 Map 查找;
7. **javadoc**:行为约定清单补「持锁作用域检测」条目。

### 4.1 性能分析(满足「性能高效」)

| 项 | 成本 |
|---|---|
| 每次方法调用命中时 | 表 C 一次 `Map.get` + 一次 boolean 读,O(1) |
| `visitSynchronized` 置位/恢复 | 零分配、零额外遍历(挂在既有深度优先遍历上) |
| 递归传参 | 构造器多 2 个 boolean 参数,零成本 |
| **新增符号解析调用** | **零**——不新增任何 `trees.getElement`/`trees.getPath`,不触碰 record/lombok 修复区 |

常量级开销,无新增编译轮次或遍历。

### 4.2 扩展性分析(满足「扩展性极好」)

1. **挂起点表驱动 + 编译选项追加**:新同步等待入口零代码扩展(`awaitpoint`);
2. **作用域机制开放**:`inLockScope` 状态位与 `visitSynchronized` 是第一个作用域来源,
   方案 B(CoroutineLock.withLock 词法范围)在同一状态位上加 `visitMethodInvocation` 的
   识别规则即可,无需重构;
3. **模式参数化延续**:checkLockScope 随构造器走,第三模式(若将来出现)自然继承;
4. **表/文案/severity 全部沿用既有参数化体系**,无硬编码分支。

---

## 5. 静态盲区声明(文档级承诺)

| 盲区 | 原因 | 兜底 |
|---|---|---|
| 跨模块二进制(handler → jar 内方法内的 synchronized 块 + await) | 递归仅见本轮编译源码 | 底层模块自身入口被查 + `requestEvent` 类挂起点 FQN 收口 + 运行期 strict |
| 已知存量 `SegmentIdAllocator.next()`(common,synchronized 内 await) | 无 `@Subscribe` 入口直达其源码 | **本方案不覆盖**,继续靠运行期 lenient(见 concurrency-guidelines §二过渡清单) |
| lambda 定义在锁内、锁外异步执行 | 词法穿透口径(有意选择:逃逸出锁作用域的挂起 lambda 危害更隐蔽) | `@SuppressSuspensionCheck(reason)` 豁免 |
| record 方法体内的锁内挂起 | record 不递归(Trapezoid 规避约束) | 一致接受,record 是数据载体 |
| await 已完成的 Future(实际不挂起) | 「可能挂起」保守语义(与黑名单口径一致) | 豁免通道 |

---

## 6. 验证方案

### 6.1 处理器行为测试(现有 13 用例 + 新 8 用例)

| # | 用例 | 预期 |
|---|---|---|
| T1 | `@Subscribe` + `synchronized` 块内 `Future.await` | WARNING,文案含「持锁」 |
| T2 | `synchronized` 块内调 `helper()`,helper 内 `Future.await`(S3 跨方法传递) | 命中 |
| T3 | `synchronized` 块内 `VertxUtil.requestEvent`(stub 类同 FQN) | 命中表 C |
| T4 | `synchronized` **方法** + `Future.await`(S2 修饰符形态) | 命中 |
| T5 | `synchronized` 内纯内存操作,锁外 `Future.await` | 无告警 |
| T6 | `@NonSuspending` + `synchronized` + `Future.await` | 仅报原有 ERROR,不重复报锁作用域 |
| T7 | `@SuppressSuspensionCheck(reason)` + 锁内 await | 无告警(豁免自动继承) |
| T8 | 嵌套 `synchronized`:内层块结束后、外层块内的 await 仍命中(置位恢复正确性) | 命中 |

### 6.2 回归与摸底

1. `mvn -pl processor install`:21/21 测试全绿;
2. **Trapezoid 回归**:lombok 组合 javac 直编 153 文件摘录集,`trapezoid_error=False`
   (新增路径零符号解析调用,理论不触碰,仍须实测);
3. 全仓 `mvn clean compile` 摸底:预期新增告警≈0(已知 synchronized+await 存量均不在
   `@Subscribe` 可达链上);若冒出意外存量,逐条「修 / 豁免(写 reason)」清零;
4. 与 EventBus 规则同步切默认 ERROR(独立提交,沿用前置方案的切换节奏)。

---

## 7. 实施步骤

| 步骤 | 内容 | 产出 |
|---|---|---|
| 1 | 处理器改造(§4) | 处理器代码(+120 行) |
| 2 | 行为测试用例(§6.1) | 测试 +150 行 |
| 3 | Trapezoid 回归 + 全仓摸底 | 回归结论 + 违规清单 |
| 4 | 存量清零 / 豁免 | 业务代码小改(若有) |
| 5 | 默认 severity 切 ERROR + 本文档状态更新 | 单独提交 |

预估:步骤 1~2 半天。

## 8. 非目标(明确不做)

- j.u.c 锁类的 lock/unlock 配对结构分析(黑名单已按「出现即报」覆盖,配对分析需流分析,收益为零);
- `CoroutineLock`/`withLock` 词法范围检测(方案 B:假阴性高,易造成虚假安全感;运行期 strict
  已是主力,留作后续评估);
- `start()` / 部署期 / 非 Actor 线程的限制;
- 跨模块字节码级调用链分析;
- 修改 `@NonSuspending` 模式任何行为。
