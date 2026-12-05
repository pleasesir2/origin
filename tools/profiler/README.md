# origin 火焰图自动采集工具

基于 [async-profiler](https://github.com/async-profiler/async-profiler)（Apache License 2.0）
实现的定时火焰图采集守护进程：在运行本工程的 Linux 服务器上，自动发现游戏服 Java 进程，
定时生成 **CPU** 与 **内存分配(alloc)** 火焰图，输出到本地目录并自动清理过期文件。
另支持**指标触发采集**：游戏服 GC 停顿超阈值时立即补采 wall + alloc 火焰图，
为偶发性能事故留现场（见[指标触发采集](#指标触发采集一期gc-停顿触发)）。

> 目标平台：**Linux x64 / arm64**（async-profiler 不支持 Windows）。

## 目录结构

```
profiler/
├── bin/
│   ├── install-profiler.sh     # 一键下载安装 async-profiler 到本项目内
│   └── flamegraph-daemon.sh   # 采集守护进程（核心）
├── conf/
│   └── profiler.conf          # 所有可调参数
├── systemd/
│   └── playmore-profiler.service   # 开机/服务启动后自动拉起的 unit
├── async-profiler/            # ⬇ install 后生成（已 .gitignore）
│   ├── bin/asprof             #    启动器（3.0 起为二进制，旧版的 profiler.sh 已废弃）
│   └── lib/libasyncProfiler.so
├── output/                    # 火焰图产物（按时间戳分目录）
│   └── triggered/             #   指标触发采集产物（<时间戳>_<原因>/）
└── logs/                      # 守护进程日志
```

## 运行环境要求

- Linux x64 / arm64（或 macOS 本地调试），**不支持 Windows**
- JDK（用 `jps` 精确定位目标进程；没有 JDK 时退回 `pgrep`）
- `flock`（util-linux，用于单实例互斥）、`curl` 或 `wget`（仅安装时需要）
- 守护进程需与游戏服**同一用户**运行，否则无法 attach

## 许可证合规（重要）

async-profiler 采用 **Apache License 2.0**。该许可只覆盖 async-profiler 自身。本工程其余部分适用仓库根目录的[商业许可](../../LICENSE)：当作商业版使用须经开发者 pleasesir2 本人书面同意，并签订包含合作费用的合作协议。
允许在项目内打包分发 async-profiler。义务是：保留其 `LICENSE`（安装时会自动复制为 `LICENSE.async-profiler`）与版权声明。
请勿删除该文件。

## 使用流程

整条链路是：**在游戏服所在的 Linux 机器上装好 async-profiler → 前台试跑确认能出图 →
交给 systemd 常驻 → 定期把 `output/` 里的 html 拿回本地看**。

> Windows 开发机上**什么都不用做**：仓库里不含 async-profiler 二进制，
> 它也不支持 Windows，安装脚本会在平台检查这一步直接拒绝。

### 第 0 步：确认前提

登录到跑游戏服的那台机器，**切到与游戏服相同的用户**（用户不一致就无法 attach）：

```bash
sudo -iu playmore          # 换成你实际的游戏服用户
cd /opt/playmore/profiler  # 换成 profiler/ 的实际路径

id                         # 确认当前用户与游戏服一致
jps -l                     # 应能看到 org.playmore.game.GameBootstrap 那一行
command -v flock           # 单实例互斥要用，没有就装 util-linux
uname -m                   # x86_64 或 aarch64
```

`jps -l` 看不到游戏服进程通常意味着用户不对；这一步不通过，后面全都会失败。

### 第 1 步：安装 async-profiler（仅首次，或升级时）

```bash
./bin/install-profiler.sh            # 默认 4.5，装到 profiler/async-profiler/
# ./bin/install-profiler.sh 4.6      # 指定版本
# ./bin/install-profiler.sh -y       # 非交互（CI / 无 tty），已装则直接覆盖
```

看到 `✅ 安装完成。` 和版本号即为成功，此时应存在 `async-profiler/bin/asprof`。
机器不通外网时改用手工安装，见文末[注意事项](#注意事项)。

### 第 2 步：按需改配置（默认值可直接用）

```bash
vi conf/profiler.conf
```

只有目标进程关键字与采样节奏通常需要调整，见下面的[常用调参](#常用调参confprofilerconf均可被同名环境变量覆盖)。
配置项都支持用同名环境变量临时覆盖，不必改文件。

### 第 3 步：前台试跑，确认真的能出图

正式间隔是 1 小时，验证时把节奏调快，跑一轮看结果就够了：

```bash
INTERVAL_SECONDS=120 DURATION_SECONDS=15 ./bin/flamegraph-daemon.sh
```

预期日志：

```
▶ 采集 [cpu] pid=12345 时长=15s -> .../output/20260806_150000/cpu.html
✓ [cpu] 完成: ...
▶ 采集 [alloc] pid=12345 ...
✓ [alloc] 完成: ...
✅ 本轮完成，距本轮开始满 120s 后进入下一轮
```

出现两个 `✓` 就说明链路通了，`Ctrl+C` 停掉。若是 `✗ [cpu] 失败`，
详细报错在 `logs/daemon.log` 里（asprof 的输出也重定向到了那里），
参考[常见问题](#常见问题)排查。

### 第 4 步：交给 systemd 常驻

```bash
sudo cp systemd/playmore-profiler.service /etc/systemd/system/
sudo vi /etc/systemd/system/playmore-profiler.service
#   把 User / Group 改成游戏服用户
#   把 WorkingDirectory / ExecStart 改成 profiler/ 的绝对路径
sudo systemctl daemon-reload
sudo systemctl enable --now playmore-profiler

systemctl status playmore-profiler
journalctl -u playmore-profiler -f      # 或 tail -f logs/daemon.log
```

之后它会随机器启动自动拉起，每 `INTERVAL_SECONDS` 采一轮，
游戏服没起来时只打印"未发现目标进程"并等下一轮，不会退出。

### 第 5 步：取火焰图查看

产物按轮次落在 `output/<时间戳>/` 下，每轮两个文件：

```bash
ls -lt output/                          # 最新一轮在最上面
```

`html` 是自包含单文件，拉回本地用浏览器打开即可（服务器上一般没有图形环境）：

```bash
# 在你自己的机器上执行
scp playmore@<服务器>:/opt/playmore/profiler/output/20260806_150000/cpu.html .
```

怎么读火焰图见[查看火焰图](#查看火焰图)。超过 `RETAIN_DAYS`（默认 7 天）的旧文件每轮自动清理，无需手动维护。

## 工作机制

1. 守护进程每 `INTERVAL_SECONDS` 秒（默认 3600）探测一次目标 Java 进程。
   用 `jps -l` 输出中包含 `TARGET_KEYWORD`（默认 `GameBootstrap`）的那行取 PID；
   无 `jps` 时退回 `pgrep -f`。
2. 找到 PID 后，按时间戳建子目录 `output/YYYYmmdd_HHMMSS/`。
3. 串行采集（async-profiler 同进程同一时刻只能采一种 event）：
   - `async-profiler/bin/asprof -d 60 -e cpu   -f .../cpu.html   <pid>`
   - `async-profiler/bin/asprof -d 60 -e alloc -f .../alloc.html <pid>`
4. 采样期间目标进程退出会自动跳过后续步骤。
5. 每轮结束后清理超过 `RETAIN_DAYS`（默认 7）天的旧文件。
6. 间隔从**本轮开始时刻**起算，因此实际周期恒为 `INTERVAL_SECONDS`，
   不会被两次采样耗时（2 × `DURATION_SECONDS`）撑长。

## 指标触发采集（一期：GC 停顿触发）

定时轮采可能错过偶发事故瞬间，触发回路专门解决这个问题：

1. 后台回路每 `TRIGGER_POLL_SECONDS` 秒直接抓取游戏服本地
   `http://127.0.0.1:$TRIGGER_METRICS_PORT/metrics`（与游戏服同机，无需
   Prometheus 服务端；依赖 `curl`）。
2. 解析 `jvm_gc_pause_seconds_max`（Micrometer 导出，每次抓取后重置，
   值即"上次抓取以来最长停顿"），超过 `TRIGGER_GC_PAUSE_MAX_SECONDS`（默认
   200ms，超过 4 个 50ms tick 帧）即触发。
3. 触发后立即串行采集 **wall**（看停顿影响面）+ **alloc**（找分配源头），
   产物存 `output/triggered/<时间戳>_gc-pause/`。
4. 触发后进入 `TRIGGER_COOLDOWN_SECONDS` 冷却期，避免事故持续时反复采集。
5. 与定时轮采互斥（async-profiler 同一进程同一时刻只能采一种 event）：
   轮采进行中触发到来时放弃本次，下个探测周期重试（GC 异常通常持续，不会错过）。

**试跑验证**：把阈值临时调到极低值人为触发一次：

```bash
TRIGGER_ENABLED=true TRIGGER_GC_PAUSE_MAX_SECONDS=0.001 TRIGGER_POLL_SECONDS=5 \
  TRIGGER_COOLDOWN_SECONDS=60 ./bin/flamegraph-daemon.sh
```

预期日志出现 `🚨 GC 停顿 ... 超过阈值 ...，触发采集`，随后 `output/triggered/`
下出现 `wall.html` + `alloc.html`。确认后 `Ctrl+C` 停掉，恢复默认值交给 systemd。

## 常用调参（conf/profiler.conf，均可被同名环境变量覆盖）

| 变量 | 默认 | 说明 |
|------|------|------|
| `TARGET_KEYWORD` | `GameBootstrap` | jps/pgrep 匹配关键字 |
| `INTERVAL_SECONDS` | `3600` | 相邻两轮间隔（秒） |
| `DURATION_SECONDS` | `60` | 单次采样时长（秒），CPU 与 alloc 各一次 |
| `OUTPUT_FORMAT` | `html` | `html` / `jfr` / `collapsed`（svg 已被 async-profiler 移除） |
| `RETAIN_DAYS` | `7` | 旧文件保留天数，0 不清理 |
| `TRIGGER_ENABLED` | `true` | 是否启用指标触发采集 |
| `TRIGGER_METRICS_PORT` | `9090` | 游戏服 Prometheus 指标端口（metrics.port） |
| `TRIGGER_POLL_SECONDS` | `30` | 指标探测周期（秒） |
| `TRIGGER_GC_PAUSE_MAX_SECONDS` | `0.2` | GC 停顿触发阈值（秒） |
| `TRIGGER_COOLDOWN_SECONDS` | `300` | 触发后冷却期（秒） |

临时改间隔示例：`INTERVAL_SECONDS=600 ./bin/flamegraph-daemon.sh`

## 推荐 JVM 启动参数

目前启动命令是裸 `java -jar game/target/game.jar`（无 JVM 参数），
建议游戏服（gateway/account/chat 同理）启动时统一带上以下参数。

### 完整推荐组合

```
java \
  -XX:+UseCompactObjectHeaders \
  -XX:+UnlockDiagnosticVMOptions -XX:+DebugNonSafepoints \
  -XX:+EnableDynamicAgentLoading \
  --enable-native-access=ALL-UNNAMED \
  -jar game/target/game.jar
```

### 参数说明

| 参数 | 来源 | 作用 |
|---|---|---|
| `-XX:+UseCompactObjectHeaders` | JDK 25 转正（JEP 519） | 对象头 12/16 字节 → 8 字节。本项目小对象极多（HashMap/HashSet 节点、JsonObject 快照），堆占用约降 10~20%，GC 压力随之改善。**零代码改动，首选** |
| `-XX:+UnlockDiagnosticVMOptions -XX:+DebugNonSafepoints` | 剖析准确性 | JIT 编译时保留非 safepoint 位置的调试信息，async-profiler 采样的栈无 safepoint 偏差，火焰图更准 |
| `-XX:+EnableDynamicAgentLoading` | JEP 451（JDK 21+） | 显式允许运行时动态加载 Java Agent。本项目 hotfix（GM 热更）与 suspension-agent 都走 Attach API `loadAgent`，不加此开关 JDK 21+ 会告警，未来版本会直接拒绝加载 |
| `--enable-native-access=ALL-UNNAMED` | JEP 472（JDK 22+） | 显式允许未命名模块调用受限原生方法（JNI）。依赖链上的 lz4-java 启动时 `System.loadLibrary` 加载原生压缩库，不加则告警，未来版本会被阻断（lz4 会退回纯 Java 实现，压缩变慢） |

### 可选：低延迟 GC（帧延迟敏感时再启用）

游戏服对尾延迟敏感，G1 偶发长停顿会直接体现在请求延迟上（并触发本文的 GC 停顿采集）。若监控发现
GC 停顿频繁超 200ms 阈值，可二选一替换默认 G1：

```
# 分代 ZGC：亚毫秒级停顿（JDK 24 起 -XX:+ZGenerational 已移除，-XX:+UseZGC 即分代版）
-XX:+UseZGC

# 或 分代 Shenandoah（JDK 25 转正，JEP 521）：同级并发回收，吞吐损失更小
-XX:+UseShenandoah
```

注意：换 GC 前先留请求延迟基线，
A/B 对比 p99 后再上线；ZGC/Shenandoah 都是并发回收，
比 G1 需要更多堆余量，需按实际存活集预留足够堆。

### Linux 内核参数（perf_events 模式可选）

Linux 上若用 `perf_events` 模式采集 CPU，还需（async-profiler 文档要求）：

```
sudo sysctl kernel.perf_event_paranoid=1
sudo sysctl kernel.kptr_restrict=0
```

> async-profiler 4.x 的 `-e cpu` 优先用 perf_events，不可用时会自动回退到 `ctimer`
> （不依赖内核参数），所以上面两条 sysctl 不是必须的——拿不到内核栈或报权限错误时再放开。
> 换用 ZGC/Shenandoah 后 GC 停顿大幅缩短，`TRIGGER_GC_PAUSE_MAX_SECONDS`（默认 0.2s）
> 基本不会再被触发，属预期现象。

## 查看火焰图

- `html`：浏览器直接打开 `output/<时间戳>/cpu.html`，可交互搜索/缩放。
- `jfr`：用 [JDK Mission Control](https://www.oracle.com/java/technologies/jdk-mission-control.html)
  或 IntelliJ IDEA 打开，也可用官方 `jfrconv` 转成火焰图。
- `collapsed`：折叠堆栈文本，可喂给 FlameGraph 等工具再渲染。

## 运维

```bash
# 停止守护进程（systemd）
sudo systemctl stop playmore-profiler

# 停止前台进程
kill $(cat logs/daemon.pid)

# 立即手动采一次（不走守护进程）
./async-profiler/bin/asprof -d 30 -e cpu   -f /tmp/cpu.html   <pid>
./async-profiler/bin/asprof -d 30 -e alloc -f /tmp/alloc.html <pid>

# 升级 async-profiler
./bin/install-profiler.sh 4.6
```

## 常见问题

日志统一在 `logs/daemon.log`（asprof 自己的报错也重定向到这里）。

- **`✗ [cpu] 失败` + `Failed to inject profiler into <pid>`**
  多数是运行用户与游戏服不一致。`id` 对一下，或 `sudo -iu <游戏服用户>` 后重跑。
- **`❌ 未找到可执行的 async-profiler`**
  没执行第 1 步，或手工解压时层级不对——必须是 `profiler/async-profiler/bin/asprof`
  （手工解压记得带 `--strip-components=1`）。
- **`❌ 缺少 flock 命令`**
  `apt install util-linux` / `yum install util-linux`。
- **`❌ 守护进程已在运行 (PID=...)`**
  上一个实例还活着。`sudo systemctl stop playmore-profiler` 或 `kill $(cat logs/daemon.pid)`。
- **`jps -l` 看不到游戏服**
  用户不一致，或装的是 JRE（不带 `jps`）。没有 `jps` 时脚本会退回 `pgrep -f`，
  此时 `TARGET_KEYWORD` 需要能匹配到进程命令行。
- **`Could not open perf event` 之类的内核权限报错**
  按[推荐 JVM 启动参数](#推荐-jvm-启动参数)里的 `sysctl` 放开；
  async-profiler 4.x 在 perf_events 不可用时会自动回退到 `ctimer`，通常不必处理。
- **火焰图能生成但几乎是空的**
  采样窗口内进程太闲。加大 `DURATION_SECONDS`，或挑压测/高峰时段采。
- **目标进程跑在容器里**
  本脚本按"与目标同机同用户"设计。容器场景请把 profiler 一并放进容器内运行，
  宿主机跨命名空间 attach 需要额外的 `--libpath` 等参数，脚本未覆盖。

## 注意事项

- 守护进程运行用户需与游戏服一致，否则 `jps`/async-profiler 无法 attach 目标进程。
- async-profiler 开销很低（采样式），长期运行对线上服务影响可忽略。
- 仓库不包含 async-profiler 二进制本体（避免大文件入库与跨平台问题），
  部署时在目标 Linux 机器上跑 `install-profiler.sh` 拉取官方包即可。
  Windows 开发机既不需要、也无法安装。
- 线上机器不通外网时手工安装：在能联网的机器下载
  `async-profiler-4.5-linux-x64.tar.gz`，上传后解压到 `profiler/async-profiler/`
  （要求解压后是 `profiler/async-profiler/bin/asprof`，注意 `--strip-components=1`），
  并把包内 `LICENSE` 复制为 `profiler/LICENSE.async-profiler`。

```bash
mkdir -p profiler/async-profiler
tar xzf async-profiler-4.5-linux-x64.tar.gz -C profiler/async-profiler --strip-components=1
cp profiler/async-profiler/LICENSE profiler/LICENSE.async-profiler
```
