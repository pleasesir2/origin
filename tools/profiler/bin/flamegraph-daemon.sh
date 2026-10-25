#!/bin/bash
# =============================================================================
# PlayMore 火焰图自动采集守护进程
#   轮询发现目标 Java 进程（按 TARGET_KEYWORD 匹配），到点串行采集
#   CPU 与内存(alloc) 火焰图，输出到 OUTPUT_DIR，自动清理过期文件。
#   另支持指标触发采集（TRIGGER_ENABLED=true）：GC 停顿超阈值时立即补采
#   wall + alloc 火焰图，产物存 output/triggered/，见 conf/profiler.conf。
#
#   用法：
#     ./bin/flamegraph-daemon.sh            # 前台运行
#     INTERVAL_SECONDS=600 ./bin/...sh &    # 临时改间隔后台跑
#     systemd: 见 systemd/playmore-profiler.service
#
#   依赖：async-profiler（先跑 install-profiler.sh）、flock（util-linux）、
#         JDK 的 jps（可选，更稳；缺失时退回 pgrep）。
# =============================================================================
set -euo pipefail

# ---------- 定位 ----------
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROFILER_HOME="$(cd "$SCRIPT_DIR/.." && pwd)"
export PROFILER_HOME

# ---------- 读配置 ----------
CONF_FILE="${CONF_FILE:-$PROFILER_HOME/conf/profiler.conf}"
if [ ! -f "$CONF_FILE" ]; then
  echo "❌ 配置文件不存在: $CONF_FILE" >&2
  exit 1
fi
# shellcheck disable=SC1090
source "$CONF_FILE"

# async-profiler 3.0 起启动器为二进制 bin/asprof（旧版的 profiler.sh 已被移除）
ASPROF="$PROFILER_HOME/async-profiler/bin/asprof"
PID_FILE="$PROFILER_HOME/logs/daemon.pid"
CURRENT_PID=""   # 当前正在被采样的目标 PID，供 trap 清理用
SLEEP_PID=""     # 轮询间隔的后台 sleep 子进程
TRIGGER_PID=""   # 指标触发回路后台子进程
CLEANED_UP=0     # on_exit 幂等标记

# ---------- 工具函数 ----------
now() { date '+%Y-%m-%d %H:%M:%S'; }

log() {
  mkdir -p "$(dirname "$LOG_FILE")" 2>/dev/null || true
  local line="[$(now)] $*"
  echo "$line" >> "$LOG_FILE" 2>/dev/null || true
  echo "$line"
}

# 发现目标 Java 进程 PID。优先 jps（精确匹配主类），退回 pgrep。
find_target_pid() {
  local pid=""
  if command -v jps >/dev/null 2>&1; then
    pid=$(jps -l 2>/dev/null | grep -- "$TARGET_KEYWORD" | awk '{print $1}' | head -n1)
  fi
  if [ -z "$pid" ] && command -v pgrep >/dev/null 2>&1; then
    pid=$(pgrep -f -- "$TARGET_KEYWORD" | head -n1)
  fi
  echo "${pid:-}"
}

# 单次采样。type: cpu | alloc
run_sample() {
  local pid="$1" event="$2" out="$3"
  log "▶ 采集 [$event] pid=$pid 时长=${DURATION_SECONDS}s -> $out"
  if "$ASPROF" -d "$DURATION_SECONDS" -e "$event" -f "$out" "$pid" >>"$LOG_FILE" 2>&1; then
    log "✓ [$event] 完成: $out"
  else
    local rc=$?
    log "✗ [$event] 失败 (exit=$rc)，将在下轮重试"
  fi
}

# 等到本轮开始后的第 INTERVAL_SECONDS 秒，保证相邻两轮的起点间隔恒定
# （采样本身要占 2 × DURATION_SECONDS，直接 sleep 整个间隔会让实际周期偏长）
wait_next_round() {
  local started="$1" left
  left=$(( INTERVAL_SECONDS - ( $(date +%s) - started ) ))
  [ "$left" -lt 1 ] && left=1
  # 后台 sleep + wait：bash 在 wait 期间能立即响应信号；若直接前台 sleep，
  # 手动 kill 时要等这一觉睡满才会执行 trap。
  sleep "$left" &
  SLEEP_PID=$!
  wait "$SLEEP_PID" || true
  SLEEP_PID=""
}

# 清理过期输出
cleanup_old() {
  [ "${RETAIN_DAYS:-0}" -le 0 ] && return 0
  [ -d "$OUTPUT_DIR" ] || return 0
  find "$OUTPUT_DIR" -type f -mtime +"$RETAIN_DAYS" -delete >>"$LOG_FILE" 2>&1 || true
  find "$OUTPUT_DIR" -type d -empty -not -path "$OUTPUT_DIR" -delete 2>/dev/null || true
}

# ---------- 指标触发采集（一期：GC 停顿触发） ----------
# 与定时轮采共用 SAMPLE_LOCK_FILE 互斥：async-profiler 同一进程同一时刻
# 只能采一种 event，两路采样必须串行。触发回路独立于 INTERVAL_SECONDS 节奏，
# 按 TRIGGER_POLL_SECONDS 探测游戏服本地 Prometheus 端点（无需 Prometheus 服务端）。
SAMPLE_LOCK_FILE="$PROFILER_HOME/logs/sample.lock"

# 从本地 /metrics 抓取 GC 停顿的最大值（秒）。
# Micrometer 导出 jvm_gc_pause_seconds_max gauge（每个 collector 一条），
# 取所有行最大值；该 gauge 每次抓取后重置，值即"上次抓取以来最长停顿"。
fetch_gc_pause_max() {
  curl -fsS --max-time 5 "http://127.0.0.1:${TRIGGER_METRICS_PORT}/metrics" 2>/dev/null \
    | awk '/^jvm_gc_pause_seconds_max/ {if ($2 > m) m = $2} END {printf "%.6f", m}'
}

# 浮点比较：a > b
fgt() { awk -v a="$1" -v b="$2" 'BEGIN {exit !(a > b)}'; }

# 触发一次采样：wall（看停顿影响面）+ alloc（找分配源头）。
# 全程持锁，与定时轮采互斥；拿不到锁（轮采进行中）则放弃，GC 异常通常持续，
# 下个探测周期仍会命中。
run_triggered_sampling() {
  local pid="$1" pause="$2"
  local ts outdir
  ts=$(date '+%Y%m%d_%H%M%S')
  outdir="$OUTPUT_DIR/triggered/${ts}_gc-pause"
  mkdir -p "$outdir"

  exec 8>"$SAMPLE_LOCK_FILE"
  if ! flock -n 8; then
    log "⚠ 定时轮采进行中，放弃本次 GC 触发采集 (pause=${pause}s)"
    return 0
  fi

  log "🚨 GC 停顿 ${pause}s 超过阈值 ${TRIGGER_GC_PAUSE_MAX_SECONDS}s，触发采集 pid=$pid"
  CURRENT_PID="$pid"
  run_sample "$pid" wall "$outdir/wall.$OUTPUT_FORMAT"

  # 采样期间进程可能退出，重新探测（|| true：set -e 下探测失败不得中断回路）
  pid=$(find_target_pid || true)
  if [ -n "$pid" ]; then
    CURRENT_PID="$pid"
    run_sample "$pid" alloc "$outdir/alloc.$OUTPUT_FORMAT"
  fi
  CURRENT_PID=""
  flock -u 8
  log "✓ GC 触发采集完成: $outdir（冷却 ${TRIGGER_COOLDOWN_SECONDS}s）"
}

# 触发探测回路：每 TRIGGER_POLL_SECONDS 秒抓一次指标并判阈值。
trigger_loop() {
  log "指标触发   : 已启用 (port=$TRIGGER_METRICS_PORT, 轮询=${TRIGGER_POLL_SECONDS}s, GC停顿阈值=${TRIGGER_GC_PAUSE_MAX_SECONDS}s, 冷却=${TRIGGER_COOLDOWN_SECONDS}s)"
  local last_trigger=0 pid pause
  while true; do
    sleep "$TRIGGER_POLL_SECONDS" &
    SLEEP_PID=$!
    wait "$SLEEP_PID" || true
    SLEEP_PID=""

    pid=$(find_target_pid || true)
    [ -z "$pid" ] && continue

    pause=$(fetch_gc_pause_max || true)
    [ -z "$pause" ] && continue   # 抓取失败或进程无该指标，静默等下一轮

    if fgt "$pause" "$TRIGGER_GC_PAUSE_MAX_SECONDS"; then
      local now_s=$(( $(date +%s) ))
      if [ $(( now_s - last_trigger )) -ge "$TRIGGER_COOLDOWN_SECONDS" ]; then
        last_trigger=$now_s
        run_triggered_sampling "$pid" "$pause"
      else
        log "⚠ GC 停顿 ${pause}s 超阈值，冷却期内跳过"
      fi
    fi
  done
}

# 优雅退出：停掉可能在跑的 profiler，清理 PID 文件。EXIT 时执行，保证只跑一次。
on_exit() {
  [ "$CLEANED_UP" -eq 1 ] && return 0
  CLEANED_UP=1
  if [ -n "${TRIGGER_PID:-}" ]; then
    kill "$TRIGGER_PID" 2>/dev/null || true
  fi
  if [ -n "${SLEEP_PID:-}" ]; then
    kill "$SLEEP_PID" 2>/dev/null || true
  fi
  if [ -n "${CURRENT_PID:-}" ]; then
    log "停止对 pid=$CURRENT_PID 的采样 ..."
    "$ASPROF" stop "$CURRENT_PID" >>"$LOG_FILE" 2>&1 || true
  fi
  rm -f "$PID_FILE" 2>/dev/null || true
  flock -u 9 2>/dev/null || true
  log "守护进程退出"
}

# 信号处理必须显式 exit：否则 bash 执行完 trap 会回到主循环继续跑，
# systemctl stop 只能等超时后 SIGKILL。exit 0 让 systemd 视为正常停止，不触发重启。
on_signal() {
  log "收到停止信号 ..."
  exit 0
}

# ---------- 前置检查 ----------
if [ ! -x "$ASPROF" ]; then
  log "❌ 未找到可执行的 async-profiler ($ASPROF)，请先运行 ./bin/install-profiler.sh"
  exit 1
fi

if ! command -v flock >/dev/null 2>&1; then
  log "❌ 缺少 flock 命令（用于单实例互斥）。Debian/Ubuntu: apt install util-linux；RHEL: yum install util-linux"
  exit 1
fi

# async-profiler 2.0 起已移除 SVG 输出，传 .svg 会直接报错，这里提前拦截
case "$OUTPUT_FORMAT" in
  html|jfr|collapsed) ;;
  svg)
    log "❌ OUTPUT_FORMAT=svg 不再受支持（async-profiler 2.0 起已移除 SVG），请改为 html"
    exit 1 ;;
  *)
    log "❌ 不支持的 OUTPUT_FORMAT: $OUTPUT_FORMAT（可选 html / jfr / collapsed）"
    exit 1 ;;
esac

if ! command -v jps >/dev/null 2>&1 && ! command -v pgrep >/dev/null 2>&1; then
  log "❌ jps 与 pgrep 都不可用，无法发现目标进程（装 JDK 或 procps）"
  exit 1
fi

# ---------- 单实例锁 ----------
mkdir -p "$(dirname "$PID_FILE")" 2>/dev/null || true
exec 9>"$PID_FILE"
if ! flock -n 9; then
  OLD_PID=$(cat "$PID_FILE" 2>/dev/null || echo "?")
  echo "❌ 守护进程已在运行 (PID=$OLD_PID)。如需重启请先 kill 它。" >&2
  exit 1
fi
echo $$ >"$PID_FILE"
trap on_exit EXIT
trap on_signal INT TERM

# ---------- 主循环 ----------
main_loop() {
  log "================ 守护进程启动 (PID=$$) ================"
  log "目标关键字 : $TARGET_KEYWORD"
  log "采样间隔   : ${INTERVAL_SECONDS}s"
  log "单次时长   : ${DURATION_SECONDS}s (CPU + alloc 各一次)"
  log "输出格式   : $OUTPUT_FORMAT"
  log "输出目录   : $OUTPUT_DIR"
  log "保留天数   : ${RETAIN_DAYS}"

  # 指标触发回路（后台）：一期仅 GC 停顿触发
  if [ "${TRIGGER_ENABLED:-false}" = "true" ]; then
    if ! command -v curl >/dev/null 2>&1; then
      log "⚠ TRIGGER_ENABLED=true 但缺少 curl，指标触发采集不会生效"
    else
      trigger_loop &
      TRIGGER_PID=$!
    fi
  else
    log "指标触发   : 未启用 (TRIGGER_ENABLED=${TRIGGER_ENABLED:-false})"
  fi

  while true; do
    round_start=$(date +%s)

    pid=$(find_target_pid)
    if [ -z "$pid" ]; then
      log "⟳ 未发现目标进程 [$TARGET_KEYWORD]，${INTERVAL_SECONDS}s 后重试"
      wait_next_round "$round_start"
      continue
    fi

    CURRENT_PID="$pid"
    ts=$(date '+%Y%m%d_%H%M%S')
    outdir="$OUTPUT_DIR/$ts"
    mkdir -p "$outdir"

    # 持锁采样，与指标触发回路互斥
    exec 8>"$SAMPLE_LOCK_FILE"
    flock 8

    # 1) CPU 火焰图
    run_sample "$pid" cpu "$outdir/cpu.$OUTPUT_FORMAT"

    # 采样期间进程可能退出，重新探测
    pid=$(find_target_pid)
    if [ -z "$pid" ]; then
      log "⚠ 目标进程在 CPU 采样后消失，跳过本轮 alloc"
      CURRENT_PID=""
      cleanup_old
      wait_next_round "$round_start"
      continue
    fi
    CURRENT_PID="$pid"

    # 2) 内存分配(alloc) 火焰图
    run_sample "$pid" alloc "$outdir/alloc.$OUTPUT_FORMAT"

    flock -u 8
    CURRENT_PID=""
    cleanup_old
    log "✅ 本轮完成，距本轮开始满 ${INTERVAL_SECONDS}s 后进入下一轮"
    wait_next_round "$round_start"
  done
}

main_loop
