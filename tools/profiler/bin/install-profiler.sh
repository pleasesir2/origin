#!/bin/bash
# =============================================================================
# async-profiler 离线安装器
#   从官方 GitHub release 下载 async-profiler 到项目内 profiler/async-profiler/，
#   保留其 LICENSE（Apache-2.0），并做基本校验。
#
#   用法：  ./bin/install-profiler.sh [版本号] [-y]
#           ./bin/install-profiler.sh          # 默认 4.5，交互确认覆盖
#           ./bin/install-profiler.sh 4.6 -y   # 指定版本，非交互直接覆盖
# =============================================================================
set -euo pipefail

AP_VERSION="4.5"
ASSUME_YES=0
while [ $# -gt 0 ]; do
  case "$1" in
    -y|--yes) ASSUME_YES=1 ;;
    -h|--help) echo "用法: $0 [版本号] [-y]"; exit 0 ;;
    -*) echo "❌ 未知参数: $1（用法: $0 [版本号] [-y]）" >&2; exit 1 ;;
    *) AP_VERSION="$1" ;;
  esac
  shift
done

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROFILER_HOME="$(cd "$SCRIPT_DIR/.." && pwd)"
AP_DIR="$PROFILER_HOME/async-profiler"

# ---------- 平台检查 ----------
OS="$(uname -s)"
case "$OS" in
  Linux*)  PLATFORM="linux" ;;
  Darwin*) PLATFORM="macos" ;;
  *) echo "❌ 不支持的平台: $OS（async-profiler 仅支持 Linux / macOS）" >&2; exit 1 ;;
esac

ARCH="$(uname -m)"
case "$ARCH" in
  x86_64|amd64)  AP_ARCH="x64" ;;
  aarch64|arm64) AP_ARCH="arm64" ;;
  *) echo "❌ 不支持的架构: $ARCH（仅支持 x64 / arm64）" >&2; exit 1 ;;
esac

# macOS 包名为 async-profiler-<ver>-macos.zip，Linux 为 ...-linux-<arch>.tar.gz
if [ "$PLATFORM" = "macos" ]; then
  PKG_NAME="async-profiler-${AP_VERSION}-macos.zip"
else
  PKG_NAME="async-profiler-${AP_VERSION}-linux-${AP_ARCH}.tar.gz"
fi
URL="https://github.com/async-profiler/async-profiler/releases/download/v${AP_VERSION}/${PKG_NAME}"

echo "========================================"
echo "  async-profiler 安装器"
echo "========================================"
echo "版本      : v${AP_VERSION}"
echo "平台/架构 : ${PLATFORM} / ${AP_ARCH} (${ARCH})"
echo "安装目录  : $AP_DIR"
echo "下载地址  : $URL"
echo ""

# async-profiler 3.0 起启动器为二进制 bin/asprof（旧版 profiler.sh 已被移除）
ASPROF="$AP_DIR/bin/asprof"

# 已安装则提示
if [ -x "$ASPROF" ]; then
  echo "ℹ️  已检测到 $ASPROF"
  CURRENT_VER=$("$ASPROF" --version 2>/dev/null | head -n1 || echo "unknown")
  echo "    当前版本: $CURRENT_VER"
  if [ "$ASSUME_YES" -eq 1 ]; then
    echo "    已指定 -y，直接覆盖安装。"
    rm -rf "$AP_DIR"
  elif [ -t 0 ]; then
    read -r -p "是否重新下载覆盖？[y/N] " _confirm
    case "$_confirm" in
      y|Y) rm -rf "$AP_DIR" ;;
      *) echo "已取消。"; exit 0 ;;
    esac
  else
    echo "❌ 非交互环境（无 tty）下不会自动覆盖，请显式加 -y。" >&2
    exit 1
  fi
fi

# ---------- 下载 ----------
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

echo "[1/4] 下载 $PKG_NAME ..."
if command -v curl >/dev/null 2>&1; then
  curl -fSL --retry 3 -o "$TMP_DIR/$PKG_NAME" "$URL"
elif command -v wget >/dev/null 2>&1; then
  wget -q --tries=3 -O "$TMP_DIR/$PKG_NAME" "$URL"
else
  echo "❌ 需要 curl 或 wget" >&2; exit 1
fi

if [ ! -s "$TMP_DIR/$PKG_NAME" ]; then
  echo "❌ 下载失败或文件为空，请检查版本号 $AP_VERSION 是否存在" >&2
  exit 1
fi

# ---------- 解压 ----------
echo "[2/4] 解压 ..."
mkdir -p "$AP_DIR"
if [ "$PLATFORM" = "macos" ]; then
  unzip -q "$TMP_DIR/$PKG_NAME" -d "$TMP_DIR/unpack"
else
  mkdir -p "$TMP_DIR/unpack"
  tar -xzf "$TMP_DIR/$PKG_NAME" -C "$TMP_DIR/unpack"
fi

# 解压后为 async-profiler-<ver>-<platform>[-<arch>]/ 目录，取其内容覆盖到 AP_DIR
# （按名字过滤，避免 macOS zip 里的 __MACOSX 目录被误认）
INNER_DIR="$(find "$TMP_DIR/unpack" -mindepth 1 -maxdepth 1 -type d -name 'async-profiler-*' | head -n1)"
if [ -n "$INNER_DIR" ]; then
  cp -a "$INNER_DIR/." "$AP_DIR/"
else
  echo "❌ 解压后目录结构异常" >&2; exit 1
fi

# ---------- 许可证合规 ----------
echo "[3/4] 许可证合规 ..."
# async-profiler 采用 Apache License 2.0，分发必须保留 LICENSE / NOTICE。
# 原包已带 LICENSE，这里确认存在并复制一份带后缀名副本，便于辨识来源。
if [ -f "$AP_DIR/LICENSE" ]; then
  cp -f "$AP_DIR/LICENSE" "$PROFILER_HOME/LICENSE.async-profiler"
fi
[ -f "$AP_DIR/NOTICE" ] && cp -f "$AP_DIR/NOTICE" "$PROFILER_HOME/NOTICE.async-profiler" 2>/dev/null || true

# ---------- 校验 ----------
echo "[4/4] 校验 ..."
if [ ! -f "$ASPROF" ]; then
  echo "❌ 未找到 bin/asprof，安装可能不完整（v${AP_VERSION} 的包结构是否有变化？）" >&2; exit 1
fi
if ! ls "$AP_DIR"/lib/libasyncProfiler.* >/dev/null 2>&1; then
  echo "❌ 未找到 lib/libasyncProfiler.so|dylib，安装可能不完整" >&2; exit 1
fi
chmod +x "$AP_DIR/bin/"* 2>/dev/null || true
chmod +x "$AP_DIR/lib/"* 2>/dev/null || true   # .so / .dylib

echo ""
echo "✅ 安装完成。"
"$ASPROF" --version 2>/dev/null | head -n1 || true
echo ""
echo "下一步："
echo "  1. 编辑 conf/profiler.conf 调整采样参数（默认即可直接用）"
echo "  2. 前台试跑：  ./bin/flamegraph-daemon.sh"
echo "  3. 后台常驻：  见 systemd/playmore-profiler.service"
