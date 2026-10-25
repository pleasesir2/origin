#Requires -Version 5.1
<#
.SYNOPSIS
    打包 playmore 项目源码为 .zip，剔除各模块 target/runtime 及构建、运行、IDE 产物。
.DESCRIPTION
    调用 Windows 10+ 自带的 tar.exe（bsdtar）以 zip 格式打包，--exclude 按路径末段名匹配，任意层级同名目录都会被排除。
    输出到项目根的上级目录：playmore-yyyyMMdd-HHmm.zip
.EXAMPLE
    .\pack.ps1
.EXAMPLE
    .\pack.ps1 -OutputDir D:\backup
.EXAMPLE
    .\pack.ps1 -ExcludeGit   # 不打 .git（纯源码快照，不含提交历史）
#>
param(
    [string]$OutputDir = (Split-Path (Split-Path $PSScriptRoot -Parent) -Parent),
    [switch]$ExcludeGit
)

$ErrorActionPreference = 'Stop'

$projectRoot = Split-Path $PSScriptRoot -Parent
$parentDir   = Split-Path $projectRoot -Parent
$folderName  = Split-Path $projectRoot -Leaf

if (-not (Get-Command tar.exe -ErrorAction SilentlyContinue)) {
    throw "未找到 tar.exe（Windows 10+ 应自带）。请检查系统环境。"
}

# 排除清单：bsdtar 模式不含 / 时匹配路径末段名，任意层级生效
# ⚠️ 裸模式只可用于「任意层级出现都一定是产物」的名字（target/node_modules/dist/build/log）。
#    'cache' 这类可能与源码包同名的必须锚定到根目录（"$folderName/cache"，含 / 即路径匹配）——
#    裸 'cache' 曾把 api/src/main/java/org/playmore/api/cache/ 源码目录整个剔除出压缩包，
#    导致源码包干净构建失败（doc/49 三轮评审 P0 根因，与 .gitignore 的 cache/ 裸模式同类事故）。
$excludes = @(
    'target'                      # 各 Maven 模块构建产物
    'runtime'                     # 运行时产物（日志/数据备份/热更输出）
    'node_modules'                # 前端依赖（h5-client / gm-admin/frontend）
    'dist'                        # 前端构建产物
    'build'                       # 根目录及 Gradle 构建产物
    'log', 'logs'                 # 各模块运行日志
    'jgroups-ping'                # JGroups FILE_PING 节点发现目录
    "$folderName/cache"           # 缓存持久化目录（仅仓库根；锚定防误伤 api/.../cache/ 源码）
    "$folderName/client/library"  # Cocos Creator 编辑器资源库缓存（打开工程自动重建）
    "$folderName/client/temp"     # Cocos Creator 编辑器临时目录（打开工程自动重建）
    'recompile-output'            # 热更重编译输出
    'tmp_*', 'tmp_verify'         # 临时文件/目录
    'tools'                       # 第三方工具二进制（OTel agent jar 等，可重新下载）
    'dumpvt.txt'                  # 临时 dump
    '*.wal'                       # WAL 运行时数据
    'dependency-reduced-pom.xml'  # Shade 插件产物
    '.codegraph'                  # CodeGraph 本地索引
    '.codebuddy'                  # CodeBuddy 本地数据
    'cursor'                      # Cursor 编辑器塞进 .git/cursor 的代码索引
    '.idea', '.vscode'            # IDE 配置
    '.jdk25'                      # 项目本地 JDK
    '$null'                       # PowerShell 重定向误产垃圾文件
)
if ($ExcludeGit) { $excludes += '.git' }

$timestamp   = Get-Date -Format 'yyyyMMdd-HHmm'
$archivePath = Join-Path $OutputDir "playmore-$timestamp.zip"

$tarArgs = [System.Collections.Generic.List[string]]::new()
$tarArgs.Add('-a'); $tarArgs.Add('-cf'); $tarArgs.Add($archivePath)
foreach ($ex in $excludes) { $tarArgs.Add("--exclude=$ex") }
$tarArgs.Add('-C'); $tarArgs.Add($parentDir); $tarArgs.Add($folderName)

Write-Host "打包 $folderName -> $archivePath" -ForegroundColor Cyan
Write-Host "排除: $($excludes -join ', ')" -ForegroundColor DarkGray

& tar.exe @tarArgs
if ($LASTEXITCODE -ne 0) { throw "tar.exe 执行失败，退出码 $LASTEXITCODE" }

$sizeMB = [math]::Round((Get-Item $archivePath).Length / 1MB, 1)
Write-Host "完成：$archivePath（$sizeMB MB）" -ForegroundColor Green
