# 一键启动本地中间件：etcd / Redis / MongoDB / MySQL / Jaeger（可选）
# 用法：powershell -File scripts/middleware-start.ps1
#
# 容错语义（修复于 2026-08，此前目录/二进制缺失直接 throw）：
#   端口已监听            → 跳过（外部服务/系统服务/上次启动均可，本脚本不重复拉起）
#   二进制或配置缺失      → 警告并跳过该项，不阻塞其他中间件（适合复用外部中间件的机器）
#   本次由脚本拉起        → 等待端口就绪，超时视为真故障抛错
#
# 二进制布局（可选：不部署则脚本跳过启动，依赖外部服务；路径均为仓库相对目录）：
#   runtime/middleware/
#   ├── etcd/etcd-v3.5.17-windows-amd64/etcd.exe
#   ├── redis/redis-server.exe
#   ├── mongodb/mongodb-win32-x86_64-windows-7.0.14/bin/mongod.exe
#   ├── mysql/mysql-8.4.9-winx64/bin/mysqld.exe
#   ├── mysql.ini
#   └── jaeger/jaeger-1.57.0-windows-amd64/jaeger-all-in-one.exe
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

$RepoRoot = Split-Path -Parent $PSScriptRoot
$MwRoot   = Join-Path $RepoRoot 'runtime\middleware'
$DataDir  = Join-Path $MwRoot 'data'
$LogDir   = Join-Path $MwRoot 'logs'
$PidDir   = Join-Path $MwRoot 'pids'

# 目录自动创建（不再要求预存在）
foreach ($d in $MwRoot, $DataDir, $LogDir, $PidDir) {
    New-Item -ItemType Directory -Force -Path $d | Out-Null
}

# 监听 IP：优先读取 middleware-set-ip.ps1 写入的 host.ip；缺省 127.0.0.1
$hostIpFile = Join-Path $MwRoot 'host.ip'
$BindIp = '127.0.0.1'
if (Test-Path $hostIpFile) {
    $raw = (Get-Content $hostIpFile -TotalCount 1)
    if ($raw) { $BindIp = $raw.Trim() }
}

$etcd     = Join-Path $MwRoot 'etcd\etcd-v3.5.17-windows-amd64\etcd.exe'
$redis    = Join-Path $MwRoot 'redis\redis-server.exe'
$mongod   = Join-Path $MwRoot 'mongodb\mongodb-win32-x86_64-windows-7.0.14\bin\mongod.exe'
$mysqld   = Join-Path $MwRoot 'mysql\mysql-8.4.9-winx64\bin\mysqld.exe'
$mysqlIni = Join-Path $MwRoot 'mysql.ini'
$jaeger   = Join-Path $MwRoot 'jaeger\jaeger-1.57.0-windows-amd64\jaeger-all-in-one.exe'

Write-Host "中间件根目录: $MwRoot"
Write-Host "监听/绑定 IP: $BindIp"

function Save-Pid {
    param($Name, $Proc)
    if ($Proc -and $Proc.Id) {
        "$($Proc.Id)" | Set-Content -Encoding ascii (Join-Path $PidDir "$Name.pid")
    }
}

function Test-Listen {
    param($Ip, $Port)
    try {
        $c = New-Object Net.Sockets.TcpClient
        try {
            $iar = $c.BeginConnect($Ip, $Port, $null, $null)
            if ($iar.AsyncWaitHandle.WaitOne(500)) {
                $c.EndConnect($iar) | Out-Null
                return $true
            }
            return $false
        } finally { $c.Close() }
    } catch { return $false }
}

function Start-Logged {
    param($Name, $Exe, $ExeArgs)
    if (-not (Test-Path $Exe)) { throw "找不到 ${Name} 可执行文件: $Exe" }
    $log = Join-Path $LogDir "$Name.out.log"
    $err = Join-Path $LogDir "$Name.err.log"
    $p = Start-Process -FilePath $Exe -ArgumentList $ExeArgs -WindowStyle Hidden `
        -RedirectStandardOutput $log -RedirectStandardError $err -PassThru
    Write-Host "已拉起 $Name pid=$($p.Id)（日志: $LogDir）"
    return $p
}

function Wait-Port {
    param($Name, $Port, $TimeoutSec)
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        if (Test-Listen $BindIp $Port) {
            Write-Host "  $Name 就绪 (:$Port)"
            return
        }
        Start-Sleep -Milliseconds 300
    }
    throw "$Name 在 ${TimeoutSec}s 内未就绪 (:$Port)，请检查 $LogDir 下的日志"
}

# ---- 汇总状态 ----
$ready   = [System.Collections.Generic.List[string]]::new()   # 已就绪（含外部已在跑）
$started = [System.Collections.Generic.List[object]]::new()   # 本次拉起，待等待端口
$skipped = [System.Collections.Generic.List[string]]::new()   # 二进制/配置缺失，跳过

# ============ etcd ============
if (Test-Listen $BindIp 2379) {
    Write-Host 'etcd 已在运行（外部服务或上次启动），跳过'
    $ready.Add('etcd:2379')
} elseif (-not (Test-Path $etcd)) {
    $skipped.Add('etcd（二进制缺失: runtime\middleware\etcd\etcd-v3.5.17-windows-amd64\etcd.exe）')
} else {
    # 注意：PowerShell 变量名不区分大小写，此处不可命名为 $dataDir，
    # 否则会覆盖顶部的 $DataDir（data 根目录），殃及后续 Redis/MongoDB/MySQL 的路径拼接
    $etcdDataDir = Join-Path $DataDir 'etcd'
    New-Item -ItemType Directory -Force -Path $etcdDataDir | Out-Null
    $p = Start-Logged 'etcd' $etcd @(
        "--name=default", "--data-dir=$etcdDataDir",
        "--listen-client-urls=http://${BindIp}:2379", "--advertise-client-urls=http://${BindIp}:2379",
        "--listen-peer-urls=http://${BindIp}:2380", "--initial-cluster=default=http://${BindIp}:2380",
        "--initial-advertise-peer-urls=http://${BindIp}:2380"
    )
    Save-Pid 'etcd' $p
    $started.Add([pscustomobject]@{ Name = 'etcd'; Port = 2379; Timeout = 30 })
    $ready.Add('etcd:2379')
}

# ============ Redis ============
if (Test-Listen $BindIp 6379) {
    Write-Host 'Redis 已在运行（外部服务或上次启动），跳过'
    $ready.Add('redis:6379')
} elseif (-not (Test-Path $redis)) {
    $skipped.Add('redis（二进制缺失: runtime\middleware\redis\redis-server.exe）')
} else {
    # Windows 版 redis-server 不会自动创建 --dir 目录，须先建好
    New-Item -ItemType Directory -Force -Path (Join-Path $DataDir 'redis') | Out-Null
    $p = Start-Logged 'redis' $redis @("--bind $BindIp", '--port 6379', '--dir', (Join-Path $DataDir 'redis'))
    Save-Pid 'redis' $p
    $started.Add([pscustomobject]@{ Name = 'redis'; Port = 6379; Timeout = 30 })
    $ready.Add('redis:6379')
}

# ============ MongoDB ============
if (Test-Listen $BindIp 27017) {
    Write-Host 'MongoDB 已在运行（外部服务或上次启动），跳过'
    $ready.Add('mongodb:27017')
} elseif (-not (Test-Path $mongod)) {
    $skipped.Add('mongodb（二进制缺失: runtime\middleware\mongodb\mongodb-win32-x86_64-windows-7.0.14\bin\mongod.exe）')
} else {
    $mongoData = Join-Path $DataDir 'mongodb'
    New-Item -ItemType Directory -Force -Path $mongoData | Out-Null
    $p = Start-Logged 'mongodb' $mongod @(
        "--bind_ip $BindIp", '--port 27017', "--dbpath $mongoData", '--quiet',
        "--logpath $(Join-Path $LogDir 'mongod.log')"
    )
    Save-Pid 'mongodb' $p
    $started.Add([pscustomobject]@{ Name = 'mongodb'; Port = 27017; Timeout = 90 })
    $ready.Add('mongodb:27017')
}

# ============ MySQL ============
if (Test-Listen $BindIp 3306) {
    Write-Host 'MySQL 已在运行（外部服务或上次启动），跳过'
    $ready.Add('mysql:3306')
} elseif (-not (Test-Path $mysqld)) {
    $skipped.Add('mysql（二进制缺失: runtime\middleware\mysql\mysql-8.4.9-winx64\bin\mysqld.exe）')
} elseif (-not (Test-Path $mysqlIni)) {
    $skipped.Add('mysql（配置缺失: runtime\middleware\mysql.ini）')
} else {
    # mysql.ini 的 bind-address 与当前监听 IP 对齐（幂等）
    $iniText = Get-Content $mysqlIni -Raw
    if ($iniText -notmatch "bind-address\s*=\s*$([regex]::Escape($BindIp))") {
        $iniText = $iniText -replace 'bind-address\s*=\s*\S+', "bind-address=$BindIp"
        Set-Content -Encoding ascii -Path $mysqlIni -Value $iniText
        Write-Host "mysql.ini bind-address 已更新为 $BindIp"
    }
    $mysqlSysDir = Join-Path $DataDir 'mysql'
    if (-not (Test-Path (Join-Path $mysqlSysDir 'mysql'))) {
        Write-Host '首次启动：初始化 MySQL 数据目录（--initialize-insecure，root 无密码）...'
        & $mysqld "--defaults-file=$mysqlIni" --initialize-insecure
        if ($LASTEXITCODE -ne 0) { throw "mysqld --initialize-insecure 失败，退出码 $LASTEXITCODE" }
    }
    $p = Start-Logged 'mysql' $mysqld @("--defaults-file=$mysqlIni")
    Save-Pid 'mysql' $p
    $started.Add([pscustomobject]@{ Name = 'mysql'; Port = 3306; Timeout = 90 })
    $ready.Add('mysql:3306')
}

# ============ Jaeger（可选，分布式追踪后端） ============
# OTLP receiver（4317 gRPC / 4318 HTTP/protobuf）+ UI（16686）。二进制缺失仅警告跳过。
# 内存存储：重启丢历史 trace（开发测试够用）。
# 服务侧 OTel Java Agent 端点对应关系：
#   HTTP/protobuf（Agent 2.x 默认协议）→ http://127.0.0.1:4318，默认 endpoint 即 localhost:4318，无需配置
#   gRPC → http://127.0.0.1:4317，需另设 OTEL_EXPORTER_OTLP_PROTOCOL=grpc
if ((Test-Listen $BindIp 4318) -or (Test-Listen $BindIp 16686)) {
    Write-Host 'Jaeger 已在运行（外部服务或上次启动），跳过'
    $ready.Add('jaeger:4317/4318/16686')
} elseif (-not (Test-Path $jaeger)) {
    $skipped.Add('jaeger（二进制缺失: runtime\middleware\jaeger\jaeger-1.57.0-windows-amd64\jaeger-all-in-one.exe，下载 https://github.com/jaegertracing/jaeger/releases）')
} else {
    # OTLP 端口 flag 是 --collector.otlp.*.host-port（非 --collector.grpc-server.host-port，后者是 14250 自有协议）；
    # UI 端口 flag 是 --query.http-server.host-port（--http-server.host-port 是 agent 的 sampling 口 5778，别用错）
    $p = Start-Logged 'jaeger' $jaeger @(
        "--collector.otlp.grpc.host-port=${BindIp}:4317",
        "--collector.otlp.http.host-port=${BindIp}:4318",
        "--query.http-server.host-port=${BindIp}:16686"
    )
    Save-Pid 'jaeger' $p
    $started.Add([pscustomobject]@{ Name = 'jaeger'; Port = 4318; Timeout = 30 })
    $ready.Add('jaeger:4317/4318/16686')
}

# ---- 等待本次拉起的服务就绪（已在跑的已通过 Test-Listen 验证，无需等待） ----
if ($started.Count -gt 0) {
    Write-Host ''
    Write-Host '等待本次启动的服务就绪...'
    foreach ($s in $started) {
        Wait-Port $s.Name $s.Port $s.Timeout
    }
}

# ---- 汇总 ----
Write-Host ''
if ($ready.Count -gt 0) {
    Write-Host "已就绪: $($ready -join ', ')" -ForegroundColor Green
}
if ($skipped.Count -gt 0) {
    Write-Warning '以下中间件未启动（若本机已有外部服务在跑且端口在监听，可忽略）：'
    $skipped | ForEach-Object { Write-Host "  - $_" -ForegroundColor Yellow }
}
if ($ready.Count -eq 0) {
    throw '没有任何中间件可用：端口均未监听且二进制缺失，请先部署 runtime\middleware 或启动外部服务'
}
