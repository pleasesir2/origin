# One-click update all middleware connection IPs (etcd / Redis / MongoDB / MySQL / Jaeger)
# Does not modify gRPC host, allowed-cidrs, or anti-leak domain names.
# Usage:
#   powershell -File scripts/middleware-set-ip.ps1 192.168.0.100
param(
    [Parameter(Position = 0)]
    [string]$Ip
)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

if ([string]::IsNullOrWhiteSpace($Ip)) {
    $Ip = Read-Host 'Enter middleware IP (e.g., 127.0.0.1)'
}
$Ip = $Ip.Trim()
if ($Ip -notmatch '^(?:\d{1,3}\.){3}\d{1,3}$') {
    throw "Invalid IPv4 address: $Ip"
}
$Ip.Split('.') | ForEach-Object {
    $n = [int]$_
    if ($n -lt 0 -or $n -gt 255) { throw "Invalid IPv4 address: $Ip" }
}

$RepoRoot = Split-Path -Parent $PSScriptRoot
$MwRoot = Join-Path $RepoRoot 'runtime\middleware'
$v4 = '(?:\d{1,3}\.){3}\d{1,3}'

function Update-TextFile([string]$rel, [scriptblock]$mutator) {
    $path = Join-Path $RepoRoot $rel
    if (-not (Test-Path $path)) {
        Write-Host "Skip (not exists) $rel"
        return
    }
    $orig = Get-Content $path -Raw -Encoding UTF8
    $next = & $mutator $orig
    if ($next -eq $orig) {
        Write-Host "No change $rel"
        return
    }
    $utf8NoBom = New-Object System.Text.UTF8Encoding $false
    [System.IO.File]::WriteAllText($path, $next, $utf8NoBom)
    Write-Host "Updated $rel"
}

function Update-MiddlewareClient([string]$text) {
    $t = $text
    $q = '"'
    $t = [regex]::Replace($t, "mongodb://$v4(:\d+)", { param($m) 'mongodb://' + $Ip + $m.Groups[1].Value })
    $t = [regex]::Replace($t, "redis://$v4(:\d+)", { param($m) 'redis://' + $Ip + $m.Groups[1].Value })
    $exp = "(exporter-endpoint\s*=\s*${q}http://)$v4(:\d+${q})"
    $t = [regex]::Replace($t, $exp, { param($m) $m.Groups[1].Value + $Ip + $m.Groups[2].Value })
    $ep = "(endpoints\s*=\s*${q}http://)$v4(:\d+${q})"
    $t = [regex]::Replace($t, $ep, { param($m) $m.Groups[1].Value + $Ip + $m.Groups[2].Value })
    $t = [regex]::Replace($t, "(jdbc:mysql://)$v4(:\d+)", { param($m) $m.Groups[1].Value + $Ip + $m.Groups[2].Value })
    # OTel SDK 导出端点（otel-sdk-config.properties）
    $t = [regex]::Replace($t, "(OTEL_EXPORTER_OTLP_ENDPOINT=http://)$v4(:\d+)", { param($m) $m.Groups[1].Value + $Ip + $m.Groups[2].Value })
    $t = [regex]::Replace($t, '(?m)^(\s+host:\s*)(?:\d{1,3}\.){3}\d{1,3}', { param($m) $m.Groups[1].Value + $Ip })
    # 账号服服务器列表种子：default-server.host（客户端直连网关地址，HOCON 带引号格式）；
    # 仅匹配 default-server 块内，不动 transport.conf 的 gRPC host
    $ds = '(default-server\s*\{[^}]*?host\s*=\s*")(?:\d{1,3}\.){3}\d{1,3}(")'
    $t = [regex]::Replace($t, $ds, { param($m) $m.Groups[1].Value + $Ip + $m.Groups[2].Value })
    return $t
}

$relFiles = @(
    'gateway\src\main\resources\application.conf',
    'gateway\src\main\resources\transport.conf',
    'gateway\target\classes\application.conf',
    'gateway\target\classes\transport.conf',
    'account\src\main\resources\application.conf',
    'account\src\main\resources\transport.conf',
    'account\target\classes\application.conf',
    'account\target\classes\transport.conf',
    'game\src\main\resources\application.conf',
    'game\src\main\resources\transport.conf',
    'game\target\classes\application.conf',
    'game\target\classes\transport.conf',
    'chat\src\main\resources\application.conf',
    'chat\src\main\resources\application-dev.conf',
    'chat\src\main\resources\transport.conf',
    'chat\target\classes\application.conf',
    'chat\target\classes\application-dev.conf',
    'chat\target\classes\transport.conf',
    'game\src\main\resources\otel-sdk-config.properties',
    'game\target\classes\otel-sdk-config.properties',
    'gateway\src\main\resources\otel-sdk-config.properties',
    'gateway\target\classes\otel-sdk-config.properties',
    'account\src\main\resources\otel-sdk-config.properties',
    'account\target\classes\otel-sdk-config.properties',
    'chat\src\main\resources\otel-sdk-config.properties',
    'chat\target\classes\otel-sdk-config.properties',
    'gm-admin\backend\ruoyi-admin\src\main\resources\application.yml',
    'gm-admin\backend\ruoyi-admin\src\main\resources\application-druid.yml'
)

foreach ($rel in $relFiles) {
    Update-TextFile $rel { param($t) Update-MiddlewareClient $t }
}

New-Item -ItemType Directory -Force -Path $MwRoot | Out-Null
Set-Content -Path (Join-Path $MwRoot 'host.ip') -Value $Ip -Encoding ascii
Write-Host "Written $($MwRoot)\host.ip = $Ip"

$mysqlIni = Join-Path $MwRoot 'mysql.ini'
if (Test-Path $mysqlIni) {
    $bind = if ($Ip -eq '127.0.0.1') { '127.0.0.1' } else { '0.0.0.0' }
    Update-TextFile 'runtime\middleware\mysql.ini' {
        param($t)
        [regex]::Replace($t, '(?m)^(bind-address\s*=\s*)[^\r\n]+', { param($m) $m.Groups[1].Value + $bind })
    }
}

Write-Host ""
Write-Host "Middleware connection IP has been updated to $Ip"
Write-Host "Please run scripts\middleware-stop.bat first, then run scripts\middleware-start.bat to apply listening address."
Write-Host "If game processes are already started, they need to be restarted to connect to the new address."
