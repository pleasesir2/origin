# 一键停止本地中间件：etcd / Redis / MongoDB / MySQL / Jaeger（可选）
# 用法：powershell -File scripts/middleware-stop.ps1
$ErrorActionPreference = 'Continue'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

$RepoRoot = Split-Path -Parent $PSScriptRoot
$MwRoot = Join-Path $RepoRoot 'runtime\middleware'
$PidDir = Join-Path $MwRoot 'pids'

if (Test-Path $PidDir) {
    Get-ChildItem $PidDir -Filter '*.pid' | ForEach-Object {
        $name = $_.BaseName
        $raw = (Get-Content $_.FullName | Select-Object -First 1)
        if ($raw) {
            $processId = 0
            [void][int]::TryParse($raw.Trim(), [ref]$processId)
            if ($processId -gt 0) {
                try {
                    Stop-Process -Id $processId -Force -ErrorAction Stop
                    Write-Host "已停止 $name pid=$processId"
                } catch {
                    Write-Host "$name pid=$processId 已退出"
                }
            }
        }
        Remove-Item $_.FullName -Force -ErrorAction SilentlyContinue
    }
}

$left = Get-Process etcd, redis-server, mongod, mysqld, jaeger-all-in-one -ErrorAction SilentlyContinue |
    Where-Object { $_.Path -and $_.Path.StartsWith($MwRoot, [System.StringComparison]::OrdinalIgnoreCase) }
if ($left) {
    $left | ForEach-Object {
        Write-Host "清理残留 $($_.ProcessName) pid=$($_.Id)"
        Stop-Process -Id $_.Id -Force -ErrorAction SilentlyContinue
    }
}

Write-Host '中间件已全部停止'
