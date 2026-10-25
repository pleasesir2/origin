@echo off
chcp 65001 >nul
cd /d "%~dp0.."
if "%~1"=="" (
  powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0middleware-set-ip.ps1"
) else (
  powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0middleware-set-ip.ps1" -Ip "%~1"
)
if errorlevel 1 echo 修改失败。
pause
