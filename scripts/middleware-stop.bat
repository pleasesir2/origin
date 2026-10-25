@echo off
chcp 65001 >nul
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0middleware-stop.ps1"
if errorlevel 1 echo 停止失败。
pause
