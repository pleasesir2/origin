@echo off
rem Pack playmore source tree into playmore-yyyyMMdd-HHmm.zip (next to project root).
rem Usage: pack.bat [-OutputDir D:\backup] [-ExcludeGit]
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0pack.ps1" %*
pause
