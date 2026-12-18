@echo off
setlocal EnableExtensions
chcp 65001 >nul
cd /d "%~dp0"
title GEX Chart Terminal - Stop

rem Port: external PORT > PORT in .env > 8012 (same as start_windows.bat)
set "ENV_PORT="
if exist ".env" (
  for /f "usebackq tokens=1,* delims==" %%A in (".env") do (
    if /i "%%A"=="PORT" set "ENV_PORT=%%B"
  )
)
if defined ENV_PORT set "ENV_PORT=%ENV_PORT:"=%"
if not defined PORT if defined ENV_PORT set "PORT=%ENV_PORT%"
if not defined PORT set "PORT=8012"

echo ================================================
echo   GEX Chart Terminal - Stop
echo   Port : %PORT%
echo ================================================
echo.

rem 1) Kill whatever is LISTENING on PORT (precise, by PID)
for /f "tokens=5" %%P in ('netstat -ano ^| findstr /r /c:":%PORT% .*LISTENING"') do (
  echo [STOP] killing listener PID %%P
  taskkill /F /PID %%P >nul 2>&1
)

rem 2) Kill stray main.py python processes (e.g. stuck during shutdown,
rem    where the listening socket is already closed but the process hangs)
for /f %%P in ('powershell -NoProfile -Command "Get-CimInstance Win32_Process ^| Where-Object { $_.Name -eq 'python.exe' -and $_.CommandLine -match 'main\.py' } ^| ForEach-Object { $_.ProcessId }" 2^>nul') do (
  echo [STOP] killing stray main.py PID %%P
  taskkill /F /PID %%P >nul 2>&1
)

echo.
echo [DONE] cleanup finished.
echo.
timeout /t 3 >nul
endlocal
