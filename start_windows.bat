@echo off
setlocal EnableExtensions
chcp 65001 >nul
cd /d "%~dp0"
title GEX Chart Terminal

rem 1) Prefer the project virtualenv over whatever "python" is on PATH
set "PY=%~dp0.venv\Scripts\python.exe"
if not exist "%PY%" set "PY=python"

rem 2) Port: external PORT > PORT in .env > 8012
set "ENV_PORT="
if exist ".env" (
  for /f "usebackq tokens=1,* delims==" %%A in (".env") do (
    if /i "%%A"=="PORT" set "ENV_PORT=%%B"
  )
)
if defined ENV_PORT set "ENV_PORT=%ENV_PORT:"=%"
if not defined PORT if defined ENV_PORT set "PORT=%ENV_PORT%"
if not defined PORT set "PORT=8012"

rem 2.1) Logging: quiet by default. Override by setting these before running, e.g.
rem        set LOG_LEVEL=INFO && set ACCESS_LOG=1 && start_windows.bat
rem      LOG_LEVEL  : CRITICAL/ERROR/WARNING/INFO/DEBUG (default WARNING)
rem      ACCESS_LOG : 1 = print one line per HTTP/WS request (default 0 = off)
if not defined LOG_LEVEL set "LOG_LEVEL=WARNING"
if not defined ACCESS_LOG set "ACCESS_LOG=0"

echo ================================================
echo   GEX Chart Terminal
echo   Python    : %PY%
echo   Port      : %PORT%
echo   URL       : http://localhost:%PORT%/
echo   Log level : %LOG_LEVEL%
echo   Access log: %ACCESS_LOG%
echo ================================================
echo.

rem 3) Fail fast when the port is already taken by an old instance
netstat -ano | findstr /r /c:":%PORT% .*LISTENING" >nul
if not errorlevel 1 (
  echo [ERROR] Port %PORT% is already in use. An old instance is probably still running:
  netstat -ano | findstr /r /c:":%PORT% .*LISTENING"
  echo.
  echo         Stop it with:  taskkill /F /PID ^<pid^>
  echo.
  pause
  exit /b 1
)

rem 4) Start the server; keep the window open on failure
"%PY%" main.py
set "EXIT_CODE=%ERRORLEVEL%"

if not "%EXIT_CODE%"=="0" (
  echo.
  echo [ERROR] Server exited with code %EXIT_CODE%. See the log above.
  pause
)

endlocal & exit /b %EXIT_CODE%
