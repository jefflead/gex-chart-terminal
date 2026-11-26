@echo off
setlocal

cd /d %~dp0

if not "%PORT%"=="" (
  echo PORT=%PORT%
) else (
  set PORT=8012
)

python main.py

endlocal
