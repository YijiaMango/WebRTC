@echo off
cd /d "%~dp0"
where node >nul 2>&1 || (
  echo 需要 Node.js
  pause
  exit /b 1
)
if not exist node_modules\ws (
  echo npm i ws mqtt ...
  call npm i ws mqtt --no-fund --no-audit
)
node td-bridge.mjs
pause
