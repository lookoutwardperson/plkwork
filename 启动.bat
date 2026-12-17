@echo off
title 局域网互传 - 开发服务
cd /d "%~dp0"

where node >nul 2>nul
if errorlevel 1 goto nonode

node -e "require('http').get('http://127.0.0.1:53317/api/rooms',function(r){process.exit(r.statusCode===200?1:0)}).on('error',function(){process.exit(0)})"
if errorlevel 1 goto running

echo.
echo   正在启动服务，会弹出一个黑窗口，那个别关...
echo.
start "互传服务 - 别关" node server.js
timeout /t 2 >nul
start "" "http://127.0.0.1:53317"
timeout /t 2 >nul
exit /b

:running
echo.
echo   服务已经在跑了，直接打开页面。
echo.
start "" "http://127.0.0.1:53317"
timeout /t 1 >nul
exit /b

:nonode
echo.
echo   这台电脑没装 Node.js，服务起不来。
echo.
echo   去 https://nodejs.org/zh-cn 下 LTS 版，
echo   一路下一步装完，再回来双击这个 bat。
echo.
pause
exit /b
