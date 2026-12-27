@echo off
chcp 65001 >nul
cd /d "%~dp0"
title Steal a Zoxly - launcher
where node >nul 2>nul
if errorlevel 1 (
  echo Node.js не найден.
  echo Установи Node.js версии 20 или новее с https://nodejs.org/
  pause
  exit /b 1
)
node -e "const v=process.versions.node.split('.').map(Number); if(v[0]<20) process.exit(1)"
if errorlevel 1 (
  echo Нужен Node.js 20 или новее. Текущая версия:
  node -v
  pause
  exit /b 1
)
echo.
echo Запускаю сервер Steal a Zoxly без установки npm-пакетов.
echo Игра откроется по адресу http://localhost:3000
start "Steal a Zoxly Server" /D "%~dp0" cmd /k node server.js
timeout /t 2 /nobreak >nul
start "" "http://localhost:3000"
echo.
echo Не закрывай окно сервера, пока играешь.
echo Чтобы остановить сервер, нажми Ctrl+C в окне сервера.
timeout /t 6 >nul
exit /b 0
