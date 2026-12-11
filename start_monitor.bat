@echo off

where node >nul 2>&1
if %errorlevel% neq 0 (
    echo [ОШИБКА] Node.js не найден в системе! Установите Node.js с nodejs.org или добавьте его в PATH.
    pause
    exit /b 1
)

if not exist node_modules (
    echo [Monitor] Установка зависимостей (pg)
    call npm install
)

echo [Monitor] Запуск сборщика метрик и веб-интерфейса (http://localhost:8095)
node server.js
echo.
echo [Monitor] Процесс завершился с кодом %errorlevel%
pause
