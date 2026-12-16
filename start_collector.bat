@echo off
chcp 65001 >nul
cd /d "%~dp0"
powercfg /change standby-timeout-ac 0
call .venv\Scripts\activate.bat
echo Сбор данных запущен. НЕ закрывайте это окно. Остановка: Ctrl+C
python collector\collector.py
pause
