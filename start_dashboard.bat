@echo off
chcp 65001 >nul
cd /d "%~dp0"
call .venv\Scripts\activate.bat
echo Дашборд запускается, через несколько секунд откроется браузер.
echo С другого компьютера в той же сети откройте адрес Network URL из строк ниже.
echo НЕ закрывайте это окно. Остановка: Ctrl+C
start "" cmd /c "timeout /t 6 >nul & start http://localhost:8501"
python -m streamlit run dashboard\app.py
pause
