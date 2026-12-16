@echo off
chcp 65001 >nul
cd /d "%~dp0"
set PY=python
where python >nul 2>nul || set PY=py
echo [1/4] Создаю окружение Python (.venv)...
if not exist .venv\Scripts\python.exe %PY% -m venv .venv || goto :err
call .venv\Scripts\activate.bat
echo [2/4] Устанавливаю пакеты (1-3 минуты)...
python -m pip install --upgrade pip
pip install -r requirements.txt || goto :err
echo [3/4] Создаю базу данных и таблицы...
python db\init_db.py || goto :err
echo [4/4] Отправляю тестовое письмо...
python collector\notifier.py
echo.
echo ГОТОВО. Теперь запустите start_collector.bat
pause
exit /b 0
:err
echo.
echo ОШИБКА. Сделайте снимок этого окна и пришлите.
pause
exit /b 1
