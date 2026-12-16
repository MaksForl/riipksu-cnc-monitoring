@echo off
chcp 65001 >nul
cd /d "%~dp0"
if exist notify_on.flag del notify_on.flag
echo Уведомления ВЫКЛЮЧЕНЫ. События по-прежнему пишутся в базу.
pause
