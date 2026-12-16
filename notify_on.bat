@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo on> notify_on.flag
echo Уведомления ВКЛЮЧЕНЫ: раз в 10 минут приходит одно письмо со списком событий.
pause
