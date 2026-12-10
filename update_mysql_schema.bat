@echo off
setlocal
call "%~dp0setup_mysql_server.bat" --schema-only
exit /b %errorlevel%
