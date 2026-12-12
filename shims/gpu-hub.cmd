@echo off
python "%~dp0..\hub_cli.py" %*
exit /b %errorlevel%
