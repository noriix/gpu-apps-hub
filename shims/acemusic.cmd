@echo off
python "%~dp0..\hub_cli.py" shim-acemusic -- %*
exit /b %errorlevel%
