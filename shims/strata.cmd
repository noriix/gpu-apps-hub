@echo off
python "%~dp0..\hub_cli.py" shim-strata -- %*
exit /b %errorlevel%
