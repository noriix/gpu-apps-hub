@echo off
python "%~dp0..\hub_cli.py" shim-comfyui -- %*
exit /b %errorlevel%
