@echo off
cd /d "%~dp0"
call venv\Scripts\activate
set FLASK_DEBUG=1
python app.py
