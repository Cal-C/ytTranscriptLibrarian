@echo off
rem Builds dist\TranscriptLibrarian.exe: one file, nothing else to install.
python -m venv .venv
.venv\Scripts\python -m pip install -q -r requirements.txt pyinstaller
.venv\Scripts\python -m PyInstaller --onefile --name TranscriptLibrarian --add-data "templates;templates" --collect-all yt_dlp app.py
