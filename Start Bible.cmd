@echo off
setlocal
cd /d "%~dp0" || exit /b 1
set "PYTHONUTF8=1"
set "BIBLE_BACKEND=sqlite"
set "HF_HOME=%CD%\data\hf"
set "HF_HUB_OFFLINE=1"
set "HF_HUB_DISABLE_TELEMETRY=1"
set "STREAMLIT_BROWSER_GATHER_USAGE_STATS=false"
set "OPENBLAS_NUM_THREADS=1"
if not exist "bible.db" (
  echo The local Bible database is missing. No files were changed.
  pause
  exit /b 1
)
echo Open http://127.0.0.1:8501 in your browser. Press Ctrl+C to stop the server.
set "PYTHON=python"
if exist "%~dp0..\.venv\Scripts\python.exe" set "PYTHON=%~dp0..\.venv\Scripts\python.exe"
if exist "%~dp0.venv\Scripts\python.exe" set "PYTHON=%~dp0.venv\Scripts\python.exe"
"%PYTHON%" -m streamlit run app.py --server.address=127.0.0.1 --server.port=8501 --server.headless=true --server.fileWatcherType=none --browser.serverAddress=127.0.0.1
if errorlevel 1 pause
