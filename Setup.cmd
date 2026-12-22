@echo off
cd /d "%~dp0"
py -3.12 fetch_data.py
if errorlevel 1 goto fail
if not exist ".venv\Scripts\python.exe" py -3.12 -m venv .venv
if errorlevel 1 goto fail
".venv\Scripts\python.exe" -m pip install -r requirements.txt
if errorlevel 1 goto fail
if not exist ".prefect-env\Scripts\python.exe" py -3.12 -m venv .prefect-env
if errorlevel 1 goto fail
".venv\Scripts\python.exe" -m pip --python ".prefect-env\Scripts\python.exe" install -r prefect-requirements.txt
if errorlevel 1 goto fail
".venv\Scripts\python.exe" broker.py
if errorlevel 1 goto fail
echo Setup complete. Run Start.cmd
exit /b 0
:fail
echo Setup failed. Check the error above.
pause
exit /b 1
