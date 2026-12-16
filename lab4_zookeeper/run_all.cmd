@echo off
chcp 65001 >nul
cd /d "%~dp0"
set "PY=..\.venv\Scripts\python.exe"
if not exist "%PY%" set "PY=python"
"%PY%" -m pip install -r requirements.txt || goto failed
"%PY%" -X utf8 ensemble_check.py || goto failed
"%PY%" -X utf8 experiment.py --fencing 0 || goto failed
"%PY%" -X utf8 experiment.py --fencing 1 || goto failed
"%PY%" -X utf8 make_report.py || goto failed
echo.
echo DONE: REPORT.md
pause
exit /b 0
:failed
echo.
echo FAILED, see the message above
pause
exit /b 1
