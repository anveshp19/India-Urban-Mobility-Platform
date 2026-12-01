@echo off
setlocal DisableDelayedExpansion

if not "%~1"=="" (
    echo This restricted bridge does not accept arguments.
    exit /b 64
)

set "BRIDGE_DIR=%~dp0"
set "BRIDGE_PY=%BRIDGE_DIR%databricks_readonly_preflight.py"

where py >nul 2>&1
if errorlevel 1 goto use_python
py -3 "%BRIDGE_PY%"
exit /b %ERRORLEVEL%

:use_python
where python >nul 2>&1
if errorlevel 1 goto no_python
python "%BRIDGE_PY%"
exit /b %ERRORLEVEL%

:no_python
echo Python 3 was not found. No Databricks command was run.
exit /b 9009
