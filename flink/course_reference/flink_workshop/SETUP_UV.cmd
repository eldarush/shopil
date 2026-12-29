@echo off
setlocal
cd /d "%~dp0"
where uv >nul 2>nul
if errorlevel 1 (
  echo UV was not found. Install UV from https://docs.astral.sh/uv/getting-started/installation/
  echo Then reopen the terminal and run SETUP_UV.cmd again.
  pause
  exit /b 1
)
uv python install 3.13.12
if errorlevel 1 goto failed
uv sync --locked
if errorlevel 1 goto failed
uv run --locked python -m ipykernel install --user --name flink-workshop-313 --display-name "Flink workshop - Python 3.13.12"
if errorlevel 1 goto failed
if not exist cloud.env (
  copy /Y cloud.env.example cloud.env >nul
)
echo.
echo Setup completed. Open this folder in Cursor.
echo Select kernel: Flink workshop - Python 3.13.12
echo Start with 01_Flink_Docker_HE.ipynb or 02_Flink_Confluent_Cloud_HE.ipynb.
echo Cloud settings are local in cloud.env. Existing settings are preserved.
pause
exit /b 0
:failed
echo.
echo Setup failed. Read the error above before continuing.
pause
exit /b 1
