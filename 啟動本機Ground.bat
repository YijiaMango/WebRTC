@echo off
cd /d "%~dp0"
echo Web Render 请改开:
echo   http://127.0.0.1:8000/ground.html?auto=1
echo TD Script 需已是 run / listen:9988
echo.
python -m http.server 8000
pause
