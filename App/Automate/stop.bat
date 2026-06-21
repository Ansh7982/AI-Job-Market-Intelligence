@echo off
echo Stopping all services...

:: Kill Python processes
taskkill /f /im python.exe 2>nul
taskkill /f /im python3.exe 2>nul

:: Stop Docker containers
docker-compose down

echo ✓ All services stopped!
pause