
@echo off
setlocal EnableExtensions

cd /d "%~dp0..\.."

echo ==========================================
echo SUPPLY CHAIN - WEEK 6
echo Graceful infrastructure shutdown
echo ==========================================

echo Stopping services with a 60-second grace period...

docker compose --env-file .env -f infra\docker-compose.yml stop --timeout 60

if errorlevel 1 (
    echo INFRASTRUCTURE SHUTDOWN: FAIL
    exit /b 1
)

docker compose --env-file .env -f infra\docker-compose.yml ps -a

if errorlevel 1 exit /b 1

echo.
echo INFRASTRUCTURE SHUTDOWN: PASS
echo Containers stopped.
echo Persistent volumes preserved.
echo Verify container exit codes.

exit /b 0
