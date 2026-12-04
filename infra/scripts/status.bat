
@echo off
setlocal EnableExtensions

cd /d "%~dp0..\.."

echo ==========================================
echo SUPPLY CHAIN - WEEK 6
echo Infrastructure status
echo ==========================================

echo.
echo [1/3] Docker Compose services
docker compose --env-file .env -f infra\docker-compose.yml ps -a
if errorlevel 1 goto error

echo.
echo [2/3] Resource consumption

for /f "delims=" %%I in ('docker compose --env-file .env -f infra\docker-compose.yml ps -q') do (
    docker stats --no-stream %%I
    if errorlevel 1 goto error
)

echo.
echo [3/3] Docker disk usage
docker system df
if errorlevel 1 goto error

echo.
echo STATUS COLLECTION: PASS
exit /b 0

:error
echo STATUS COLLECTION: FAIL
exit /b 1
