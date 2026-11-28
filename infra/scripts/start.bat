
@echo off
setlocal EnableExtensions

cd /d "%~dp0..\.."

echo ==========================================
echo SUPPLY CHAIN - WEEK 6
echo Infrastructure startup
echo ==========================================

echo.
echo [1/5] Checking Docker availability...
docker info >nul 2>&1
if errorlevel 1 goto error

echo [2/5] Checking environment configuration...
if not exist ".env" (
    echo ERROR: .env file is missing.
    echo Configure it using .env.example.
    exit /b 1
)

echo [3/5] Validating Docker Compose...
docker compose --env-file .env -f infra\docker-compose.yml config --quiet
if errorlevel 1 goto error

echo [4/5] Starting infrastructure...
docker compose --env-file .env -f infra\docker-compose.yml up -d --wait --wait-timeout 300
if errorlevel 1 goto error

echo [5/5] Displaying service status...
docker compose --env-file .env -f infra\docker-compose.yml ps
if errorlevel 1 goto error

echo.
echo ==========================================
echo INFRASTRUCTURE STARTUP: PASS
echo ==========================================
exit /b 0

:error
echo.
echo INFRASTRUCTURE STARTUP: FAIL
exit /b 1
