
@echo off
setlocal EnableExtensions
cd /d "%~dp0..\.."

echo ==========================================
echo SUPPLY CHAIN - WEEK 6
echo Infrastructure setup
echo ==========================================

echo.
echo [1/6] Checking Docker availability...

docker info >nul 2>&1
if errorlevel 1 goto error

docker compose version
if errorlevel 1 goto error

echo.
echo [2/6] Checking environment configuration...

if not exist ".env.example" (
    echo ERROR: .env.example is missing.
    goto error
)

if not exist ".env" (
    copy ".env.example" ".env" >nul
    if errorlevel 1 goto error
    echo .env created successfully.
    echo Configure your PostgreSQL credentials in .env.
    echo Then run setup.bat again.
    exit /b 2
)

findstr /L /X /C:"POSTGRES_PASSWORD=change_me_before_running" ".env" >nul
if not errorlevel 1 (
    echo ERROR: Replace the default PostgreSQL password.
    exit /b 2
)

echo Existing .env preserved.

echo.
echo [3/6] Validating Docker Compose...

docker compose --env-file .env -f infra\docker-compose.yml config --quiet
if errorlevel 1 goto error

echo.
echo [4/6] Checking custom Spark image...

docker image inspect supply-chain-spark:3.5 >nul 2>&1

if errorlevel 1 (
    echo Building custom Spark image...

    docker build -t supply-chain-spark:3.5 infra\spark

    if errorlevel 1 goto error
) else (
    echo Custom Spark image already available.
    echo Skipping unnecessary rebuild.
)

echo.
echo [5/6] Starting infrastructure...

call infra\scripts\start.bat
if errorlevel 1 goto error

echo.
echo [6/6] Checking service status...

docker compose --env-file .env -f infra\docker-compose.yml ps
if errorlevel 1 goto error

echo.
echo ==========================================
echo INFRASTRUCTURE SETUP: PASS
echo ==========================================
echo Existing persistent volumes preserved.
echo Infrastructure ready for validation.

exit /b 0

:error
echo.
echo ==========================================
echo INFRASTRUCTURE SETUP: FAIL
echo ==========================================

exit /b 1
