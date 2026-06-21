@echo off
echo ==========================================
echo         STARTING ALL SERVICES
echo ==========================================
echo.
echo [1/6] Creating shared network...
docker compose -f network/docker-compose.yml up -d
if %errorlevel% neq 0 ( echo ERROR: Failed to create network & exit /b 1 )

echo.
echo [2/6] Cleaning up existing encryption-service...
docker compose -f encryption-service/docker-compose.yml down --remove-orphans
docker rm -f encryption-service 2>nul || echo No existing encryption-service container, skipping...

echo.
echo [3/6] Building and starting encryption-service...
set APP_ENV=prod
docker compose -f encryption-service/docker-compose.yml up -d --build
if %errorlevel% neq 0 ( echo ERROR: Failed to start encryption-service & exit /b 1 )

echo.
echo [4/6] Cleaning up existing kafka-file-transfer...
docker compose -f kafka-file-transfer/docker-compose.yml down --remove-orphans
docker rm -f kafka-demo 2>nul || echo No existing kafka-file-transfer container, skipping...

echo.
echo [5/6] Building and starting kafka-file-transfer...
docker compose -f kafka-file-transfer/docker-compose.yml up -d --build
if %errorlevel% neq 0 ( echo ERROR: Failed to start kafka-file-transfer & exit /b 1 )

echo.
echo ==========================================
echo         ALL SERVICES ARE UP!
echo ==========================================
echo.
echo [6/6] Running containers:
docker ps