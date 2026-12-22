@echo off
setlocal enabledelayedexpansion
title Supply Chain Orchestrator - Live Demonstration

echo ======================================================================
echo    JAVA 21 AUTONOMOUS SUPPLY CHAIN ORCHESTRATOR - LIVE DEMO
echo ======================================================================

if not defined JAVA_HOME (
    where java >nul 2>&1
    if errorlevel 1 (
        echo [ERROR] Java 21 not found. Set JAVA_HOME or add java to PATH.
        pause
        exit /b 1
    )
)

echo [1/3] Checking and clearing port 8080...
for /f "tokens=5" %%a in ('netstat -aon ^| findstr :8080 ^| findstr LISTENING') do (
    taskkill /F /PID %%a >nul 2>&1
)

where docker >nul 2>&1
if %errorlevel% equ 0 (
    echo [2/3] Docker detected. Booting Redpanda, Prometheus, and Grafana...
    docker compose up -d >nul 2>&1
) else (
    echo [2/3] Running pure in-process engine (no Docker required).
)

start "" cmd /c "timeout /t 3 /nobreak >nul & start http://localhost:8080"

echo [3/3] Booting 5,000 Java 21 Virtual Thread agents...
echo [Web UI] Opening http://localhost:8080 in your browser...
echo ----------------------------------------------------------------------
echo  Press Ctrl+C to stop the demonstration.
echo ----------------------------------------------------------------------

call "%~dp0gradlew.bat" :orchestrator-service:runLiveDemo --no-daemon

echo.
echo [Shutdown] Cleaning up background processes...
call "%~dp0gradlew.bat" --stop >nul 2>&1
for /f "tokens=5" %%a in ('netstat -aon ^| findstr :8080 ^| findstr LISTENING') do (
    taskkill /F /PID %%a >nul 2>&1
)
echo [Shutdown] Done. All resources cleanly released.
