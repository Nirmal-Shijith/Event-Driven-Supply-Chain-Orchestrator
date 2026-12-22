$ErrorActionPreference = "Stop"

Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host "   JAVA 21 AUTONOMOUS SUPPLY CHAIN ORCHESTRATOR - LIVE DEMO" -ForegroundColor Cyan
Write-Host "======================================================================" -ForegroundColor Cyan

if (-not $env:JAVA_HOME -and -not (Get-Command java -ErrorAction SilentlyContinue)) {
    Write-Host "[ERROR] Java 21 not found. Set JAVA_HOME or add java to PATH." -ForegroundColor Red
    pause
    exit 1
}

Write-Host "[1/3] Checking and clearing port 8080..." -ForegroundColor Yellow
Get-NetTCPConnection -LocalPort 8080 -ErrorAction SilentlyContinue | ForEach-Object {
    Stop-Process -Id $_.OwningProcess -Force -ErrorAction SilentlyContinue
}

if (Get-Command docker -ErrorAction SilentlyContinue) {
    Write-Host "[2/3] Docker detected. Booting Redpanda, Prometheus, and Grafana..." -ForegroundColor Green
    docker compose up -d | Out-Null
} else {
    Write-Host "[2/3] Running pure in-process engine (no Docker required)." -ForegroundColor Gray
}

Start-Job -ScriptBlock {
    Start-Sleep -Seconds 3
    Start-Process "http://localhost:8080"
} | Out-Null

Write-Host "[3/3] Booting 5,000 Java 21 Virtual Thread agents..." -ForegroundColor Green
Write-Host "[Web UI] Opening http://localhost:8080 in your browser..." -ForegroundColor Cyan
Write-Host "----------------------------------------------------------------------" -ForegroundColor DarkGray
Write-Host " Press Ctrl+C to stop the demonstration." -ForegroundColor White
Write-Host "----------------------------------------------------------------------" -ForegroundColor DarkGray

try {
    & "$PSScriptRoot\gradlew.bat" :orchestrator-service:runLiveDemo --no-daemon
} finally {
    Write-Host "`n[Shutdown] Cleaning up background processes..." -ForegroundColor Yellow
    & "$PSScriptRoot\gradlew.bat" --stop | Out-Null
    Get-NetTCPConnection -LocalPort 8080 -ErrorAction SilentlyContinue | ForEach-Object {
        Stop-Process -Id $_.OwningProcess -Force -ErrorAction SilentlyContinue
    }
    Write-Host "[Shutdown] Done. All resources cleanly released." -ForegroundColor Green
}
