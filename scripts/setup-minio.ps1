# MinIO Setup Script for Windows
# This script helps set up MinIO for the Vihi Chat App

Write-Host "========================================" -ForegroundColor Cyan
Write-Host "MinIO Setup for Vihi Chat App" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan
Write-Host ""

# Check if Docker is running
$dockerRunning = $false
try {
    $dockerInfo = docker info 2>$null
    if ($LASTEXITCODE -eq 0) {
        $dockerRunning = $true
        Write-Host "[OK] Docker is running" -ForegroundColor Green
    }
} catch {
    Write-Host "[ERROR] Docker is not running or not installed" -ForegroundColor Red
}

if (-not $dockerRunning) {
    Write-Host ""
    Write-Host "Please start Docker Desktop and run this script again." -ForegroundColor Yellow
    Write-Host "Or start the services manually with: docker-compose up -d" -ForegroundColor Yellow
    exit 1
}

# Navigate to the project directory
$projectDir = Split-Path -Parent $PSScriptRoot
Set-Location $projectDir

Write-Host ""
Write-Host "Starting Docker services..." -ForegroundColor Yellow

# Start Docker Compose services
docker-compose up -d

if ($LASTEXITCODE -ne 0) {
    Write-Host "[ERROR] Failed to start Docker services" -ForegroundColor Red
    exit 1
}

Write-Host "[OK] Docker services started" -ForegroundColor Green

# Wait for services to be ready
Write-Host ""
Write-Host "Waiting for services to be ready..." -ForegroundColor Yellow
Start-Sleep -Seconds 5

# Check MinIO health
$maxRetries = 10
$retryCount = 0
$minioReady = $false

while (-not $minioReady -and $retryCount -lt $maxRetries) {
    try {
        $response = Invoke-WebRequest -Uri "http://localhost:9000/minio/health/live" -UseBasicParsing -TimeoutSec 5 -ErrorAction SilentlyContinue
        if ($response.StatusCode -eq 200) {
            $minioReady = $true
        }
    } catch {
        $retryCount++
        Write-Host "  Waiting for MinIO... ($retryCount/$maxRetries)" -ForegroundColor Gray
        Start-Sleep -Seconds 2
    }
}

if ($minioReady) {
    Write-Host "[OK] MinIO is ready" -ForegroundColor Green
} else {
    Write-Host "[WARNING] MinIO health check failed, but it may still be starting" -ForegroundColor Yellow
}

# Check Redis health
$redisReady = $false
try {
    $redisCheck = docker exec $(docker ps -qf "ancestor=redis:7-alpine") redis-cli ping 2>$null
    if ($redisCheck -eq "PONG") {
        $redisReady = $true
        Write-Host "[OK] Redis is ready" -ForegroundColor Green
    }
} catch {
    Write-Host "[WARNING] Could not verify Redis health" -ForegroundColor Yellow
}

# Check TimescaleDB health
$dbReady = $false
try {
    $dbCheck = docker exec $(docker ps -qf "ancestor=timescale/timescaledb:latest-pg16") pg_isready -U vihi -d vihi_chat 2>$null
    if ($LASTEXITCODE -eq 0) {
        $dbReady = $true
        Write-Host "[OK] TimescaleDB is ready" -ForegroundColor Green
    }
} catch {
    Write-Host "[WARNING] Could not verify TimescaleDB health" -ForegroundColor Yellow
}

Write-Host ""
Write-Host "========================================" -ForegroundColor Cyan
Write-Host "Service URLs:" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "MinIO Console:    http://localhost:9001" -ForegroundColor White
Write-Host "  Username:       minioadmin" -ForegroundColor Gray
Write-Host "  Password:       minioadmin" -ForegroundColor Gray
Write-Host ""
Write-Host "MinIO API:        http://localhost:9000" -ForegroundColor White
Write-Host "TimescaleDB:      localhost:5432" -ForegroundColor White
Write-Host "Redis:            localhost:6379" -ForegroundColor White
Write-Host ""
Write-Host "========================================" -ForegroundColor Cyan
Write-Host "Next Steps:" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "1. Start the backend server:" -ForegroundColor Yellow
Write-Host "   cd backend && go run cmd/server/main.go" -ForegroundColor White
Write-Host ""
Write-Host "2. Start the Flutter app:" -ForegroundColor Yellow
Write-Host "   cd frontend && flutter run" -ForegroundColor White
Write-Host ""
Write-Host "3. (Optional) Open MinIO Console to view uploaded files:" -ForegroundColor Yellow
Write-Host "   http://localhost:9001" -ForegroundColor White
Write-Host ""
Write-Host "========================================" -ForegroundColor Cyan
Write-Host "Troubleshooting:" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "If media upload fails:" -ForegroundColor Yellow
Write-Host "  1. Check MinIO console for bucket 'chat-media'" -ForegroundColor Gray
Write-Host "  2. Ensure bucket has public policy (anonymous access)" -ForegroundColor Gray
Write-Host "  3. Check backend logs for MinIO connection errors" -ForegroundColor Gray
Write-Host ""
Write-Host "For Android Emulator:" -ForegroundColor Yellow
Write-Host "  - Uses 10.0.2.2 to access host machine" -ForegroundColor Gray
Write-Host "  - Backend automatically configures URLs for emulator" -ForegroundColor Gray
Write-Host ""
