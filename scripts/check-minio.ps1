# PowerShell script to check MinIO buckets on Windows

Write-Host "Checking MinIO buckets..." -ForegroundColor Green

# Check if MinIO is running
$minioRunning = $false
try {
    $response = Invoke-WebRequest -Uri "http://localhost:9000/minio/health/live" -Method Get -TimeoutSec 2 -ErrorAction SilentlyContinue
    if ($response.StatusCode -eq 200) {
        $minioRunning = $true
        Write-Host "✅ MinIO is running" -ForegroundColor Green
    }
} catch {
    Write-Host "❌ MinIO is not running or not accessible at localhost:9000" -ForegroundColor Red
    Write-Host "   Make sure MinIO is started: docker-compose up minio" -ForegroundColor Yellow
}

if ($minioRunning) {
    Write-Host ""
    Write-Host "MinIO Console: http://localhost:9001" -ForegroundColor Cyan
    Write-Host "MinIO API: http://localhost:9000" -ForegroundColor Cyan
    Write-Host "Login: minioadmin / minioadmin" -ForegroundColor Cyan
    Write-Host ""
    Write-Host "To check buckets using MinIO Client (mc):" -ForegroundColor Yellow
    Write-Host "  1. Install mc: choco install minio-client" -ForegroundColor Yellow
    Write-Host "  2. Configure: mc alias set local http://localhost:9000 minioadmin minioadmin" -ForegroundColor Yellow
    Write-Host "  3. List buckets: mc ls local" -ForegroundColor Yellow
    Write-Host "  4. Check bucket: mc ls local/chat-media" -ForegroundColor Yellow
    Write-Host "  5. Check policy: mc anonymous get local/chat-media" -ForegroundColor Yellow
    Write-Host ""
    Write-Host "Or use Docker:" -ForegroundColor Yellow
    Write-Host "  docker run --rm -it --network host minio/mc alias set local http://localhost:9000 minioadmin minioadmin" -ForegroundColor Yellow
    Write-Host "  docker run --rm -it --network host minio/mc ls local" -ForegroundColor Yellow
}
