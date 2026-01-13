# IoT Analytics Pipeline - Startup Script for Windows
# Run with: powershell -ExecutionPolicy Bypass -File .\scripts\start.ps1

Write-Host "==================================================" -ForegroundColor Cyan
Write-Host "  IoT Analytics Pipeline - Startup Script" -ForegroundColor Cyan
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host ""

Write-Host "Step 1: Starting infrastructure services..." -ForegroundColor Yellow
docker-compose up -d zookeeper kafka influxdb prometheus grafana

Write-Host "Step 2: Waiting for services to be ready..." -ForegroundColor Yellow
Start-Sleep -Seconds 30

Write-Host "Step 3: Starting Spark cluster..." -ForegroundColor Yellow
docker-compose up -d spark-master spark-worker

Write-Host "Step 4: Waiting for Spark to be ready..." -ForegroundColor Yellow
Start-Sleep -Seconds 20

Write-Host "Step 5: Installing Python dependencies in Spark..." -ForegroundColor Yellow
docker exec spark-master pip install influxdb==5.3.1 numpy==1.24.3

Write-Host "Step 6: Training ML model..." -ForegroundColor Yellow
docker exec spark-master spark-submit `
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 `
    /opt/spark-apps/train_model.py

Write-Host "Step 7: Starting Spark streaming job..." -ForegroundColor Yellow
Start-Job -ScriptBlock {
    docker exec spark-master spark-submit `
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 `
        /opt/spark-apps/streaming_job.py
}

Start-Sleep -Seconds 5

Write-Host "Step 8: Starting data generator..." -ForegroundColor Yellow
docker-compose up -d data-generator

Write-Host ""
Write-Host "==================================================" -ForegroundColor Green
Write-Host "  ✓ Pipeline Started Successfully!" -ForegroundColor Green
Write-Host "==================================================" -ForegroundColor Green
Write-Host ""
Write-Host "Access URLs:"
Write-Host "  • Grafana:       http://localhost:3000 (admin/admin)" -ForegroundColor White
Write-Host "  • Spark UI:      http://localhost:8080" -ForegroundColor White
Write-Host "  • Prometheus:    http://localhost:9090" -ForegroundColor White
Write-Host "  • InfluxDB:      http://localhost:8086" -ForegroundColor White
Write-Host ""
Write-Host "Monitor logs:"
Write-Host "  docker logs -f data-generator"
Write-Host "  docker logs -f spark-master"
Write-Host ""
