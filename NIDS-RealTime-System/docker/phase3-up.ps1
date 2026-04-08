param(
    [string]$ComposeFile = ".\kafka-docker-compose.yml"
)

$services = @(
    "zookeeper",
    "kafka",
    "kafka-init",
    "redis",
    "mongodb",
    "elasticsearch",
    "dashboard",
    "inference-api",
    "flink-jobmanager",
    "flink-taskmanager",
    "flink-pipeline",
    "inference-worker",
    "prediction-consumer",
    "protected-web",
    "gateway",
    "sensor",
    "attacker",
    "attack-console"
)

Write-Host "Starting Phase 3 stack..." -ForegroundColor Cyan
docker compose -f $ComposeFile up -d $services
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}

Write-Host ""
Write-Host "Phase 3 services started." -ForegroundColor Green
Write-Host "Attack Console: http://127.0.0.1:3001"
Write-Host "Protected Web:  http://127.0.0.1:8088"
Write-Host ""
Write-Host "Useful checks:" -ForegroundColor Yellow
Write-Host "  docker logs -f nids-sensor"
Write-Host "  docker logs -f nids-prediction-consumer"
