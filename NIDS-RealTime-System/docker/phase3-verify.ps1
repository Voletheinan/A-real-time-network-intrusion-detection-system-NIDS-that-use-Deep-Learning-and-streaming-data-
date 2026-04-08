param(
    [string]$AttackConsoleUrl = "http://127.0.0.1:3001",
    [int]$Rate = 25,
    [int]$DurationSeconds = 4,
    [int]$WaitSeconds = 8
)

$body = @{
    target_asset_id   = "protected-web"
    attack_type       = "http_flood"
    rate              = $Rate
    duration_seconds  = $DurationSeconds
} | ConvertTo-Json

Write-Host "Submitting verification attack job..." -ForegroundColor Cyan
$job = Invoke-RestMethod -Method Post -Uri "$AttackConsoleUrl/api/jobs" -ContentType "application/json" -Body $body
$jobId = $job.job_id

Write-Host "Job ID: $jobId"
Write-Host "Waiting $WaitSeconds seconds for sensor and pipeline processing..."
Start-Sleep -Seconds $WaitSeconds

$jobs = Invoke-RestMethod -Method Get -Uri "$AttackConsoleUrl/api/jobs"
$current = $jobs | Where-Object { $_.job_id -eq $jobId } | Select-Object -First 1

Write-Host ""
Write-Host "Attack job result:" -ForegroundColor Green
$current | Select-Object job_id,status,rate,duration_seconds,total_requests,success_count,error_count | Format-List

Write-Host ""
Write-Host "Recent sensor output:" -ForegroundColor Yellow
docker logs --since 2m nids-sensor 2>&1 | Select-String "lab-sensor|Published sensor flow"

Write-Host ""
Write-Host "Recent prediction output:" -ForegroundColor Yellow
docker logs --since 2m nids-prediction-consumer 2>&1 | Select-String "lab-sensor|ATTACK DETECTED|Decision made"
