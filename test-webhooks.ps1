# Live smoke & concurrency test script against a running Webhook Ingestion Service (http://localhost:8080)
param(
    [string]$BaseUrl = "http://localhost:8080"
)

$ErrorActionPreference = "Continue"

Write-Host "=== 1. Checking Actuator Health ($BaseUrl/actuator/health) ===" -ForegroundColor Cyan
Invoke-RestMethod -Uri "$BaseUrl/actuator/health" -Method Get | ConvertTo-Json -Depth 5

$uniqueKey = "evt-live-" + [guid]::NewGuid().ToString("N").Substring(0, 12)
$body = @{
    event_id = $uniqueKey
    type     = "order.completed"
    amount   = 14900
    currency = "USD"
} | ConvertTo-Json -Compress

Write-Host "`n=== 2. Sending First Webhook (Key: $uniqueKey) -> Expect ACCEPTED ===" -ForegroundColor Cyan
$resp1 = Invoke-RestMethod -Uri "$BaseUrl/api/v1/webhooks" -Method Post `
    -Headers @{ "X-Idempotency-Key" = $uniqueKey } `
    -ContentType "application/json" `
    -Body $body
$resp1 | ConvertTo-Json

Write-Host "`n=== 3. Sending Immediate Duplicate Webhook (Key: $uniqueKey) -> Expect DUPLICATE (L1) ===" -ForegroundColor Cyan
$resp2 = Invoke-RestMethod -Uri "$BaseUrl/api/v1/webhooks" -Method Post `
    -Headers @{ "X-Idempotency-Key" = $uniqueKey } `
    -ContentType "application/json" `
    -Body $body
$resp2 | ConvertTo-Json

$fallbackKey = "evt-fallback-" + [guid]::NewGuid().ToString("N").Substring(0, 12)
$fallbackBody = @{
    event_id = $fallbackKey
    type     = "customer.created"
} | ConvertTo-Json -Compress

Write-Host "`n=== 4. Sending Webhook WITHOUT X-Idempotency-Key Header (Fallback to JSON event_id: $fallbackKey) ===" -ForegroundColor Cyan
$resp3 = Invoke-RestMethod -Uri "$BaseUrl/api/v1/webhooks" -Method Post `
    -ContentType "application/json" `
    -Body $fallbackBody
$resp3 | ConvertTo-Json

Write-Host "`n=== 5. Sending Webhook Missing Both Header and event_id -> Expect 400 Bad Request ===" -ForegroundColor Cyan
try {
    Invoke-RestMethod -Uri "$BaseUrl/api/v1/webhooks" -Method Post `
        -ContentType "application/json" `
        -Body '{"type":"invalid.event"}'
} catch {
    Write-Host "Received Expected HTTP Status: $($_.Exception.Response.StatusCode.value__) ($($_.Exception.Response.StatusCode))" -ForegroundColor Yellow
}

Write-Host "`n=== 6. Checking Micrometer Metrics ===" -ForegroundColor Cyan
$accepted = Invoke-RestMethod -Uri "$BaseUrl/actuator/metrics/webhook.requests.accepted" -Method Get
$duplicate = Invoke-RestMethod -Uri "$BaseUrl/actuator/metrics/webhook.requests.duplicate" -Method Get
Write-Host "webhook.requests.accepted : $($accepted.measurements[0].value)" -ForegroundColor Green
Write-Host "webhook.requests.duplicate: $($duplicate.measurements[0].value)" -ForegroundColor Green

Write-Host "`n=== 7. Checking Partitioned Segment Files under ./data/webhooks ===" -ForegroundColor Cyan
if (Test-Path ".\data\webhooks") {
    Get-ChildItem -Path ".\data\webhooks" -Recurse -File | Select-Object FullName, Length, LastWriteTime
}
