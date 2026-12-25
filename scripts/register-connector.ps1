$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $PSScriptRoot
$configPath = Join-Path $projectRoot "connectors\pg-connector-config.json"
$connectUrl = "http://localhost:8083"

Write-Host "Registering Debezium connector pg-connector..."
$body = Get-Content -Path $configPath -Raw -Encoding UTF8

# PUT /connectors/<name>/config создаёт коннектор или обновляет его конфигурацию.
Invoke-RestMethod -Method Put `
    -Uri "$connectUrl/connectors/pg-connector/config" `
    -ContentType "application/json; charset=utf-8" `
    -Body $body | Out-Null

Start-Sleep -Seconds 3
$status = Invoke-RestMethod -Uri "$connectUrl/connectors/pg-connector/status"
$status | ConvertTo-Json -Depth 10

if ($status.connector.state -ne "RUNNING") {
    Write-Warning "Connector state is not RUNNING. Check: docker compose logs kafka-connect"
    exit 1
}

Write-Host "Connector is RUNNING."
