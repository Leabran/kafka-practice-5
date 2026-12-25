$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $PSScriptRoot
$docsDir = Join-Path $projectRoot "docs"
$logPath = Join-Path $docsDir "debezium-connector.log"

New-Item -ItemType Directory -Force -Path $docsDir | Out-Null

Push-Location $projectRoot
try {
    docker compose logs --no-color kafka-connect | Out-File -FilePath $logPath -Encoding utf8
} finally {
    Pop-Location
}

Write-Host "Kafka Connect log saved to: $logPath"
