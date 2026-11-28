# Re-register Debezium connectors (connectors/*.json) — runnable from anywhere
Set-Location (Join-Path $PSScriptRoot "..")
docker compose run --rm connect-init
Write-Host "`nCurrent connectors:" -ForegroundColor Cyan
curl.exe -s http://localhost:8083/connectors
