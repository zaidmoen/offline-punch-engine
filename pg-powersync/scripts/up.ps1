# Starts PostgreSQL (logical replication), the backend API and the self-hosted PowerSync service; waits for health.
#   .\scripts\up.ps1                 access tokens live 10 minutes
#   .\scripts\up.ps1 -ShortTokens    access tokens live 60 seconds (exercises expiry/refresh in the Kotlin scenarios)
param([switch]$ShortTokens)
$root = Split-Path -Parent $PSScriptRoot
if ($ShortTokens) { $env:ACCESS_TOKEN_TTL_SECONDS = "60" }
docker compose -f (Join-Path $root "compose.yaml") up -d --build --wait
$code = $LASTEXITCODE
Remove-Item Env:ACCESS_TOKEN_TTL_SECONDS -ErrorAction SilentlyContinue
if ($code -ne 0) { Write-Host "stack failed to start"; exit $code }
Invoke-RestMethod http://127.0.0.1:18081/health
Invoke-RestMethod http://127.0.0.1:18091/probes/liveness | Out-Null; "PowerSync: up on http://127.0.0.1:18091"
