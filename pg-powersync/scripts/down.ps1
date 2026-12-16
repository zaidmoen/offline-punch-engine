# Stops the stack and deletes all local data (PostgreSQL volume, generated dev signing keys).
$root = Split-Path -Parent $PSScriptRoot
docker compose -f (Join-Path $root "compose.yaml") down -v
Remove-Item -Recurse -Force (Join-Path $root ".local\keys") -ErrorAction SilentlyContinue
