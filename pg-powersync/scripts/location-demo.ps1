# Location-based synchronization demo with the official PowerSync Kotlin SDK (two+ real devices, separate SQLite
# databases and JWTs) against the real stack. Prints PostgreSQL rows, JWT claims, Sync Streams and each device's SQLite
# before/after every step, and saves the full output to docs\postgres-powersync\evidence\location-demo.log.
#
#   .\scripts\up.ps1                 (once)
#   .\scripts\location-demo.ps1      (re-runnable: it resets its own demo tenants "acme" and "globex")
param([switch]$SkipBuild)
$ErrorActionPreference = "Continue"   # docker writes progress to stderr; exit codes are checked instead
$root = Split-Path -Parent $PSScriptRoot
$client = Join-Path $root "clients\kotlin"
$evidence = Join-Path (Split-Path -Parent $root) "docs\postgres-powersync\evidence"
New-Item -ItemType Directory -Force $evidence | Out-Null
$log = Join-Path $evidence "location-demo.log"
$image = "gradle:8.10.2-jdk17"

if (-not $SkipBuild) {
    docker run --rm -v "${client}:/src" -v clock-gradle-cache:/home/gradle/.gradle -w /src $image gradle --no-daemon -q installDist
    if ($LASTEXITCODE -ne 0) { throw "Kotlin build failed" }
}

$header = @(
    "# $((Get-Date).ToUniversalTime().ToString('o')) location demo: PostgreSQL 16 + PowerSync Service v1.31.1 + PowerSync Kotlin SDK 1.16.3 (JVM)",
    "",
    "SYNC CONFIGURATION (pg-powersync/powersync/sync-config.yaml, unchanged; this demo exercises 'location' and 'employees'):",
    ((Get-Content (Join-Path $root "powersync\sync-config.yaml")) | ForEach-Object { "  | $_" }),
    "",
    "Scope comes only from the signed JWT (auth.parameter). A device cannot pass its own tenant/location."
)
$header | Set-Content -Encoding UTF8 $log
$header | Write-Host

$out = docker run --rm --network clock-pg-powersync_default -e API_URL=http://api:8080 -e POWERSYNC_URL=http://powersync:8080 `
    -e PG_URL=jdbc:postgresql://postgres:5432/clock -v "${client}:/src" -w /src $image `
    build/install/clock-client/bin/clock-client location-demo 2>&1 |
    ForEach-Object { "$_" } |
    Where-Object { $_ -notmatch '^\s+at |^WARNING: |^SLF4J|^PowerSync loadable should be at' } |
    ForEach-Object { Write-Host $_; $_ }
$code = $LASTEXITCODE
$out | Add-Content -Encoding UTF8 $log
Write-Host "`nFull log: $log"
exit $code
