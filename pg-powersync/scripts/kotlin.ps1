# Builds the Kotlin client (official PowerSync Kotlin SDK, JVM target) in a container and runs the scenarios
# against the running stack. No local JDK needed. Output is also written to docs\postgres-powersync\evidence\.
#   .\scripts\kotlin.ps1              build + in-process scenarios + two-process restart scenario
param([switch]$SkipBuild)
$ErrorActionPreference = "Continue"   # docker writes progress to stderr; check exit codes instead
$root = Split-Path -Parent $PSScriptRoot
$client = Join-Path $root "clients\kotlin"
$evidence = Join-Path (Split-Path -Parent $root) "docs\postgres-powersync\evidence"
New-Item -ItemType Directory -Force $evidence | Out-Null
$log = Join-Path $evidence "kotlin-sdk-scenarios.log"
$image = "gradle:8.10.2-jdk17"
$net = "clock-pg-powersync_default"

function Invoke-Client([string[]]$ClientArgs) {
    docker run --rm --network $net -e API_URL=http://api:8080 -e POWERSYNC_URL=http://powersync:8080 `
        -v "${client}:/src" -v clock-restart-data:/data -w /src $image build/install/clock-client/bin/clock-client @ClientArgs 2>&1
}

if (-not $SkipBuild) {
    docker run --rm -v "${client}:/src" -v clock-gradle-cache:/home/gradle/.gradle -w /src $image gradle --no-daemon -q installDist
    if ($LASTEXITCODE -ne 0) { throw "Kotlin build failed" }
    # Pure unit tests (acknowledgement contract); no stack needed.
    docker run --rm -v "${client}:/src" -v clock-gradle-cache:/home/gradle/.gradle -w /src $image gradle --no-daemon -q test
    if ($LASTEXITCODE -ne 0) { throw "Kotlin unit tests failed" }
}
$ttl = docker compose -f (Join-Path $root "compose.yaml") exec -T api printenv ACCESS_TOKEN_TTL_SECONDS
"# $((Get-Date).ToUniversalTime().ToString('o')) PowerSync Kotlin SDK 1.16.3 (JVM) scenarios; api ACCESS_TOKEN_TTL_SECONDS=$ttl" | Set-Content $log

$out = Invoke-Client @("all"); $code1 = $LASTEXITCODE
$out | ForEach-Object { "$_" } | Add-Content $log
docker volume rm -f clock-restart-data | Out-Null
$out2 = Invoke-Client @("restart-write", "/data/restart"); $out2 | ForEach-Object { "$_" } | Add-Content $log
$out3 = Invoke-Client @("restart-sync", "/data/restart"); $code3 = $LASTEXITCODE
$out3 | ForEach-Object { "$_" } | Add-Content $log
docker volume rm -f clock-restart-data | Out-Null
$out4 = Invoke-Client @("reassign-crash", "/data/reassign"); $out4 | ForEach-Object { "$_" } | Add-Content $log
$out5 = Invoke-Client @("reassign-resume", "/data/reassign"); $code5 = $LASTEXITCODE
$out5 | ForEach-Object { "$_" } | Add-Content $log
docker volume rm -f clock-restart-data | Out-Null
$out6 = Invoke-Client @("reassign-crash-enrolling", "/data/reassign2"); $out6 | ForEach-Object { "$_" } | Add-Content $log
$out7 = Invoke-Client @("reassign-resume-enrolling", "/data/reassign2"); $code7 = $LASTEXITCODE
$out7 | ForEach-Object { "$_" } | Add-Content $log
docker volume rm -f clock-restart-data | Out-Null

Get-Content $log | Select-String -Pattern '^(PASS|FAIL|SKIP|OBSERVED|SUMMARY)'
if ($code1 -ne 0 -or $code3 -ne 0 -or $code5 -ne 0 -or $code7 -ne 0) { Write-Host "Some scenarios FAILED; see $log"; exit 1 }
