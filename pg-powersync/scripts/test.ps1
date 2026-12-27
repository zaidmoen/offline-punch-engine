# Backend tests (unit + PostgreSQL integration + moto SNS/SQS) and end-to-end stack tests (incl. real container
# outages). Needs Python 3.12 and a running stack (.\scripts\up.ps1). Logs go to docs\postgres-powersync\evidence\.
$root = Split-Path -Parent $PSScriptRoot
$evidence = Join-Path (Split-Path -Parent $root) "docs\postgres-powersync\evidence"
New-Item -ItemType Directory -Force $evidence | Out-Null
$venv = Join-Path $root ".local\venv"
if (-not (Test-Path "$venv\Scripts\python.exe")) {
    python -m venv $venv
    & "$venv\Scripts\python.exe" -m pip install -q -r (Join-Path $root "backend\requirements-dev.txt")
}
$py = "$venv\Scripts\python.exe"
$stamp = (Get-Date).ToUniversalTime().ToString("o")

Push-Location (Join-Path $root "backend")
$backend = & $py -m pytest -v -p no:cacheprovider -W ignore::DeprecationWarning tests 2>&1 | ForEach-Object { "$_" }
$b = $LASTEXITCODE
Pop-Location
@("# $stamp backend tests (pytest, real PostgreSQL 16 from the compose stack, moto for SNS/SQS)") + $backend |
    Set-Content (Join-Path $evidence "backend-pytest.log")

Push-Location $root
$e2e = & $py -m pytest -v -s -p no:cacheprovider -W ignore::DeprecationWarning e2e 2>&1 | ForEach-Object { "$_" }
$e = $LASTEXITCODE
Pop-Location
@("# $stamp end-to-end tests against the compose stack (PostgreSQL + API + PowerSync), incl. container stop/start") + $e2e |
    Set-Content (Join-Path $evidence "e2e-pytest.log")

$backend | Select-Object -Last 1
$e2e | Select-Object -Last 1
if ($b -ne 0 -or $e -ne 0) { exit 1 }
