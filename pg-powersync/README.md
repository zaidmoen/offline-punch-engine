# PostgreSQL + PowerSync clock POC: local setup and demo

Design and findings: [docs/postgres-powersync](../docs/postgres-powersync/README.md). Synthetic data only. Every key is
generated locally; `local-admin-key-not-a-secret` and the database passwords exist only for this local stack.

## Layout

| Path | What |
|---|---|
| `db/` | PostgreSQL schema (authoritative), publication and least-privilege replication role for PowerSync |
| `powersync/` | Self-hosted PowerSync service config and Sync Streams (tenant + location from JWT claims) |
| `backend/clockapi/` | Clock API (FastAPI): auth, upload endpoint, conflict rules, outbox relay, Offline Clock Sync adapter |
| `backend/tests/` | pytest against real PostgreSQL; moto for SNS/SQS |
| `e2e/` | HTTP tests against the running stack, including real container outages |
| `clients/kotlin/` | Client on the official PowerSync Kotlin SDK (`clock.client`) + scenario harness (`clock.scenarios`) |
| `clients/swift/` | Same client for the PowerSync Swift SDK. **Not compiled here** (needs macOS/Xcode). |
| `scripts/*.ps1` | Windows PowerShell commands below |

## Prerequisites

- Docker Desktop (Linux containers)
- Python 3.12 for the test scripts

No JDK, Android SDK or Swift toolchain is needed: the Kotlin client builds and runs in a `gradle:8.10.2-jdk17` container.

Ports (loopback only): PostgreSQL 15435, API 18081, PowerSync 18091.

## Commands (Windows PowerShell 5.1 or 7)

From the `pg-powersync` folder:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
```

Start the stack. `-ShortTokens` makes access tokens live 60 s so the expiry/refresh scenario runs; leave it off for 10 minutes.

```powershell
.\scripts\up.ps1 -ShortTokens
```

Walk through the flow over HTTP: enroll, offline batch, lost response, conflict, PowerSync download, SNS outbox, manager resolution.

```powershell
.\scripts\demo.ps1
```

Run the backend tests (real PostgreSQL) and the end-to-end tests (these stop and start the postgres and powersync containers):

```powershell
.\scripts\test.ps1
```

Location-based sync demo for review: two SDK devices, location scoping, offline catch-up, a forged token, the same location_id in two tenants, and a safe location switch ([guide](../docs/postgres-powersync/location-demo.md)):

```powershell
.\scripts\location-demo.ps1
```

Build the Kotlin client on the official PowerSync SDK, then run the 11 device scenarios and the two-process restart scenario:

```powershell
.\scripts\kotlin.ps1
```

Stop the stack and delete all data and generated keys:

```powershell
.\scripts\down.ps1
```

Logs from `test.ps1` and `kotlin.ps1` are written to `docs\postgres-powersync\evidence\`.

## Inspecting

```powershell
docker compose exec postgres psql -U clock -d clock -c "select employee_id, status, clock_in, clock_out, version from actual_clocks order by updated_at desc limit 10"
```

```powershell
docker compose logs powersync --tail 50
```

```powershell
Invoke-RestMethod "http://127.0.0.1:18081/v1/admin/outbox?limit=10" -Headers @{ "X-Admin-Key" = "local-admin-key-not-a-secret" } | ConvertTo-Json -Depth 8
```

## Notes

- The backend tests use the database `clock_test` on the same PostgreSQL. Each test drops and recreates its schema.
- `FAULT_INJECTION_ENABLED=1` in `compose.yaml` makes the API honour `X-Debug-Fault: after-commit` (commit, then answer
  503). It exists for the lost-response tests and must never be set outside local development.
- The PowerSync image is pinned by digest to the version that was verified (v1.31.1).
