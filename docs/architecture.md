# Architecture

Status: proof of concept, synthetic data only. Code in [`poc/`](../poc). Earlier prototypes are kept for reference:
[ADR-001 (TypeScript/PostgreSQL prototype)](adr/ADR-001-typescript-prototype.md) and the
[first PowerSync spike](../experiments/powersync/README.md), which this POC supersedes.

## Problem

Employees punch in and out on shared kiosks (tablets) and on personal phones (TeamHub). Devices are often offline.
DynamoDB is the source of truth today, with clients syncing through AWS AppSync. The question is whether PowerSync can
replace AppSync, given that **PowerSync cannot replicate from DynamoDB**
([supported sources](https://docs.powersync.com/configuration/source-db/setup): Postgres, MongoDB, MySQL, SQL Server, Convex).

## Options built and measured

| | Write path | Read path | Extra infrastructure |
|---|---|---|---|
| A. AppSync (today) | GraphQL mutation → resolver → DynamoDB | GraphQL query + WebSocket subscription; Amplify DataStore offline cache | none (managed) |
| B. PowerSync + PG projection | Native SDK CRUD queue → **punch write API** → DynamoDB | DynamoDB Streams → CDC projector → PostgreSQL → PowerSync service → SDK SQLite | PostgreSQL (logical replication), CDC Lambda, PowerSync service + bucket storage |
| C. Custom sync layer | Native SQLite outbox → **punch write API** → DynamoDB | Same API: `GET /v1/sync/pull?cursor=` reads the DynamoDB journal directly | none beyond the API |

B and C share the same write API, authentication and DynamoDB model, so the comparison isolates the read path.

## High-level system (as built)

```mermaid
flowchart LR
  subgraph Device["Native client (Kotlin / Swift)"]
    UI[Punch UI] --> L[(SQLite: outbox + punches + meta)]
    L --> SE[Sync engine]
    TS[(Keystore / Keychain tokens)] --> SE
  end
  SE -- "POST /v1/sync/push (JWT)" --> API[Punch write + sync API]
  SE -- "GET /v1/sync/pull?cursor (Option C)" --> API
  API -- "TransactWriteItems" --> D[(DynamoDB: journal, idempotency, counters)]
  API -- "strongly consistent Query" --> D
  D -- "Streams (NEW_IMAGE)" --> CDC[CDC projector<br/>Lambda / local runner]
  CDC --> PG[(PostgreSQL projection<br/>non-authoritative)]
  PG -- "logical replication" --> PS[PowerSync service]
  PS -- "/sync/stream, JWT-scoped buckets (Option B)" --> SDK[PowerSync SDK SQLite]
  API -. "JWKS" .-> PS
```

## Data model (DynamoDB single table, `poc/backend/punchclock/store.py`)

| pk | sk | Purpose |
|---|---|---|
| `FEED#tenant#location` | `#META` | Revision counter for each location |
| `FEED#tenant#location` | `REV#000000000042` | **Immutable punch journal**, gap-free per location |
| `OP#tenant#op_id` | `OP` | Idempotency record: request hash + stored result (no 10-minute limit, unlike `ClientRequestToken`) |
| `PUNCH#tenant#punch_id` | `PUNCH` | Punch-id uniqueness guard |
| `TENANT#t` | `EMPSTATE#e` | Derived IN/OUT state (versioned), used only to flag anomalies |
| `TENANT#t` | `DEVICE#d` | Device: location, kind, status, `last_seq` |
| `TENANT#t` | `EMP#e`, `LOC#l` | Directory (seeded synthetic data) |
| `SESSION#sid`, `ENROLL#hash` | | Refresh-token family and enrollment codes (stored as hashes only) |

Each accepted punch is one `TransactWriteItems` call over six items: op, guard, counter, journal, employee state and
device sequence. It commits completely or not at all.

## Invariants (each one is tested)

1. **No lost punch.** A punch is durable locally (outbox, one SQLite transaction) before the UI confirms it. It leaves the
   outbox only after its authoritative revision has been pulled into the local cache.
   Tests: `SyncEngineTest`, `SyncEngineTests`, `test_model_offline_punches_survive_faults_and_restarts`.
2. **Effectively-once business effect.** Delivery is at-least-once. The `op_id` idempotency record and the punch-id guard
   are committed atomically with the journal item, so a duplicate submission returns `DUPLICATE` with the original revision.
   Tests: `test_lost_response_retry_is_idempotent`, `test_concurrent_workers_same_op_produce_one_effect`, and the model test.
3. **Gap-free, ordered feed per location.** The revision counter has a conditional update in the same transaction as the
   journal item, so revisions are 1..N with no holes. That makes the pull cursor safe.
   Test: `test_concurrent_devices_same_location_get_unique_contiguous_revisions`.
4. **DynamoDB is the only authority.** The API never writes PostgreSQL. The projection can be truncated and rebuilt.
   Tests: `test_postgres_is_never_written_by_the_api_path`, `test_projection_recovery_by_backfill_and_reconcile`.
5. **Tenant isolation.** Scope comes only from verified JWT claims cross-checked against the server-side device record.
   Request bodies cannot carry a tenant. Tests: `test_tenant_isolation_*`, `test_cross_tenant_*`, `test_powersync_tenant_and_scope_isolation`.
6. **Append-only journal.** No code path updates or deletes a `REV#` item. The projector treats MODIFY/REMOVE of a punch
   as an integrity violation and parks it. Corrections would be new events that reference the original.

## Domain decisions

- **Punches are observations, not commands.** A clock-out without a clock-in, a double clock-in, a negative duration,
  an out-of-order arrival, a skewed device clock or a late sync is **accepted and flagged**
  (`ORPHAN_OUT`, `DOUBLE_IN`, `NEGATIVE_DURATION`, `OUT_OF_ORDER`, `CLOCK_SKEW_CORRECTED`, `FUTURE_TIME`, `LATE_SYNC`).
  Rejecting them would delete real work time recorded offline. Payroll review handles flags; the server never rewrites `device_time`.
- **Rejections are for authorization and validation only.** The codes are `EMPLOYEE_NOT_FOUND` (the same code for an
  unknown employee and another tenant's employee), `EMPLOYEE_NOT_AT_LOCATION`, `EMPLOYEE_MISMATCH` (personal device),
  `INVALID_OP`, `IDEMPOTENCY_KEY_REUSED`, `PUNCH_ID_REUSED` and `SEQ_REGRESSION`. Rejections are persisted, so a retry
  gets the same answer. Clients quarantine rejected punches and never delete them.
- **Clock skew.** The client estimates `server_time - device_time` at each pull (NTP-style midpoint) and attaches
  `clock_offset_ms` to later punches. The server computes `effective_time` and clamps future times to the receive time.

## SQS decision

The task said an SQS duplicate-message experiment had been introduced earlier. **No SQS code, configuration or document
exists on `main` or on any remote branch** (`grep -ri sqs` finds nothing). SQS is not needed:

- On the write path, idempotency is enforced by DynamoDB conditional transactions. A queue would add another at-least-once
  hop without adding any guarantee.
- On the CDC path, the DynamoDB Streams event source mapping already provides ordered, retried, at-least-once delivery
  with `ReportBatchItemFailures` ([Lambda docs](https://docs.aws.amazon.com/lambda/latest/dg/services-ddb-batchfailurereporting.html)).
  Poison events are parked in `cdc_dead_letters`. If an AWS on-failure destination is required, SQS or S3 may be used
  **only** as that destination, never as a processing stage.

## Repository layout

```
poc/backend/        Python 3.12 FastAPI: domain, store (DynamoDB), auth, projection (CDC), reconcile, CLI, tests
poc/e2e/            HTTP end-to-end tests against the running stack (incl. PowerSync service)
poc/powersync/      Self-hosted PowerSync config (Sync Streams, JWKS auth)
poc/android/        Kotlin: sync-core (JVM-tested engine), app (Android wiring), powersync-check (official Kotlin SDK)
poc/ios/PunchSync/  Swift package: engine + iOS adapters; PowerSyncOption/ (unverified Swift connector)
poc/compose.yaml    DynamoDB Local, PostgreSQL 16, API, CDC runner, optional PowerSync
```
