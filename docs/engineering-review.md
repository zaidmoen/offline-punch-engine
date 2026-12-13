# Engineering review: offline punch sync (meeting summary)

## Question

Can PowerSync replace AppSync for offline punches while DynamoDB stays the source of truth?

## Answer

**Technically yes, but it is not worth it. Build the thin custom sync layer instead.**

## What was built and run (local stack, synthetic data)

- **DynamoDB write path.** One atomic transaction per punch: idempotency record, punch guard, gap-free location
  revision, immutable journal entry, employee state and device sequence.
- **Auth.** RS256 JWT (10 min) with rotating refresh tokens, theft detection, per-request revocation and tenant
  isolation. PowerSync accepts the same token.
- **Option C read path.** Paged, strongly consistent pull of the location journal using a revision cursor.
- **Option B read path.** DynamoDB Streams → idempotent PostgreSQL projection (checkpoints, replay, dead letters,
  reconcile, backfill) → self-hosted PowerSync → **official Kotlin SDK**.
- **Native clients.** Kotlin and Swift: SQLite outbox, FIFO, retries with full-jitter backoff, token refresh, clock-offset
  measurement. Android app wiring (Keystore, WorkManager) and iOS adapters (Keychain, BGTask, NWPathMonitor).

```mermaid
flowchart LR
  C[Kotlin / Swift SQLite outbox] -->|push| API[Punch API] --> D[(DynamoDB)]
  C -->|"pull (C)"| API
  D -.->|"Streams → CDC → PG → PowerSync (B)"| PS[PowerSync] -.-> SDK[PowerSync SDK]
```

## Results

| | Result |
|---|---|
| Backend + CDC tests | 47 passed (incl. Hypothesis model test with fault injection + negative control) |
| End-to-end incl. PowerSync | 7 passed |
| Kotlin engine | 13 passed (incl. live API, OS process kill) |
| PowerSync Kotlin SDK 1.16.3 | Offline → restart → lost response → synced, each punch once |
| Swift engine (Linux) | 9 passed (incl. live API) |
| Android app | Builds, lint 0 errors. **Not run on a device** |
| iOS adapters, PowerSync Swift | **Not compiled** (no macOS) |
| Stage latency, local emulator p50 | DynamoDB 312 ms → PG 593 ms → PowerSync 859 ms |

## Why not PowerSync

1. It does not read DynamoDB, so it needs PostgreSQL, CDC, the PowerSync service and bucket storage: three more systems
   to run.
2. It replaces one `Query` endpoint. The write API, idempotency and auth are needed either way.
3. Read-your-writes needs a projection gate (uploads wait for CDC) or a paid feature (custom write checkpoints).
4. Revoked devices keep read access until token expiry (measured).

## Why not stay on AppSync

Amplify DataStore (the native offline layer) reaches end of support on **2027-05-01**.

## Plan

Shadow write → shadow read and reconcile → internal canary → 1/10/50% tenant canary → default → retire, with a
per-cohort flag rollback at every step. No big-bang cut-over. See [migration-strategy.md](migration-strategy.md).

## Open items before production

- Load and latency on real AWS.
- Android and iOS on devices.
- IdP token exchange.
- Hot-location partition test.
- Product decision on real-time cross-device updates.
