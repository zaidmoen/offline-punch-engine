# Verification plan: PostgreSQL + PowerSync implementation

**Status: plan only. Nothing in it has been executed.**
The draft workflow is [pg-powersync/ci/pg-powersync-verification.yml.draft](../../pg-powersync/ci/pg-powersync-verification.yml.draft).
It is **not** in `.github/workflows` and does not run.

## Why a dedicated workflow

| Existing workflow | Trigger | What it runs | Covers `pg-powersync/`? |
|---|---|---|---|
| `ci.yml` ("Offline Engine CI") | push to `feat/**`, `main`; PRs | pnpm typecheck, test, integration, sim for the TypeScript workspace (`apps/`, `packages/`) | **No** |
| `offline-sync-poc.yml` | paths `poc/**` | the earlier DynamoDB POC | No |
| `powersync-poc.yml` | paths `experiments/powersync/**` | the first PowerSync spike | No |

The green "Offline Engine CI" runs on this branch say nothing about the Python backend, the Kotlin client or the
Swift client. Every test written since Phase 1 is **NOT RUN**. The only executed evidence is from before Phase 1
(`docs/postgres-powersync/evidence/`, commit `9358204`), and it does not cover the current code.

## Principles

1. **No pass by skipping.** `REQUIRE_DATABASE=1` and `REQUIRE_STACK=1` make an unreachable PostgreSQL or stack a hard
   error. Commit `345ccbc` added this.
2. **Real infrastructure.** PostgreSQL 16 with logical WAL, the real API, self-hosted PowerSync v1.31.1 (pinned by
   digest), and the official PowerSync Kotlin SDK. No mocks except moto for SNS/SQS.
3. **Fast feedback first:** pure unit → database → migration → full stack → SDK → macOS.
4. **Evidence is kept:** stack logs are uploaded as artifacts; no result is reported without a run link.
5. **Expected first-run failures.** The Kotlin test source set, the Phase 1.1–1.3 Kotlin code and the entire Swift
   package have never been compiled. Fixing compile errors is the first deliverable of activating this workflow.

## Jobs

| Job | Runner | Infrastructure | Proves |
|---|---|---|---|
| `backend-unit` | ubuntu | none | domain rules, effective time, `scope_decision`, legacy op hash compatibility |
| `backend-integration` | ubuntu | PostgreSQL (compose `postgres` only) | write path, idempotency, constraints, outbox, punch preservation, capture scope, legacy policy, tenant isolation on the write path, enrollment recovery (incl. concurrency), employee-status concurrency, HTTP contract |
| `migration-compatibility` | ubuntu | PostgreSQL | databases created by the schemas of `9358204`, `43b1f4c` and `8e32210`, upgraded twice by HEAD's `apply_schema`: row counts preserved, new columns and tables present, pre-migration devices marked history-incomplete |
| `stack-e2e` | ubuntu | full compose stack (TTL 60 s) | PowerSync stream scope from JWT only, forged/expired/wrong-audience tokens, cross-tenant writes, revoked device, lost responses and duplicates over HTTP, incremental sync, outbox relay, inbound adapter, PostgreSQL and PowerSync outages, quarantined punches never streamed, quarantine default for legacy ops |
| `kotlin` | ubuntu, JDK 17 | full compose stack | compile; unit tests (acknowledgement contract, sync gate, gated sender, enrollment journal); SDK scenarios 1–29 incl. reassignment, tenant gate, recovery and enrollment; the three two-process restart pairs; the location demo |
| `swift` | macos-14 | none | resolves `powersync-swift`, compiles the package (first ever), runs the pure XCTest suites |

## Requirement-to-verification map

| Requirement | Where it is verified |
|---|---|
| Backend unit behaviour | `backend-unit` |
| PostgreSQL integration | `backend-integration` (all `tests/` modules) |
| Enrollment recovery | `test_enrollment_recovery.py` (R4, R11), `test_api_contract.py::test_enrollment_request_id_recovers_over_http`; Kotlin scenarios 22, 28, 29; `EnrollmentJournalTest`; Swift `EnrollmentJournalTests` |
| Concurrency | `test_concurrency.py` (R6), concurrent cases in `test_clocks.py`, `test_punch_preservation.py`, `test_enrollment_recovery.py`; Kotlin scenarios 23, 27 |
| PowerSync integration | `stack-e2e`; Kotlin scenarios 1–12 (real SDK) |
| Kotlin regression scenarios | `kotlin` |
| Swift package | `swift` (compile + unit tests). Note: no Swift SDK scenario runs against a stack; see gaps. |
| Migration compatibility | `migration-compatibility`, `test_13h` |
| Tenant isolation | read: e2e `test_stream_scope_*`, Kotlin 1, 5, 9, location demo; write: `test_04`, `test_09`, e2e `test_cross_tenant_writes_are_refused`; client gate: `SyncGateTest`, `GatedSenderTest`, Kotlin scenario 18, Swift `RecoveryTests`, `GatedSenderTests` |
| Reassignment recovery | Kotlin scenarios 16–19, 21, 23–27 and the restart pairs |
| Protocol and acknowledgement integrity | `test_negotiated_protocol_is_echoed`, `test_downgraded_client_*`, Kotlin `AcknowledgementTest`, scenario 20, Swift `AcknowledgementTests` |

## Gating and activation

1. Review the draft. Then copy it to `.github/workflows/pg-powersync-verification.yml`, which needs explicit approval.
2. Expect red on the first run: fix compile errors (Kotlin, Swift) in focused commits, then real test failures. A
   failure is reported with its run link; nothing is rewritten to make it pass.
3. Once green, require `backend-integration`, `migration-compatibility`, `stack-e2e` and `kotlin` for merges into
   `feat/postgres-powersync-integration`. `swift` is required once it compiles.
4. Replace the old evidence logs with links to the green runs, keeping the old logs labelled as pre-Phase-1 history.

## Gaps this workflow does not close

- **Mobile platforms:** no Android device or emulator run; no iOS simulator or device run of the Swift client with a
  real PowerSync database (only pure unit tests).
- **Hosting:** PowerSync Cloud is not exercised (self-hosted only).
- **Duration:** no long-duration WAL retention or replication-slot test.
- **Performance:** no load or performance measurement. The benchmark plan in
  [transactions-and-locking.md](transactions-and-locking.md) remains unexecuted; PunchBench is out of scope.
- **Real AWS:** SNS/SQS are moto, not real AWS.
- **Clock control:** time-dependent cases use wall-clock time in places (audit L6).
