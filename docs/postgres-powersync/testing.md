# Testing and evidence

Everything marked **PASS** below was executed on 2026-12-16 against the local stack, and the raw output is committed in
[evidence/](evidence):

- PostgreSQL 16 with `wal_level=logical`;
- the Clock API;
- self-hosted PowerSync Service v1.31.1 (image pinned by digest);
- the official PowerSync Kotlin SDK 1.16.3 on the JVM, the same multiplatform library Android uses.

The stack ran with `ACCESS_TOKEN_TTL_SECONDS=60`, so token expiry happened during the runs.
Nothing is reported as passed unless it ran.

| Evidence file | Command | Result |
|---|---|---|
| [backend-pytest.log](evidence/backend-pytest.log) | `.\scripts\test.ps1` (part 1) | 30 passed (re-run after the location-key change) |
| [e2e-pytest.log](evidence/e2e-pytest.log) | `.\scripts\test.ps1` (part 2) | 11 passed |
| [kotlin-sdk-scenarios.log](evidence/kotlin-sdk-scenarios.log) | `.\scripts\kotlin.ps1` | 11 PASS + 1 OBSERVED (in-process), restart scenario PASS (two processes) |
| [location-demo.log](evidence/location-demo.log) | `.\scripts\location-demo.ps1` | 27/27 checks OK ([guide](location-demo.md)) |

## Required scenarios

Levels:

- **SDK**: a real PowerSync Kotlin SDK device against the real stack (network loss simulated by a per-device TCP proxy);
- **HTTP**: our API and PowerSync's `/sync/stream` protocol over HTTP, with real container stop/start for outages;
- **DB**: backend code against real PostgreSQL.

| Scenario | Level | Test | Result |
|---|---|---|---|
| Initial data synchronization | SDK | Kotlin 1 | PASS |
| Offline punch creation | SDK | Kotlin 2 | PASS |
| Multiple offline punches | SDK, DB | Kotlin 2–3; `test_many_offline_punches_in_one_batch` (12 punches, breaks, one batch) | PASS |
| Application restart while offline | SDK, two processes | Kotlin 12: phase 1 punches offline and `Runtime.halt(0)` (no close, no hooks); phase 2 is a new JVM | PASS |
| Network reconnection | SDK, HTTP | Kotlin 3; e2e `test_incremental_sync_after_reconnect_sends_only_changes` | PASS |
| Upload interruption | SDK | Kotlin 4 (API unreachable while PowerSync is reachable; queue retained, then drained) | PASS |
| Duplicate requests | HTTP, DB | e2e `test_lost_response_and_duplicate_delivery_over_http`, `test_concurrent_first_delivery_has_exactly_one_effect`; `test_concurrent_identical_requests_have_one_effect`, `test_idempotency_key_reuse...`, `test_punch_id_reused...` | PASS |
| Lost API response after database commit | SDK, HTTP, DB | Kotlin 3 (real SDK retry); e2e lost-response test; `test_lost_response_after_commit_then_retry` | PASS |
| Conflicting punches from two devices | SDK, DB | Kotlin 6 (offline tablet vs online tablet); `test_conflicting_punches_from_two_devices_concurrently` (true concurrency) | PASS |
| Server-side conflict resolution | SDK, DB | Kotlin 7 (NEEDS_USER_ACTION → manager → both tablets); `test_needs_user_action_conflict_resolved_server_side` | PASS |
| Synchronization to other authorized devices | SDK | Kotlin 5, 6, 7 | PASS |
| Expired credentials | SDK, HTTP, DB | Kotlin 8 (TTL 60 s, waited past expiry, SDK re-fetched credentials, download + upload continued); e2e expired JWT → 401 at PowerSync and API; `test_access_token_expiry` | PASS |
| Cross-tenant access attempts | SDK, HTTP, DB | Kotlin 1, 5, 9; e2e `test_stream_scope_is_tenant_and_location_from_jwt_only` (incl. smuggled client parameters), `test_forged_expired_and_wrong_audience...`, `test_cross_tenant_writes_are_refused`; `test_cross_tenant_employee...`, `test_forged_and_tampered_tokens` | PASS |
| Revoked device | SDK, HTTP, DB | Kotlin 10; e2e `test_revoked_device_api_immediately_powersync_until_token_expiry`; `test_revoked_device_loses_api_access_and_refresh` | PASS (gap documented) |
| PostgreSQL outage | HTTP (real `docker compose stop postgres`) | e2e `test_postgresql_outage_then_recovery` | PASS after the restart-policy fix (see finding F1) |
| PowerSync service outage | HTTP (real stop) and SDK (unreachable) | e2e `test_powersync_outage_writes_continue_and_stream_catches_up`; Kotlin 11 | PASS / OBSERVED |

Also covered:

- transaction atomicity (`test_failed_transaction_leaves_no_partial_effect`);
- DB constraints without application code;
- in-order batch stop on RETRY;
- outbox → SNS → SQS ("Lpm Updates") with moto;
- publish failure retry;
- Offline Clock Sync messages (settings, employees, forecast versioning, stale ignore, SQS redelivery de-dup);
- LPM echo prevention;
- SQS delete-after-commit;
- inbound forecast reaching only the right location's devices (e2e).

## Findings from the runs

- **F1: PowerSync exits when PostgreSQL shuts down.** v1.31.1 crashed with an uncaught `PgError 57P03` raised while
  releasing a storage lock, and stayed down because the container had no restart policy. The first e2e run failed on
  this. With `restart: unless-stopped` (what ECS or Kubernetes provide), replication resumed from its slot and the
  punch accepted after the outage reached the stream 43.5 s later (evidence run; 42.7 s in the first verification run). The postgres container also hosts PowerSync's
  storage database here; separating them in production reduces, but does not remove, the exposure.
- **F2: Uploads do not depend on the PowerSync Service.** With PowerSync unreachable and the API reachable, the SDK
  still called `uploadData()` and the punch was committed (Kotlin 11, `upload while PowerSync unreachable=true`). Only
  the download and the write-checkpoint confirmation waited for PowerSync.
- **F3: Revocation gap (expected, measured).** A revoked device is refused by the API immediately, but PowerSync
  keeps streaming until the access token's `exp`.
- **F4: SDK retry cadence.** After the API became reachable again, the queue drained in about 5 s (Kotlin 3, 4, 11),
  consistent with the SDK's default retry delay. Batches are retried as a whole; the server's per-op idempotency makes
  that safe.
- **F5: A refresh-token bug found and fixed.** A grace-window retry rotated `previous_hash` away from the original
  token, so later reuse of that token was answered `refresh_invalid` instead of revoking the session. Fixed in
  `auth.py`; covered by `test_refresh_rotates_and_detects_reuse`.

## Not verified here

- **Swift client:** [ClockClient.swift](../../pg-powersync/clients/swift/Sources/ClockClient/ClockClient.swift) was
  not compiled or run (Apple-only SDK, no macOS host). It mirrors the verified Kotlin contract.
- **Android app on a device or emulator:** the SDK ran on the JVM. Android-specific storage (Keystore) and background
  scheduling exist in the previous POC (`poc/android/app`) but were not re-run against this stack.
- **Real AWS:** SNS and SQS were exercised with moto. The live stack uses a log publisher instead of real topics, and
  IAM is not modelled.
- **Multi-day offline periods with large backlogs, and load:** reconnection was tested after minutes offline, the
  `LATE_SYNC` rule is unit-tested, and the largest batch was 12 punches. No load or soak test was run.
- **WAL retention while PowerSync is down for a long time:** not tested.
- **Latency figures** are from a single Windows host with Docker Desktop. They are not production numbers.

## Phase 1 (C1/C2): tests written, NOT RUN

Added on branch `feat/punch-preservation-and-scope-integrity` and **not executed**; nothing above covers them:
`backend/tests/test_punch_preservation.py`, `backend/tests/test_api_contract.py`, the Phase 1 block in
`backend/tests/test_domain.py`, the e2e test `test_quarantined_punch_is_stored_server_side_and_never_streamed`, and
Kotlin scenarios 13–19 (`reassign-crash` / `reassign-resume` added to `scripts/kotlin.ps1`). Coverage matrix:
[punch-preservation.md](punch-preservation.md).

## Phase 1.1: tests written, NOT RUN

Nothing in this section has been executed or compiled. Each test names the invariant it protects in its docstring
or comment.

| Finding | Backend (pytest, real PostgreSQL) | Kotlin | Swift |
|---|---|---|---|
| R1 reassignment failure recovery | — | scenario 21 (enrollment failure: ENROLLING kept, reconnect, same request id) | — (logic mirrors Kotlin; not compiled) |
| R2 protocol downgrade | `test_negotiated_protocol_is_echoed` (6 header variants), `test_downgraded_client_*` | `AcknowledgementTest` (protocol cases); scenario 20 (stub legacy backend: queue kept, INCOMPATIBLE_BACKEND, automatic recovery) | `AcknowledgementTests` (protocol cases, incl. boolean/string) |
| R3 availability | — | scenario 24 (status ADOPT_SERVER_SCOPE, refused punch, offline adoption, next punch applied) | — |
| R4 lost enrollment response | `test_enrollment_recovery.py` (8 tests incl. 2 concurrency), `test_enrollment_request_id_recovers_over_http` | scenario 22 | — |
| R5 legacy capture scope | `test_13a`–`13h` (default, opt-in, pre-migration, move, re-enrollment, stamped, hash replay, migration), `test_scope_decision_never_widens_scope`, e2e `test_legacy_op_is_quarantined_by_the_stack_default` | scenario 15 (updated) | — |
| R6 employee status concurrency | `test_concurrency.py` (3 tests, independent connections) | — | — |
| R7 acknowledgement integrity | — | `AcknowledgementTest` (21 cases) | `AcknowledgementTests` (22 cases) |
| R8 Swift serialization | — | — | `PayloadJSONTests` (6 cases) |
| R9 reassignment crash consistency | — | scenario 23 (concurrent complete), scenario 25 (two processes: crash after token persistence, idempotent resume), scenario 19 (crash in DRAINING) | — |

Runner changes:
- `scripts/kotlin.ps1` now also runs `gradle test`, plus the `reassign-crash-enrolling` / `reassign-resume-enrolling`
  pair.
- The pre-capture suites (`test_clocks.py`, `test_integrations.py`) run with the explicit `stable_device` opt-in.
- The e2e helper stamps capture from the token.

## Phase 1.2: tests written, NOT RUN

Nothing in this section has been executed or compiled locally. CI results, if any, are reported separately, and
none of the existing workflows covers `pg-powersync/`.

| Finding | Backend | Kotlin | Swift |
|---|---|---|---|
| R10 cross-tenant reconnection | — | `SyncGateTest`; scenario 18 extended (blocked clearing: database stays tenant A, deferred and recorded reconnect, app `connect()` and credential fetch refused, no tenant-B rows, tenant-A data intact, `resume()` stays blocked; after export: tenant B activated and synced, recovery OK) | `RecoveryTests.testSyncGate` |
| R11 enrollment recovery eligibility | `test_no_recovery_once_the_access_token_was_used`, `test_first_use_is_recorded_once_by_api_requests`, `test_first_use_is_recorded_by_refresh`, `test_recovered_session_becomes_ineligible_after_its_first_use` | — | — |
| R12 per-database locks | — | scenario 27 (a slow enrollment on one database does not block another; registry empty afterwards) | `RecoveryTests.testTransitionLocksArePerDatabaseAndBounded` |
| R13 initial enrollment recovery | (server path covered by `test_enrollment_recovery.py`) | scenario 28 (lost response after commit, new `AuthClient` instance recovers the same identity, journal holds no code, code stays single-use) | `RecoveryTests.testEnrollmentJournalIsDurableAndHoldsNoCode` |
| R14 reconnect failures | — | scenario 26 (step failure + reconnect failure recorded with the original kept; `ReconnectFailed` after a good switch; `RETRY_RECONNECT`; `resume()` recovers) | — (logic mirrors Kotlin) |

## Phase 1.3: tests written, NOT RUN

Proposed execution: [verification-plan.md](verification-plan.md) (the workflow is a draft, not active).

| Finding | Kotlin | Swift |
|---|---|---|
| R15 transmitted credential is gated | `GatedSenderTest` (initial, forced refresh into another tenant after 401 never sent, same-tenant location change sent, concurrent replacement after gating not sent, no refresh on non-401) | `GatedSenderTests` (same cases) |
| R16 journal persistence errors | `EnrollmentJournalTest` (missing, corrupted, unreadable, failed write, failed cleanup, refusal before transmission) | `EnrollmentJournalTests` (missing, corrupted, unreadable, failed write, refusal before transmission; cleanup failure not simulated) |
| R17 original code required | `EnrollmentJournalTest` (mismatch refused, stays pending until abandoned, legacy entries accepted); scenario 28 extended; scenario 29 (demo `Device.enroll()` across a restart) | `EnrollmentJournalTests.testPendingAttemptRequiresTheOriginalCode`, `RecoveryTests` journal case |

Verification preparation: `REQUIRE_DATABASE=1` / `REQUIRE_STACK=1` turn skipped integration and e2e tests into
failures.
