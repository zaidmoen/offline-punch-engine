# Testing report

Every number on this page comes from a run on 2026-12-13. Raw output is in [`test-evidence/`](test-evidence). Nothing
here was run against real AWS or on a physical device.

## Environment

| Item | Value |
|---|---|
| Host | Windows 11, Docker Desktop |
| DynamoDB | `amazon/dynamodb-local` 2.6.0 (**emulator**) |
| PostgreSQL | 16 with `wal_level=logical` (container) |
| PowerSync | `journeyapps/powersync-service` self-hosted, Postgres bucket storage (container) |
| Python | 3.12.8, pytest 8.3.5, Hypothesis |
| Kotlin | 2.3.0 on JDK 17 (`gradle:8.10.2-jdk17` container), xerial sqlite-jdbc |
| Swift | 6.0 on Linux (`swift:6.0` container), system SQLite |
| Android | AGP 8.7.3, compileSdk 35: build and lint only |

Reproduce: `poc/scripts/up.sh --powersync && poc/scripts/test.sh`. See [`poc/README.md`](../poc/README.md).

## Results

| Suite | Kind | Result | Log |
|---|---|---|---|
| Backend: domain, auth, sync, projection, HTTP and model-based | Integration vs DynamoDB Local + PG | **47 passed** | [backend-pytest.log](test-evidence/backend-pytest.log) |
| End-to-end stack incl. PowerSync | Integration vs compose stack | **7 passed** | [e2e-pytest.log](test-evidence/e2e-pytest.log) |
| Kotlin `sync-core` | Unit (fake server) + live API + OS process kill | **13 passed** | [kotlin.log](test-evidence/kotlin.log) |
| PowerSync Kotlin SDK 1.16.3 check | Official SDK (JVM) vs local PowerSync | **all 6 checks passed** | [kotlin.log](test-evidence/kotlin.log) |
| Swift `PunchSync` | XCTest (fake server) + live API | **9 passed** | [swift.log](test-evidence/swift.log) |
| Android `app` | `assembleDebug` + `lintDebug` | APK built; lint 0 errors, 4 warnings | earlier run, not in the log set |
| TypeScript prototype (existing, ADR-001) | Unit, integration, simulation | typecheck OK; 11 unit, 8 integration, sim 10 runs passed | earlier run in a `node:22` container |
| First PowerSync spike (`experiments/powersync`) | pytest | 4 passed, 1 skipped | earlier run |

The capture script exited with code 1 because of a malformed `tail` command in its last step, after all suites had
written their logs. No test failed.

**Correction made during this review.** The Kotlin live test used to `return` early when `API_URL` was unset, which
JUnit reports as PASSED. It now uses `Assumptions.assumeTrue`, so it reports SKIPPED. Both cases were re-run: without
`API_URL` the result is `SKIPPED`; with the stack running it is `PASSED`. The Kotlin log above is from that re-run.
The Swift live test already used `XCTSkip`.

## Coverage of the required scenarios

| Scenario | Tests |
|---|---|
| Offline punch creation, many offline punches | `test_offline_batch_is_applied_in_order_with_gap_free_revisions`; Kotlin/Swift `offlinePunchesSurviveRestartAndSyncInFifoOrder`, `manyPunchesAcrossBatchesAndPages`; model test |
| Device restart | Kotlin/Swift restart tests; Kotlin `ProcessKillTest` (`Runtime.halt(137)` in a child JVM); PowerSync SDK close/reopen |
| Network loss during sync | Model test fault `request_lost`; Kotlin/Swift transport failures |
| Duplicate requests | Model test fault `duplicate`; `test_concurrent_workers_same_op_produce_one_effect` |
| Lost server responses | `test_lost_response_retry_is_idempotent`; model fault `response_lost`; Kotlin/Swift `lostResponse…`; live tests; PowerSync SDK check |
| Out-of-order events | Domain `OUT_OF_ORDER` flag; `test_duplicate_and_out_of_order_delivery_converge`; `test_watermark_tracks_gaps_from_out_of_order` |
| Concurrent requests and workers | `test_concurrent_workers_same_op_produce_one_effect` (8 threads); `test_concurrent_devices_same_location_get_unique_contiguous_revisions` (20 punches, 4 devices) |
| Transaction failures | `test_retryable_failure_stops_the_batch_to_preserve_fifo`; `test_transient_transaction_failure_is_retried_server_side`; Kotlin `failedTransactionLeavesNoPartialLocalState`; Swift `testRolledBackTransactionLeavesNoTrace` |
| Authentication failures, expired credentials | `test_forged_and_tampered_tokens_rejected`; `test_expired_access_token_and_refresh`; `test_refresh_rotation_and_reuse_detection`; `test_session_and_device_revocation`; `test_http_auth_failures`; e2e `test_powersync_rejects_forged_and_expired_tokens`; Kotlin/Swift refresh and revocation tests |
| Cross-tenant access | `test_tenant_isolation_on_read_and_write`; `test_cross_tenant_read_attempt_via_http`; e2e `test_powersync_tenant_and_scope_isolation` |
| PostgreSQL projection failures | `test_postgres_failure_does_not_advance_checkpoint`; `test_poison_events_are_parked_and_stream_continues` |
| CDC replay | `test_checkpoint_replay_is_idempotent` |
| Projection recovery | `test_projection_recovery_by_backfill_and_reconcile`; e2e `test_projection_status_and_reconcile_endpoints` |
| Clock skew | Domain skew/clamp tests; `test_clock_skew_flags_are_persisted`; Kotlin/Swift clock offset tests |
| Server reconciliation | Kotlin/Swift `ackedOpStaysVisibleUntilAuthoritativeRowIsPulled`; e2e Option C pull path |
| Partial batch failures | `test_partial_batch_failure_keeps_valid_punches`; Kotlin/Swift partial-batch tests |

### Model-based and property-based tests

- `test_model_offline_punches_survive_faults_and_restarts`. Hypothesis generates sequences of punches, client restarts
  and sync attempts through a `FaultyTransport`. The transport loses requests, loses responses, duplicates requests and
  returns 503. Invariant after a final clean sync: the server journal holds **exactly** the punches the user recorded,
  once each, in device FIFO order, with gap-free revisions, and the client outbox is empty.
- `test_model_fault_injection_is_effective`. A non-vacuity check: the generated runs do inject each fault kind.
- `test_at_most_once_client_would_lose_punches`. A negative control: a naive client that deletes before the ack
  loses punches under the same faults. This shows the harness can detect the bug the outbox prevents.
- `test_state_machine_invariants` (domain). A property test over arbitrary punch sequences.

## Measurements (DynamoDB Local, not AWS)

Twenty sequential punches, each timed from `POST /v1/sync/push` to the stage completing. Two runs:

| Stage | Run 1 p50 / p95 / max | Run 2 (evidence log) p50 / p95 / max |
|---|---|---|
| DynamoDB commit ack | 312 / 375 / 390 ms | 297 / 313 / 328 ms |
| + PostgreSQL projection visible | 593 / 656 / 1094 ms | 578 / 609 / 610 ms |
| + PowerSync delivered to a client stream | 859 / 954 / 1625 ms | 844 / 875 / 891 ms |

- **CDC catch-up:** 10 punches projected in 578 ms (backend test run 1).
- **PowerSync Kotlin SDK scenario:** offline → restart → lost response → sync took 7620 ms (run 1) and 8574 ms
  (run 2). The SDK's retry delay after the injected failure accounts for most of it.

The local CDC runner sleeps 200 ms between empty stream polls, and DynamoDB Local runs on Docker Desktop. These figures
show the **relative** cost of each stage. They do not predict AWS latency.

## Not tested

- Real AWS: DynamoDB, Streams + Lambda event source mapping, IAM.
- Android app on an emulator or device (no KVM on the host). Covered: Keystore token store, WorkManager worker and the
  connectivity callback compile and lint only.
- iOS adapters: Keychain, BGTaskScheduler and NWPathMonitor are behind `canImport` and were not compiled (no macOS/Xcode).
- PowerSync Swift SDK connector: written, not compiled.
- AppSync: not built or run.
- Load, soak, battery and data-usage testing.
- Physical power loss during an SQLite commit.

## CI

[`.github/workflows/offline-sync-poc.yml`](../.github/workflows/offline-sync-poc.yml) runs the same stack on
`ubuntu-latest`. Results for the pushed branch are reported in the delivery notes. A CI run was not used to produce
any number on this page.

---

# Phase II results (branch `feat/sync-engine-architecture-hardening`)

All runs on 2026-12-13, same host. Raw logs: [`test-evidence/phase2/`](test-evidence/phase2).

| Suite | Kind | Result | Log |
|---|---|---|---|
| Ruff static analysis | Lint (backend, tests, harnesses) | clean | backend-pytest.log |
| Backend | Unit + integration vs DynamoDB Local + PG (incl. SSE over real uvicorn) | **66 passed** on a freshly created stack (Phase I: 47) | backend-pytest.log |
| End-to-end incl. PowerSync | Integration vs compose stack | **7 passed** | e2e-pytest.log |
| Chaos | **Real** container kill / pause / stop | **5 passed** | chaos-pytest.log |
| Kotlin `sync-core` | Unit (virtual time, fakes) + real SQLite + 2 OS-level process kills + live API + live SSE | **36 passed** (Phase I: 13) | kotlin.log |
| Swift `PunchSync` | XCTest on Linux incl. live API and live SSE | **19 passed** (Phase I: 9) | swift.log |
| Android `app` | `assembleDebug` + `lintDebug` with the coordinator wiring | built, lint passed | android.log |
| PowerSync Kotlin SDK check | Official SDK vs local service | compiled; run in CI | CI |
| Shadow replay | 3 seeds, isolated `shadow_*` tables (simulated reference model) | 0 missing, 0 duplicate effects | shadow.log |
| Load | 8 scenarios (run 1) + 14-run controlled A/B (run 2) + polling vs SSE | every run verified exactly-once and gap-free | `poc/load/results/` |

## Defects found and fixed during Phase II (with regression tests)

1. **Reconciliation blind to content conflicts.** It compared revision numbers only.
   - Found when DynamoDB Local restarted empty while the PostgreSQL volume survived.
   - Fix: compare `punch_id` per revision and report `conflicting_total`.
   - Test: `test_reconcile_detects_conflicting_rows_after_authoritative_reset`.
2. **Silently bypassed decorator (LSP).**
   - A transport decorator overriding the old two-argument `push` was skipped once the engine called a new
     overload. `LiveApiTest` caught it.
   - Fix: one `push(ops, token, traceparent)` method.
3. **Live test reported PASSED when skipped.** Fixed in Phase I wrap-up; still enforced.
4. **Claimed batch stuck after token refresh.** Found in review before the first run: a claimed batch would
   stay UPLOADING after `token_expired`. Fix: release claimed ops on any request failure.
5. **Safety-net timer could be postponed forever** by irrelevant triggers.
   - Fix: an armed timer is only ever moved earlier.
   - Test: `eventDrivenIgnoresDuplicateNotificationsAndRecoversLostOnesByFallbackPoll`.
6. **Debounced hints consumed the retry budget.** Caught before release by reasoning, then tested:
   `debouncedHintsDoNotConsumeTheRetryBudget`.
7. **Op diagnostics crashed when the projection schema was missing.**
   - This was the intermittent failure seen on the first run after a fresh stack.
   - Fix: the endpoint degrades to `projected: null`.
   - Test: `test_op_diagnostics_degrade_when_the_projection_is_unavailable`.
8. **Pulling on every notification cost more requests than polling at high write rates.** Measured.
   - Fix: a 2 s client debounce.
   - Tests: `notificationBurstsAreDebouncedIntoOnePull` (Kotlin), `testNotificationBurstsAreDebounced` (Swift).

## Not run in Phase II

- AWS.
- Physical devices.
- Android emulator.
- iOS adapters on Apple hardware.
- PowerSync Swift SDK.
- Battery and data-usage measurements.
