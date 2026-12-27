# Failure scenarios

Each row says what happens and which test proves it. "Py" = `poc/backend/tests`, "E2E" = `poc/e2e`,
"Kt" = `poc/android/sync-core` tests, "Sw" = `poc/ios/PunchSync` tests, "PS-Kt" = `poc/android/powersync-check`.

| # | Scenario | Behaviour | Evidence |
|---|---|---|---|
| 1 | Punch while offline | Committed to the outbox in one transaction; shown as pending | Kt/Sw `offlinePunchesSurviveRestart…`, Py model test |
| 2 | Many punches offline | FIFO `seq` 1..n preserved end to end | Kt `manyPunchesAcrossBatchesAndPages`, Sw same |
| 3 | Process killed / device restart | SQLite WAL + FULL sync; outbox intact after `Runtime.halt(137)` | Kt `ProcessKillTest`, Sw/Kt restart tests, PS-Kt restart |
| 4 | Network drops mid-sync | Retry with jittered backoff; outbox untouched | Kt/Sw `RetryLater` paths, Py model (`request_lost`) |
| 5 | Response lost after server commit | Retry returns `DUPLICATE` with the same rev; one effect | Py `test_lost_response…`, Kt/Sw live tests, PS-Kt |
| 6 | Duplicate requests (proxy replays) | `DUPLICATE`, no second effect | Py model (`duplicate` fault) |
| 7 | Concurrent workers, same op | 1× `APPLIED`, 7× `DUPLICATE`, same rev | Py `test_concurrent_workers_same_op…` |
| 8 | Concurrent devices, same location/employee | Unique gap-free revs 1..20; employee state version = 8 | Py `test_concurrent_devices…` |
| 9 | DynamoDB transaction conflict | Server retries; after 8 attempts `RETRY` and the rest `NOT_ATTEMPTED` (FIFO kept), no partial write | Py `test_retryable_failure_stops…`, `test_transient_transaction_failure…` |
| 10 | Partial batch failure | Valid punches applied, invalid ones `REJECTED` and quarantined locally | Py `test_partial_batch_failure…`, Kt/Sw partial tests |
| 11 | Idempotency key reused with a different body | `IDEMPOTENCY_KEY_REUSED`, no effect | Py `test_idempotency_key_reuse…` |
| 12 | Expired access token | Refresh and one retry | Py `test_expired_access_token…`, Kt/Sw refresh tests |
| 13 | Revoked session / device | API 401 at once; client stops sync and keeps the outbox | Py revocation tests, Kt/Sw `revoked…` |
| 14 | Refresh token stolen and replayed | Session revoked after the grace window | Py `test_refresh_rotation_and_reuse_detection` |
| 15 | Forged / tampered / `alg=none` / wrong-aud JWT | 401 (API and PowerSync) | Py `test_forged…`, E2E `test_powersync_rejects…` |
| 16 | Cross-tenant read or write | Empty pull; `EMPLOYEE_NOT_FOUND`; PowerSync bucket scoped to tenant | Py/E2E isolation tests |
| 17 | Client smuggles `tenant_id` | 422 at the envelope; PowerSync ignores client parameters | Py `test_http_push_pull…`, E2E isolation |
| 18 | Device clock wrong | Offset correction or `FUTURE_TIME` clamp; raw time preserved | Py domain + `test_clock_skew_flags_are_persisted`, Kt/Sw offset tests |
| 19 | Out-of-order arrival across devices | Accepted, flagged `OUT_OF_ORDER` | Py domain |
| 20 | Out-of-order / duplicate CDC events | Converge; watermark shows gaps until filled | Py projection tests |
| 21 | PostgreSQL unavailable | No commit, checkpoint not advanced, recovery replays | Py `test_postgres_failure…` |
| 22 | Poison stream record | Parked in a dead-letter table; stream continues | Py `test_poison_events…` |
| 23 | Projection lost or partially deleted | `reconcile` detects; `--repair` / `backfill` restores from DynamoDB | Py `test_projection_recovery…` |
| 24 | CDC replay from the start | Idempotent; identical table | Py `test_checkpoint_replay…` |
| 25 | Ack received but authoritative row not yet pulled | Row stays visible as `ACKED`; removed only when pulled | Kt/Sw `acked…Visible…` |
| 26 | Naive at-most-once client (negative control) | Loses the punch, which shows why the outbox design is required | Py `test_at_most_once_client_would_lose_punches` |
| 27 | Revoked device still reads via PowerSync | **Gap:** readable until JWT expiry (≤ 10 min) | E2E `test_revocation_gap…` |

## New hardening scenarios (validation pending)

The following regression tests are added in `poc/backend/tests/test_sync.py`; they have not yet been executed.
The original evidence above is historical and is not a claim that these new cases pass.

| Scenario | Expected behaviour | Regression test |
|---|---|---|
| Indexed conflict or throttling on an op/guard action | Retry, not a false duplicate or permanent rejection | `test_indexed_cancellation_does_not_falsely_reject_punch` |
| Retry budget exhausted | Same FIFO batch remains retryable, no rejection record | `test_transient_cancellation_exhaustion_keeps_exact_fifo_batch` |
| Database response lost after commit | Original revision recovered, one journal row | `test_dynamodb_response_timeout_after_commit_recovers_original_result` |
| Employee assignment changes mid-request | Reject without committing the punch | `test_employee_reassignment_between_authorize_and_commit_blocks_write` |
| Session revoked or device moved mid-request | Authorization error without committing the punch | `test_session_revocation_between_authorize_and_commit_blocks_write`, `test_device_reassignment_between_authorize_and_commit_blocks_write` |
| Invalid transaction | Infrastructure error, not a false business rejection | `test_validation_cancellation_is_not_disguised_as_business_rejection` |
| Capacity error or transport timeout before commit | Retry safely with the same operation ID | `test_retryable_write_failure_before_commit_keeps_operation` |

See [ADR-002](adr/ADR-002-transaction-recovery.md) for the decision and remaining verification requirements.

## Recovery procedures

```mermaid
flowchart TD
  A[Alarm] --> B{Which?}
  B -->|IteratorAge / rev_lag rising| C[Check projector errors & PG health]
  C --> C1[PG down: restore; projector resumes from checkpoint]
  C --> C2[Stream trimmed >24h: run reconcile --repair or backfill, then reset-checkpoints]
  B -->|parked_poison_events > 0| D[Inspect cdc_dead_letters]
  D --> D1[Fix projector/schema; re-project from DynamoDB via reconcile --repair; mark RESOLVED]
  B -->|client REJECTED ops| E[Supervisor dashboard lists quarantined punches]
  E --> E1[Fix directory/assignment; resubmit as NEW op_id + same punch data, or record manual correction]
  B -->|ReauthRequired on device| F[Re-enroll device; export old outbox for review]
```

## Known limitations

- **Real devices.** Power loss during `fsync` is covered only by SQLite's documented guarantees and process-kill tests,
  not by a physical power-cut test.
- **Moving an outbox between devices.** After a revoked session, re-enrollment creates a new device. Transferring the
  old pending queue is a manual supervisor step in this POC.
- **Swift process kill.** Swift restart was simulated by close/reopen. Only the Kotlin side was killed at OS level.
