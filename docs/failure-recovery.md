# Failure recovery (Phase II)

This extends [failure-scenarios.md](failure-scenarios.md), which still applies. Every procedure here keeps
two rules:

- **No historical punch record is deleted or rewritten.** The DynamoDB journal is append-only. Projection
  rows are derived and are rebuilt, not edited.
- **Retries are bounded and classified.** Transient failures retry with backoff, a retry budget and
  `Retry-After`. Permanent ones are quarantined and kept for operators.

## Error classification

| Where | Class | Example | Behaviour |
|---|---|---|---|
| Server, per op | Permanent | `EMPLOYEE_NOT_FOUND`, `EMPLOYEE_NOT_AT_LOCATION`, `IDEMPOTENCY_KEY_REUSED`, `SEQ_REGRESSION`, `INVALID_OP` | `REJECTED`, stored on the op record (deterministic on retry); client quarantines it as REJECTED |
| Server, per op | Transient | `CONTENTION` (after 8 server attempts), `BACKEND_UNAVAILABLE` (throttled or unreachable store) | `RETRY` + `retry_after_seconds`; later ops `NOT_ATTEMPTED` (FIFO); earlier ops keep their acknowledgments |
| Server, request | Transient | Store throttled or down during a pull | 503 + `Retry-After` |
| Server, request | Auth | `token_expired` | Client refreshes once and retries |
| Server, request | Auth | `session_revoked`, `device_revoked`, `refresh_reused` | `ReauthRequired`; automatic sync stops; outbox kept |
| Server, request | Abuse | 429 `rate_limited`, 413, 411 | Client honours `Retry-After` |
| Client | Unknown outcome | Timeout, connection reset, lost response, process killed | Claimed ops go back to RETRY_SCHEDULED or PENDING; the same `op_id`s are re-sent; the server answers `DUPLICATE` with the original revision |
| CDC | Transient | PostgreSQL down | Nothing committed; checkpoint unchanged; capped jittered backoff |
| CDC | Poison | Unknown schema version, MODIFY/REMOVE of a punch, conflicting duplicate | Parked in `cdc_dead_letters`; the stream continues |

## Recovery flow

```mermaid
flowchart TD
  F[Failure detected] --> K{Kind}
  K -->|client: unknown outcome| C1[ops back to PENDING / RETRY_SCHEDULED] --> C2[resend same op_ids] --> C3[DUPLICATE or APPLIED, one revision each]
  K -->|client: permanent reject| R1[REJECTED kept + diagnostics] --> R2[operator fixes directory] --> R3[punch re-recorded as a new op]
  K -->|client: reauth| A1[sync paused, punching continues] --> A2[re-enroll / IdP exchange] --> A3[onReauthenticated -> manual sync]
  K -->|client: stuck ops| S1[attempts >= 10 -> outbox_stuck metric] --> S2[runbook: check op diagnostics by op_id]
  K -->|store throttled / down| T1[RETRY or 503 + Retry-After] --> T2[client backoff within budget] --> T3[resume when store recovers]
  K -->|projection behind| P1[rev_lag / punch_cdc_lag_seconds alarm] --> P2[restore PG or projector] --> P3[resume from checkpoint]
  K -->|projection disagrees| P4[reconcile: missing -> repair; conflicting/unexpected -> rebuild] --> P5[truncate + backfill from DynamoDB]
  K -->|journal gap| J1[/v1/admin/integrity reports missing revs/] --> J2[incident: restore DynamoDB from PITR; never renumber]
```

## Detectors and procedures

| Condition | Detector | Procedure |
|---|---|---|
| Missing authoritative record (reported by a user) | `GET /v1/admin/tenants/{t}/ops/{op_id}` = `NOT_RECEIVED`; device diagnostics | Device still holds the op: let it sync, or check `ReauthRequired` / offline state |
| Stale client revision | Client `cursor` vs. `hello` rev on the SSE stream; `skipped_*` counters | The next pull catches up; resetting the cursor to 0 re-downloads idempotently |
| Interrupted sync | UPLOADING rows at start-up | Automatic: returned to PENDING on store open |
| Local pending operations | `outbox_pending`, `outbox_oldest_pending_age_ms` | Alert when p99 age exceeds 24 h on connected devices |
| Acknowledged but not reconciled | `outbox_awaiting_reconciliation` | Next successful pull; the trigger forbids removal before then |
| Projection inconsistency | `reconcile`: `missing_total`, `unexpected_total`, `conflicting_total` | Missing: `--repair`. Unexpected or conflicting: truncate + backfill |
| Revision gaps in the journal | `/v1/admin/integrity` (`punch_reconcile_mismatches{kind="journal_gap"}`) | Should be impossible (counter and journal share one transaction); treat as data loss and restore from PITR |
| Repeated operation failures | `ops_deferred`, `retries_scheduled`, `outbox_stuck`; server `punch_ops_total{status="RETRY"}` | Runbook items 2 and 5 in [observability.md](observability.md) |

The admin diagnostics return operation ids, revisions, device ids, stages and trace ids. They do not return
employee identifiers or punch times.

## Incident found during Phase II

The local DynamoDB Local container restarted (in-memory, so empty) while the PostgreSQL volume survived. New
punches reused revision numbers 1..n for the same feeds.

- **Behaviour:** the projector parked them as conflicting duplicates. That is safe: nothing was overwritten.
- **Gap:** `reconcile` compared only revision sets and reported 0 mismatches.
- **Fix:** reconcile now compares `punch_id` per revision and reports `conflicting_total` with the action
  "rebuild projection". Regression test: `test_reconcile_detects_conflicting_rows_after_authoritative_reset`.
- **Production analogue:** restoring the DynamoDB table from a point-in-time backup without rebuilding the
  projection. The procedure is now explicit: restore, then rebuild the projection from the restored table.
