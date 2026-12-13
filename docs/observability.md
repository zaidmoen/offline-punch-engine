# Observability, tracing and troubleshooting runbook

Decision record: [ADR-005](adr/ADR-005-observability.md). Everything here is implemented and tested unless
marked **proposed**.

## Correlation across the punch lifecycle

```mermaid
sequenceDiagram
  participant L as Local SQLite (outbox)
  participant E as Client SyncEngine
  participant A as API
  participant D as DynamoDB
  participant C as CDC projector
  Note over L: op_id + seq created in T1 (stable across retries)
  E->>E: cycle starts: trace_id = new (SyncEvent.CycleStarted)
  E->>L: claimBatch -> UPLOADING
  E->>A: POST /v1/sync/push  traceparent: 00-<trace_id>-<span>-01
  A->>A: log http + op_result {trace_id, op_id, status, rev, device_id, seq}
  A->>D: TransactWriteItems, OP#op_id stores trace_id of the attempt that committed
  A-->>E: results + traceparent echoed
  E->>L: applyResults (ACKED rev) -> SyncEvent.OpAcknowledged {trace_id, op_id, localAgeMs}
  E->>A: GET /v1/sync/pull
  E->>L: applyPull -> SyncEvent.PullCompleted {reconciled}
  D-->>C: stream record (rev)  -> punch_cdc_* metrics, rev_lag in /v1/admin/projection/status
```

Stable identifiers:

- `op_id`: one per local operation, identical on every retry.
- `punch_id`: one per punch.
- `trace_id`: one per sync cycle. The trace of the attempt that committed is stored on the op record.
- `rev`: the authoritative position in the location feed.
- `device_id` + `seq`: FIFO position per device.

## Metrics

| Metric | Source | Use |
|---|---|---|
| `punch_ops_total{status,code}` | API | Success, duplicate and rejection rates by code |
| `punch_http_request_duration_seconds{route}` | API | p50/p95/p99 via `histogram_quantile` |
| `punch_contention_retries_total` | API | Hot-location contention |
| `punch_backend_errors_total{kind}` | API | throttled / unavailable / unreachable / subscribers_full |
| `punch_auth_failures_total{code}` | API | Spikes = clock problems, theft (`refresh_reused`) or a revoked fleet |
| `punch_rate_limited_total{route}` | API | Misbehaving clients |
| `punch_sse_subscribers`, `punch_notifications_{published,sent,coalesced}_total` | API | Notification delivery and backpressure |
| `punch_reconcile_mismatches{kind}` | API | missing / unexpected / conflicting / journal_gap after each check |
| `punch_cdc_lag_seconds`, `punch_cdc_records_applied_total`, `punch_cdc_poison_records_total`, `punch_cdc_poll_failures_total` | CDC | Projection health (Option B) |
| Client `SyncMetrics.snapshot()` | Kotlin / Swift | `outbox_pending`, `outbox_oldest_pending_age_ms`, `outbox_stuck`, `outbox_awaiting_reconciliation`, `ack_latency_ms_p50/p95/p99`, `cycle_ms_p*`, `retries_scheduled`, `notifications_received`, `skipped_<reason>` |

Exporting client metrics to a backend is **proposed**. Today they are in memory and returned by `snapshot()`.

Optional dashboards: `docker compose --profile observability up -d`, then Grafana at
http://127.0.0.1:13000 (anonymous viewer, loopback only) and Prometheus at http://127.0.0.1:19090.

## Log format (real lines from the local load run)

```json
{"ts":"2026-12-13T15:26:18.264+00:00","level":"info","logger":"punchclock.sync","msg":"op_result","trace_id":"e9c98c58e283deac4bf60ad32d73781a","span_id":"d229af8a75b9a2cf","op_id":"f0834a8c-182b-4269-b474-7a95e9a724dc","status":"APPLIED","code":null,"rev":780,"device_id":"dev_ed5e3fd7f8edf172","tenant_id":"load-e1fb2145","location_id":"loc-0","seq":19}
{"ts":"2026-12-13T15:26:18.265+00:00","level":"info","logger":"punchclock.api","msg":"http","trace_id":"e9c98c58e283deac4bf60ad32d73781a","span_id":"d229af8a75b9a2cf","method":"POST","route":"/v1/sync/push","status":200,"duration_ms":90.4}
```

That run produced 10,971 `op_result` lines. A `grep eyJ` over the container log (the JWT prefix) found no
match. Redaction is also unit-tested.

## Runbook

All admin calls need the admin key, which is local only. In production, put these behind SSO.

### 1. "An employee says their punch is missing"

1. On the device, open the diagnostics screen. **Proposed UI**; the data is already available from
   `PunchStore.punches()` and `diagnostics()`.
   - The punch is listed as PENDING with high `attempts`: the device has not uploaded it. Check connectivity,
     `skipped_offline` and `skipped_budget_exhausted`, and `ReauthRequired`. The outbox is never discarded.
   - It is listed as REJECTED: read the code, for example `EMPLOYEE_NOT_AT_LOCATION`. Fix the directory and
     re-record it as a new operation.
   - It is listed as SYNCED: it is in the authoritative feed. Look at the reporting path instead.
2. With the device's `op_id`, call `GET /v1/admin/tenants/{t}/ops/{op_id}`:
   - `NOT_RECEIVED`: it never reached the server.
   - `COMMITTED` with `rev`, `journal_present`, `trace_id`: committed; `projected` shows Option B state.
3. Search logs by `trace_id` for that request's HTTP status and timing.

### 2. "A device keeps uploading the same operation"

- Logs: repeated `op_result` lines with the same `op_id` and status `DUPLICATE` are harmless idempotent
  retries. The cause is usually lost responses, such as a proxy timeout.
- Repeated `RETRY` with code `CONTENTION` or `BACKEND_UNAVAILABLE`: check `punch_contention_retries_total`
  and `punch_backend_errors_total`.
- Client side: the op is in `RETRY_SCHEDULED` with growing `attempts`; past 10 it counts as `outbox_stuck`.
  The retry budget bounds the request rate.

### 3. "Two workers processed the same operation"

- Expected outcome: one `APPLIED` and the rest `DUPLICATE` with the same `rev`.
  `test_concurrent_workers_same_op_produce_one_effect` proves this.
- If two different revisions exist for one punch, that is a correctness bug: `GET /v1/admin/integrity` and
  the `PUNCH#` guard should make it impossible. Escalate.

### 4. "The server committed but the client never got the response"

- The op record shows `COMMITTED`, while the client still has the op in `RETRY_SCHEDULED` (released after
  the transport error) or in `PENDING` (after a crash).
- The next cycle receives `DUPLICATE` with the original `rev`. The `trace_id` on the op record is that of the
  attempt that committed, so the lost-response attempt can be found.

### 5. "CDC is falling behind" (Option B only)

- `punch_cdc_lag_seconds` is rising, `rev_lag > 0` in `/v1/admin/projection/status`, or
  `punch_cdc_poll_failures_total` is increasing.
  - PostgreSQL down: writes continue. The projector resumes from its checkpoint when PostgreSQL returns
    (chaos-tested).
  - Poison records rising: inspect `cdc_dead_letters`.
  - Stream trimmed (>24 h): run `cli reconcile --repair` or `backfill`.
- `conflicting_total > 0` or `unexpected_total > 0` after reconcile: the projection disagrees with DynamoDB
  (for example, the source was restored). Rebuild: `truncate` + `backfill`. Derived rows are never rewritten
  in place.

### 6. "Acknowledged but not reconciled"

- The client shows ACKED (`outbox_awaiting_reconciliation > 0`). The op is committed, but no pull has
  completed since: the device is offline, the pull failed, or a personal device's pull filters the row.
- The row stays visible as ACKED, and the trigger prevents its removal until the authoritative row exists
  locally. The next successful pull reconciles it.
- If it persists while online, check pull errors (`retries_scheduled` with an `http` reason).
