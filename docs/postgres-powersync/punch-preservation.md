# Phase 1: punch preservation (C1) and capture-scope integrity (C2)

Branch `feat/punch-preservation-and-scope-integrity`, based on `9358204`.
**Status: implemented, NOT compiled, NOT run.** Every test added here is marked NOT RUN. The evidence logs in
[evidence/](evidence) predate this change and prove nothing about it.

## Problem (from the audit)

- **C1:** a validly formed, authenticated punch that could not be applied (unknown or inactive employee, reused
  punch id) was answered `REJECTED`. The server kept only a result code in `processed_ops`, and the device kept the
  only copy in a local-only table that the documented location switch wiped.
- **C2:** an op carried no location. The server booked it at the location of the token used **at upload time**,
  so a device moved with queued punches could book them at the new location. The seeded employee `e101` exists at
  both `loc-a1` and `loc-a2`.

## Decisions

| # | Decision | Why |
|---|---|---|
| D1 | New server-only table `punch_review_queue`, not rows in `punches` | `punches` is published to PowerSync and has an FK to `employees(tenant, location, employee)`, so it cannot hold unknown employees, and every row would reach devices. A separate table keeps review data server-only and leaves attendance semantics untouched. |
| D2 | Review record + `processed_ops` result in **one transaction** (`ClockService._quarantine`) | Atomic acknowledgement; replay returns the same `review_id`; `UNIQUE (tenant_id, op_id)` backs this up. |
| D3 | Inactive employee → `QUARANTINED`, `EMPLOYEE_INACTIVE`, `review_status = NEEDS_REVIEW`. No clock change, no punch row, no outbox event. | Business decision given for Phase 1. **Provisional POC policy: requires product confirmation.** |
| D4 | Ops carry an optional `capture: {tenant_id, location_id, device_id}`, stamped in the punch's own SQLite transaction | The scope at record time must be immutable and travel with the op. It is data only: the server authorizes from the JWT and the `devices` row, and capture can only keep an op from being applied (`domain.scope_decision`). |
| D5 | Same tenant, other location → `QUARANTINED SCOPE_MISMATCH`, with no employee lookup | The punch is never applied at the new location, even when the employee exists there (e101), and existence is not probed. The tenant may see its own punch in review. |
| D6 | Other tenant → `REJECTED CAPTURE_SCOPE_FOREIGN` with `stored_for_review: false`; nothing stored except the ledger result code | Storing it under tenant B would disclose tenant A's data to B, and B's token cannot authorize writing to A. The device keeps it locally and the reassignment guard protects it. A DB `CHECK (capture_tenant_id IS NULL OR capture_tenant_id = tenant_id)` enforces this. |
| D7 | **Superseded in Phase 1.1 by [ADR-002](adr/ADR-002-legacy-capture-scope.md): the default is now `quarantine`, and `stable_device` also requires `scope_history_complete`.** Original: legacy ops (no capture) under `LEGACY_CAPTURE_POLICY=stable_device` (default) are applied only if the device record never changed scope (`devices.scope_changed_at IS NULL`, set by a trigger) and the op does not predate the device identity (`device_time ≥ created_at − MAX_CLOCK_SKEW`). Otherwise `CAPTURE_SCOPE_UNKNOWN`. `quarantine` preserves every legacy op. | A location is never inferred from a token issued after a move. Old clients keep working during rollout. Switch to `quarantine` once every client sends capture. |
| D8 | `QUARANTINED` is returned only for `X-Clock-Protocol: 2`. Protocol-1 clients get `REJECTED` + the same `code` + `stored_for_review: true`. | Old clients treat unknown statuses as "retry", which would block their queue forever. They already treat `REJECTED` as permanent. The stored result is canonical; only rendering differs. |
| D9 | `_apply` re-reads the `devices` row `FOR SHARE` before claiming the op. If it no longer grants the token's scope → `RETRY DEVICE_SCOPE_CHANGED`, nothing written. | Closes the window between `verify()` and the write. A concurrent `UPDATE devices` waits for in-flight ops. |
| D10 | Reassignment guard in the client library (`DeviceReassignment`, `DeviceScopeStore`), persisted in local-only `device_scope` | One state row gates `PunchRepository.punch` inside the same SQLite write transaction, so the check cannot race a punch, and the state survives restarts. Draining uses the SDK's normal `uploadData`; there is no second upload engine. |
| D11 | Same-tenant switch: `disconnectAndClear(clearLocal = false)`, which keeps local-only records. Cross-tenant switch: full clear, allowed only after every record without a server copy is exported (`exportUnpreserved` + `markExported`). | Never wipe a possible only copy. Never leave tenant-A data on a tenant-B device. `clearLocal` was verified in the Kotlin SDK 1.16.3 source (`PowerSyncDatabase.disconnectAndClear`). |
| D12 | Connector dequeues only after a result for **that** op (position + `op_id`). Local records get a deterministic id `crud-<clientId>`. The Swift client no longer treats a non-JSON 2xx as an acknowledgement. | Direct prerequisite of "do not discard until the durable server acknowledgement is confirmed". This pulls in audit items L1, L4 and the acknowledgement half of H5, nothing more. |

Out of scope (later phases): the review **resolution** workflow (apply or dismiss), outbox events for review
records, H1 refresh grace, M2 Swift actor re-entrancy, and the Swift compile.

## Data flow

Before:
```
punch -> ps_crud{op} -> API: employee? no -> REJECTED (result only) -> device rejected_uploads (wiped on switch)
                          location := token at upload time
```
After:
```
punch(+capture, refused unless device_scope=ACTIVE) -> ps_crud{op+capture}
  -> API: devices row FOR SHARE (must grant token scope, else RETRY)
       -> claim processed_ops
       -> scope_decision: foreign tenant -> REJECTED (no copy) | other location / unknown legacy -> QUARANTINED
       -> employee: missing -> QUARANTINED NOT_FOUND | inactive -> QUARANTINED INACTIVE
       -> punch_id reused -> QUARANTINED | else apply as before (unchanged)
  -> connector: result per op_id; QUARANTINED/REJECTED recorded locally BEFORE complete()
```

```mermaid
sequenceDiagram
  participant UI
  participant L as SQLite (device_scope, punches, ps_crud)
  participant C as ClockConnector
  participant A as Clock API
  participant P as PostgreSQL
  UI->>L: punch(): read device_scope (ACTIVE?) + insert punch with capture (one write tx)
  L->>C: uploadData(batch)
  C->>A: POST /v1/clock/upload  X-Clock-Protocol: 2  {op, capture}
  A->>P: SELECT devices FOR SHARE (scope still granted?)
  A->>P: INSERT processed_ops (claim)
  alt capture tenant != token tenant
    A->>P: result REJECTED CAPTURE_SCOPE_FOREIGN (ledger only)
  else other location / legacy unknown / employee missing or inactive / punch id reused
    A->>P: INSERT punch_review_queue + result QUARANTINED (same tx)
  else same scope, active employee
    A->>P: punch + clocks + outbox + result ACCEPTED (unchanged)
  end
  A-->>C: per-op results (+ review_id)
  C->>L: QUARANTINED/REJECTED -> rejected_uploads (server_preserved 1/0), then complete()
```

```mermaid
sequenceDiagram
  participant App
  participant R as DeviceReassignment
  participant L as SQLite
  participant SDK
  participant A as Clock API
  App->>R: begin()
  R->>L: device_scope ACTIVE -> SWITCHING/DRAINING (punches now refused)
  SDK->>A: drain ps_crud (old punches: ACCEPTED, or QUARANTINED SCOPE_MISMATCH)
  App->>R: complete(obtainNewTokens, reconnect)
  R->>L: ps_crud == 0 ? else ReassignmentBlocked(PENDING_UPLOADS)
  R->>SDK: disconnect(); re-check ps_crud
  R->>L: phase ENROLLING
  R->>A: obtainNewTokens() (enroll or refresh), tokens persisted
  R->>L: phase CLEARING
  alt other tenant and unexported records without server copy
    R-->>App: ReassignmentBlocked(UNEXPORTED_UNPRESERVED_RECORDS) (stays CLEARING)
  else
    R->>SDK: disconnectAndClear(clearLocal = !sameTenant)
    R->>L: device_scope := ACTIVE(new scope)
    R->>SDK: reconnect()
  end
  Note over R,L: crash at any point: resume() continues from the persisted phase
```

## PostgreSQL migration

All additive and idempotent, appended to [01-schema.sql](../../pg-powersync/db/01-schema.sql). `clockapi.cli seed`
re-applies it on every `up`, so existing volumes upgrade in place:

- `ALTER TABLE devices ADD COLUMN IF NOT EXISTS scope_changed_at timestamptz`. Existing rows stay NULL, meaning
  "never moved". That's correct, because no code path changed `devices.location_id` before Phase 1.
- `devices_track_scope_change()` + `CREATE OR REPLACE TRIGGER devices_scope_change BEFORE UPDATE` (PG ≥ 14).
- `CREATE TABLE IF NOT EXISTS punch_review_queue (...)` + partial index on open reviews.
- No change to `02-powersync.sql`: the publication and the `powersync_role` grants list tables explicitly.

Rollback SQL (data-preserving): `DROP TRIGGER IF EXISTS devices_scope_change ON devices; DROP FUNCTION IF EXISTS
devices_track_scope_change();`. Keep `punch_review_queue` and the column: they hold preserved punches.

## SQLite migration

None needed. PowerSync tables are views over JSON rows, so new columns read NULL on old rows:
- `punches.capture_*` NULL means a legacy op, sent without `capture`.
- `rejected_uploads.server_preserved` NULL means "no server copy known", treated as possibly the only copy.

`device_scope` is created empty. `DeviceScopeStore.initializeIfMissing(tokens)` adopts the stored token's scope at
app start, for new punches only. Nothing is deleted.

## API

Request (protocol 2):
```json
POST /v1/clock/upload   Authorization: Bearer <jwt>   X-Clock-Protocol: 2
{"ops":[{"op_id":"9b6c…","seq":42,
  "payload":{"punch_id":"1d2e…","employee_id":"e101","punch_type":"CLOCK_OUT","device_time":"2026-12-27T17:00:00Z"},
  "capture":{"tenant_id":"tenant-a","location_id":"loc-a1","device_id":"dev_1a2b3c"}}]}
```
Responses:
```json
{"results":[{"op_id":"9b6c…","status":"QUARANTINED","code":"SCOPE_MISMATCH","stored_for_review":true,
  "review_id":"7f3a…","punch_id":"1d2e…","review_status":"NEEDS_REVIEW","received_at":"…","server_time":"…"}],
 "server_time":"…","protocol":2}
```
- Protocol 1 (no header): same body with `"status":"REJECTED"`.
- Replay: same `review_id`, plus `"replayed":true`.
- Foreign tenant: `{"status":"REJECTED","code":"CAPTURE_SCOPE_FOREIGN","stored_for_review":false}`.
- Stale device record: `{"status":"RETRY","code":"DEVICE_SCOPE_CHANGED"}`.
- `ACCEPTED` and `DUPLICATE` are unchanged.

Admin (read-only): `GET /v1/admin/tenants/{tenant}/punch-reviews?status=NEEDS_REVIEW&limit=50`.

## Database cost per op

| Path | Added work | Expected impact (estimate, not measured) |
|---|---|---|
| Every op | 1 PK lookup on `devices` with `FOR SHARE` | Not measured (see [transactions-and-locking.md](transactions-and-locking.md) for what is documented vs hypothesised). A device reassignment waits for in-flight ops of that device. |
| Quarantine | 1 INSERT into `punch_review_queue` (PK + unique + partial index) instead of punch/clock/outbox writes | Cheaper than an applied punch |
| Applied op | none besides the device read | unchanged |

## Retention

`punch_review_queue` holds employee attendance evidence: keep at least as long as the attendance records (a legal
and product decision, not set here). It is not replicated. Resolved rows can be archived, never silently deleted.
`processed_ops` retention is unchanged (audit M9).

## Backward compatibility

| Combination | Behavior |
|---|---|
| Old client → new server | Legacy ops: D7. QUARANTINED is rendered REJECTED + `stored_for_review: true`, permanent and not retried. Hashes unchanged (`test_legacy_op_hash_is_unchanged_by_phase_1`). |
| New client → new server | Full Phase 1 behavior |
| New client → **old** server | Phase 1.1 (R2): the response has no `protocol`, so the client refuses the acknowledgement, **keeps every op queued** and reports `INCOMPATIBLE_BACKEND`; it resumes by itself once a protocol-2 server answers ([protocol-and-acknowledgements.md](protocol-and-acknowledgements.md)). (In Phase 1 these ops were dequeued as local `INVALID_OP` records.) |
| Processed before the upgrade | Replays return the stored result. Old `REJECTED EMPLOYEE_NOT_FOUND` results stay as they were; those punches exist only in the device's `rejected_uploads`, which the guard now protects. |

## Rollback

1. Roll back **clients first** (old clients work against the new server).
2. Then the server code. The schema can stay (additive). If required, drop only the trigger and function (SQL above).
3. Since Phase 1.1, a server rollback with protocol-2 clients deployed pauses their uploads (queue kept,
   `INCOMPATIBLE_BACKEND`) instead of discarding ops. Uploads resume after the server is restored.
4. Phase 1.1 schema additions (`devices.scope_history_complete`, `enrollment_codes.request_id`) are additive and can
   stay on rollback.

## Remaining risks

> Phase 1.1 status. The risks below were written for Phase 1. These are now addressed:
> - legacy heuristic: ADR-002, quarantine by default;
> - SCOPE_CHANGED availability: explicit states and `adoptServerScope()`, see
>   [reassignment-state-machine.md](reassignment-state-machine.md);
> - ENROLLING crash: scenario 25.
>
> Still open: the compile and run gap, Swift API names, device-only `CAPTURE_SCOPE_FOREIGN` / `INVALID_OP` records,
> and the missing review-resolution workflow.

- Nothing is compiled or run, on either client or the server.
- Swift uses SDK API names not verified against powersync-swift.
- D7's created_at heuristic relies on device time to *restrict* only. A v1 device re-enrolled without clearing,
  with a fast clock, can still have legacy ops applied in the new identity's scope. Mitigation: set
  `LEGACY_CAPTURE_POLICY=quarantine` after rollout.
- A device in `SCOPE_CHANGED` refuses punches until the app runs the reassignment, so the app must do that
  promptly. `CAPTURE_SCOPE_FOREIGN` and `INVALID_OP` records exist only on the device, until export.
- The review resolution workflow does not exist yet: reviews accumulate as `NEEDS_REVIEW`.
- The ENROLLING-phase crash path is implemented in `resume()` but no scenario exercises it. Scenario 19 covers a
  crash in DRAINING.

## Reviewer checklist

- [ ] `scope_decision` can only return a non-None reason for client input; the apply scope is always the token's.
- [ ] No path writes `punches`, `actual_clocks`, `clock_conflicts` or `outbox` for a quarantined op.
- [ ] `_quarantine` runs inside the same transaction as the `processed_ops` claim; `finish` stores its result.
- [ ] Legacy `op_hash` is byte-identical to pre-Phase-1 (no `capture` key).
- [ ] `punch_review_queue` is absent from the publication, grants and Sync Streams.
- [ ] `CAPTURE_SCOPE_FOREIGN` stores nothing but the ledger result code.
- [ ] `PunchRepository.punch` and `DeviceReassignment.begin` both mutate or read `device_scope` inside write transactions.
- [ ] `complete()` never clears while `ps_crud > 0`, and never clears cross-tenant with unexported unpreserved rows.
- [ ] The connector never calls `complete()` without a matching result per op.
- [ ] Protocol-1 clients never receive an unknown status.
