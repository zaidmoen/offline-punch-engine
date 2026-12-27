# Consistency: exactly-once effects under at-least-once delivery

Implementation: [clocks.py](../../pg-powersync/backend/clockapi/clocks.py), [domain.py](../../pg-powersync/backend/clockapi/domain.py),
schema [01-schema.sql](../../pg-powersync/db/01-schema.sql).

## Why delivery is at-least-once

The SDK keeps a batch until `uploadData()` returns normally. Any failure between our API's COMMIT and the device
receiving the response makes the SDK send **the same ops again**: network drop, process kill, 503, or a timeout.
Two tablets can also send observations of the same real-world event. The backend therefore has to turn repeated
delivery into a single business effect.

## One op = one transaction

```
BEGIN
  INSERT INTO processed_ops(tenant_id, op_id, device_id, request_hash) ON CONFLICT DO NOTHING RETURNING
    -> no row: already committed (or committing): wait on its row lock, then replay the stored result as DUPLICATE
       (same device + same request hash required, else REJECTED IDEMPOTENCY_KEY_REUSED)
  (Phase 1) devices row FOR SHARE must still grant the token scope  -> else RETRY DEVICE_SCOPE_CHANGED (nothing written)
  (Phase 1) capture scope: other tenant -> REJECTED CAPTURE_SCOPE_FOREIGN; other location or unknown legacy scope
            -> QUARANTINED (punch_review_queue, same tx)
  employee must exist and be active at (tenant, location) from the token -> else QUARANTINED EMPLOYEE_NOT_FOUND / EMPLOYEE_INACTIVE
  pg_advisory_xact_lock(tenant|location|employee)                 -> serializes concurrent punches of one employee
  punch_id must be new                                            -> else QUARANTINED PUNCH_ID_REUSED
  decide(): punch row, actual clock insert/update (version+1), conflict row
  outbox rows (SNS messages, dedup_key = code:clock:version | code:conflict:resolution)
  UPDATE processed_ops SET result
COMMIT
```

Database constraints hold even if the code is wrong:

| Constraint | Guarantees |
|---|---|
| `processed_ops` PK (tenant_id, op_id) | one effect per idempotency key |
| `punches` PK (punch_id) and UNIQUE (tenant_id, op_id) | a punch row exists at most once |
| `one_open_clock_per_employee` partial UNIQUE (`status='OPEN'`) | two concurrent clock-ins cannot both open a clock |
| CHECK `clock_out >= clock_in` | no negative shifts, including manager resolutions |
| FKs to `employees(tenant_id, location_id, employee_id)` | no clock data for an employee outside the location |
| `outbox.dedup_key` UNIQUE | one notification per clock version or conflict state |

Serialization failures, deadlocks and unique-constraint races are retried up to 3 times inside the API. After that
the op returns `RETRY` and the rest of the batch `NOT_ATTEMPTED`, so a device's later punch never overtakes an
earlier one.

## PostgreSQL commits, the client never receives the response

1. The API commits op X (`processed_ops` row with result `ACCEPTED`).
2. The response is lost. The POC injects this with `X-Debug-Fault: after-commit`, which commits and then answers 503.
3. The connector throws; the SDK keeps the batch.
4. The SDK calls `uploadData()` again with the same op_id, and the API returns the stored result as `DUPLICATE`.
5. The connector completes the batch. The write checkpoint then brings down the committed rows, which replace the
   optimistic row.

Verified at three levels:

- backend: `test_lost_response_after_commit_then_retry` (two punches, two clocks, two notifications);
- HTTP: e2e `test_lost_response_and_duplicate_delivery_over_http`;
- real SDK: Kotlin scenario 3 ("2 upload calls (first response lost); 3 rows in PostgreSQL, no duplicates").

No projection gate is needed. In the previous DynamoDB design, the API's commit and PowerSync's source were different
databases, so the connector had to wait for a CDC projection. Here the API writes the database PowerSync replicates,
so the SDK's write checkpoint is correct by construction.

## Conflict rules (POC)

They are deterministic regardless of arrival order, so offline tablets that reconnect in any order converge.
Window: `DUPLICATE_WINDOW_SECONDS` (120).

| Situation | Result | Conflict |
|---|---|---|
| Clock-in within the window of an existing clock-in (two tablets, double tap) | Keep the **earliest**. The later punch is `SUPERSEDED`. | `AUTO_RESOLVED` |
| Clock-out within the window of an existing clock-out | Keep the earliest | `AUTO_RESOLVED` |
| Clock-in while an earlier clock is OPEN | Old clock → `NEEDS_REVIEW`, new OPEN clock | `NEEDS_USER_ACTION` (missing clock-out) |
| Clock-in earlier than an existing clock (late offline shift) | New clock `NEEDS_REVIEW` + `OUT_OF_ORDER`; its own clock-out later closes it | none |
| Clock-out with no matching clock-in | Clock with only `clock_out`, `NEEDS_REVIEW` | `NEEDS_USER_ACTION` (missing clock-in) |
| Break outside any clock, or end without start | Punch kept, outcome `NEEDS_REVIEW` | none |
| Device time in the future (> 5 min) | Effective time = server receive time, `FUTURE_TIME` | none |
| Synced > 72 h after the punch | Kept, `LATE_SYNC` | none |

Manager resolution (`POST /v1/admin/tenants/{t}/conflicts/{id}/resolve`) runs in one transaction under the same
employee lock. It sets the missing value (`*_source = ADMIN`), marks the conflict `RESOLVED`, and closes the clock if it
is complete. Devices receive the result through PowerSync; LPM receives `ACTUAL-CLOCK-CONFLICT-001` with
`resolution = RESOLVED`.

A valid punch is never dropped: every applied punch row is kept with its raw `device_time`, and the rules only decide
how it affects the actual clock. Since Phase 1, a validly formed, authenticated punch that must not be applied is
preserved server-side in `punch_review_queue` ([punch-preservation.md](punch-preservation.md)). The one exception is
a punch captured under another tenant: it stays on the device, protected by the reassignment guard.

Known limitation (audit H2, not fixed in Phase 1): a clock-out that arrives before its clock-in from another device
gives a different result than in-order arrival. The "deterministic regardless of arrival order" claim above holds for
the duplicate-window rules only.
