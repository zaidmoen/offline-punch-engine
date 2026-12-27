# Upload transaction and locking strategy

[clocks.py](../../pg-powersync/backend/clockapi/clocks.py) `ClockService._apply`, as of Phase 1.1.
**Status: implemented, NOT run. No benchmark has been run; this document contains no measured result.**

Every statement below is labelled with how it is known:

| Label | Meaning |
|---|---|
| **[code]** | verified by reading this repository's implementation |
| **[pg-docs]** | documented PostgreSQL behaviour; not observed on this stack |
| **[assumption]** | an architectural assumption the design relies on |
| **[hypothesis]** | an expected performance effect, to be measured |
| **[unverified]** | functionality written but never executed (all new tests) |

## Boundaries

**[code]** There is one transaction per op: `with db.connection() as conn, conn.transaction()` in `apply_one`, under PostgreSQL's
default **READ COMMITTED**. A batch is a loop of independent op transactions. On `SerializationFailure`,
`DeadlockDetected` or a known unique race, the op is retried up to 3 times, then returns `RETRY`.

## Lock acquisition order

**[code]** Every op takes its locks in this order and releases all of them at COMMIT or ROLLBACK:

| # | Statement | Lock | Purpose |
|---|---|---|---|
| 1 | `SELECT … FROM devices WHERE id=$1 FOR SHARE` | row share lock on the device | the authoritative scope cannot change under the op; `UPDATE devices` (reassign, revoke) waits |
| 2 | `INSERT INTO processed_ops … ON CONFLICT DO NOTHING` | unique-index entry for `(tenant_id, op_id)` | idempotency claim; a concurrent duplicate waits, then replays |
| 3 | scope decision | — | quarantine paths insert into `punch_review_queue` (FK check: `FOR KEY SHARE` on `devices`, compatible with 1) and stop |
| 4 | `pg_advisory_xact_lock(hash(tenant\|location\|employee))` | transaction advisory lock | serializes punches of one employee |
| 5 | `SELECT * FROM employees … FOR SHARE` | row share lock on the employee | **R6:** status is fixed until commit |
| 6 | clock reads and writes, `punches`, `clock_conflicts`, `outbox` | row exclusive locks on touched rows | the effect |
| 7 | `UPDATE processed_ops SET result` | the row inserted in 2 | stored acknowledgement |

## R6: why the employee row lock

**[code]** The only employee mutation path is the inbound `EMPLOYEE-UPSERT` (`INSERT … ON CONFLICT DO UPDATE`), which locks the
row but takes **no** advisory lock. Before 1.1 the status was read with a plain `SELECT` before any lock, so a
deactivation could commit between the read and the op's commit.

Moving the read after the advisory lock alone would not have helped, because the inbound path never takes that lock.
With `FOR SHARE` (**[pg-docs]**: row-level lock conflicts, and READ COMMITTED re-checking an updated row before
locking it):
- If the deactivation holds the row, the op waits; READ COMMITTED re-evaluates the locked row and sees `inactive`,
  giving an `EMPLOYEE_INACTIVE` review.
- If the op holds the row, the deactivation's `UPDATE` waits until the op commits.

Either way, the status acted on is the status at commit. Tests: `test_concurrency.py`.

**[code]** The advisory lock is taken **before** the row lock. **[hypothesis]** Punches of one employee should
therefore queue on the advisory lock instead of accumulating as concurrent share lockers on the employee row.

## Deadlock analysis

**[code]** Derived from the statements each path issues. **[unverified]** The deadlock test has not been run.

| Path | Locks, in order | Cycle with the upload op? |
|---|---|---|
| Upload op | device share → op claim → advisory → employee share → clock rows | — |
| Inbound `EMPLOYEE-UPSERT` | employee rows (FOR UPDATE semantics), one or more in one transaction | No: it never waits on an advisory lock or a device row held by an op |
| Inbound `ACTUAL-CLOCK-UPSERT` | clock row; FK `FOR KEY SHARE` on the employee | No: compatible with `FOR SHARE`; no advisory lock |
| `resolve_conflict` | conflict row `FOR UPDATE` → advisory → clock rows; employee plain read | No: the op never locks conflict rows before its advisory lock |
| `revoke_device` / reassignment `UPDATE devices` | device row exclusive | Waits for in-flight ops of that device; holds nothing they need |

`test_inbound_upserts_and_punches_do_not_deadlock` exercises the inbound/op mix. Residual risk: an inbound message
upserting several employees could wait on several ops in turn. That is a delay, not a cycle.

## Additional database work per op (vs 9358204)

| Added | When | What is known | Expected effect |
|---|---|---|---|
| Device row `FOR SHARE` | every op | **[code]** one additional statement and network round trip per op. **[pg-docs]** a row lock is recorded in the row's tuple header, so taking it modifies the heap page and is WAL-logged; when more than one transaction holds a share lock on the same row, PostgreSQL tracks them in a MultiXact. | **[hypothesis]** extra latency of one round trip plus a small write per op, and MultiXact overhead only when ops of one device overlap. The size of each is not known until measured. |
| Employee row `FOR SHARE` | ops that reach the employee check | **[code]** replaces a plain `SELECT`: same number of statements. **[pg-docs]** same tuple-header and WAL behaviour as above. | **[hypothesis]** usually a single locker, because the advisory lock serializes punches of one employee first. |
| `punch_review_queue` insert | quarantined ops | **[code]** one insert replaces the punch, clock, conflict and outbox writes of an applied op. | **[hypothesis]** fewer writes than an applied op. Not measured. |
| `device_sessions.first_used_at` update (Phase 1.2) | first verified API request of a session | **[code]** a conditional UPDATE, issued only while the column is NULL, so at most once per session. | **[hypothesis]** negligible. |

## Expected contention points

**[hypothesis]** derived from the lock order; not observed:

- One device sending concurrent batches: device-row MultiXact.
- A device reassignment or revocation during uploads: the `UPDATE` waits for that device's in-flight ops.
- One employee punched from several tablets at once: queues on the advisory lock (unchanged from before).
- An inbound deactivation during that employee's punch: waits for the op.

## Benchmark plan (not run; no results exist)

A/B test of `9358204` against `HEAD` on the compose stack, using `pgbench` custom scripts (SQL level) and an asyncio
httpx driver (HTTP level). No new infrastructure.

Scenarios:
1. One device, 50-op batches in sequence.
2. 1,000 devices × 1 op, concurrent.
3. One device, 8 concurrent batches.
4. A reassignment `UPDATE` under load.
5. A quarantine-heavy mix.
6. A shift-start burst.
7. Deactivation bursts during punching.

Metrics: p50/p95/p99 latency, ops/s, `pg_stat_wal` bytes per op, lock waits (`pg_locks`, `wait_event`),
`pg_stat_slru` MultiXact activity, and pool wait time.

Options if needed, **without weakening the guarantee**: fold the device check into the claim statement (one round
trip fewer), or one transaction per request (needs a per-op semantics decision).
