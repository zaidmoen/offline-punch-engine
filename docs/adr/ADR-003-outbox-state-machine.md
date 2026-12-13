# ADR-003: Persisted outbox state machine enforced by SQLite triggers

**Status:** accepted (Phase II)

**Context.** The Phase I outbox had three states: PENDING, ACKED and REJECTED. "In flight", "waiting to retry"
and "stuck" were indistinguishable. Nothing but code review prevented a future change from deleting an
unreconciled operation.

**Problem.** We need diagnostics (what is in flight, what keeps failing), FIFO-safe claiming when two workers
exist, crash recovery, and a guarantee that operations are never silently discarded.

**Alternatives.**

1. *States in memory only.* Rejected: they are lost on process death, exactly when they matter.
2. *States enforced only in code.* Rejected: a raw SQL statement in a future migration or tool bypasses it.
3. **Selected:** persist five states and add triggers that reject illegal transitions and any delete except an
   acknowledged operation whose server revision is already in the local `punches` table.

**Decision.**

```mermaid
stateDiagram-v2
  [*] --> PENDING: recordPunch (T1)
  PENDING --> UPLOADING: claimBatch
  RETRY_SCHEDULED --> UPLOADING: claimBatch
  UPLOADING --> ACKED: APPLIED / DUPLICATE
  UPLOADING --> REJECTED: REJECTED (kept)
  UPLOADING --> RETRY_SCHEDULED: RETRY / NOT_ATTEMPTED / transport error
  UPLOADING --> PENDING: crash recovery on start
  PENDING --> ACKED: ack seen by another worker
  RETRY_SCHEDULED --> ACKED
  PENDING --> REJECTED
  RETRY_SCHEDULED --> REJECTED
  ACKED --> [*]: pulled (T4) - authoritative row now local
  REJECTED --> [*]: operator action only
```

- `claimBatch` returns nothing while any operation is UPLOADING, so newer operations never overtake an older
  in-flight batch.
- At startup, UPLOADING operations return to PENDING. Re-sending the same `op_id` is safe.
- After `stuckAfterAttempts` (default 10), an operation counts as *stuck* in diagnostics but keeps retrying.
- "Awaiting reconciliation" is ACKED; "reconciled" is removal under the trigger.
- Schema version 2. The migration rebuilds the Phase I table and keeps every row; this is tested.

**Benefits.**

- Illegal transitions are refused even for raw SQL (tested).
- Oldest-pending age, attempts and stuck counts come from one query.

**Trade-offs.**

- One more transaction per batch (the claim).
- Triggers have to be kept in step with `OpState.LEGAL` on both platforms. The DDL is generated from the
  table, so the two cannot drift.

**Validation.**

- `OutboxStateMachineTest`: legality, migration, crash recovery, and 60 random interleavings with zero
  lost or duplicated punches.
- `ProcessKillTest.processKilledMidUploadRecoversAndSyncsExactlyOnce`: a real `halt(137)`.
- Swift `HardeningTests`.
