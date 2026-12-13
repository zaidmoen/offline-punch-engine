# How the client receives data (read path)

This was the engineering team's main question. Both read paths were **executed** in this POC:

- **Option C (pull feed).** Kotlin and Swift engines against the real API: `LiveApiTest`, `LiveAPITests`, `e2e`.
- **Option B (PowerSync).** The official PowerSync Kotlin SDK 1.16.3 against a self-hosted PowerSync service
  (`poc/android/powersync-check`), plus raw protocol tests (`e2e/test_stack_e2e.py`).

## What the UI reads

The UI never waits for the network. It reads from SQLite:

```sql
-- authoritative rows
SELECT * FROM punches ORDER BY rev;
-- plus the local overlay: outbox rows whose punch is not yet in `punches`
SELECT body, state FROM outbox WHERE punch_id NOT IN (SELECT punch_id FROM punches) ORDER BY seq;
```

`PunchStore.punches()` merges the two and labels each row `SYNCED`, `PENDING`, `ACKED` or `REJECTED`. Reactivity comes
from `PunchStore.addListener` (Kotlin) and `onChange` (Swift). Both fire after every committed local transaction, and
the view model exposes them as a `StateFlow` / `@Published` value. With PowerSync, the SDK's `watch()` queries do the
same job.

## Option C: pull feed from DynamoDB

### Initial download and incremental sync

```mermaid
sequenceDiagram
  autonumber
  participant UI
  participant L as SQLite
  participant E as Sync engine
  participant A as API
  participant D as DynamoDB
  Note over E: first sync after enrollment: cursor = 0
  loop until has_more = false
    E->>A: GET /v1/sync/pull?cursor=c&limit=200 (JWT: tenant, location)
    A->>D: Query pk=FEED#tenant#location, sk > REV#c, ConsistentRead
    D-->>A: items rev c+1..c+n
    A-->>E: changes, cursor=c+n, has_more, server_time
    E->>L: T4: insert rows, cursor=c+n, clock offset, drop ACKED rev<=c+n
    L-->>UI: change notification → re-query
  end
```

- **Scope.** The partition key is built from the token's tenant and location. Personal devices are filtered to their own
  `employee_id`. A production version would add a GSI keyed by tenant and employee instead of filtering.
- **Freshness.** The cursor is the location's revision. Revisions are gap-free, so `cursor = N` means "I have everything
  up to N". The UI can show "synced up to {last pull time}".
- **Reconnection and missed updates.** There are no push notifications to miss. The next pull resumes from the stored
  cursor. A device offline for a month catches up in pages of 200. History is retained in DynamoDB, not in a 24-hour stream.
- **Recovery.** If the cache is lost or suspect, setting `cursor = 0` re-downloads the location feed. This is idempotent
  (`INSERT OR IGNORE` on `punch_id`).
- **Latency.** Pull is on demand. It is triggered after each push, on foreground, on connectivity regained, by the
  manual "Sync now" button and every 15 minutes. If other devices' punches must appear on screen within seconds, add a
  light "poke": AppSync Events, WebSocket or a silent push that only says "pull now". Data never travels over the poke.

### Pending local changes and server data

```mermaid
sequenceDiagram
  participant UI
  participant L as SQLite
  participant E as Engine
  participant A as API
  UI->>L: punch P (outbox PENDING) → UI shows P "pending"
  E->>A: push P
  A-->>E: APPLIED rev 42
  E->>L: outbox P ACKED rev 42 → UI still shows P (overlay)
  E->>A: pull cursor 41
  A-->>E: rev 42 (= P, server effective_time and flags)
  E->>L: insert punches(P), delete outbox P → UI shows P "synced" with server flags
```

Server data never overwrites a pending local punch. Punches are immutable, and the overlay is keyed by `punch_id`, so
there is no merge conflict to resolve. The only server-authored fields are `rev`, `effective_time` and `flags`. If a
pull lands before the ack (for example, another worker pushed the punch), the row moves to `punches` and the overlay
hides the outbox copy.

## Option B: PowerSync

```mermaid
sequenceDiagram
  autonumber
  participant UI
  participant S as PowerSync SDK (SQLite)
  participant P as PowerSync service
  participant PG as PostgreSQL projection
  participant C as CDC projector
  participant D as DynamoDB
  participant A as Punch API
  UI->>S: INSERT INTO punches (local row, CRUD queued)
  S->>A: uploadData → POST /v1/sync/push?wait_projection_ms=5000
  A->>D: TransactWriteItems (authoritative)
  D-->>C: Stream record (NEW_IMAGE)
  C->>PG: idempotent INSERT + checkpoint (one PG tx)
  A->>PG: poll until punch visible (projection gate)
  A-->>S: APPLIED, projected=true → tx.complete()
  S->>P: /sync/stream (JWT) with bucket positions
  PG-->>P: logical replication (publication powersync)
  P-->>S: checkpoint → data (bucket location_punches[tenant,location]) → checkpoint_complete
  S-->>UI: watch() emits server row (rev, effective_time, flags)
```

Measured behaviour:

- **Initial and incremental sync.** The first session returns the whole bucket. A session that sends `buckets: [{name,
  after}]` receives only new operations (`test_powersync_incremental_sync_resumes_from_bucket_position`).
- **Tenant streams.** Buckets are named from JWT parameters, for example
  `location_punches|0["tenant-a","loc-a1"]`. A tenant-b token never receives tenant-a rows, even with smuggled client
  parameters.
- **Pending uploads.** PowerSync does not apply a new checkpoint while uploads are pending
  ([consistency docs](https://docs.powersync.com/architecture/consistency)). Once the queue is empty, it relies on a
  write checkpoint taken from the **PostgreSQL LSN**. Our write goes to DynamoDB, so completing the upload before the CDC
  projection is visible would let the next checkpoint drop the local row until CDC catches up. The POC avoids this with
  the **projection gate**: the connector completes only when the API reports `projected=true`. The cost is that write
  acknowledgments now depend on CDC health. PowerSync's alternative is custom write checkpoints, which are available
  only on Team/Enterprise Cloud and Enterprise Self-Hosted
  ([docs](https://docs.powersync.com/handling-writes/custom-write-checkpoints)).
- **Reconnection.** The SDK reconnects and resumes from its bucket positions. Checksums detect divergence and force a
  bucket re-download (documented, not fault-injected here).
- **Measured on the local emulator (n=20).** DynamoDB ack p50 312 ms. With PG projection, p50 593 ms. With delivery by
  PowerSync, p50 859 ms (p95 954 ms, max 1625 ms). See [testing-report.md](testing-report.md). These numbers come from
  DynamoDB Local with a polling CDC runner on Docker Desktop, so they show relative stage costs, not AWS latency.

## Summary

| Question | Option C (pull) | Option B (PowerSync) |
|---|---|---|
| Initial download | Paged pull from cursor 0 | First sync session, the full bucket |
| Incremental | `cursor` = last revision | Bucket op positions + checksums |
| Local query | SQLite (own schema) | SQLite (SDK-managed views) |
| Reactive UI | Store listeners → Flow/Published | `watch()` |
| Real-time push | Needs a poke channel (optional) | Built-in streaming |
| Missed updates | Impossible (durable feed + cursor) | Bucket resume; PG and bucket storage must be retained |
| Authoritative source of reads | DynamoDB directly | Copy in PostgreSQL (eventually consistent) |
| Pending vs. server | Overlay keyed by `punch_id` | SDK holds the checkpoint until uploads finish, plus the projection gate |
