# Synchronization flow (write path)

The engines are [`SyncEngine.kt`](../poc/android/sync-core/src/main/kotlin/com/example/punchsync/SyncEngine.kt) and
[`SyncEngine.swift`](../poc/ios/PunchSync/Sources/PunchSync/SyncEngine.swift). The Python
[reference client](../poc/backend/tests/reference_client.py) implements the same algorithm and drives the model-based
fault tests. Server side: [`store.py`](../poc/backend/punchclock/store.py).

## Local schema (identical on Kotlin, Swift and the reference client)

```sql
outbox(seq PK, op_id UNIQUE, punch_id UNIQUE, body, state PENDING|ACKED|REJECTED, rev, error, attempts, created_at)
punches(punch_id PK, rev UNIQUE, employee_id, punch_type, device_time, effective_time, flags)   -- authoritative cache
meta(key PK, value)   -- next_seq, cursor, clock_offset_ms
```

SQLite runs in WAL mode with `synchronous=FULL`. Every state change is a single `BEGIN IMMEDIATE` transaction.

## The twelve steps

| # | Step | Where | Guarantee |
|---|---|---|---|
| 1 | Employee punches | UI → `recordPunch` | |
| 2 | Punch persisted locally | **T1**: insert outbox row and advance `next_seq` in one transaction | Durable before "Recorded" is shown |
| 3 | Added to a durable outbox | Same transaction: `op_id` (idempotency key), `seq` (FIFO), immutable body | Stable IDs survive retries |
| 4 | Survives process death and reboot | SQLite file; WorkManager / BGTask re-trigger | Tested with `Runtime.halt` (Kotlin) and close/reopen (all) |
| 5 | Connectivity returns | NWPathMonitor / ConnectivityManager callback → sync | Plus a manual "Sync now", foreground and periodic triggers |
| 6 | Pending ops uploaded | `POST /v1/sync/push` with up to 50 ops in `seq` order | FIFO per device |
| 7 | Backend validates | JWT → session/device check → each op: schema, employee, location | Authorization per punch |
| 8 | DynamoDB persists | One `TransactWriteItems` per op (6 items) | Atomic; conditional |
| 9 | Acknowledgments returned | `APPLIED` / `DUPLICATE` (+rev) / `REJECTED` (+code) / `RETRY` / `NOT_ATTEMPTED` per op | Partial failure is explicit |
| 10 | Authoritative data available | `GET /v1/sync/pull?cursor=` (C), or PowerSync after CDC (B) | Strongly consistent read |
| 11 | Local state reconciled | **T4**: insert pulled rows, advance cursor, store clock offset | |
| 12 | Acked ops leave the outbox | Same T4: `DELETE FROM outbox WHERE state='ACKED' AND rev <= cursor` | No gap between ack and visibility |

## Upload sequence including failures

```mermaid
sequenceDiagram
  autonumber
  participant U as Employee
  participant L as SQLite (outbox)
  participant E as Sync engine
  participant A as Punch API
  participant D as DynamoDB
  U->>L: T1 insert op(seq=7, op_id=X, punch_id=P) + next_seq=8
  L-->>U: "Recorded" (pending)
  Note over E: trigger: punch / connectivity / manual / periodic
  E->>L: read PENDING ORDER BY seq LIMIT 50
  E->>A: POST /v1/sync/push [X ...]
  A->>D: GetItem OP#X (consistent)
  alt first time
    A->>D: TransactWriteItems(op X, guard P, counter rev, journal rev, emp state, device seq)
    D-->>A: committed
    A-->>E: X APPLIED rev=42
  else retry after lost response
    A-->>E: X DUPLICATE rev=42 (stored result)
  end
  E->>L: T3 mark X ACKED rev=42
  E->>A: GET /v1/sync/pull?cursor=41
  A->>D: Query FEED#t#l, sk > REV#41 (consistent)
  A-->>E: changes [rev 42], cursor 42, server_time
  E->>L: T4 insert punches(rev 42), cursor=42, offset, delete ACKED rev<=42
```

## Duplicate request handling

```mermaid
sequenceDiagram
  participant W1 as Worker 1 (foreground)
  participant W2 as Worker 2 (WorkManager)
  participant A as API
  participant D as DynamoDB
  par same op from two workers
    W1->>A: push X
    W2->>A: push X
  end
  A->>D: Tx (op X attribute_not_exists) from W1
  A->>D: Tx (op X attribute_not_exists) from W2
  D-->>A: W1 commits
  D-->>A: W2 TransactionCanceled [ConditionalCheckFailed, ...]
  A->>D: GetItem OP#X → stored result
  A-->>W1: APPLIED rev=1
  A-->>W2: DUPLICATE rev=1
```

The same op_id with a **different** body, or from a different device, returns `IDEMPOTENCY_KEY_REUSED` and leaves no
effect. Tested with 8 concurrent workers (`test_concurrent_workers_same_op_produce_one_effect`).

## Retry policy

- Retries are transient: network error, timeout, 5xx, malformed response, or a per-op `RETRY`/`NOT_ATTEMPTED`. The
  outbox is untouched, and the next attempt is scheduled with **full-jitter exponential backoff**:
  `uniform(0, min(120 s, 1 s · 2^attempt))`. On Android, WorkManager's `EXPONENTIAL` backoff (10 s base) also applies.
- The server retries on contention: a location counter or employee state conflict retries server-side up to 8 times with
  jittered sleeps. If that is exhausted, the op returns `RETRY` and **the rest of the batch is `NOT_ATTEMPTED`**, so a
  later punch never overtakes an earlier one.
- A permanent per-op rejection is quarantined as `REJECTED` and kept. Later independent punches continue; the queue is
  not blocked.
- Authentication: `token_expired` triggers a refresh and one retry. Any other 401 or 403 returns `ReauthRequired`,
  which stops sync while punching continues.

## Guarantees and non-guarantees

- **Effectively-once business effect.** The network delivers at least once. Exactly-once delivery is **not** claimed.
- **FIFO per device.** `seq` strictly increases on the server (`last_seq < seq`, checked inside the transaction).
  Ordering *across* devices is server arrival order (revision). Wall-clock order is `effective_time`, which payroll uses.
- **Concurrent devices for one employee** serialize on the versioned `EMPSTATE` item. Both punches are kept, and
  anomalies are flagged.
- **Batch acknowledgment.** One HTTP response acknowledges up to 50 ops. Each op has its own atomic transaction; the
  batch as a whole is *not* atomic, and that is intentional because punches are independent.
