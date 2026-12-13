# DynamoDB → PostgreSQL → PowerSync integration (Option B)

Code: [`projection.py`](../poc/backend/punchclock/projection.py), [`streams.py`](../poc/backend/punchclock/streams.py),
[`reconcile.py`](../poc/backend/punchclock/reconcile.py), [`sql/projection.sql`](../poc/backend/sql/projection.sql),
[`powersync/`](../poc/powersync). Tests: [`test_projection.py`](../poc/backend/tests/test_projection.py),
[`e2e/`](../poc/e2e/test_stack_e2e.py).

## Why a bridge at all

PowerSync replicates only from Postgres, MongoDB, MySQL, SQL Server and Convex
([source DB setup](https://docs.powersync.com/configuration/source-db/setup),
[feature status](https://docs.powersync.com/resources/feature-status)). DynamoDB is not on either page. Keeping DynamoDB
authoritative therefore needs a CDC copy into a supported database. PostgreSQL was chosen because its source is GA and
it needs only `wal_level=logical`, a publication named `powersync` and a `REPLICATION` role.

## Three stages, never treated as one

```mermaid
flowchart LR
  W["1. Authoritative write<br/>DynamoDB TransactWriteItems<br/>→ API returns APPLIED"] --> P["2. Projection<br/>Stream → CDC → PostgreSQL row<br/>→ watermark advances"]
  P --> R["3. Client replication<br/>PG WAL → PowerSync bucket<br/>→ SDK checkpoint applied"]
```

| Stage | Success signal | Can fail independently? | Recovery |
|---|---|---|---|
| Authoritative write | `APPLIED`/`DUPLICATE` with `rev` | Yes: client retries with the same `op_id` | Idempotent retry |
| Projection | Row in `punches`; `projection_watermarks.contiguous_rev ≥ rev`; `projected=true` when requested | Yes: PG down, poison record, lag | Checkpoint replay, `reconcile --repair`, `backfill` |
| Client replication | SDK `currentStatus.lastSyncedAt`; row with server `rev` locally | Yes: offline, token, PowerSync down | SDK resume from bucket positions |

The push API returns `APPLIED` as soon as the DynamoDB transaction commits. `projected` appears only when the caller
explicitly asks to wait (`wait_projection_ms`). The e2e test asserts that an ack without waiting carries no `projected`
field.

## No uncontrolled dual writes

- The API writes **only** DynamoDB. Nothing else writes `punches` in PostgreSQL except the projector, which reads the
  DynamoDB stream. Test: `test_postgres_is_never_written_by_the_api_path`.
- PowerSync never writes the source database. Client mutations go through the connector to the write API.
- PostgreSQL holds derived data only. `TRUNCATE` + `backfill` rebuilds it (`test_projection_recovery_by_backfill_and_reconcile`).

## Replication pipeline

```mermaid
sequenceDiagram
  autonumber
  participant D as DynamoDB table (stream NEW_IMAGE)
  participant S as DynamoDB Streams shard
  participant C as Projector (Lambda ESM / local runner)
  participant PG as PostgreSQL
  participant PS as PowerSync
  D->>S: INSERT REV#42 (journal), op, guard, counter, state, device
  C->>S: GetRecords AFTER_SEQUENCE_NUMBER(checkpoint)
  S-->>C: page of records (per-item order)
  C->>PG: BEGIN
  loop each record (SAVEPOINT)
    C->>PG: INSERT punches ... ON CONFLICT DO NOTHING (only kind=punch)
    alt poison (bad schema_version, MODIFY/REMOVE of punch, conflicting duplicate)
      C->>PG: ROLLBACK TO SAVEPOINT; INSERT cdc_dead_letters
    end
  end
  C->>PG: advance projection_watermarks; upsert cdc_progress; upsert cdc_checkpoints(seq)
  C->>PG: COMMIT  (rows + checkpoint atomically)
  PG-->>PS: WAL via publication "powersync" (replication slot)
```

## Requirement coverage

| Requirement | Implementation | Evidence |
|---|---|---|
| Streams processing | `StreamConsumer` (local, parent-before-child shards, AFTER_SEQUENCE_NUMBER) and `lambda_handler` (AWS) | `test_stream_projection_end_to_end_and_lag` |
| Transactional writes | 6-item `TransactWriteItems` per punch | `test_sync.py` |
| Idempotent projection | PK `id = punch_id`, `UNIQUE(tenant, location, rev)`, `ON CONFLICT DO NOTHING`, identity check on conflict | `test_duplicate_and_out_of_order_delivery_converge` (each record ×3, shuffled) |
| Event versioning | `schema_version` on every journal item; the projector accepts `{1}` and parks anything else | poison test |
| Duplicate events | As above | same |
| Out-of-order events | Immutable rows keyed by source revision; `contiguous_rev` watermark exposes gaps | `test_watermark_tracks_gaps_from_out_of_order` |
| Checkpoints | `cdc_checkpoints` committed in the same PG transaction as the rows | `test_checkpoint_replay_is_idempotent` |
| Replay | `cli reset-checkpoints` → re-read from TRIM_HORIZON, idempotent | same |
| Projection recovery | `cli backfill` (scan; production: export to S3) and `cli reconcile --repair` | `test_projection_recovery_by_backfill_and_reconcile` |
| Initial backfill | `backfill()` is safe to run while the stream consumer runs (idempotent) | same |
| CDC lag monitoring | `GET /v1/admin/projection/status`: `rev_lag` per location (DynamoDB head − contiguous), seconds since the last record, parked count | e2e, `status()` |
| Consistency reconciliation | Compares DynamoDB head revisions with PG revisions: missing and unexpected rows | `reconcile()` tests |
| Failure recovery | PG down → nothing committed, checkpoint unchanged, retry with capped jittered backoff | `test_postgres_failure_does_not_advance_checkpoint` |
| Poison handling | Parked in `cdc_dead_letters` inside the same transaction; the stream keeps moving | `test_poison_events_are_parked_and_stream_continues` |

## AWS deployment notes (documented, not executed)

- **Event source mapping**: `StartingPosition=TRIM_HORIZON`, `FunctionResponseTypes=[ReportBatchItemFailures]`,
  `BisectBatchOnFunctionError=true`, a bounded `MaximumRetryAttempts` and `MaximumRecordAgeInSeconds`, and an on-failure
  destination (S3 keeps the payload) ([Lambda + DynamoDB](https://docs.aws.amazon.com/lambda/latest/dg/with-ddb.html),
  [error handling](https://docs.aws.amazon.com/lambda/latest/dg/services-dynamodb-errors.html)). With default settings
  one bad record can block a shard for up to 24 hours. The projector parks deterministic failures itself and raises only
  on transient ones.
- **Retention**: stream records live for 24 hours ([Streams](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html)).
  An outage longer than that is recovered by `reconcile --repair` or a backfill from a PITR export to S3, not by replay.
  Kinesis Data Streams for DynamoDB offers up to 1 year of retention but no ordering guarantee; it is not needed here
  because projection is order-independent.
- **Alarms**: `IteratorAge` > 60 s, `rev_lag` > 0 for more than 2 minutes, parked dead letters > 0, PowerSync replication
  lag, PG replication slot WAL retention.
- **PowerSync service**: needs its own bucket storage (MongoDB, or Postgres on a separate server when the source is
  older than PG 14), a replication slot on the projection database, and JWKS access. Locally it ran from
  `journeyapps/powersync-service:latest` with Postgres bucket storage and telemetry disabled.

## Measured (local emulator only)

- CDC catch-up for 10 punches: **578 ms** (DynamoDB Local → polling runner → PG).
- Per punch over 20 sequential punches: commit p50 312 ms → projection p50 593 ms → PowerSync delivery p50 859 ms.
- PowerSync Kotlin SDK: offline → restart → lost response → retry → synced in about 7.6 s. Most of that is the SDK's
  default 5 s upload retry delay after the injected failure.

## SQS

SQS is **not part of this design**. Stream records are ordered per item, the projection is idempotent and
order-independent, and checkpoints live in PostgreSQL, so a queue in between adds a hop, a second retention window and
a second dead-letter path without fixing anything. The only optional use is as the Lambda event source mapping's
on-failure destination. Full reasoning is in [architecture.md](architecture.md#sqs-decision).
