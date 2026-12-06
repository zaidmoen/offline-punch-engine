# ADR-001 — Offline synchronization without AppSync

Status: implemented as a reviewable prototype; execution verification pending.

## Protocol

SQLite WAL with synchronous=FULL, one connection and serialized BEGIN IMMEDIATE transactions. A punch is an immutable observation, with a UUIDv7 and installation-scoped positive sequence. The local outbox is durable until the server projection has been installed. No optimistic overlay.

- T1: validate, write event, advance sequence; only then show Recorded.
- T2: persist request ID and FIFO membership of at most 100 events. A zero-member refresh uses the same protocol.
- T3: authenticate, acquire installation lock, acquire sorted location/employee advisory locks, insert/classify, replay, build one-statement full snapshot; commit before HTTP 200.
- T4: validate response and exact acknowledgments, replace records and metadata, delete batch memberships before corresponding outbox rows, clear active batch in one transaction.
- T5: persist permanent rejection, keeping all pending events and the active batch.

Retries use the same request and event IDs. Only one worker operates per installation. The database rejects reused sequence numbers or mismatched event identities. Network/5xx/protocol failures retry with bounded exponential jitter. Definitive 400/401/403/409/422 responses block sync and require operator investigation. Further punches remain durable. No automatic destructive reset.

## Invariants and assumptions

I1: every acknowledged punch is durable in outbox or journal (or both).
I2: unique event ID and installation/sequence constraints imply one immutable server observation per accepted punch.
I3: singleton active batch and immutable membership.
I4: same ordered history => same logical projection.
I5: after successful sync and server quiescence, the local snapshot matches server scope.
X: an event in the local outbox is not represented in the installed snapshot, assuming one active client database per installation and no external submits using that identity. Subsequent batches are not sent before earlier installation. Every successful installation removes precisely the acknowledged events atomically.

The server stores raw observations indefinitely in the demo. App role cannot update/delete/truncate journal. Version increases only on changes to an existing projection; versions are not comparable across different replay histories. If a derived record disappears and later reappears, the prototype starts it again at version 1; a production monotonic record lifecycle would need tombstones.

Projection order is (installation ordinal, sequence), not wall time. This is deterministic but not a causal ordering guarantee across tablets. The FSM is pure: OFF+IN opens a record, ON+OUT closes, ON+IN adds EXTRA_IN, OFF+OUT creates ORPHAN_OUT. Negative duration gets CLOCK_ANOMALY. Unknown employees are retained and flagged.

READ COMMITTED plus advisory locks serializes affected employee and installation updates under the assumption every writer follows this protocol. The snapshot query reads one statement-consistent view plus the current transaction's changes, not global serializability.

Server computes business day in location timezone. Scope includes today's records, recent open shifts (24h default), and records closed since start of day. This is a display policy, not payroll policy. Cached data is preserved offline after midnight.

## Boundaries

No AppSync, CRDTs, Kafka, event buses, vector clocks, custom WAL, incremental feeds, or background OS tasks. Sync is triggered manually or while the app is in use (punch, network recovery, foreground, periodic foreground refresh).

The original brief describes server-wins stale record edits. This alternative never submits record edits: it submits new immutable observations and replaces the local projection with server state. If direct version-conditional record edits are required, that is a separate API and conflict policy.

The tablet stores its bearer token in Expo SecureStore; SQLite contains only a token reference. The Node test adapter uses synthetic tokens in its SQLite fixture. Production requires TLS and verification of platform credential-storage behavior. Docker credentials/enrollment secret are synthetic only; production needs strong enrollment secrets, access controls, rotation, HTTPS, rate limits, and retention policy. Physical device destruction, backup restoration, multi-device causal ordering, payroll truth, manager corrections, and semantic double-tap deduplication are excluded. Real hardware fsync/power-loss verification remains necessary.

## Test scope

Unit and property tests, file-based SQLite restart tests, PostgreSQL Testcontainers integration, and seeded real database simulation. Restart simulation closes/reopens SQLite; it is not a physical power-cut or process-kill proof. Actual test results must come from running the commands/CI, not this document.
