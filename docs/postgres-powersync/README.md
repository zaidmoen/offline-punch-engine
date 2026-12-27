# Offline punch clock: PostgreSQL + PowerSync

Status: working POC on branch `feat/postgres-powersync-integration`. Synthetic data only.
This evaluation **replaces** the DynamoDB-authoritative evaluation for the offline clock storage layer. The earlier work
is kept for reference ([previous recommendation](../final-recommendation.md), code in [`poc/`](../../poc)).

PostgreSQL is the authoritative store for offline clock data. PowerSync replaces the AppSync synchronization layer.
There is no DynamoDB-to-PostgreSQL projection and no CDC worker.

| Document | Contents |
|---|---|
| [Architecture](architecture.md) | End-to-end diagram, existing vs proposed, replaced / unchanged / adapted, responsibility matrix, SDK vs our code |
| [Sequences](sequences.md) | Authentication, download, upload, conflict resolution |
| [Authentication](authentication.md) | Device auth, JWT, PowerSync auth, expiry, refresh, revocation, tenant isolation; POC vs production |
| [Consistency](consistency.md) | Exactly-once effects, constraints, lost responses, concurrency, conflict rules |
| [Assumptions and open questions](assumptions.md) | What the diagram does not document, and the adapters proposed for it |
| [Location sync demo](location-demo.md) | Two SDK devices: location scoping, moves, offline catch-up, forged token, same location_id in two tenants, safe location switch |
| [Testing](testing.md) | Scenario-to-test matrix and the raw logs in [evidence/](evidence) |
| [Phase 1: punch preservation and capture scope](punch-preservation.md) | C1/C2 design, migration, API, compatibility, rollback, reviewer checklist (NOT RUN) |
| [Protocol and acknowledgements](protocol-and-acknowledgements.md) | Phase 1.1: negotiated upload protocol, per-status acknowledgement validation, incompatibility state, downgrades |
| [Transactions and locking](transactions-and-locking.md) | Phase 1.1: per-op transaction, lock order, R6 employee row lock, deadlock analysis, benchmark plan |
| [Reassignment state machine](reassignment-state-machine.md) | Phase 1.1: persisted transitions, failure/crash recovery matrix, availability states |
| [ADR-002 legacy capture scope](adr/ADR-002-legacy-capture-scope.md), [ADR-003 recoverable enrollment](adr/ADR-003-recoverable-enrollment.md) | Phase 1.1 decisions |
| [Verification plan](verification-plan.md) | Phase 1.3: dedicated verification workflow (draft, inactive), requirement-to-job map, gaps |
| [Setup and demo](../../pg-powersync/README.md) | Local setup and Windows PowerShell commands |
| [Recommendation](recommendation.md) | Concise engineering recommendation |

## The ten questions

**1. What does PowerSync Service actually do?**
It is a read-replication and fan-out service. It reads PostgreSQL's write-ahead log through a logical replication slot
(publication `powersync`, 6 tables). It evaluates the [Sync Streams](../../pg-powersync/powersync/sync-config.yaml)
against each changed row and appends the row to per-scope buckets (here: tenant + location). It keeps those bucket
operation logs in its own storage database, validates each device's JWT against our JWKS, and streams checkpoints and
operations to devices over HTTP. It also issues *write checkpoints*, so a device knows when its own upload is visible in
the stream. It does **not** accept client writes, run business rules, or write to PostgreSQL. Its database role has
`REPLICATION` + `SELECT` only.

**2. What does PowerSync SDK actually do?**
On the device it owns a SQLite database. It provides:

- a persistent upload queue (`ps_crud`), filled by triggers in the same transaction as each local write;
- the download stream, with initial sync, incremental sync from bucket positions, checksums and reconnection;
- applying server operations to local tables;
- holding optimistic local rows until the write checkpoint confirms the server state, then replacing or reverting them;
- retry scheduling for uploads, credential refresh on expiry or 401 via our `fetchCredentials()`, and status and watch APIs.

It does not know our API, our business rules or our auth. Those are reached only through the connector we write.

**3. Who calls our backend API?**
The device. The SDK calls our connector's `uploadData()`, and our connector calls `POST /v1/clock/upload`
([ClockConnector.kt](../../pg-powersync/clients/kotlin/src/main/kotlin/clock/client/ClockConnector.kt)). The PowerSync
Service never calls our API, except to fetch the public JWKS. The existing Offline Clock Sync consumer and admin tools
call the API's internal endpoints.

**4. Is the API called only during conflicts, or for every queued mutation?**
For **every** queued mutation, in batches of up to 50 per call. Conflict detection happens inside that same call, in the
same database transaction. There is no separate "conflict API" that the device calls.

**5. How does data reach the device?**
PostgreSQL commit → WAL → PowerSync replication slot → Sync Stream evaluation into the tenant/location bucket →
HTTP stream to the SDK → local SQLite → watched queries in the UI. Measured locally (single host, 200 ms polling
granularity): a server-side conflict resolution was visible in both tablets' SQLite within about 200 ms
(Kotlin scenario 7). These are local numbers, not production latency.

**6. How are offline changes uploaded?**
The UI writes the punch to local SQLite. The SDK queues it in `ps_crud`, and the queue survives restarts (verified with an
abrupt JVM halt). When connectivity returns, the SDK calls `uploadData()`. The connector sends the batch to our API, and
each op is applied exactly once in its own PostgreSQL transaction. On success the connector calls `complete()`; the SDK
then waits for a write checkpoint, and the server's row replaces the optimistic local row. On failure the connector
throws and the SDK retries the same batch later.

**7. How are conflicts resolved?**
On the server, inside the upload transaction, serialized per employee (advisory lock) and backed by database constraints.
Duplicate observations from two tablets are auto-resolved deterministically (earliest kept, independent of arrival order).
Contradictions (clock-out without clock-in, clock-in while clocked in) become `NEEDS_USER_ACTION` conflicts. A manager
resolves those on the server, and the result syncs to every tablet at the location. Both outcomes emit
`ACTUAL-CLOCK-CONFLICT-001` to the existing SNS topic. The rules here are POC rules; production must port the existing
ActualClockConflictResolverLambda rules ([assumptions](assumptions.md)).

**8. Which existing architecture components can be replaced?**
Clock App Sync (AppSync API and subscriptions), the AppSync DB (DynamoDB), its stream trigger ActualClockAppSyncLambda
(replaced by a transactional outbox), and the AppSync token exchange. ActualClockConflictResolverLambda's *logic* moves
into the backend transaction. See [architecture](architecture.md#what-is-replaced-unchanged-adapted).

**9. What engineering work does PowerSync eliminate?**
Building and operating our own sync protocol:

- the device-side persistent queue, retry and reconnect loop;
- change tracking and incremental pull with cursors and checksums;
- scoped partial replication per tenant/location;
- real-time fan-out to devices;
- reconciling optimistic local state with server state;
- the DynamoDB-to-PostgreSQL CDC projection that the previous evaluation needed.

**10. What engineering work remains our responsibility?**
- the write API, with validation, authorization, idempotency, duplicate prevention, concurrency and conflict rules;
- token issuance, JWKS and revocation, including the PowerSync revocation window;
- the outbox-to-SNS relay and the Offline Clock Sync adapter;
- Sync Stream definitions and client schema evolution;
- operating PowerSync: hosting, restarts (a crash was found), replication-slot and WAL monitoring, and bucket growth;
- data retention;
- device enrollment and location change;
- the Swift client, which is not compiled here, and on-device Android/iOS validation.
