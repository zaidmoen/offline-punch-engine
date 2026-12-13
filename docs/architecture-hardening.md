# Architecture hardening (Phase II)

Branch `feat/sync-engine-architecture-hardening`, built from `main` after PR #3 merged Phase I. Each change
below names the problem that motivated it. Anything not built is marked **proposed**.

## 1. Baseline audit (before any change)

- `main` = Phase I merged via PR #3; `feat/offline-sync-final-validation` is fully contained in it.
- The Phase I claim of 82 checks was reproduced. On a clean stack: 47 backend + 7 e2e = 54 pass. CI on `main`
  is green for the Kotlin (13 tests), Swift (9) and PowerSync SDK check (6 checks), and the Android build.
- The first local run failed 4 e2e tests. Cause: the Docker host restarted, and DynamoDB Local (in-memory) came
  back empty while the PostgreSQL volume survived. The CDC projector correctly parked colliding revisions as
  poison, but **`reconcile` reported nothing wrong**, because it compared revision numbers, not content. That
  gap is fixed below.

| Area | Strength found | Weakness found |
|---|---|---|
| Python `Store` | One atomic transaction per punch; idempotency; append-only journal | Persistence, per-punch authorization, contention retry timing and Dynamo error handling in one class; any non-conflict `ClientError` became an HTTP 500 |
| Python `api.py` | Explicit stage semantics | Orchestration (projection gate) inline in the route; no metrics, tracing, rate limits or body-size limit |
| Kotlin `SyncEngine` | Small, correct algorithm, well tested | Depended on the concrete `PunchStore` and a fat `SyncApi` (auth + sync); backoff hard-coded; scheduling left to callers; no observability |
| Kotlin/Swift outbox | Atomic T1/T3/T4 transactions | Only 3 states; nothing stopped a future code path deleting an unreconciled op or making an illegal transition |
| Swift `SyncEngine` | Actor isolation | Same coupling as Kotlin; `Task` cancellation not honoured |
| Reconciliation | Missing-row repair | Blind to rows whose revision exists on both sides but with different content |

**SOLID already satisfied:** SRP was partly met (`domain.py` is pure; `projection.py` is separate from `store.py`).
DIP was met at the SQL boundary only (`SqlDriver` and `Database` abstractions). OCP, ISP and LSP were not
addressed.

## 2. Before and after

```mermaid
flowchart LR
  subgraph Before["Before (Phase I)"]
    UI1[UI] --> E1[SyncEngine]
    E1 --> PS1[PunchStore concrete]
    E1 --> API1[SyncApi: auth + sync]
    E1 --> AM1[AuthManager concrete]
    R1[HTTP route] --> ST1[Store: persistence + authz + retries]
  end
```

```mermaid
flowchart LR
  subgraph After["After (Phase II)"]
    UI[UI / platform events] --> CO[SyncCoordinator]
    CO --> STR{{SchedulingStrategy}}
    CO --> TS{{TaskScheduler}}
    CO --> EN[SyncEngine]
    EN --> OR{{OutboxRepository}}
    EN --> LR{{LocalReplica}}
    EN --> TR{{SyncTransport}}
    EN --> TP{{TokenProvider}}
    EN --> RP{{RetryPolicy}}
    EN --> OB{{SyncObserver}}
    SSE[SseChangeListener] --> CO
    RT[HTTP adapter] --> SVC[SyncService] --> J{{PunchJournal}}
    SVC --> CP{{ChangePublisher}}
    J -.implemented by.-> STORE[Store: DynamoDB adapter] --> AZ[PunchAuthorizer] --> DIR{{Directory}}
  end
```

## 3. Ports and adapters

```mermaid
flowchart TB
  subgraph Domain
    D1[punch rules: decide, flags, effective time]
    D2[OpState transition table]
  end
  subgraph Application
    A1[SyncEngine: upload then pull]
    A2[SyncCoordinator: when, single-flight]
    A3[SyncService: push / pull use case]
  end
  subgraph Ports
    P1[OutboxRepository / LocalReplica]
    P2[SyncTransport / AuthTransport / TokenProvider]
    P3[SchedulingStrategy / RetryPolicy / TaskScheduler]
    P4[SyncObserver]
    P5[PunchJournal / Directory / ChangePublisher]
  end
  subgraph Adapters
    X1[PunchStore: SQLite + triggers]
    X2[HttpSyncApi / HTTPSyncAPI]
    X3[SseChangeListener]
    X4[ExecutorTaskScheduler / DispatchTaskScheduler / WorkManager / BGTask]
    X5[SyncMetrics]
    X6[Store: DynamoDB / NotificationHub: SSE / Prometheus]
  end
  Application --> Domain
  Application --> Ports
  Adapters -. implement .-> Ports
```

We did **not** create a directory-per-layer structure. Each language keeps its flat package, and the layers are
documented here. Moving files would add churn without adding any guarantee. The domain models are not
duplicated: Kotlin and Swift keep their own wire types, and the Python domain stays the source of truth for
server rules.

## 4. SOLID, with code

| Principle | Where | Concrete problem solved |
|---|---|---|
| **SRP** | `authorization.py` (PunchAuthorizer), `errors.py` (classification), `service.py` (use case), `observability.py`, `notifications.py`, `ratelimit.py` split out of `store.py`/`api.py` | Authorization rules can be tested and reviewed without DynamoDB. Throttling handling lives in one place instead of every caller |
| **OCP** | `SchedulingStrategy` (Kotlin `Scheduling.kt`, Swift `Scheduling.swift`) | Polling, manual, event-driven and adaptive scheduling were added without touching `SyncEngine` |
| **LSP** | `SchedulingStrategyContractTest` / `testEveryStrategyPreservesCorrectness`; one `push(ops, token, traceparent)` | Every strategy converges to the same server state. A decorator overriding only the old `push` overload was **silently bypassed**; `LiveApiTest` caught it, and the fix was a single method the compiler forces every implementation to provide |
| **ISP** | `SyncApi` split into `AuthTransport` (enroll, refresh) and `SyncTransport` (push, pull) | `AuthManager` and `SseChangeListener` no longer depend on push/pull; the engine no longer depends on enrollment |
| **DIP** | `SyncEngine(outbox, replica, transport, tokens, retryPolicy, observer, …)`; `SyncService(journal, metrics, publisher, projection)` | Core logic is testable with fakes and virtual time. Production adapters are chosen only in the composition root (`PunchApp.kt`, `create_app`) |

Transactions are not split across ports. `claimBatch`, `applyResults` and `applyPull` are each one SQLite
transaction, and a punch is one DynamoDB `TransactWriteItems`. The ports expose units of work, not tables.

## 5. Design patterns adopted

| Pattern | Implementation | Problem it solves |
|---|---|---|
| Strategy | `ManualStrategy`, `PollingStrategy`, `EventDrivenStrategy`, `AdaptiveStrategy` | Decide *when* to sync independently of *what* a sync does |
| Repository | `OutboxRepository`, `LocalReplica`, `PunchJournal` | Hide SQLite/DynamoDB details while keeping each atomic step atomic |
| Adapter | `HttpSyncApi`, `SseChangeListener` / `SSEChangeListener`, `Store`, `NotificationHub`, `KeystoreTokenStore`, `KeychainTokenStore` | Platform and infrastructure APIs behind ports |
| Observer | `SyncObserver` / `SyncEvent` (clients), `StoreObserver` + Prometheus `Metrics` (server) | Metrics, logs and diagnostics subscribe to lifecycle events without the engine knowing about them |
| Explicit state machine | `OpState` + SQLite triggers `outbox_legal_transition`, `outbox_no_silent_discard` | Illegal transitions and silent discards are impossible even from raw SQL ([ADR-003](adr/ADR-003-outbox-state-machine.md)) |
| Dependency injection | Constructor injection everywhere; composition roots `PunchApp`, `create_app` | Clocks, schedulers, transports and policies are replaceable in tests (virtual time) |
| Transactional outbox | Client SQLite outbox; server-side, DynamoDB Streams is the transactional event record | No dual write. Server events come from the committed journal, not from a second write ([ADR-004](adr/ADR-004-event-driven-sync.md)) |
| Single-flight | `SyncCoordinator` (running flag + one coalesced follow-up) | Overlapping cycles and request storms from bursts of triggers |
| Circuit breaker | **Rejected** | Covered by backoff, a retry budget and `Retry-After` ([ADR-006](adr/ADR-006-adaptive-scheduling.md)) |

## 6. What was deliberately not done

- **No new services.** SSE is served by the existing API. Prometheus and Grafana are an optional compose profile.
- **No OpenTelemetry SDK.** W3C `traceparent` propagation plus structured logs give correlation now; the
  format is compatible with a later collector ([ADR-005](adr/ADR-005-observability.md)).
- **No sharding of the feed counter.** Measurements did not show it was needed for the workloads tested
  ([performance-benchmarks.md](performance-benchmarks.md)).
- **No identical directory trees across languages.**

ADRs: [ADR-002 ports and adapters](adr/ADR-002-ports-and-adapters.md),
[ADR-003 outbox state machine](adr/ADR-003-outbox-state-machine.md),
[ADR-004 event-driven sync](adr/ADR-004-event-driven-sync.md),
[ADR-005 observability](adr/ADR-005-observability.md),
[ADR-006 adaptive scheduling, no circuit breaker](adr/ADR-006-adaptive-scheduling.md),
[ADR-007 contention and sharding](adr/ADR-007-contention-and-sharding.md).
