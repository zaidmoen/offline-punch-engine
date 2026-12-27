# Architecture: PostgreSQL + PowerSync in the existing clock system

## End-to-end (proposed)

```mermaid
flowchart LR
  subgraph Device["TeamHub tablet (Kotlin / Swift app)"]
    UI[Clock UI] -->|punch| SQL[(Local SQLite<br/>PowerSync SDK)]
    SQL -->|watched queries| UI
    SQL --> Q[ps_crud<br/>persistent upload queue]
    Q -->|SDK calls uploadData| CON[ClockConnector<br/>our code]
    CON -->|fetchCredentials| AUTHC[AuthClient<br/>refresh / store]
  end

  subgraph Backend["Clock backend (our code)"]
    API[Clock API<br/>/v1/clock/upload<br/>/v1/auth/*<br/>JWKS]
    RES[Conflict rules<br/>in the upload transaction]
    OBX[Outbox relay]
    ADP[Offline Clock Sync<br/>consumer, adapted]
  end

  PG[(PostgreSQL<br/>AUTHORITATIVE<br/>clocks, punches, conflicts,<br/>employees, forecast)]
  PS[PowerSync Service<br/>self-hosted]
  PSS[(PowerSync bucket storage)]

  CON -->|"POST /v1/clock/upload (every queued mutation, batched)"| API
  AUTHC -->|enroll / refresh| API
  API --> RES --> PG
  API -->|same transaction| OUTB[(outbox table)]
  OUTB --> OBX
  PG -->|logical replication<br/>publication powersync| PS
  PS --- PSS
  PS -->|"HTTP sync stream (JWT, tenant+location scoped)"| SQL
  PS -.->|JWKS| API

  subgraph Existing["Existing AWS integrations (unchanged)"]
    LEC[(Lpm Employee Clock<br/>DynamoDB)] --> T1[employee-clock-dynamo-trigger]
    LECF[(Lpm Employee Clock Forecast<br/>DynamoDB)] --> T2[employee-clock-forecast-dynamo-trigger]
    T1 --> OSQS[[Offline Clocks Sync SQS]]
    T2 --> OSQS
    SNS1{{SNS actual-clock-app-sync-lambda-notification}}
    SNS2{{SNS actual-clock-conflict-notification}}
    LU[[Lpm Updates SQS]]
    TS[Team Scheduling]
    AGG[Lpm Aggregator]
    SNS1 --> LU
    SNS2 --> LU
    TS --> LU
    LU -->|pull messages| AGG
    AGG -->|get schedule| TS
    AGG -->|update actual clocks| LEC
    AGG -->|update forecast clocks| LECF
  end

  OSQS --> ADP --> PG
  OBX -->|ACTUAL-CLOCK-APP-SYNC-LAMBDA-001| SNS1
  OBX -->|ACTUAL-CLOCK-CONFLICT-001| SNS2
```

Two paths, never mixed:

- **Down (server → device):** PostgreSQL → PowerSync Service → SDK → SQLite → UI. PowerSync only reads.
- **Up (device → server):** UI → SQLite → `ps_crud` → SDK → `uploadData()` → **our API** → PostgreSQL. PowerSync is not
  on this path.

## Existing vs proposed

```mermaid
flowchart TB
  subgraph Before["Existing (from the senior engineer's diagram)"]
    direction LR
    TH1[TeamHub] <-->|GraphQL + subscriptions| AS[Clock App Sync]
    AS --> ADB[(AppSync DB<br/>DynamoDB)]
    AS -->|trigger conflicts| CRL[ActualClockConflictResolverLambda]
    CRL -->|SNS| CSNS{{actual-clock-conflict-notification}}
    ADB -->|dynamo stream| ASL[ActualClockAppSyncLambda]
    ASL -->|SNS| ASNS{{actual-clock-app-sync-lambda-notification}}
    OCS1[Offline Clock Sync] -->|update forecast clocks| AS
  end
  subgraph After["Proposed"]
    direction LR
    TH2[TeamHub + PowerSync SDK] -->|uploadData: every mutation| API2[Clock API]
    PS2[PowerSync Service] -->|sync stream| TH2
    API2 -->|one transaction: rules + conflicts + outbox| PG2[(PostgreSQL)]
    PG2 -->|logical replication| PS2
    API2 -->|outbox relay| ASNS2{{actual-clock-app-sync-lambda-notification}}
    API2 -->|outbox relay| CSNS2{{actual-clock-conflict-notification}}
    OCS2[Offline Clock Sync, adapted] -->|SQL upserts| PG2
  end
```

| Concern | Existing | Proposed |
|---|---|---|
| Offline clock store | AppSync DB (DynamoDB) | PostgreSQL (authoritative) |
| Server → device | AppSync subscriptions + queries | PowerSync Service sync stream (logical replication) |
| Device → server | AppSync mutations | PowerSync SDK queue → `uploadData()` → Clock API |
| Device offline storage and queue | App code with AppSync client | PowerSync SDK (SQLite + `ps_crud`) |
| Conflict detection | AppSync → ActualClockConflictResolverLambda | Clock API, inside the write transaction |
| Change notification to LPM | DynamoDB stream → ActualClockAppSyncLambda → SNS | Transactional outbox → same SNS topic and code |
| Conflict notification to LPM | Resolver Lambda → SNS | Outbox → same SNS topic and code |
| Upstream LPM data in | Offline Clock Sync → AppSync | Offline Clock Sync → PostgreSQL |
| Device token | Login → exchange for AppSync token (TTL 30 min) | Login → exchange for clock JWT (POC: enrollment code) accepted by API **and** PowerSync |
| Location change | Clear local storage + subscribe to new brand | New token for the new location → streams re-scope; clear local DB |

## What is replaced, unchanged, adapted

| Component (diagram name) | Verdict | Notes |
|---|---|---|
| Clock App Sync (AppSync) | **Replaced** | By PowerSync Service (down) + Clock API (up). |
| AppSync DB (DynamoDB) | **Replaced** | By PostgreSQL. No DynamoDB in the offline clock storage layer. |
| ActualClockAppSyncLambda (DynamoDB stream trigger) | **Replaced** | By the transactional outbox relay in the API process. Same topic and message code. |
| ActualClockConflictResolverLambda | **Adapted** | Its rules move into the upload transaction ([consistency](consistency.md)). It can stay a Lambda if invoked synchronously inside the transaction boundary, but then the transaction waits on it. POC rules stand in for the real ones. |
| AppSync token exchange | **Replaced** | By the clock token issuer. The TeamHub login itself is unchanged ([authentication](authentication.md)). |
| TeamHub app sync code | **Adapted** | AppSync client → PowerSync SDK + `ClockConnector`. |
| Offline Clock Sync | **Adapted** | Writes to PostgreSQL instead of AppSync ([inbound.py](../../pg-powersync/backend/clockapi/inbound.py)). |
| Offline Clocks Sync SQS | Unchanged | Consumed as today. Delete only after the PostgreSQL commit. |
| employee-clock-dynamo-trigger, employee-clock-forecast-dynamo-trigger | Unchanged | |
| Lpm Employee Clock, Lpm Employee Clock Forecast (DynamoDB) | Unchanged | Owned by LPM. They are not the offline clock store, so "forget DynamoDB" is taken not to apply to them ([assumption A1](assumptions.md)). |
| SNS actual-clock-app-sync-lambda-notification, actual-clock-conflict-notification | Unchanged | Same topics. Payloads keep the diagram's codes and shapes. |
| Lpm Updates (SQS), Lpm Aggregator, Team Scheduling, Aggregator's DynamoDB | Unchanged | They receive the same messages as before. |

## Component responsibility matrix

| Responsibility | PowerSync Service | PowerSync SDK | ClockConnector (our device code) | Clock API (our backend) | PostgreSQL | Existing AWS |
|---|---|---|---|---|---|---|
| Authoritative state | | | | writes | **owns** | |
| Read replication to devices | **yes** (logical replication, buckets) | applies stream | | | source (WAL) | |
| Tenant/location data isolation (read) | enforces Sync Streams from JWT claims | | | defines claims | | |
| Tenant/location isolation (write) | | | | **enforces** (scope from token only) | FKs | |
| Local storage, offline reads | | **yes** | | | | |
| Persistent upload queue | | **yes** (`ps_crud`) | | | | |
| Upload retry and backoff | | **yes** (calls again after a throw) | decides throw vs complete | returns RETRY / 503 | | |
| Calling the backend | | | **yes**, every queued mutation | | | |
| Batching | | `getCrudBatch(limit)` | sends up to 50 per request | applies per op, in order | | |
| Business validation | | | | **yes** | CHECKs | |
| Idempotency / duplicates | | | stable op_id + punch_id | **yes** (`processed_ops`) | PK / UNIQUE | |
| Concurrent punches | | | | advisory lock per employee | partial UNIQUE (one OPEN clock) | |
| Conflict detection and resolution | | | quarantines permanent rejections | **yes** | | consumers of the conflict SNS topic |
| Optimistic vs server state | write checkpoints | replaces or reverts local rows | | | | |
| Token validation | **yes** (JWKS, aud, exp) | | | **yes** (+ revocation) | | |
| Token issuance and refresh | | requests via `fetchCredentials` | refresh and store | **yes** | sessions | (prod: IdP) |
| Notifications to LPM | | | | outbox relay | outbox table | SNS → Lpm Updates |
| Upstream LPM data in | | | | inbound adapter | | Offline Clocks Sync SQS |

## What the SDK provides vs what we implement

| Provided by the PowerSync SDK (used as-is) | Implemented by us |
|---|---|
| SQLite database, schema views, local-only tables | The [schema](../../pg-powersync/clients/kotlin/src/main/kotlin/clock/client/Schema.kt) declaration |
| Recording every local write in `ps_crud`, in the same transaction | [PunchRepository](../../pg-powersync/clients/kotlin/src/main/kotlin/clock/client/PunchRepository.kt): one local transaction per punch |
| Calling `uploadData()` when the queue is non-empty; retrying after a throw | [ClockConnector.uploadData](../../pg-powersync/clients/kotlin/src/main/kotlin/clock/client/ClockConnector.kt): map CRUD → API ops, classify results, quarantine rejections |
| `getCrudBatch`, `complete()`, write checkpoints | Result semantics (ACCEPTED / DUPLICATE / REJECTED / RETRY) |
| Streaming connection, initial + incremental sync, checksums, reconnect | Sync Streams config on the service |
| Calling `fetchCredentials()` on connect, expiry and 401 | [AuthClient](../../pg-powersync/clients/kotlin/src/main/kotlin/clock/client/BackendApi.kt): enroll, refresh, secure storage |
| Sync status, watched queries | UI |

No custom sync abstraction sits between the app and the SDK: the connector is the SDK's own extension point.
