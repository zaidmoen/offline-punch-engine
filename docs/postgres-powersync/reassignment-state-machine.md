# Device scope and reassignment state machine

Phase 1.1 (R1, R3, R9), revised in Phase 1.2 (R10, R12, R14). Kotlin: [DeviceScope.kt](../../pg-powersync/clients/kotlin/src/main/kotlin/clock/client/DeviceScope.kt),
[DeviceStatus.kt](../../pg-powersync/clients/kotlin/src/main/kotlin/clock/client/DeviceStatus.kt). Swift: same
rules in [ClockClient.swift](../../pg-powersync/clients/swift/Sources/ClockClient/ClockClient.swift).
**Status: implemented, NOT compiled, NOT run.**

The state is persisted in the local-only row `device_scope (id = 'current')`: `state`, `phase`, `observed_*`,
`enroll_request_id`. Punches are recorded **only** in `ACTIVE`. That check runs inside the punch's own SQLite write
transaction, so no transition can interleave with a punch.

```mermaid
stateDiagram-v2
  [*] --> NONE
  NONE --> ACTIVE: enroll + initializeIfMissing
  ACTIVE --> SCOPE_CHANGED: observeToken (server-issued token names another scope)
  ACTIVE --> DRAINING: begin()
  SCOPE_CHANGED --> DRAINING: begin() / adoptServerScope()
  DRAINING --> ACTIVE: abort()
  DRAINING --> ENROLLING: complete(): ps_crud empty, disconnect, request id persisted
  ENROLLING --> ENROLLING: failure / crash before new tokens (retry reuses request id)
  ENROLLING --> ACTIVE: abort() (no new identity yet)
  ENROLLING --> CLEARING: new tokens persisted (CAS)
  CLEARING --> CLEARING: blocked: unexported device-only records (cross-tenant)
  CLEARING --> ACTIVE: disconnectAndClear + activate new scope (idempotent)
  note right of DRAINING: SWITCHING state; punches refused in every SWITCHING phase
```

## Transitions and their guarantees

| Transition | Precondition | Durable effect | Concurrency guard |
|---|---|---|---|
| `begin()` | ACTIVE or SCOPE_CHANGED | state SWITCHING, phase DRAINING, request id cleared | per-database transition lock |
| DRAINING → ENROLLING | `ps_crud` empty before **and** after `disconnect()` | `enroll_request_id` persisted, then phase CAS | lock + CAS `WHERE phase='DRAINING'` |
| ENROLLING → CLEARING | stored tokens name a new identity or scope | phase CAS | lock + CAS |
| CLEARING → ACTIVE | queue empty; cross-tenant: every unpreserved record exported | `disconnectAndClear(clearLocal = !sameTenant)`, then `device_scope` = ACTIVE(new) in one transaction | lock; re-run is idempotent |
| `abort()` | DRAINING, or ENROLLING without a new identity | ACTIVE (or SCOPE_CHANGED if the token's scope differs) | lock |

## Failure and crash recovery matrix

"Reconnect" means the client calls the app-supplied `reconnect()` with the identity currently in the token store,
**unless the sync gate refuses that identity** (Phase 1.2, below). Every outcome is recorded in `recovery_status`.

| Event | Persisted state afterwards | Sync | Recovery |
|---|---|---|---|
| Queue not drained when `complete()` is called | DRAINING | untouched (never disconnected) | come online; queue drains; call `complete()` again |
| `disconnect()` throws | DRAINING | reconnect (old identity) | retry `complete()` |
| Drain check after disconnect fails | DRAINING | reconnect (old identity) | retry |
| Network failure during enrollment (before the server commits) | ENROLLING, request id kept, old tokens | reconnect (old identity) | `complete()` retries with the same id; the server treats it as first use |
| Response lost after the server committed the enrollment | ENROLLING, old tokens | reconnect (old identity) | `complete()` retries with the same id; the server recovers the same device id with a new secret (ADR-003) |
| Enrollment refused (bad or expired code) | ENROLLING | reconnect (old identity) | `abort()`, or `complete()` with a new code (the same request id is first use for a new code) |
| Crash after tokens were persisted, before CLEARING | ENROLLING, new tokens | the app's start-up `connect()` (new identity) | `resume()`: CAS to CLEARING, clear, activate, reconnect (Kotlin scenario 25) |
| Crash during or after `disconnectAndClear`, same tenant | CLEARING (row kept) | start-up connect | `resume()` re-runs the clear (idempotent), activates, reconnects |
| Crash after a cross-tenant clear, before activation | no row | start-up connect | `resume()` runs `initializeIfMissing(new tokens)`, giving ACTIVE |
| Cross-tenant with unexported records | CLEARING, tenant-B tokens stored, database still tenant A | **not reconnected** (gate refuses; `RECONNECT_DEFERRED`). An app-level `connect()` is also refused in `fetchCredentials`. | export, then `markExported`, then `complete()` or `resume()`. Only activation switches the persisted tenant and opens the gate. |
| Crash after activation | ACTIVE | start-up connect | none needed |
| `reconnect()` fails after activation | ACTIVE | `ReconnectFailed` thrown; `RECONNECT_FAILED` recorded | `RETRY_RECONNECT`: call `resume()`, which reconnects and records OK |
| A step fails and the reconnect also fails | last committed phase | original error rethrown, with the reconnect error attached (suppressed) | both recorded; `resume()` |
| Two concurrent `complete()` / `resume()` calls on one database | one performs each step | — | the other waits for that database's lock, then sees the new state (NOT_STARTED) or loses the CAS (CONCURRENT_TRANSITION); Kotlin scenario 23 |
| Reassignments of independent databases | independent | — | locks are per database (Phase 1.2, R12): no waiting on each other; Kotlin scenario 27 |
| Repeated `resume()` | unchanged once ACTIVE | reconnect | idempotent (scenario 25) |

Invariant: no failure path leaves the SDK disconnected by the library without a recorded reason. Every failure inside `complete()` reconnects
in a non-cancellable block, and `resume()` reconnects in `finally`. Pending operations are never cleared: every
clearing step re-checks `ps_crud` is empty.

## Availability during scope changes (R3)

- **Detection.** `SCOPE_CHANGED` is entered only when a token obtained from the server names another scope.
  Detection therefore requires connectivity, but the device may go offline right after.
- **Refuse rather than guess.** In `SCOPE_CHANGED` the old scope is known to be stale, and the observed one has not
  been adopted. Recording would be "under uncertain scope", so punches are refused (`PunchRefused("SCOPE_CHANGED")`).
- **Queued punches** keep their capture scope. When they upload with the new token they become `SCOPE_MISMATCH`
  reviews: preserved, never rebooked.
- **Explicit recovery.** `DeviceStatusReporter.status()` returns one `RequiredAction`:

| Situation | Action | Works offline? |
|---|---|---|
| SCOPE_CHANGED, queue not empty | `CONNECT_TO_UPLOAD` | no (the queue must reach the server) |
| SCOPE_CHANGED, queue empty | `ADOPT_SERVER_SCOPE`: call `adoptServerScope()`, an explicit begin + complete using the stored, server-issued tokens | **yes**: no network call; synced data is cleared and refilled when online |
| DRAINING with queue | `CONNECT_TO_UPLOAD` | no |
| ENROLLING | `RETRY_ENROLLMENT` (same code) | no |
| CLEARING with unexported records | `EXPORT_UNPRESERVED_RECORDS` | yes |
| upload_health not OK | `RESTORE_COMPATIBLE_BACKEND` / `INVESTIGATE_BACKEND_RESPONSES` | punching continues |

**Residual availability gap.** A device that learns of a move, goes offline, and still has queued punches cannot
record new punches until it is online again. This is deliberate: integrity over availability, per the review. A
product decision is needed on a manual fallback for that window (for example a manager-entered punch). That decision
does not block this phase.

## Phase 1.2 additions

### R10: cross-tenant sync gate

**Invariant: never connect a new tenant identity to a database whose previous tenant transition has not safely
completed.**

`device_scope.tenant_id` names the tenant whose data the database holds. It changes to another tenant only in
activation, which runs after the cross-tenant clear, and the clear runs after every device-only record was exported.
A token may sync or upload only if that persisted tenant is absent (nothing held: fresh device, or a clear completed
before activation) or equal to the token's tenant (`SyncGate`).

| Path | Check |
|---|---|
| Normal connection, credential refresh | `fetchCredentials`, on the stored tokens before any network refresh and again after it |
| Upload | start of `uploadData` |
| `complete()` failure path, `resume()` after restart | library reconnect is skipped and recorded as `RECONNECT_DEFERRED` |
| Reassignment completion | activation first, then reconnect: the gate is open |
| Concurrent attempts | per-database lock plus CAS; the gate reads the persisted row |

Same-tenant moves are unaffected. Tests: Kotlin `SyncGateTest`, Swift `RecoveryTests.testSyncGate`, Kotlin scenario
18 (extended).

### R12: per-database transition locks

Kotlin `TransitionLocks` is keyed by `PowerSyncDatabase.identifier` (directory + file name). That is the same key the
SDK uses for its own per-database sync lock. Swift `TransitionLocks` is keyed by the `databaseKey` that
`DeviceReassignment` takes.

Entries are reference-counted and removed when the last holder or waiter leaves. Instances over the same file share
a lock; independent devices do not. Across processes, the phase compare-and-set is the guard.

### R14: recorded recovery outcomes

`recovery_status (id = 'current')` holds:
- `state`: `OK`, `TRANSITION_FAILED`, `RECONNECT_DEFERRED` or `RECONNECT_FAILED`;
- `step`;
- the original `error`;
- the `reconnect_error`.

It is written only on change, so the connector's gate check does not write on every SDK retry. The library adds no
retry loop: the SDK keeps its own and the app calls `resume()`. `DeviceStatus.recovery` and `RETRY_RECONNECT` expose
it. Tests: Kotlin scenario 26.
