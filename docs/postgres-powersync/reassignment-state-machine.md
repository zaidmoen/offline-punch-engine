# Device scope and reassignment state machine

Phase 1.1 (R1, R3, R9). Kotlin: [DeviceScope.kt](../../pg-powersync/clients/kotlin/src/main/kotlin/clock/client/DeviceScope.kt),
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
| `begin()` | ACTIVE or SCOPE_CHANGED | state SWITCHING, phase DRAINING, request id cleared | TransitionLock |
| DRAINING → ENROLLING | `ps_crud` empty before **and** after `disconnect()` | `enroll_request_id` persisted, then phase CAS | lock + CAS `WHERE phase='DRAINING'` |
| ENROLLING → CLEARING | stored tokens name a new identity or scope | phase CAS | lock + CAS |
| CLEARING → ACTIVE | queue empty; cross-tenant: every unpreserved record exported | `disconnectAndClear(clearLocal = !sameTenant)`, then `device_scope` = ACTIVE(new) in one transaction | lock; re-run is idempotent |
| `abort()` | DRAINING, or ENROLLING without a new identity | ACTIVE (or SCOPE_CHANGED if the token's scope differs) | lock |

## Failure and crash recovery matrix

"Reconnect" means the client calls the app-supplied `reconnect()` with the identity currently in the token store.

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
| Cross-tenant with unexported records | CLEARING | reconnect (new identity) | export, then `markExported`, then `complete()` or `resume()` |
| Crash after activation | ACTIVE | start-up connect | none needed |
| `reconnect()` fails after activation | ACTIVE | the app's normal connect logic | none needed for state |
| Two concurrent `complete()` / `resume()` calls | one performs each step | — | the other waits for the lock, then sees the new state (NOT_STARTED) or loses the CAS (CONCURRENT_TRANSITION); Kotlin scenario 23 |
| Repeated `resume()` | unchanged once ACTIVE | reconnect | idempotent (scenario 25) |

Invariant: no failure path leaves the SDK disconnected by the library. Every failure inside `complete()` reconnects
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
