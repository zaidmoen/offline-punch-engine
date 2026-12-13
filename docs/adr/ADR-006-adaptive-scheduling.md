# ADR-006: Adaptive scheduling in a single-flight coordinator; no circuit breaker

**Status:** accepted (Phase II)

**Context.** Phase I returned `RetryLater(delay)` and left scheduling to each caller (WorkManager, BGTask, UI).
Bursts of triggers (punches, connectivity flaps) could start overlapping cycles. A flapping network reset the
backoff each time.

**Decision.**

- `SyncCoordinator` owns *when*; `SyncEngine` owns *what*.
- Rules that hold for every strategy:
  - offline: no network attempts;
  - after a failure: the engine's backoff, raised to the server's `Retry-After` when that is longer;
  - backoff reset by success or regained connectivity;
  - a retry budget (default 30 automatic attempts per 10 minutes) so flapping cannot reset its way into a
    request storm;
  - Manual bypasses backoff and budget;
  - after `ReauthRequired`, nothing automatic until re-authentication;
  - single-flight: triggers during a cycle coalesce into one follow-up;
  - an armed timer is never postponed by unrelated triggers.
- `AdaptiveStrategy` policy (all values configurable in `AdaptiveConfig`):

```mermaid
flowchart TD
  S[after a cycle or trigger] --> O{online?}
  O -- no --> N[no timer; wait for ConnectivityRegained]
  O -- yes --> F{last cycle failed?}
  F -- yes --> B[wait max of backoff and Retry-After, within retry budget]
  F -- no --> P{pending ops?}
  P -- yes --> U[2 s: upload first]
  P -- no --> G{foreground?}
  G -- no --> BG[15 min: WorkManager minimum]
  G -- yes --> A{user active in last 2 min?}
  A -- yes --> AC[15 s]
  A -- no --> ID[60 s]
  AC & ID & BG --> NC{notification stream up?}
  NC -- yes --> FB[at least 5 min: notifications drive freshness]
  NC -- no --> BAT
  FB --> BAT{battery low?}
  BAT -- yes --> X4[x4]
```

**Circuit breaker: rejected.**

- On a client, the breaker's states map onto what exists: open = backoff window or exhausted budget;
  half-open = the next timer attempt; closed = success.
- A separate breaker would add a second, interacting timer and nothing measurable.
- On the server, a breaker in front of DynamoDB would turn throttling into failures that clients already
  handle better: the store classifies throttling as `RETRY` with `Retry-After`.
- Revisit if the API calls several downstream services.

**Platform limits.**

- Android WorkManager: periodic work runs at least 15 minutes apart, and Doze defers it.
- iOS BGAppRefreshTask: runs at the system's discretion, possibly never.
- Neither gives exact intervals. Foreground timing therefore comes from the in-process coordinator, and the
  platform schedulers are a safety net. On iOS, `BackgroundSync`'s expiration handler cancels the Task;
  the engine stops between transactional steps (tested).

**Validation.**

- `SyncCoordinatorTest`: offline, backoff and reset, budget, re-auth, coalescing, lost-notification fallback,
  timer not postponed.
- `SingleFlightConcurrencyTest`: 200 concurrent triggers, never two cycles at once.
- `SchedulingStrategyContractTest`; `AdaptiveStrategyTest`.
- Swift equivalents.
