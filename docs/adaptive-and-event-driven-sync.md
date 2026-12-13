# Adaptive and event-driven synchronization

Decisions: [ADR-004](adr/ADR-004-event-driven-sync.md) (SSE revision hints) and
[ADR-006](adr/ADR-006-adaptive-scheduling.md) (coordinator and strategies; no circuit breaker).

- Kotlin code: `Scheduling.kt`, `ChangeNotifications.kt`.
- Swift code: `Scheduling.swift`, `ChangeNotifications.swift`.
- Server code: `notifications.py`, `GET /v1/sync/events`.

## Who decides what

```mermaid
flowchart LR
  subgraph Triggers
    T1[punch recorded] & T2[connectivity up/down] & T3[app fore/background] & T4[battery low/ok] & T5[SSE hello/changed] & T6[Sync now] & T7[timer]
  end
  Triggers --> C[SyncCoordinator]
  C -- "syncOn? nextDelay?" --> S{{SchedulingStrategy}}
  C -- "gate: offline / backoff / budget / reauth" --> C
  C -- "single-flight run" --> E[SyncEngine.syncOnce]
  E -- outcome --> C
  C -- "arm timer (never postponed)" --> TS{{TaskScheduler}}
```

| Concern | Owner | Same for every strategy |
|---|---|---|
| What a cycle does (FIFO upload, pull to head, reconcile) | `SyncEngine` | yes |
| Offline: no network attempts | Coordinator | yes |
| Backoff after failure (max of jitter and `Retry-After`); reset on success or regained connectivity | Coordinator + `RetryPolicy` | yes |
| Retry budget for automatic attempts (default 30 per 10 min); Manual exempt | Coordinator | yes |
| Single-flight; triggers during a cycle become one follow-up | Coordinator | yes |
| Halt after `ReauthRequired` until `onReauthenticated()` | Coordinator | yes |
| Which triggers start a cycle; the interval after success | Strategy | no (that is the point) |

## Strategies

| Strategy | Starts a cycle on | Next automatic sync |
|---|---|---|
| `ManualStrategy` | Manual only | never |
| `PollingStrategy(30 s)` (Phase I behaviour) | Manual | fixed interval |
| `EventDrivenStrategy` | punch, connectivity, stream (re)connect, notification with `rev > cursor`, Manual | 5 min safety net while the stream is up, 60 s while it is down |
| `AdaptiveStrategy` (default in the Android app) | as event-driven plus app foregrounded | pending ops: 2 s; active (last 2 min): 15 s; idle: 60 s; background: 15 min; at least 5 min while the stream is up; ×4 on low battery |

Every value is configurable: `AdaptiveConfig` and the constructor parameters.

## Correctness when notifications misbehave

| Notification problem | Why nothing is lost or duplicated | Test |
|---|---|---|
| Duplicated | `rev <= cursor` is ignored; pulls are idempotent anyway | `notificationsOnlyTriggerWhenAhead`, hub unit test |
| Reordered | Same rule; the hub never offers a revision below the last one | `test_notifications_coalesce_and_ignore_duplicates_and_reordering` |
| Delayed or burst | Coalesced: one integer per subscriber, so the newest revision covers all earlier ones; clients also debounce notification-driven pulls (2 s) | same; SSE integration test (10 commits produce 1 event); `notificationBurstsAreDebouncedIntoOnePull`, `debouncedHintsDoNotConsumeTheRetryBudget` |
| Lost | The next hint carries a higher revision; otherwise the safety-net poll pulls. Irrelevant triggers cannot postpone that timer | `eventDrivenIgnoresDuplicateNotificationsAndRecoversLostOnesByFallbackPoll` |
| Missed while disconnected | Every (re)connect starts with `hello {rev: head}` | `test_sse_notifies_scoped_subscribers_and_coalesces` |
| Stream dies silently | Client read timeout (60 s) is 4 heartbeats; reconnect with jittered backoff | `SseChangeListener` / `SSEChangeListener` |
| Unauthorized subscriber | Header token only; scope from token; revocation closes or ends the stream | `test_sse_requires_a_header_token_and_ends_on_revocation` |

## Measured: requests and freshness

Full tables are in [performance-benchmarks.md](performance-benchmarks.md#polling-vs-server-sent-events-read-path).

- At one punch every 15 s, SSE used 169 requests vs 476 for 5 s polling, at 0.3 s median freshness vs 1.7 s.
- At one punch per second, pulling on every hint used 602 requests vs 142 for 5 s polling. That finding
  is why the debounce exists: it brought SSE to 361 requests at about 1.1 s median freshness.
- Dropping half of all notifications delayed some deliveries (max 8 s with a 10 s safety poll) but lost none.

## Platform limits (not assumed away)

- **Android.**
  - WorkManager periodic work: minimum 15 minutes, deferred by Doze and App Standby.
  - One-off work with a network constraint runs "soon", not "now".
  - The coordinator handles foreground timing in-process. WorkManager is the background safety net
    (`PunchApp.kt`, `PunchSyncWorker.kt`).
  - The SSE stream runs only while an activity is started, to save battery.
- **iOS.**
  - `BGAppRefreshTask` runs when the system chooses, possibly never. The expiration handler cancels the Task,
    and the engine stops at the next step boundary (tested).
  - A held-open stream is not possible in the background; silent push is the **proposed** background trigger.
- **Neither OS guarantees exact intervals.** The tests use virtual time to check the *policy*, not the OS.
