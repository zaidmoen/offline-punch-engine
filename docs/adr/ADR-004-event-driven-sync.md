# ADR-004: Event-driven sync with Server-Sent Events revision hints

**Status:** accepted for the POC; the production fan-out is **proposed** (see below)

**Context.** Phase I clients learned about other devices' punches only by polling. Frequent polls waste
requests and battery; infrequent ones make the kiosk list stale.

**Problem.** Reduce polling without weakening correctness when notifications are delayed, duplicated,
reordered or lost.

**Alternatives.**

| Option | Why not chosen for the POC |
|---|---|
| WebSockets | Bidirectional framing and a custom protocol we do not need; harder to load-balance and test |
| AppSync subscriptions / AppSync Events | Keeps an AppSync dependency we are trying to remove; cannot be run locally |
| Mobile push (FCM/APNs) | Best for background wake-up but best-effort and rate-limited; still needed later for background (**proposed**) |
| Long polling | Same semantics as SSE with more requests |
| **Server-Sent Events (selected)** | Plain HTTP GET, standard reconnect semantics, works through proxies, trivial to authorize with the same bearer token |

**Decision.**

- `GET /v1/sync/events` streams `event: changed`, `data: {"rev": N}`. It never carries punch data, so a forged
  or replayed event can at most cause a harmless pull.
- Clients pull by revision as before.
- On every (re)connect the first event is `hello` with the current head. A client that missed notifications
  while disconnected catches up at once.
- Clients debounce notification-driven pulls (default 2 s, `notificationDebounceMs`). At one write per second,
  pulling on every hint cost more requests than 5-second polling (measured); with the debounce a burst becomes
  one pull. Deferred hints do not consume the retry budget (tested).
- Correctness rules:
  - duplicates and reordering are ignored (`rev <= cursor`);
  - loss is covered by a safety-net poll (300 s while connected, 60 s while disconnected);
  - per-subscription state is one integer (coalescing; O(1) memory per slow reader);
  - one stream per device;
  - a bounded subscriber count (503 beyond it).
- Authorization:
  - header token only, never in the URL;
  - scope comes from the verified token only;
  - every heartbeat re-checks session and device revocation;
  - device revocation closes the stream immediately;
  - token expiry ends the stream with `reauth`.

```mermaid
sequenceDiagram
  participant W as Writer device
  participant A as API (SyncService)
  participant D as DynamoDB
  participant H as NotificationHub
  participant R as Reader device
  R->>A: GET /v1/sync/events (Bearer)
  A-->>R: hello {rev: 41}
  R->>A: pull cursor=40 (it was behind)
  W->>A: push op
  A->>D: TransactWriteItems (rev 42)
  A->>H: publish(tenant, location, 42)
  H-->>R: changed {rev: 42}
  R->>A: pull cursor=41
  A-->>R: rev 42
  Note over R: lost notification? -> next hint carries a higher rev, or the safety-net poll pulls
```

**Scope limit (measured design limit, not yet solved).** The hub fans out commits made by the same API process.
With several API instances, a commit on instance A is not announced to subscribers on instance B. Those clients
fall back to the safety-net poll: still correct, just slower.

**Production proposal** (not built): fan out from DynamoDB Streams. This is the transactional event record
for the server-side outbox; no second write is needed. A Lambda publishes `(tenant, location, rev)` to the
connection layer, either API Gateway WebSocket/SSE through a connection table, or AppSync Events, if AppSync
remains for this purpose only.

**Validation.**

- Hub unit tests: coalescing, duplicates, reordering, scoping, fan-out bound, thread safety.
- SSE over a real uvicorn server: scoping, coalescing, header-only tokens, revocation.
- Kotlin coordinator tests in virtual time: duplicate hints ignored; a lost hint recovered by the fallback;
  irrelevant triggers do not postpone it.
- Live SSE tests for Kotlin (`SseChangeListener`) and Swift (`SSEChangeListener`, delegate-based `URLSession`,
  so it also runs on Linux).
- Request volume versus polling: [performance-benchmarks.md](../performance-benchmarks.md).
