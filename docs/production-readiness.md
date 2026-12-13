# Production-readiness assessment (after Phase II)

**Verdict:** the sync design and its correctness properties are ready for a production pilot. The deployment is
not ready yet: it has not been run on AWS or on physical devices, and several operational pieces are still
proposals. Nothing below is assumed to work because it was designed; each line names its evidence.

## Ready (evidence in this repository)

| Property | Evidence |
|---|---|
| No accepted punch is lost; one business effect per op | Model-based fault tests (Python), 60 random interleavings (Kotlin), OS process kills (Kotlin, including mid-upload), real API kill mid-batch and DynamoDB freeze (chaos), load runs that verify exactly-once and gap-free before reporting numbers |
| FIFO per device, gap-free revisions per location | Server conditions + `/v1/admin/integrity`; load and chaos tests assert it |
| Outbox can never silently drop or illegally move an op | SQLite triggers, tested on Kotlin and Swift (raw SQL refused) |
| Correctness independent of scheduling | Strategy contract tests on Kotlin and Swift |
| Bounded retries, single-flight, offline-quiet clients | Coordinator tests in virtual time; real-thread single-flight test |
| Notifications cannot cause loss or duplication | Revision-hint design; duplicate, reorder and loss tests; fallback poll |
| Tenant and location isolation on every transport (push, pull, SSE, PowerSync) | Integration and e2e tests |
| Diagnosable | Trace ids end to end, op diagnostics, journal integrity, reconcile with content check, metrics without high-cardinality labels |

## Not ready: blockers before a pilot

| Item | Why it blocks | Next step |
|---|---|---|
| No AWS run | DynamoDB Local throughput and latency say nothing about AWS; per-partition limits and transaction costs are untested | Deploy API + table + Streams/Lambda to a sandbox account; rerun `load/` scenarios; set alarms from the observability doc |
| Native apps not run on devices | Android Doze/WorkManager timing, iOS BGTask, Keychain and Keystore behaviour are compiled (Android) or not even compiled (iOS adapters) | Device lab run: airplane-mode, kill, reboot and battery scenarios |
| SSE fan-out is per API process | With more than one instance, notifications are partial (correct but slower) | Stream-driven fan-out ([ADR-004](adr/ADR-004-event-driven-sync.md) proposal) or a single notification tier |
| Admin API uses a shared key | Not acceptable outside local | SSO / IAM, audit log |
| Token exchange with the existing IdP | Enrollment codes stand in for it | Build `/v1/auth/exchange` |
| Client metrics are not exported | No fleet-level view of outbox age or stuck ops | Export `SyncMetrics.snapshot()` through the app telemetry pipeline |

## Risks to manage

- **Hot locations.** All devices at one location serialize on one counter item. Measured locally in
  [performance-benchmarks.md](performance-benchmarks.md); must be re-measured on AWS before deciding on
  sharding ([ADR-007](adr/ADR-007-contention-and-sharding.md)).
- **Stolen bearer token replay** within its 10-minute lifetime. Sender-constrained tokens are proposed.
- **Unencrypted local SQLite.** Depends on platform storage protection; SQLCipher if policy requires it.
- **Three client implementations** (Kotlin, Swift, Python reference) must stay in step. Mitigations: mirrored
  tests and DDL generated from the same transition table. A shared core (for example Kotlin Multiplatform) is
  an option, not a requirement.
- **Intermittent test failure, explained and fixed.** One test failed only on the first run after a fresh
  stack: the op-diagnostics endpoint queried a projection schema that did not exist yet and crashed. The
  endpoint now reports `projected: null, projection: "unavailable"`, with a regression test.
  The full suite then passed on a fresh stack.

## Recommended next phase

1. AWS sandbox deployment with the load harness and alarms. Decide on sharding only from those numbers.
2. Device lab validation of both native apps.
3. Stream-driven notification fan-out, IdP exchange, SSO for admin.
4. Shadow-sync against a sanitized export of the real legacy store, using the same comparator.
5. Canary per the [migration strategy](migration-strategy.md).
