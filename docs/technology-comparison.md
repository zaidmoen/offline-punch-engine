# Technology comparison

- **A**: AWS AppSync (the current architecture)
- **B**: PowerSync with a PostgreSQL projection fed from DynamoDB Streams
- **C**: Custom sync layer (SQLite outbox + push/pull API on DynamoDB)

How to read the evidence tags:

- **[V]** Verified experimentally in this repository. The test or log is named.
- **[D]** Documented by the vendor. The link is the source. Not run here.
- **[J]** Engineering judgement. No measurement behind it.

**Option A was not built or run in this POC.** No AppSync stack is available to this public repository. Every A cell is
[D] or [J].

## Summary matrix

| Criterion | A. AppSync | B. PowerSync + PG projection | C. Custom sync |
|---|---|---|---|
| DynamoDB compatibility | Native resolvers [D] | **Not a supported source** [D]. Needs a CDC copy into PG [V] | Native; reads the DynamoDB journal directly [V] |
| Native Kotlin | Amplify Android. DataStore is Gen 1 only, maintenance mode, end of support 2027-05-01 [D] | `com.powersync:core` 1.16.3, GA, minSdk 23 [D]; ran on JVM against the local service [V] | Our engine (~350 lines of Kotlin); 13 tests on JVM + real SQLite [V]; Android APK builds and lints [V]; not run on a device |
| Native Swift | Amplify Swift; DataStore as above [D] | PowerSync Swift SDK 1.17.3, iOS 15+ [D]; connector written, **not compiled** [J] | Our engine; 9 XCTests on Linux Swift 6.0 [V]; iOS adapters not compiled (no macOS) |
| Authentication | Cognito / IAM / OIDC / Lambda authorizers [D] | Any JWT with JWKS (`kid`, `aud`, ≤ 24 h) [D]; our RS256 tokens accepted, forged and expired rejected [V] | Our JWT + rotating refresh tokens + per-request revocation [V] |
| Revocation | Per-request authorizer possible [D] | **JWT-only. A revoked device keeps reading until token expiry** [V] | Immediate (session and device check per request) [V] |
| Offline reads | DataStore local store (Gen 1) [D] | SDK SQLite, full bucket locally [V] | SQLite cache of the location feed [V] |
| Offline writes | DataStore mutation outbox (Gen 1) [D] | SDK CRUD queue → our `uploadData` [V] | Durable SQLite outbox, FIFO `seq` [V] |
| Conflict resolution | DataStore versioning / auto-merge / custom Lambda [D] | Left to the backend; SDK holds checkpoint while uploads are pending [D] | None needed: punches are immutable observations; server flags anomalies [V] |
| Idempotency | Must be built into resolvers [J] | Must be built into the write API; reused our API [V] | Op record + punch guard in one transaction; lost-response tests [V] |
| Consistency | Strong for DynamoDB reads; subscriptions fire only on AppSync mutations [D] | Eventual: DynamoDB → PG → bucket. Needed a **projection gate** for read-your-writes [V] | Strong: pull uses `ConsistentRead`; gap-free revision cursor [V] |
| Sync latency (local emulator) | not measured | Commit p50 312 ms → projected p50 593 ms → delivered p50 859 ms (n=20) [V] | Commit p50 312 ms; pull is one Query. Other devices see it on their next pull [V] |
| Real-time fan-out | WebSocket subscriptions [D] | Built-in streaming [V] | Not built in; needs a "poke" channel if seconds matter [J] |
| Scalability | Managed [D] | PG write volume, replication slot, PowerSync instances and bucket storage all scale separately [J] | API is stateless; feed partition per location (hot location = one partition) [J] |
| Infrastructure | Managed AppSync + resolvers | PG (logical replication) + CDC Lambda + PowerSync service + bucket storage (+ licence or cloud) [V] | API (Lambda/containers) only [V] |
| Operational overhead | Low [J] | Highest: 3 extra stateful systems, 2 lag metrics, replication slot WAL risk [J] | Low-medium: API plus our client engine [J] |
| Maintenance cost | Amplify Gen 1 migration is forced by 2027 [D] | Vendor SDK upgrades + CDC + PG ops [J] | We own the engine and its tests (Kotlin + Swift) [J] |
| Migration effort | None (status quo, but see Gen 1 end of support) | High: new infrastructure + new SDK on both platforms | Medium: new client module on both platforms; backend is small |
| Security | AWS IAM boundary [D] | Bucket scoping from JWT verified; revocation gap; extra data copy in PG [V] | Tenant from token only; cross-tenant tests; 422 on smuggled fields [V] |
| Vendor lock-in | AWS / Amplify | PowerSync protocol + SDK (service is Apache 2.0, self-hostable [D]) | None beyond DynamoDB |
| Failure recovery | Managed retries [D] | Checkpoint replay, reconcile, backfill all built and tested [V]; adds failure modes | Client retries; server is the journal; no projection to repair [V] |
| Observability | CloudWatch / X-Ray [D] | Needs IteratorAge, `rev_lag`, parked count, PowerSync lag, slot size [V partially] | Outbox depth + oldest pending age per device; API metrics [J] |
| Cost | AppSync request/connection pricing [D] | PowerSync Free / Pro from $49 / Team from $599, or self-hosted Open Edition [D] + PG + Lambda | API compute only [J] |

## Findings that drive the decision

1. **B does not remove a single piece of work from C.** The write API, idempotency, authentication, per-punch
   authorization and the DynamoDB transaction model are identical in B and C, and B reused them unchanged. B *adds*
   CDC, PostgreSQL, replication and PowerSync to replace one strongly consistent `Query` endpoint.
2. **B's read-your-writes needs either the projection gate or a paid feature.** PowerSync's default write checkpoint
   tracks the PostgreSQL LSN, so it cannot see a write made to DynamoDB. Custom write checkpoints are Team/Enterprise
   only ([docs](https://docs.powersync.com/handling-writes/custom-write-checkpoints)). The gate works [V], but it ties
   the client's upload ack to CDC health. A PostgreSQL outage therefore stops clients completing uploads, even though
   DynamoDB accepted every punch.
3. **Revocation gap in B** [V]. Short TTLs bound the gap but do not remove it.
4. **C met every lifecycle requirement in tests** on both native languages, including real SQLite, process kill
   (Kotlin), lost responses and a live backend.
5. **A has a deadline.** Amplify DataStore, the offline layer for AppSync on native clients, is in maintenance with end
   of support on 2027-05-01 ([Amplify docs](https://docs.amplify.aws/)). Doing nothing is not an option either.

## What B is good at (to be fair)

- Generic, reactive, partial replication of *many* tables with streaming updates, without writing pull endpoints.
- Mature SDKs on both platforms, plus Flutter, JavaScript and .NET.
- If the company later moves the system of record to PostgreSQL, B becomes much more attractive: no CDC, no gate,
  standard write checkpoints.

For a single append-only punch journal with DynamoDB as the source of truth, those strengths do not pay for the extra
moving parts.

## Not verified anywhere in this POC

- Any AppSync behaviour.
- PowerSync Swift SDK.
- Real AWS latency (Streams, Lambda, DynamoDB on AWS).
- Production-scale load.
- Physical Android or iOS devices.
- PowerSync Cloud (only self-hosted Open Edition was run).
