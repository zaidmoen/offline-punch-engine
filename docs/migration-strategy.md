# Migration and rollback strategy (AppSync → custom sync layer)

There is no big-bang cut-over. AppSync stays live and authoritative for reads until each cohort has proven parity.
DynamoDB stays the system of record throughout, so rollback never requires moving data back.

## Principles

- **One writer per punch.** Each punch is written exactly once, through either the AppSync path or the new API. A
  device never writes the same punch through both.
- **Shared business keys.** The new journal item carries the same `punch_id` that clients create today. A punch
  arriving through either path is recognised by both.
- **Everything behind flags**, evaluated per tenant, location and device, and changeable remotely without an app release.
- **Measured exit criteria** for every phase. A phase ends by meeting them, not by a date.

## Phases

```mermaid
flowchart LR
  P0[0. Foundations] --> P1[1. Shadow write]
  P1 --> P2[2. Shadow read + reconcile]
  P2 --> P3[3. Internal canary]
  P3 --> P4[4. Tenant canary 1% → 10% → 50%]
  P4 --> P5[5. Default on]
  P5 --> P6[6. Retire AppSync punch path]
  P3 & P4 & P5 -. rollback trigger .-> RB[Flag off → AppSync path]
```

| Phase | What happens | Exit criteria |
|---|---|---|
| 0. Foundations | Deploy the punch API, journal items, auth exchange (`/v1/auth/exchange` with the existing IdP), metrics and dashboards. Backfill feed revisions for existing punches (below). | Backfill reconciled at 100%; load test at 3× peak on AWS |
| 1. Shadow write | Server side only: each AppSync punch mutation also appends the journal item, using the same `punch_id`, in the same DynamoDB transaction or through a stream-driven translator. Clients are unchanged. | Reconciliation shows 0 differences for 14 days |
| 2. Shadow read | A new client build ships the sync module **dark**. It pulls the feed into a separate SQLite file and compares it with what AppSync shows; mismatches are reported. Writes still go through AppSync. | Mismatch rate below agreed threshold; no crash or battery regression |
| 3. Internal canary | Flag `punch_sync=custom` for internal and test locations: the outbox becomes the write path, and the UI reads from the new store. | 2 weeks; 0 lost or duplicated punches by reconciliation |
| 4. Tenant canary | Ramp 1% → 10% → 50% of locations, chosen across regions and device models. Watch the metrics below. | Each step holds for 1 week, no rollback trigger fired |
| 5. Default on | New enrollments default to custom; AppSync still serves older app versions. | Old-version share below threshold |
| 6. Retire | Remove the AppSync punch resolvers and DataStore models for punches, before Amplify Gen 1 end of support (2027-05-01). | |

## Compatibility with existing clients

- Older app versions keep using AppSync until they upgrade. Phase 1 makes their punches appear in the new feed as
  well, so mixed fleets at one location stay consistent.
- New clients write only through the new API. If supervisors' tools still read through AppSync, a stream translator
  updates the AppSync-facing items (DynamoDB → Lambda), which keeps one direction of flow and no dual writes from clients.

## Historical backfill

1. Export existing punches (DynamoDB export to S3, or a parallel scan) ordered by server time per location.
2. Assign feed revisions with the same transactional counter, guarded by `PUNCH#` so re-runs are idempotent.
3. Reconcile counts and checksums per location and day between the old items and the journal.
4. Live traffic during backfill is safe because both paths use the same guard. The backfill skips punches that already
   have a guard.

## Reconciliation (continuous)

- **Daily per location:** count and order-independent hash of `punch_id`s in the AppSync model vs. the journal.
- **Per device:** device-reported outbox depth and oldest pending age, compared with server `last_seq`.
- **Alerts** on any difference that persists after 2 hours.

## Monitoring

| Signal | Alert when |
|---|---|
| Push `REJECTED` rate by code | Above the cohort baseline, or any `IDEMPOTENCY_KEY_REUSED` |
| Push `RETRY` / 5xx rate | > 1% for 10 min |
| Oldest pending punch age (device telemetry) | p99 > 24 h for connected devices |
| Outbox depth | p99 > 50 |
| Refresh failures / `refresh_reused` | Spike vs. baseline (possible token theft or bug) |
| Reconciliation differences | Any persisting > 2 h |
| Client crash rate, battery and data usage | Regression vs. control cohort |

## Rollback

**Triggers** (any one): a lost or duplicated punch confirmed by reconciliation; reject rate more than 2× baseline;
5xx above 2% for 15 minutes; crash rate regression; a security issue.

**Procedure**

1. Turn the flag off for the affected cohort. Clients finish uploading their outbox (the API stays up), then return to
   the AppSync path for new punches.
2. Punches already in the journal stay there. Phase 1's translator, or a one-off replay, makes them visible through
   AppSync, because both paths share `punch_id`.
3. If the API itself is the problem, clients keep punching offline. The outbox holds the punches until the API is fixed
   or the flag flips. No punch is lost because of a server-side rollback.
4. Write a post-mortem, fix, and re-enter the phase from its start.

**Recovery procedures** for projection and CDC problems are not needed in this option: there is no projection. Client
recovery is to reset the cursor and re-pull, as described in [client-data-flow.md](client-data-flow.md).
