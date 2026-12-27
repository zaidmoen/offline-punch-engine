# Assumptions, adapters and open questions

The senior engineer's diagram is the only description of the existing system that was available. Anything it does
not show is listed here, rather than invented in code without a label.

## Assumptions

| # | Assumption | Why | Impact if wrong |
|---|---|---|---|
| A1 | "Forget DynamoDB" applies to the offline clock storage layer (the AppSync DB). LPM's **Lpm Employee Clock** and **Lpm Employee Clock Forecast** DynamoDB tables stay as they are. | They are LPM's systems of record, fed by the Lpm Aggregator. | If they are also to move to PostgreSQL, the inbound adapter becomes direct SQL, and the two stream Lambdas and the Offline Clocks Sync SQS disappear. |
| A2 | `tenant_id` ≈ `group_id` and `location_id` ≈ `brand_id`; a `location_id` is unique only **within** a tenant (PK `(tenant_id, id)`); inbound messages without `group_id` are applied only when the brand id is unambiguous (the diagram's messages carry `group_id`/`brand_id`; "subscribe new brand" on location change). | One TeamHub tablet serves one brand. | Stream scoping keys change; no structural change. |
| A3 | One tablet is scoped to one location. | The diagram's "change location (clear local storage + subscribe new brand)". | Multi-location tablets need a list claim and `IN` streams. |
| A4 | `CORE_084` and `OFFLINE-CLOCK-SYNC-001` carry the brand's `offline_settings` as drawn (the diagram's `ACTIEV` is read as a typo; only `ACTIVE` enables). | Shapes copied from the diagram. | Adjust the parser. |
| A5 | The employee message shape `{user_id, employee_id, entries:[{brand_id}]}` arrives with code **`EMPLOYEE-UPSERT`** (invented code). | The diagram shows the shape without a code. | Rename. |
| A6 | Forecast and LPM-side actual-clock messages (**`FORECAST-CLOCK-UPSERT`**, **`ACTUAL-CLOCK-UPSERT`**) are **invented placeholders** with a monotonic `version`. | The diagram shows the queue but not these payloads. | Replace them with the real payloads. The version comparison (stale → ignored) is the part to keep. |
| A7 | LPM clock ids can be used as `actual_clocks.id` for LPM-originated clocks. | No id mapping is documented. | Add a mapping column. Open question Q3. |
| A8 | Outbound payloads keep the diagram's codes and visible fields. Fields whose derivation is not documented are sent as `null`: `clock_in_action.reason`, `time_status`, `tips`, break `category`/`payment_mode`. Identifiers (`group_id`, `brand_id`, `employee_id`, `clock_id`, `version`) are added so consumers can route. | Do not invent business values. | Consumers may need those fields filled: Q1. |
| A9 | The POC conflict rules stand in for ActualClockConflictResolverLambda (auto-resolve vs needs-user-action). | Its rules are not documented. | The rules must be ported. The transaction, lock and constraint structure stays. |
| A10 | Tablet punches are recorded with source `TEAM_HUB`, manager resolutions with `ADMIN`, and LPM edits with `LPM`. | `TEAM_HUB`/`ADMIN` appear in the diagram's conflict example. | Rename. |
| A11 | **Provisional (Phase 1), needs product confirmation:** a punch for an employee who exists at the location but is inactive is preserved for review (`EMPLOYEE_INACTIVE`, `NEEDS_REVIEW`), with no clock change and no LPM event until resolved. | Business decision for the POC review | Change the classification in `clocks.py` (`EMPLOYEE_INACTIVE` branch). |

## Proposed adapters

| Adapter | Replaces | Where | Verified |
|---|---|---|---|
| Outbox + relay (in the API process, `FOR UPDATE SKIP LOCKED`) | DynamoDB stream → ActualClockAppSyncLambda → SNS | [outbox.py](../../pg-powersync/backend/clockapi/outbox.py) | Real PostgreSQL. SNS → SQS emulated with moto. Live stack uses the log publisher. |
| Offline Clock Sync → PostgreSQL | Offline Clock Sync → AppSync | [inbound.py](../../pg-powersync/backend/clockapi/inbound.py) (`apply_message`, `consume_sqs`) | Real PostgreSQL. SQS emulated with moto. HTTP stand-in endpoint used by e2e and the Kotlin scenarios. |
| Conflict rules in the write transaction | ActualClockConflictResolverLambda invocation | [clocks.py](../../pg-powersync/backend/clockapi/clocks.py), [domain.py](../../pg-powersync/backend/clockapi/domain.py) | Real PostgreSQL, HTTP and SDK |
| Clock token issuer | AppSync token exchange | [auth.py](../../pg-powersync/backend/clockapi/auth.py) | Yes (POC enrollment flavour) |

Loop prevention: changes that arrive from LPM (`ACTUAL-CLOCK-UPSERT`) never write outbox rows, so they are not echoed
back to Lpm Updates. This also answers the diagram's note "how do we neglect unresolved clocks from app sync dynamo
stream?": only committed decisions emit messages, and `status`/`resolution` are in each payload, so consumers can
ignore `NEEDS_REVIEW` clocks if LPM must not see them. Confirm the desired policy (Q2).

## Open questions for the team

1. Q1: Which consumer fields of `ACTUAL-CLOCK-APP-SYNC-LAMBDA-001` are required (`time_status`, `reason`, `tips`),
   and where are they computed today?
2. Q2: Should clocks in `NEEDS_REVIEW` be published to LPM, or held back until resolved?
3. Q3: How are TeamHub-created clocks matched to LPM clock ids when the aggregator writes them back?
4. Q4: Should ActualClockConflictResolverLambda keep running as a Lambda (called synchronously), or should its rules
   move into the API? The POC does the latter.
5. Q5: Punch history retention on devices. Sync Streams cannot filter on `now()`, so the `punches` stream grows without
   bound per location. Options: archive rows older than N days into an unpublished table, or maintain a `sync_until`
   column with a scheduled job. Not implemented here.
6. Q6: Hosting PowerSync: self-hosted (as here) or PowerSync Cloud. Self-hosting needs restart supervision (see the
   failure finding), plus replication-slot and WAL monitoring (`max_slot_wal_keep_size`).
