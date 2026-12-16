# Engineering recommendation

**Adopt PowerSync on PostgreSQL to replace the AppSync synchronization layer for the offline punch clock.** Keep every
LPM, SQS, SNS and Team Scheduling integration as it is, connected through two small adapters. Proceed to a pilot after
the four items under "Before production" are closed.

## Why

- **It removes the hardest part to build ourselves:** the device queue, retries, reconnects, incremental and scoped
  replication, real-time fan-out, and reconciling optimistic state with server state. All of this ran here on the
  official Kotlin SDK against a real stack, including restart after an abrupt process kill, a lost response after
  commit, expired tokens and two-tablet conflicts ([testing](testing.md)).
- **PostgreSQL as the source removes the previous design's main weakness.** The API writes the same database that
  PowerSync replicates, so there is no CDC projection, projection lag or "wait until projected" gate, and the SDK's write
  checkpoint is correct by construction.
- **Business guarantees stay ours, and they are simple:** one PostgreSQL transaction per op, an idempotency ledger, an
  advisory lock per employee, and constraints that make duplicates and double-open clocks impossible even under
  concurrency.
- **The blast radius is small:** Clock App Sync, its DynamoDB table and its stream Lambda are replaced. The SNS topics,
  message codes and Lpm Updates path are unchanged for LPM consumers.

## Costs and risks (measured or verified, not assumed)

| Risk | Evidence | Mitigation |
|---|---|---|
| PowerSync v1.31.1 **exited** when PostgreSQL shut down (uncaught `57P03`) | e2e outage test, PowerSync logs | Run under a supervisor that restarts it (ECS or Kubernetes do). With `restart: unless-stopped` it recovered and delivered within 43 s. Report upstream. |
| Revoked device keeps **read** access until token expiry | Kotlin scenario 10, e2e | Short access TTL (5–10 min), and key rotation for emergencies |
| Replication slot retains WAL while PowerSync is down | Not tested | `max_slot_wal_keep_size`, alerting on slot lag |
| Per-location punch history grows on every device | Design review | Retention window (assumptions Q5) |
| New operational component (PowerSync service + its storage) | n/a | Or PowerSync Cloud. Decide on the hosting model (Q6). |
| Swift client is **not compiled or run**; the Android app is not run on a device | Not verifiable here | First pilot task on macOS/Xcode and a real tablet |

## Before production

1. Port the ActualClockConflictResolverLambda rules and the real inbound/outbound payloads (assumptions Q1–Q4).
2. Replace the enrollment stand-in with the TeamHub IdP token exchange; use a managed signing key.
3. Compile and run the Swift client on iOS, and the Android app with Keystore token storage, against a staging stack.
4. Operate PowerSync with restart supervision, slot/WAL monitoring and the punch-history retention window, then load
   test with a realistic number of tablets per location.

## What not to do

- Do not let devices write through PowerSync, or let PowerSync write to PostgreSQL. All writes go through the API.
- Do not reintroduce DynamoDB or a CDC worker in front of PowerSync for clock data.
- Do not add a custom sync abstraction on the device on top of the SDK; the connector is the whole integration.
