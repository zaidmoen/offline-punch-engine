# Chaos testing

Two kinds of failure injection, kept apart on purpose:

- **Real infrastructure failures**: the local stack's containers are killed, frozen or stopped
  ([`poc/chaos/test_chaos.py`](../poc/chaos/test_chaos.py), opt-in with `CHAOS=1`; also runs in CI).
- **Simulated failures**: deterministic injection in unit, integration and model tests. These cover cases
  the local stack cannot produce (DynamoDB Local never throttles) and cases that need exact timing.

## Invariants checked after every recovery

| Invariant | How it is checked |
|---|---|
| No silently lost accepted punch | Every op is eventually acknowledged; the outbox drains; integrity shows no gaps |
| No duplicate business effect | One revision per op; `DUPLICATE` returns the original revision; revisions `1..n` per feed |
| No cross-tenant leakage | Isolation tests on push, pull, SSE and PowerSync (unchanged by chaos) |
| No invalid state transition | SQLite triggers abort any illegal transition (raw SQL included) |
| No permanently stuck recoverable op | Crash recovery returns UPLOADING ops to PENDING; retry budget and backoff always schedule another attempt; stuck ops are *counted*, never dropped |
| Correct reconciliation | Projection converges (`missing_total = 0`, `conflicting_total = 0`) after outages |

## Real infrastructure failures

Evidence: [`docs/test-evidence/phase2/chaos-pytest.log`](test-evidence/phase2/chaos-pytest.log).

| Scenario | Injection | Observed and asserted |
|---|---|---|
| Backend killed before acknowledgment | `docker kill` (SIGKILL) on the API **after** the server has committed ≥3 ops of a 100-op batch (polled via device `last_seq`), then restart | Client gets no response. Re-sending the same op_ids gives `DUPLICATE` for those already committed and `APPLIED` for the rest. Three runs split 95/5, 85/15 and 64/36. One revision per op, FIFO, no gaps |
| Temporary database unavailability | `docker pause` on DynamoDB Local (memory kept) during a push | Client times out (unknown outcome); after unpause, the same op_ids resolve to exactly one effect each |
| PostgreSQL outage | `docker compose stop postgres` | Writes keep succeeding (Option C path needs no PostgreSQL); `/health` reports the projection unavailable; `punch_cdc_poll_failures_total` rises; after restart the projector resumes from its checkpoint; reconcile reports 0 missing and 0 conflicting |
| CDC interruption | `docker compose stop cdc` | `rev_lag` grows by exactly the punches written; after restart it returns to 0 |
| PowerSync interruption | `docker compose stop powersync` | Writes and projection unaffected; after restart PowerSync delivers rows written while it was down |
| Device process killed during upload | Child JVM claims a batch (UPLOADING), one op reaches the server, then `Runtime.halt(137)` | On restart, ops return to PENDING; sync yields seq `1..5` exactly once (`processKilledMidUploadRecoversAndSyncsExactlyOnce`) |
| Device process killed after recording | `Runtime.halt(137)` right after recording | All committed punches present after restart (`committedPunchesSurviveAbruptProcessTermination`) |
| Authoritative store reset under a live projection | Found by accident: DynamoDB Local (in-memory) restarted while the PostgreSQL volume survived | Projector parked colliding records; reconcile was blind to it, and that was **fixed** (content check, `conflicting_total`) |

**Not run against real infrastructure:**

- A network partition between the client and the API (simulated instead; Toxiproxy was considered and not
  added because process kill and freeze already exercise the unknown-outcome path end to end);
- DynamoDB throttling (impossible on DynamoDB Local);
- real device reboots.

## Simulated failures (deterministic)

| Scenario | Test |
|---|---|
| Network loss during upload / after commit / duplicates / 503 | Python model test (`FaultyTransport`), Kotlin `randomInterleavingsPreserveEveryPunchExactlyOnce` (60 seeds), lost-response tests in all clients |
| Duplicate and reordered requests | `test_concurrent_workers_same_op_produce_one_effect`, model test, load `duplicate-submissions` scenario |
| Concurrent processing by multiple workers | 8 threads on one op; `SingleFlightConcurrencyTest` (200 triggers, 8 threads) |
| DynamoDB throttling mid-batch | `test_throttling_mid_batch_keeps_earlier_acks_and_preserves_fifo` (earlier acks kept, `RETRY` + `NOT_ATTEMPTED`, `Retry-After` honoured by clients) |
| Store unavailable on read | `test_unreachable_store_on_pull_returns_503_with_retry_after` |
| PostgreSQL failure inside the projector | `test_postgres_failure_does_not_advance_checkpoint` |
| CDC replay and poison records | `test_checkpoint_replay_is_idempotent`, `test_poison_events_are_parked_and_stream_continues` |
| Expired or revoked credentials | Auth tests, SSE revocation test, Kotlin/Swift refresh and revocation tests |
| Large offline backlog | Load `reconnect-storm`: 50 devices × 100 offline punches, all converge exactly once |
| Notification loss, duplication, reordering | Hub unit tests; coordinator fallback test; `notify_vs_poll.py` with 50% of hints dropped (600/600 delivered) |
| Clock skew | Domain tests; persisted skew flags; client offset tests |
| Cancellation mid-sync | `cancellationBetweenBatchesLeavesAConsistentOutbox`, Swift `testCancelledTaskStopsBetweenStepsAndResumesCleanly` |

## Running

```sh
cd poc && scripts/up.sh --powersync
CHAOS=1 python -m pytest -v -s chaos    # about 1.5 minutes; restores every component it stops
```
