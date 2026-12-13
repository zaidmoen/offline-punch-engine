# ADR-007: Location counter contention: measure first, batch reads, no sharding

**Status:** accepted (Phase II)

**Context.** Every punch takes the next gap-free revision of its location feed through a conditional update of
`FEED#t#l / #META`, in the same transaction as the journal item. All devices at one location therefore
serialize on one item: a hot partition by design. Before Phase II, each operation also made four sequential
consistent `GetItem` calls (op record, employee, feed counter, employee state) before its transaction.

**Options.**

| Option | Effect | Cost |
|---|---|---|
| Shard the counter (N sub-feeds per location) | Spreads writes | Loses the single gap-free cursor per location that the client read path and reconciliation rely on; clients would merge N feeds |
| Non-gap-free ids (time-ordered UUIDs) + server timestamp cursor | No counter | Cursor pagination with timestamps misses late commits unless a watermark protocol is added; more complex, harder to verify |
| Longer contention backoff | Fewer collisions in theory | Measured: see benchmarks |
| **Batch the four reads into one `BatchGetItem` (selected)** | Fewer round trips per op; the retry path re-reads only counter and state | Same consistency (`ConsistentRead`), no semantic change; behind `BATCH_READS` for A/B |
| Multi-op transactions (several punches per `TransactWriteItems`) | One counter update per batch | One rejected op would cancel the whole transaction and force a fallback path; deferred until measurements show it is needed |

**Decision.**

- Keep one gap-free counter per location.
- Ship batched reads, with an equivalence test against the sequential path.
- Keep the default contention backoff.
- **Do not shard.** The measured per-location throughput is limited by the local emulator, not by the
  counter design. Re-evaluate on real DynamoDB with the same harness before any sharding work.

**Measured outcome (local, two repetitions).**

- At 100 devices, batched reads gave +21% and +74% throughput, half the median latency and 4.8–9.5× fewer
  contention retries, but a worse p99.
- No difference at the single hot location; a longer contention backoff did not help either.
- In the reconnect storm (50-op batches), variance dominated and batched reads raised request amplification.

The decision stands, with the storm recorded as an open risk. Its likely fix is fewer counter races per
location (multi-op transactions or a per-location queue), which needs measurement on real DynamoDB first.

**Validation evidence.** The controlled A/B in [performance-benchmarks.md](../performance-benchmarks.md) and
`test_batched_and_sequential_reads_are_equivalent`. All numbers are from DynamoDB Local on a laptop, so they
show relative effects only. AWS per-partition limits (1,000 WCU/s per partition, transactions costing 2× WCU)
have to be measured there.
