# Performance and scalability benchmarks (local evidence only)

> **Read this first.** Every number here comes from one laptop:
>
> - Docker Desktop on Windows 11.
> - DynamoDB Local 2.6.0, a Java emulator backed by SQLite. Not the DynamoDB service.
> - One uvicorn worker.
>
> The numbers compare variants under equivalent load on the same machine. They do **not** predict AWS
> throughput or latency. DynamoDB Local was CPU-bound (about 100%) in every heavy run, and it, not the design,
> was the bottleneck.

Harness: [`poc/load/loadtest.py`](../poc/load/loadtest.py). Each virtual device behaves like the real client:
FIFO `seq`, stable `op_id`s, batches, full-jitter backoff, `Retry-After`, and re-sending deferred ops.

**Correctness is verified before any number is reported.** Every op must be acknowledged exactly once, the
revisions per location must be exactly `1..n`, and `/v1/admin/integrity` must report no gaps. Otherwise the
run exits with "CORRECTNESS VIOLATION". All 22 runs below passed that check.

We chose a custom asyncio harness over k6 or Locust because the scenarios need the real client protocol
(per-device FIFO, re-sending deferred ops, op-level verification). In k6 or Locust that means reimplementing
the client in JavaScript or plain Locust tasks, and losing the end-of-run correctness check.

## Run 1: scenario matrix (default configuration, sequential reads)

Raw: [`poc/load/results/matrix-run1`](../poc/load/results/matrix-run1).
Latency is per push request (one request carries a batch).

| Scenario | Load | Exactly once, gap-free | Ops/s | Push latency ms p50 / p95 / p99 | Drain max s | Request amplification | Server contention retries | 429 / 503 | API CPU max % |
|---|---|---|---|---|---|---|---|---|---|
| devices-10 | 10 devices × 20 punches, 5 locations, batch 5 | yes | 69.1 | 670 / 1021 / 1074 | 2.9 | 1.00 | 103 | 0 / 0 | 106 |
| devices-50 | 50 × 20, 10 loc, batch 5 | yes | 61.5 | 2972 / 7398 / 7894 | 16.3 | 1.01 | 544 | 0 / 0 | 122 |
| devices-100 | 100 × 20, 10 loc, batch 5 | yes | 58.8 | 7154 / 13163 / 16375 | 34.0 | 1.03 | 1611 | 0 / 0 | 123 |
| devices-500 | 500 × 4, 50 loc, batch 4 | yes | 59.7 | 19565 / 32455 / 33353 | 33.5 | 1.00 | 46 | 0 / 0 | 121 |
| shift-change-burst | 100 × 2, 10 loc, all at once | yes | 35.2 | 3772 / 5600 / 5669 | 5.7 | 1.00 | 11 | 0 / 0 | 62 |
| reconnect-storm | 50 devices × 100 offline punches, batch 50 | yes | 67.2 | 30191 / 39890 / 45768 | 74.4 | 1.33 | 4508 | 0 / 0 | 117 |
| hot-location | 50 × 20, **1 location**, batch 1 | yes | 16.9 | 2125 / 6892 / 11280 | 59.0 | 1.00 | 73 | 0 / 0 | 53 |
| duplicate-submissions | 20 × 20, 30% of requests replayed concurrently | yes | 53.6 | 1464 / 3391 / 4271 | 7.5 | 1.35 | 298 | 0 / 0 | 113 |

Observations:

- **Throughput plateaus at about 60–70 ops/s regardless of device count.** DynamoDB Local is at about 100% CPU,
  so latency grows with queueing; it is not a design limit. The 500-device run committed 2,000 ops
  exactly once in 33 s.
- **Hot location: 16.9 ops/s with one op per request** (50 devices on one counter). Per-request overhead
  dominates, and contention is low (73 retries) because requests queue in the single API process.
- **Reconnect storm: large batches race on each location's counter.** 1,017 ops came back `NOT_ATTEMPTED`
  and 35 `RETRY` after 8 server attempts, which made 1.33 requests per batch. Every op still converged.
- **Duplicate submissions** produce `DUPLICATE` results and no extra effects (exactly-once check passed).

## Run 2: controlled A/B of batched reads (ADR-007)

The stack was recreated with nothing else running. Configurations alternated within each of two repetitions.
Raw: [`poc/load/results/ab-run2`](../poc/load/results/ab-run2). Variants:

- **sequential**: four sequential consistent GetItems per op.
- **batched**: one `BatchGetItem` (`BATCH_READS=1`).
- **long-backoff**: sequential reads with contention backoff 25 ms base, 1 s cap, 12 attempts.

| Scenario | Variant | Ops/s r1 / r2 | Push p50 ms r1 / r2 | Push p99 ms r1 / r2 | Server contention retries r1 / r2 | Req. amplification r1 / r2 |
|---|---|---|---|---|---|---|
| devices-100 | sequential | 59.2 / 42.3 | 8027 / 8427 | 12021 / 15727 | 2007 / 3683 | 1.03 / 1.30 |
| devices-100 | **batched** | **71.4 / 73.8** | **4360 / 4236** | 22510 / 21029 | **422 / 388** | 1.02 / 1.00 |
| hot-location | sequential | 16.4 / 17.4 | 2277 / 2080 | 10795 / 9774 | 68 / 218 | 1.00 / 1.00 |
| hot-location | batched | 17.1 / 17.9 | 2164 / 2018 | 8853 / 9134 | 30 / 70 | 1.00 / 1.00 |
| hot-location | long-backoff | 17.8 / 17.8 | 2091 / 2064 | 10924 / 8730 | 484 / 116 | 1.00 / 1.00 |
| reconnect-storm | sequential | 66.8 / 37.6 | 29984 / 7843 | 47790 / 33203 | 4747 / 11161 | 1.33 / 5.54 |
| reconnect-storm | batched | 49.1 / 38.2 | 4924 / 5439 | 18660 / 24788 | 8823 / 9616 | 6.24 / 7.00 |

Conclusions:

- **Moderate concurrency (devices-100):** batched reads gave +21% and +74% throughput, halved median latency
  and cut contention retries 4.8–9.5×. Tail latency (p99) got **worse**, 21–22 s vs 12–16 s.
- **Hot location:** no meaningful difference between any of the three variants. **A longer contention
  backoff did not help**, so the default stays.
- **Reconnect storm:** variance between repetitions is larger than the difference between variants
  (sequential 66.8 vs 37.6 ops/s). Batched reads made amplification worse (6–7 vs 1.3–5.5): faster reads
  mean more concurrent attempts on the same counter, so more ops exhaust their 8 server attempts and are
  re-sent.
- **Decision:**
  - Keep `BATCH_READS=1` as the default for normal traffic.
  - Record the storm behaviour as an open risk. The fix it points to is fewer counter races per location,
    such as multi-op transactions or a per-location queue, not faster reads.
  - **No sharding**: no run showed the counter design, as opposed to the emulator, as the limit
    ([ADR-007](adr/ADR-007-contention-and-sharding.md)).
- One earlier attempt at the long-backoff variant ran while a test suite shared the emulator and reported
  2.9 ops/s. It is kept in [`results/discarded`](../poc/load/results/discarded) with that explanation and is
  not used anywhere.

## Polling vs Server-Sent Events (read path)

Harness: [`poc/load/notify_vs_poll.py`](../poc/load/notify_vs_poll.py). 20 watcher devices at one location
want a writer's punches. "Freshness" is the time from the writer's acknowledgment to the punch being in a
watcher's local state, over every (punch, watcher) pair. Raw: [`poc/load/results/notify`](../poc/load/results/notify).

**Low write rate: one punch every 15 s (8 punches, 160 deliveries)**

| Mode | Watcher requests | Per watcher per min | Delivered | Freshness ms p50 / p95 / max |
|---|---|---|---|---|
| poll every 5 s | 476 | 11.9 | 160/160 | 1688 / 4612 / 5031 |
| poll every 15 s | 160 | 4.0 | 160/160 | 7205 / 14256 / 14556 |
| **SSE** | **169** | **4.1** | 160/160 | **300 / 456 / 509** |
| SSE + 2 s debounce | 167 | 4.1 | 160/160 | 302 / 450 / 478 |

**High write rate: one punch every second (30 punches, 600 deliveries)**

| Mode | Watcher requests | Per watcher per min | Delivered | Freshness ms p50 / p95 / max |
|---|---|---|---|---|
| poll every 5 s | 142 | 12.0 | 600/600 | 2639 / 4824 / 5046 |
| poll every 15 s | 60 | 4.1 | 600/600 | 7615 / 14301 / 15061 |
| SSE (pull on every hint) | 602 | 47.6 | 600/600 | 415 / 675 / 764 |
| **SSE + 2 s debounce** | **361** | **31.0** | 600/600 | **1073 / 2001 / 2502** |
| SSE, 50% of hints dropped, 10 s safety poll | 380 | 27.1 | 600/600 | 404 / 3703 / 8067 |

What this shows:

- At typical kiosk write rates (well under one punch per second per location), SSE cuts requests by 65%
  versus 5-second polling and makes data 5.6–24× fresher (median, versus 5 s and 15 s polling).
- Pulling on every hint is **not** free at high write rates: it cost more requests than 5-second polling.
  That finding added a **notification debounce** to the Kotlin and Swift coordinators (default 2 s, tested;
  deferred hints do not consume the retry budget). It cut requests by 40% at about 1 s median freshness.
- Lost notifications delay data but never lose it: all deliveries arrived when 50% of hints were dropped.

## Live client numbers

These are single samples, not percentiles.

- Kotlin client: another device's punch was visible 64 ms after the writer started syncing (no debounce),
  and 1,728 ms with the 2 s debounce.
- Swift client: 1,632 ms (debounce).

## Not measured

- AWS DynamoDB, Lambda, API Gateway, multiple API instances.
- Client battery and data usage.
- Load beyond 500 concurrent devices.
- p99 under sustained (hours-long) load.
- The sharded design (not built).
