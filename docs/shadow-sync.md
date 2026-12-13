# Shadow synchronization

> **Simulated evidence.** There is no AppSync in this repository. The comparison uses a reference **model** of
> a DataStore-style path, described below. The results show that the comparator and the candidate write path
> behave as designed. They are **not** evidence about the real legacy system. In a migration, the same
> comparator reads a sanitized export of the legacy store instead of the model.

Code: [`poc/shadow/shadow_replay.py`](../poc/shadow/shadow_replay.py).

## Safety

- **The candidate writes only to an isolated table** named `shadow_<random>`. It is created for the run and
  dropped afterwards (`--keep` keeps it for inspection).
- The harness refuses any table name that does not start with `shadow_`, and refuses the configured
  authoritative table outright, so it cannot produce a duplicate authoritative write.
- The reference model is in memory and read-only with respect to any store.
- Data is synthetic: generated tenants, devices and employees.

```mermaid
flowchart LR
  G[Seeded event generator<br/>devices, offline windows,<br/>lost responses -> redeliveries] --> L[(Event log<br/>arrival order)]
  L --> R[ReferenceModel<br/>client-id conditional create,<br/>arrival-order last-writer-wins status]
  L --> C[Candidate: real Store.push<br/>on isolated shadow_* table]
  G -. ground truth .-> CMP
  R --> CMP[Comparator]
  C --> CMP
  CMP --> REP[Mismatch report JSON:<br/>missing, duplicates, ordering,<br/>final-state differences]
```

## What the generator does

- Each device records punches with true event times.
- A device goes offline for random windows (10 minutes to 2 hours), then uploads its FIFO queue.
- 20% of responses are lost, so the same operation is delivered again later.
- Arrival order across devices therefore differs from event order, as it does in the field.

## Results (three seeds, all runs on 2026-12-13)

Raw log: [`docs/test-evidence/phase2/shadow.log`](test-evidence/phase2/shadow.log).

| Seed | Punches / deliveries | Candidate results | Missing (ref / cand) | Duplicate effects (ref / cand) | Order inversions vs truth: arrival / candidate effective time | Final state wrong vs truth (ref / cand / cand flagged) | Ref vs cand final state |
|---|---|---|---|---|---|---|---|
| 7 | 480 / 579 | 480 APPLIED, 99 DUPLICATE | 0 / 0 | 0 / 0 | 2672 / 0 | 4 / 4 / 4 | 0 differences |
| 11 | 480 / 580 | 480 APPLIED, 100 DUPLICATE | 0 / 0 | 0 / 0 | 2635 / 0 | 6 / 6 / 6 | 0 differences |
| 23 | 480 / 571 | 480 APPLIED, 91 DUPLICATE | 0 / 0 | 0 / 0 | 2795 / 0 | 1 / 1 / 1 | 0 differences |

All three: 12 devices × 40 punches, 3 locations, 20% lost responses.

## How to read the results

- **No loss, no duplicates.** Every redelivery became `DUPLICATE`, with no second effect.
- **Ordering.** Arrival order is badly out of event order (thousands of pairwise inversions), in both systems.
  The candidate also keeps a corrected `effective_time`. Sorting by it restores the true order exactly
  (0 inversions; ties broken deterministically).
- **Final IN/OUT state.**
  - Both implementations derive status from arrival order, so both get the same few employees wrong.
  - The candidate **flags every one of them** `OUT_OF_ORDER`, so a supervisor review queue can catch them.
  - The reference model has no such signal.
- **Implementations agree** on final state, which is what a shadow phase checks before switching reads.

## Using it in a real migration (proposed)

1. Replace the generator with a reader for a sanitized export of the legacy store and the device mutation
   logs (ids, times, types; no names).
2. Run the candidate against a `shadow_*` table, or point the comparator at the new journal during the
   shadow-write phase ([migration-strategy.md](migration-strategy.md)).
3. Alert on any missing or duplicate item; review final-state differences with the flags.
