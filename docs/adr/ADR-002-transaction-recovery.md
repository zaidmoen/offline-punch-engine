# ADR-002 — Atomic authorization and conservative transaction recovery

**Status:** Implemented in the production-hardening branch; validation pending.  
**Scope:** DynamoDB-authoritative custom write path (Option C); also protects Option B's shared write endpoint.

## Context

A transaction cancellation reason is aligned with a transaction action, but its presence does not establish that
the action's business condition failed. Transaction conflict and capacity errors can affect the idempotency record,
punch guard or device update. Treating every non-empty reason as a conditional failure can permanently quarantine
a valid offline punch or attempt to replay an absent ledger entry. A network timeout also leaves the transaction
outcome uncertain: the server may have committed before the response vanished.

The previous authorization flow checked the device/session at request admission and employee assignment before
constructing the transaction. Those records can change while the request is in flight.

## Decision

Keep the existing immutable journal, idempotency ledger and FIFO batch protocol. Add two safeguards:

1. **Recover from authoritative evidence.** A known transient cancellation, capacity fault or ambiguous transport
   failure prompts a strongly consistent read of the operation ledger. If the operation was committed, replay the
   original result; if not, retry within a bounded attempt budget. For conditional cancellations, inspect current
   device/session/employee scope, punch guard and device sequence. Reject only a confirmed business conflict.
   Non-retryable infrastructure/validation faults surface as errors, not business rejections.
2. **Enforce authorization at commit.** The device sequence update also asserts the authenticated org, location,
   device kind and personal employee (when present); two additional transactional condition checks assert employee
   assignment/status and session ownership/revocation. All checks and journal writes succeed or fail together.

```mermaid
flowchart TD
    A[Write transaction] -->|Committed| B[APPLIED]
    A -->|Failed or outcome uncertain| C[Strongly consistent operation lookup]
    C -->|Ledger exists| D[Replay stored result]
    C -->|No ledger| E{Conditional cancellation?}
    E -->|Yes| F[Verify authoritative guards and current scope]
    F -->|Confirmed business conflict| G[REJECTED or authorization error]
    F -->|No definitive conflict| H[Bounded retry]
    E -->|Retryable or ambiguous| H
    H -->|Budget exhausted| I[RETRY; FIFO tail NOT_ATTEMPTED]
    H -->|Attempts remain| A
```

## Invariants

- No transient database failure writes a permanent rejection solely because of the cancellation index.
- An ambiguous response never implies a successful acknowledgment without a stored result.
- A transaction cannot commit a new punch using a stale employee assignment, mismatched device scope or revoked
  session; authorization failures do not advance sequence or location revision.
- On exhaustion, the head stays pending and a later operation in the same batch does not overtake it.
- Existing wire statuses, schema, idempotency key and revision cursor are unchanged.

## Trade-offs

- Two transactional condition checks add read/capacity overhead and can increase contention. Measure on AWS,
  especially for shared hot employee records and large location feeds.
- Recovery reads are strongly consistent. Conditional failures require additional reads to distinguish durable
  conflicts from contention; transient failures need only the ledger lookup.
- The retry budget bounds the number of attempts, not wall-clock latency; SDK timeouts/retries also contribute.
  Initial reads and unexpected infrastructure exceptions can still fail the HTTP request and require client retry.
- The API's read path and PowerSync's expiry-bounded revocation gap are unchanged. This is a write-path change,
  not a claim of system-wide instantaneous revocation.

## Validation plan (not yet run)

The regression cases are in [test_sync.py](../../poc/backend/tests/test_sync.py). They target cancellation codes at
multiple transaction actions; retry exhaustion and replay of the identical batch; top-level capacity faults;
response loss before and after commit; employee reassignment, device reassignment and session revocation in the
authorization/commit race window; and validation errors that must not become permanent punch rejections.

Run the existing backend/integration suite in the local stack, then exercise throttling, timeouts and sustained
concurrency on a dedicated AWS sandbox before promoting this branch. No company code, accounts or employee
records are needed.
