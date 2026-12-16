# Final recommendation

> **Historical.** This recommendation assumed DynamoDB as the source of truth. The requirements have since changed (PostgreSQL authoritative, PowerSync replacing AppSync); see [postgres-powersync/recommendation.md](postgres-powersync/recommendation.md). Kept unchanged below for reference.

## Decision

**Build a custom synchronization layer (Option C) on DynamoDB. Do not adopt PowerSync for the punch clock. Keep
AppSync running only during an incremental migration that finishes before Amplify Gen 1 DataStore reaches end of
support (2027-05-01).**

This is a recommendation to **proceed with C and a production-readiness phase**. It does not say "C is production
ready". The remaining evidence gaps are listed below, and none of them is expected to change the choice between B and C.

## Why

1. **PowerSync cannot read DynamoDB.** [D] Using it means running PostgreSQL, a CDC projector, a PowerSync service and
   its bucket storage beside DynamoDB. All of that was built and works [V]. It replaces exactly one thing: a strongly
   consistent paged `Query` on the punch journal, which C already does [V].
2. **B needs C's work anyway.** The write API, idempotency, per-punch authorization, tokens and the outbox semantics are
   the same in both. PowerSync does not provide them for a non-Postgres source.
3. **B couples client acknowledgment to CDC health.** Without the paid custom write checkpoints, our connector must wait
   until the punch is visible in PostgreSQL [V]. A projection outage stalls uploads even though DynamoDB accepted them.
4. **B has a revocation gap** [V]: a revoked device can still read through PowerSync until its JWT expires.
5. **C passed every lifecycle and failure test in both native languages** [V]. That includes model-based fault injection
   with a negative control, OS process kill, lost responses, partial batches, token expiry and revocation, and a live
   backend.
6. **Staying on AppSync is not free.** The native offline layer (DataStore) reaches end of support in 2027 [D], so the
   offline client must be rebuilt in any case.

## When we would revisit

- The system of record for punches moves to PostgreSQL. B then loses the CDC, the gate and the revocation-gap
  mitigation work, and becomes the stronger choice.
- The product needs many synced tables with real-time fan-out beyond punches (schedules, tasks, messages). PowerSync's
  generic replication then has more to pay for.
- PowerSync adds a supported DynamoDB source.

## Evidence still missing (production-readiness phase)

| Gap | Why it matters | How to close |
|---|---|---|
| Real AWS latency and throughput | All numbers are DynamoDB Local | Deploy to a sandbox account; load test at 3× peak |
| Android on device | Keystore, WorkManager and Doze behaviour | Emulator + 2–3 physical kiosk models |
| iOS on device | Keychain and BGTask are not compiled yet | Xcode build + device run |
| Hot location partition | One feed partition per location | Load test the largest location; shard the feed if needed |
| IdP token exchange | Enrollment endpoint stands in for the IdP | Implement `/v1/auth/exchange` against the existing IdP |
| Real-time fan-out need | C is pull-based | Confirm with product whether seconds-level cross-device updates are required; if yes, add a poke channel |
| AppSync baseline | A was not measured here | Capture current offline failure and duplicate rates as the migration baseline |

## Effort (estimate, not measured)

- Backend hardening (IaC, metrics, IdP exchange, load test): 3–4 engineer-weeks.
- Kotlin module productionisation + device testing: 3 engineer-weeks.
- Swift module productionisation + device testing: 3 engineer-weeks.
- Migration phases 1–4 (shadow, reconcile, canary): runs over about one quarter alongside normal work.

Details: [technology-comparison.md](technology-comparison.md), [migration-strategy.md](migration-strategy.md),
[testing-report.md](testing-report.md).
