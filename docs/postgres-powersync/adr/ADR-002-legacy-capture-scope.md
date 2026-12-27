# ADR-002: Legacy operations without capture scope are quarantined by default

**Status:** Accepted for Phase 1.1 (independent review finding R5). Implemented, NOT run.
**Supersedes:** decision D7 in [punch-preservation.md](../punch-preservation.md).

## Context

Protocol-2 clients stamp each punch with its capture scope. Ops queued by protocol-1 clients, or sent by a client
downgraded to protocol 1, carry none.

Phase 1 applied such ops when `devices.scope_changed_at IS NULL` (`stable_device`). That column is only maintained
since the Phase 1 trigger. For a device created earlier, NULL proves nothing: its record may have been moved by
admin SQL before the trigger existed. And a v1 device re-enrolled without clearing may carry ops recorded under a
previous identity and scope.

## Decision

1. Default `LEGACY_CAPTURE_POLICY=quarantine`. Every legacy op becomes a `CAPTURE_SCOPE_UNKNOWN` review: preserved,
   no attendance effect.
2. `stable_device` remains an explicit, time-boxed rollout opt-in. It applies a legacy op only if **all** of these
   hold:
   - `devices.scope_history_complete` is true (the device was created under scope tracking);
   - `scope_changed_at IS NULL`;
   - the op does not claim to predate the device identity.
3. Any unknown policy value fails closed (quarantine).
4. Protocol-2 ops are unaffected: their stamped capture decides.

## Migration

```sql
ALTER TABLE devices ADD COLUMN IF NOT EXISTS scope_history_complete boolean NOT NULL DEFAULT false;  -- existing rows: unknown
ALTER TABLE devices ALTER COLUMN scope_history_complete SET DEFAULT true;                           -- new rows: tracked from birth
```

- Idempotent. Re-running never downgrades devices created later.
- Devices enrolled between the Phase 1 deploy and this migration are also marked incomplete. That is conservative.
- Rollback: the column can stay. Code that does not know it ignores it, so no data needs deleting.

## Consequences

| | Effect |
|---|---|
| Integrity | No wrong-location booking from legacy ops under the default |
| Rollout cost | Every punch from a not-yet-upgraded client goes to review until that client is upgraded (v1 devices × punches/day × rollout days) |
| Operations | Review backlog is visible and preserved; bulk resolution per device is a later-phase feature |
| Re-enrollment with pending legacy ops | Quarantined (default). Under the opt-in, the restrictive `created_at` check catches ops that predate the identity, unless the device clock runs fast (residual risk, documented). |
| Tests | `test_13a`–`13h`, `test_downgraded_client_*`, e2e `test_legacy_op_is_quarantined_by_the_stack_default`, Kotlin scenario 15 |

## Alternatives rejected

- **Keep `stable_device` as the default:** relies on a NULL that cannot be proven for old devices.
- **Back-fill `scope_changed_at`:** historical moves are unknowable.
- **Infer the location from the uploading token:** this is exactly the misattribution C2 removed.
