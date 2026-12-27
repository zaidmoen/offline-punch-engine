# ADR-003: Recoverable enrollment without reusable codes

**Status:** Accepted for Phase 1.1 (finding R4). Implemented, NOT run.
Code: [auth.py](../../../pg-powersync/backend/clockapi/auth.py) `enroll` / `_recover_enrollment`. Schema:
`enrollment_codes.request_id`.

## Context

Enrollment consumes a single-use code and creates a device and session in one transaction, then returns the tokens.
If that response is lost after commit:
- the device has no tokens;
- the code is spent;
- an orphan device and session remain;
- an admin had to issue a new code.

During a reassignment, the device also sat in ENROLLING.

## Decision

- The client generates `enrollment_request_id` (a UUID) and **persists it before the first attempt**.
  `DeviceReassignment` stores it in `device_scope.enroll_request_id` and passes it to every retry.
- The server stores it in the same `UPDATE` that consumes the code.
- A retry with the **same code and the same request id** recovers the identity. It gets the **same device id** and
  a **new refresh secret** (the lost secret is invalidated), and `"replayed": true` in the response.
- Recovery is allowed only when all of these hold:
  - within `ENROLL_REPLAY_SECONDS` (default 600) of the consumption;
  - the session has never been refreshed (`previous_hash IS NULL`);
  - the session is not revoked;
  - the device is active.
- Everything else still returns `enrollment_invalid`: no id, another id, an expired window, a used session, or a
  revoked device.
- Clients without the field behave exactly as before.

## Security properties

| Property | How |
|---|---|
| Single use | Only the request that consumed the code can ever redeem it again; compared in constant time. The code plus a guessed UUID gives nothing. |
| No reusable credential | The request id is useless without the code; the code is useless without the id; both expire with the window |
| No takeover of a working device | Refused once the session was refreshed, i.e. once the tokens evidently arrived |
| Revocation wins | A revoked device or session is never recovered |

## Concurrency

- Retries of one request serialize on the code row (`FOR UPDATE`). The first creates the identity; later ones each
  issue a new secret, so **the last committed response wins** and earlier refresh secrets stop working.
- Clients run one enrollment at a time:
  - Kotlin: `AuthClient` lock.
  - Swift: the reassignment `TransitionLock`. The Swift `AuthClient` actor itself can still interleave (audit M2).
- Different request ids racing for one code: exactly one succeeds.
- Tests: `test_enrollment_recovery.py`, Kotlin scenario 22.

## Orphaned sessions

Not automated. An orphan exists only when a device never retries within the window. Revoking "unclaimed" sessions
automatically would also lock out legitimate devices that enrolled and then went offline, because nothing records
first use. Operators can list candidates:

```sql
SELECT d.id, d.tenant_id, d.location_id, d.created_at FROM devices d JOIN device_sessions s ON s.device_id = d.id
WHERE s.previous_hash IS NULL AND NOT s.revoked AND d.created_at < now() - interval '1 day'
  AND NOT EXISTS (SELECT 1 FROM processed_ops p WHERE p.device_id = d.id);
```

They can then revoke via `POST /v1/admin/tenants/{t}/devices/{d}/revoke`. Recording a session's first use would
enable safe automation; that is deferred.
