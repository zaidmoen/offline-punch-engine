# ADR-003: Recoverable enrollment without reusable codes

**Status:** Accepted for Phase 1.1 (finding R4); eligibility revised in Phase 1.2 (R11) and extended to initial
enrollment (R13); journal durability and original-code binding added in Phase 1.3 (R16, R17). Implemented, NOT run.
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
  - **(Phase 1.2) the session has never been used** (`first_used_at IS NULL`);
  - the session is not revoked;
  - the device is active.
- Everything else still returns `enrollment_invalid`: no id, another id, an expired window, a used session, or a
  revoked device.

## Eligibility model (Phase 1.2, R11)

`previous_hash IS NULL` proves only "never refreshed". A device that received its tokens and uploads with the access
token, but has not refreshed yet (access TTL and the replay window are both 600 s by default), would otherwise have
its refresh secret replaced by a retry, and be locked out at its next refresh.

| State | How it is observed | Effect on recovery |
|---|---|---|
| Enrollment committed | `enrollment_codes.used_at`, `device_id`, `request_id` | precondition |
| Enrollment completed on the device | not directly observable: only through use | — |
| Access token used | first verified API request sets `device_sessions.first_used_at` (one conditional UPDATE per session lifetime) | refused |
| Refresh token rotated | `refresh()` sets `first_used_at` (if unset) and `previous_hash` | refused |
| Device or session revoked | `devices.status`, `device_sessions.revoked` | refused |
| Concurrent recoveries | code row `FOR UPDATE`, then session row `FOR UPDATE OF s` | serialized; last committed secret wins |

**Known gap.** Use that only reaches PowerSync is invisible to the API, because PowerSync validates the JWT itself.
A device that downloads but never uploads or refreshes within the window could still be recovered underneath. Only
the holder of both the code and the request id can trigger that, and normally only the enrolling device has both.

A request racing the recovery is decided by row order. If `verify()` commits `first_used_at` first, recovery is
refused. If the recovery commits first, the device holding the old secret is by definition the one that lost its
response.

## Initial enrollment (Phase 1.2, R13)

`AuthClient` takes an optional `EnrollmentJournal` (Kotlin `FileEnrollmentJournal`, Swift `FileEnrollmentJournal`).
`enroll()` reuses the journaled request id, or journals a new one **before** sending. It clears the id only after the
tokens are stored. A lost response, a timeout, an app kill or a reboot therefore recovers the same identity.

The journal stores **only** the request id, never the enrollment code: the user re-enters the code. Reassignment
passes its own id persisted in `device_scope`. Without a journal the id is random per call, which matches the earlier
behaviour and is documented. Scenario: Kotlin 28.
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

## Journal durability and original-code binding (Phase 1.3, R16, R17)

| Journal condition | Behaviour |
|---|---|
| missing | no attempt pending; a new id is journaled before sending |
| corrupted (not JSON, no id, malformed fingerprint) | `CORRUPTED` / `.corrupted`: enrollment refused before sending. Operator decides via `abandonPendingEnrollment()`. |
| unreadable | `UNREADABLE` / `.unreadable`: refused before sending |
| durable write fails | `WRITE_FAILED` / `.writeFailed`: refused before sending (Kotlin: temp file, fsync, atomic move; Swift: `.atomic` write) |
| cleanup fails after success | tokens stay stored; reported in `lastJournalCleanupError`. A leftover id is harmless: it is redeemable only with the already spent code. |

**R17.** The entry also holds `code_fingerprint = SHA-256("requestId:code")`. A pending attempt presented with a
different code is refused before sending (`EnrollmentCodeMismatch` / `.codeMismatch`), because sending it would consume
the new code and orphan the first identity. The code itself is never written.

The fingerprint does not reveal the code: the code is a single-use secret with roughly 144 bits of entropy, and the
request id salts the hash. Entries without a fingerprint (written before R17) are accepted.

The demo `Device.enroll()` keeps the code in memory for retries. After a restart with an attempt pending it requires
the original code. Tests: Kotlin `EnrollmentJournalTest`, scenarios 28 and 29; Swift `EnrollmentJournalTests`.
