# Upload protocol and acknowledgement contract

Phase 1.1 (R2, R7). Server: [api.py](../../pg-powersync/backend/clockapi/api.py). Clients:
[Acknowledgement.kt](../../pg-powersync/clients/kotlin/src/main/kotlin/clock/client/Acknowledgement.kt),
[Acknowledgement.swift](../../pg-powersync/clients/swift/Sources/ClockClient/Acknowledgement.swift).
**Status: implemented, NOT compiled, NOT run.**

## Negotiation

| | Value |
|---|---|
| Request header | `X-Clock-Protocol: N`. Absent or malformed means 1. |
| Server maximum | 2 (`UPLOAD_PROTOCOL`) |
| Response `protocol` | `min(N, 2)`: the version **this** response's results follow |
| Response `server_protocol` | server maximum |
| Protocol 1 rendering | `QUARANTINED` is shown as `REJECTED` + `stored_for_review: true` (old clients retry unknown statuses forever) |

A protocol-2 client **requires** `"protocol": 2`, as a JSON number. A missing value (a backend older than capture
support), any other number, a string or a boolean means the backend is incompatible.

## Acknowledgement rules (protocol 2)

The client validates the **whole** response before any local side effect. One violation keeps the **entire** batch
queued.

| Check | Rule |
|---|---|
| Structure | JSON object with a `results` array |
| Count | `len(results) == len(ops sent)`. Partial or extra results are refused. |
| Identity | `results[i].op_id == ops[i].op_id` (case-insensitive); no op_id twice |
| `ACCEPTED`, `DUPLICATE` | `punch_id` present and equal to the sent punch id |
| `QUARANTINED` | `punch_id` equal; `stored_for_review` is the JSON boolean `true` (not `1`, not `"true"`); `review_id` non-empty; `code` non-empty |
| `REJECTED` | `code` non-empty; `stored_for_review` absent or `false` (protocol 2 renders every server-preserved outcome as `QUARANTINED`); `punch_id`, if present, equal (it is absent for `INVALID_OP`) |
| `RETRY`, `NOT_ATTEMPTED` | valid but not an acknowledgement: keep the batch, no side effects |
| Anything else | `UNEXPECTED_STATUS`: keep the batch |

After successful validation:
1. `QUARANTINED` writes a local receipt (`server_preserved = 1`, `review_id`).
2. `REJECTED` writes a local record (`server_preserved = 0`: possibly the only copy).
3. Unsupported local mutations are recorded.
4. The batch is completed.

Local records use the deterministic id `crud-<clientId>`.

## Incompatibility state

Validation failures are persisted in the local-only table `upload_health`, row `id = 'current'`:

| `state` | Meaning | `RequiredAction` |
|---|---|---|
| `OK` (or no row) | last acknowledgement valid | — |
| `INCOMPATIBLE_BACKEND` | missing or other protocol | `RESTORE_COMPATIBLE_BACKEND` |
| `MALFORMED_ACKNOWLEDGEMENT` | structure, count, identity or field violations | `INVESTIGATE_BACKEND_RESPONSES` |

- Punch recording is never blocked by this state; punches keep queuing.
- The SDK keeps retrying `uploadData` every 5 s (SDK default, unchanged; audit M10). The first fully valid response
  resets the state to `OK`, so recovery is automatic.

## Downgrade behavior

| Situation | Result |
|---|---|
| Server rolled back below protocol 2 | Responses lack `protocol`, so every batch stays queued and `INCOMPATIBLE_BACKEND` is shown. Nothing is dequeued or rejected locally. Uploads resume once a protocol-2 server answers. |
| Client rolled back to protocol 1 | The queue keeps each op's JSON, capture fields included. A protocol-1 client sends the same `op_id` without `capture`. **Already committed:** different hash, so `IDEMPOTENCY_KEY_REUSED`; the server effect is unchanged and the local label is misleading. **Never uploaded:** `CAPTURE_SCOPE_UNKNOWN` review under the default policy; preserved, not applied. Tests: `test_downgraded_client_*`. Whether PowerSync keeps local-only tables dropped from an older schema is unverified. |

Recommendation: once protocol 2 ships, it is a client floor.
