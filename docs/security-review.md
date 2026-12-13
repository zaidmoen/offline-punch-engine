# Security review (Phase II)

Scope: authentication, authorization and transport of the sync engine across the API, the SSE stream,
PowerSync (Option B) and the native clients.

Status values:

- **Tested**: an automated test enforces it.
- **Implemented**: present in the code, but no dedicated test.
- **Gap**: accepted or open risk, with a mitigation.
- **Proposed**: not built.

| Area | Control | Status | Evidence |
|---|---|---|---|
| JWT validation | RS256 only; `kid` must be known; `alg` checked before decode; `iss`, `aud`, `exp`, `iat`, `sub`, `sid` and tenant claims required; ids must match `^[A-Za-z0-9_-]{1,64}$` | Tested | `test_forged_and_tampered_tokens_rejected`, `test_validly_signed_token_for_wrong_location_is_rejected` |
| Refresh rotation | Hash-only storage; rotation on every use; 60 s grace; reuse revokes the session | Tested | `test_refresh_rotation_and_reuse_detection` |
| Session / device revocation | Checked on every request | Tested | `test_session_and_device_revocation` |
| Revocation on SSE | Device revoke closes the stream at once; session revoke and token expiry end it at the next heartbeat (≤ 15 s) | Tested | `test_sse_requires_a_header_token_and_ends_on_revocation` |
| Revocation on PowerSync | JWT only, so read access lasts until expiry (≤ 10 min) | **Gap** (Option B) | e2e `test_revocation_gap_between_api_and_powersync` |
| Tenant isolation | Tenant and location come from the verified token only; unknown request fields are refused (422); notifications are scoped per (tenant, location) | Tested | `test_tenant_isolation_on_read_and_write`, `test_cross_tenant_read_attempt_via_http`, `test_sse_notifies_scoped_subscribers_and_coalesces`, `test_notifications_are_scoped_to_tenant_and_location` |
| Location authorization | Device record's location must equal the token's; employee must be assigned to it; a personal device can only punch for its own employee | Tested | `test_sync.py` |
| Replay of a captured push | Same `op_id` + same body returns `DUPLICATE` (no effect); same `op_id` + different body returns `IDEMPOTENCY_KEY_REUSED` | Tested | `test_idempotency_key_reuse_with_different_payload_is_rejected` |
| Replay of a stolen access token | Bearer token works until expiry (10 min) | **Gap**, mitigated by TLS, short TTL and revocation. Sender-constrained tokens (DPoP or mTLS per device) are **proposed** | — |
| Request validation | Pydantic `extra=forbid`; strict types; per-op validation errors stay per-op | Tested | `test_wire_validation`, `test_http_push_pull_refresh_revoke` |
| Batch and body limits | ≤ 100 ops per push; body ≤ 512 KiB (413); chunked bodies refused (411) | Tested | `test_rate_limit_body_size_and_chunked_bodies` |
| Rate limiting | Per-device token buckets for push, pull and events (429 + `Retry-After`) | Tested; per process only. Edge limits (API Gateway / WAF) **proposed** | same test |
| Subscriber exhaustion | One stream per device; global cap (503) | Tested | `test_one_stream_per_device_and_bounded_fan_out` |
| Unauthorized subscriptions | No token, token in the URL, forged token: all 401 | Tested | SSE test |
| Token leakage | Tokens never in URLs (SSE included); Android `allowBackup=false` with a Keystore-wrapped token file in `noBackupFilesDir`; iOS Keychain `AfterFirstUnlockThisDeviceOnly`; `URLSession` ephemeral | Implemented (device storage not run on hardware) | `KeystoreTokenStore.kt`, `PlatformAdapters.swift` |
| Sensitive data in logs | JSON logs redact credential-like fields and JWT-shaped strings; employee ids are not logged by the sync path; metrics carry no identifiers | Tested | `test_logs_never_contain_credentials`; metrics label assertion; `grep eyJ` over 10,971 load-run log lines found nothing |
| Admin endpoints | Static admin key compared in constant time; diagnostics omit employee ids | Implemented. **Production must use SSO/IAM**, not a shared key | `api.py` |
| `/metrics` | Optional bearer token (`METRICS_TOKEN`) | Tested | `test_metrics_endpoint_can_require_a_token` |
| Local database at rest | SQLite outbox and punch cache are not encrypted by the app | **Gap**. Mitigations proposed: iOS file protection (`completeUntilFirstUserAuthentication`), Android full-disk encryption baseline, or SQLCipher if policy requires |
| Dependencies | Pinned versions | Automated vulnerability scanning (pip-audit, Dependabot, Gradle and Swift advisories) **proposed** |

## Local versus production credentials

| Item | Local POC | Production requirement |
|---|---|---|
| JWT signing keys | Generated at `setup` into a Docker volume; never committed | KMS / HSM-held keys, rotation through JWKS (`kid`) |
| Admin access | `local-admin-key-not-a-secret` | SSO with role-based access; audit log |
| Device enrollment | Single-use enrollment codes | Token exchange with the existing IdP (`/v1/auth/exchange`, proposed in Phase I) |
| Transport | HTTP on loopback | TLS everywhere; HSTS; no cleartext (`usesCleartextTraffic=false` already set on Android) |

No real credentials, company data, employee records or proprietary implementation details exist in this
repository. All tenants, employees and devices are synthetic.
