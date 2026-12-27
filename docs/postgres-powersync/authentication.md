# Authentication

Implementation: [auth.py](../../pg-powersync/backend/clockapi/auth.py) (server),
[BackendApi.kt](../../pg-powersync/clients/kotlin/src/main/kotlin/clock/client/BackendApi.kt) (`AuthClient`, device).
Sequence: [sequences.md](sequences.md#authentication-device-jwt-powersync-expiry-refresh-revocation).

## What the POC implements (and verifies)

| Topic | Implementation | Verified by |
|---|---|---|
| Device authentication | Single-use, expiring enrollment code (only its SHA-256 is stored) → device record + session | `test_auth.py::test_enrollment_code_is_single_use_and_location_must_exist` |
| JWT issuance | RS256 (3072-bit key, `kid`), `iss`, `aud=clock-poc`, `sub=device`, `sid`, `tenant_id`, `location_id`, `exp` | all API tests |
| JWT validation (API) | Signature by `kid`, `alg` pinned, `aud`, `iss`, `exp` (30 s leeway), id format, **plus** a session and device status check on every request | `test_auth.py::test_forged_and_tampered_tokens`, e2e `test_forged_expired_and_wrong_audience...` |
| PowerSync authentication | `client_auth.jwks_uri` → our JWKS, `audience: [clock-poc]`. The same token serves API and PowerSync. | e2e: forged → 401, expired → 401 (`PSYNC_S2103`), wrong `aud` → 401 (`PSYNC_S2105`) |
| Access token expiry | `ACCESS_TOKEN_TTL_SECONDS` (default 600; 60 for the expiry test) | Kotlin scenario 8 with TTL 60 s: download and upload kept working past expiry |
| Token refresh | Opaque `<sid>.<secret>`, rotated on every use; a 60 s grace window covers a lost refresh response; replaying a rotated token after the window revokes the session | `test_auth.py::test_refresh_rotates_and_detects_reuse` (this test caught and fixed a grace-path bug) |
| Revoked device | API: immediate 401 `device_revoked` on upload and refresh. The punch stays in the device queue (not lost, not applied). | Kotlin scenario 10, e2e `test_revoked_device...`, `test_auth.py` |
| Tenant isolation | Scope comes only from signed claims. The upload body rejects `tenant_id`, and ops reject extra fields. Employees are looked up by (tenant, location from token). Sync Streams use `auth.parameter()` only, so client `parameters` are ignored. | Kotlin scenarios 1, 5, 9; e2e `test_stream_scope...`, `test_cross_tenant_writes_are_refused`; `test_clocks.py::test_cross_tenant_employee...` |

### Known gap: revocation vs PowerSync (verified)

PowerSync validates only the JWT, so a revoked device keeps **read** access to its own location's stream until its
access token expires. Writes stop immediately. The window is bounded by `ACCESS_TOKEN_TTL_SECONDS`. Choose the TTL with
this in mind: 5–10 minutes is a reasonable trade-off against refresh traffic. If a hard stop is required, rotate the
device's signing key or put revocation-aware validation in front of PowerSync; both are out of scope here.

## POC vs production identity provider

| | POC (this repository) | Proposed production |
|---|---|---|
| How a tablet proves who it is | Admin-issued enrollment code | The existing TeamHub login (diagram: "login, refresh token, access token") |
| Token exchange | Enrollment → clock tokens | IdP access token → `POST /v1/auth/exchange` → clock tokens. This replaces today's "exchange for app sync access token (TTL 30 min)". |
| Signing keys | Generated on first start into `pg-powersync/.local/keys` (git-ignored, local only) | KMS or HSM-held key, published via JWKS; rotation by adding a key to the JWKS before signing with it (already supported by `KeyRing`) |
| Refresh token lifetime | 30 days | Policy decision. The diagram's "refresh token expired <<< 15 years" suggests effectively non-expiring kiosk sessions today; rotation and reuse detection make long lifetimes safer, but they need a decision. |
| Location change | Re-enroll at the new location | Exchange for a token with the new `location_id`, clear the local database, reconnect. Same as today's "clear local storage + subscribe new brand". |
| PowerSync `block_local_jwks` | `false` (docker network) | `true` (default). The JWKS is served from a public HTTPS URL. |
| Algorithms | RS256 (supported by PowerSync and PyJWT) | Keep RS256, or ES256 if the IdP prefers it. PowerSync accepts any key it can fetch from the JWKS. |
| Admin and internal endpoints | `X-Admin-Key` header | IAM-authenticated internal callers (diagram: "Authorization: IAM Based, source: SYSTEM") |

Nothing in the device, the PowerSync config or the write path changes when the enrollment step is swapped for the IdP
exchange. Only the endpoint that mints the first token pair changes.
