# Authentication flow

Implementation: [`poc/backend/punchclock/auth.py`](../poc/backend/punchclock/auth.py). Tests:
[`test_auth.py`](../poc/backend/tests/test_auth.py), [`test_api.py`](../poc/backend/tests/test_api.py),
[`e2e/test_stack_e2e.py`](../poc/e2e/test_stack_e2e.py). All keys and secrets are generated locally and never committed.

## Identities

| Identity | Where it comes from | Used for |
|---|---|---|
| Tenant (`tenant_id`) | Enrollment record → JWT claim | Isolation boundary for all data |
| Organization (`org_id`) | Location's directory record → JWT claim | Organizational unit that owns locations |
| Location (`location_id`) | Enrollment record → JWT claim, re-checked against the device record | Feed and Sync Stream scope |
| Device (`sub`) | Created at enrollment | Sequence, revocation, PowerSync `user_id` |
| Session (`sid`) | Refresh-token family | Revocation and theft detection |
| Employee | Per punch (kiosk); a JWT claim on personal devices | Authorization of each punch |

## Tokens

- **Access token**: RS256 JWT with a `kid` header. Lifetime is 10 minutes by default (`ACCESS_TOKEN_TTL_SECONDS`).
  Claims: `iss aud sub sid iat nbf exp jti tenant_id org_id location_id device_kind [employee_id]`. The same token is
  accepted by the write API and by the PowerSync service: one audience, and a JWKS published at `/.well-known/jwks.json`.
  PowerSync requires `kid`, `sub`, `aud`, `iat` and `exp`, with a lifetime of 24 hours or less (60 minutes recommended)
  ([docs](https://docs.powersync.com/installation/authentication-setup/custom)).
- **Refresh token**: an opaque `<sid>.<secret>`; only its SHA-256 hash is stored in DynamoDB. It rotates on every use.
- **Key rotation**: every key in the key directory is published in the JWKS, and the newest one signs. Tokens signed by
  the old key stay valid (`test_key_rotation_keeps_old_tokens_valid`).

## Lifecycle

```mermaid
sequenceDiagram
  autonumber
  participant Admin as Supervisor / IdP
  participant D as Device
  participant API as Punch API
  participant DB as DynamoDB
  participant PS as PowerSync
  Admin->>API: POST /v1/admin/enrollment-codes {tenant, location, kind}
  API->>DB: put ENROLL#sha256(code) (single use, expires)
  Admin-->>D: code (QR / typed)
  D->>API: POST /v1/auth/enroll {code}
  API->>DB: Tx: mark code used + create DEVICE + SESSION
  API-->>D: access JWT (10 min) + refresh token
  D->>D: store in Keystore (Android) / Keychain (iOS)
  D->>API: push/pull with Bearer JWT
  API->>API: verify RS256 sig, kid, iss, aud, exp(+30s leeway)
  API->>DB: session not revoked? device active & same location?
  D->>PS: /sync/stream with same JWT
  PS->>API: GET /.well-known/jwks.json (cached)
  Note over D: 60 s before expiry, or after 401 token_expired
  D->>API: POST /v1/auth/refresh {refresh}
  API->>DB: conditional rotate (current_hash = presented AND not revoked)
  API-->>D: new access + new refresh
```

## Failure behaviour (tested)

| Situation | API result | Client behaviour |
|---|---|---|
| Expired access token | 401 `token_expired` | Refresh once, then retry (Kotlin/Swift `withAuthRetry`) |
| Forged signature, `alg=none`, tampered payload, wrong audience | 401 `token_invalid` | Re-auth required |
| Valid signature but the location or tenant claim disagrees with the device record | 401 `device_revoked` / `session_revoked` | Re-auth required |
| Session revoked by an admin | 401 `session_revoked`; refresh fails `refresh_invalid` | Sync stops (`ReauthRequired`); **punching continues and the outbox is kept** |
| Device revoked | 401 `device_revoked`; the push transaction also fails its device condition | Same as above |
| Refresh response lost | Old refresh token accepted again within a 60 s grace window | Transparent |
| Old refresh token replayed after the grace window | Whole session revoked (`refresh_reused`) | Re-enrollment needed; theft is contained |
| Enrollment code reused or expired | 401 `enrollment_invalid` | |

## Offline sessions

Punching never requires a valid token. Tokens are needed only for uploads. A device can stay offline for days. On
reconnect it refreshes; the refresh token is valid for 30 days by default. If the session was revoked while the device
was offline, the queued punches **stay in the outbox** and are visible to the supervisor. Re-enrollment produces a new
device and a new sequence; the old device's pending punches can then be exported for review. The POC does not automate
moving that queue to the new device (see remaining blockers).

## Authorization of each punch

Every op is checked against server-side records, not client claims:

- The employee exists in **this tenant** and is active. Otherwise `EMPLOYEE_NOT_FOUND`, which does not reveal that the
  employee exists in another tenant.
- The employee is assigned to the device's location. Otherwise `EMPLOYEE_NOT_AT_LOCATION`.
- On a personal device, the employee must equal the token's `employee_id`. Otherwise `EMPLOYEE_MISMATCH`.
- The device is active and `seq` is above `last_seq`. This is checked inside the same transaction as the write.
- The request envelope rejects unknown fields, so a smuggled `tenant_id` returns 422 (`test_http_push_pull_refresh_revoke`).

## PowerSync-specific findings (measured)

- PowerSync accepts the API's JWT through `client_auth.jwks_uri` and **rejects forged and expired tokens** (e2e).
- Sync Streams use only `auth.parameter('tenant_id' | 'location_id' | 'employee_id' | 'device_kind')`. Client-supplied
  `parameters` cannot widen scope (`test_powersync_tenant_and_scope_isolation`).
- **Revocation gap:** PowerSync validates only the JWT. A revoked device keeps **read** access through PowerSync until its
  access token expires. The write API refuses it immediately (`test_revocation_gap_between_api_and_powersync`). PowerSync
  documents no per-token revocation. Mitigation: short TTLs (5–10 min), plus key rotation in an emergency.

## Integrating the existing identity provider

The enrollment endpoint stands in for the company IdP. Two low-change options:

1. **Token exchange (recommended).** The app signs in with the existing IdP as it does today. It calls
   `POST /v1/auth/exchange` with the IdP token (not built in the POC). The API validates the token against the IdP's
   JWKS, maps the user to tenant, org, location and employee from the existing directory, and issues the short-lived
   punch JWT described above. The IdP is unchanged, and the punch service owns the claims its authorization needs.
   PowerSync recommends this pattern for providers whose tokens lack the needed claims.
2. **Direct IdP JWT.** If the IdP can already add `tenant_id` and `location_id` claims and publish a JWKS, both the API
   (by configuring the issuer, audience and JWKS URL) and PowerSync (`client_auth.jwks_uri`) can accept its tokens
   directly. Revocation still depends on the API-side session check.

Kiosks are shared devices, so their token identifies the **device**. Individual employees are authorized per punch.
The POC does not implement employee PINs or badges; that stays with the existing TeamHub mechanism.
