# Sequence diagrams

All four flows are executed by the tests listed in [testing.md](testing.md).

## Authentication (device, JWT, PowerSync, expiry, refresh, revocation)

```mermaid
sequenceDiagram
  autonumber
  participant Admin as Admin / IdP (POC: enrollment code)
  participant App as Tablet app (AuthClient + ClockConnector)
  participant SDK as PowerSync SDK
  participant API as Clock API
  participant DB as PostgreSQL
  participant PS as PowerSync Service

  Admin->>API: POST /v1/admin/enrollment-codes {tenant, location}
  API->>DB: store SHA-256(code), expires_at
  Admin-->>App: code (POC stand-in for TeamHub login)
  App->>API: POST /v1/auth/enroll {code}
  API->>DB: consume code (single use), create device + session (hash of refresh secret)
  API-->>App: access JWT (RS256, kid, aud=clock-poc, tenant_id, location_id, sid, exp) + refresh token
  App->>App: store tokens (Android Keystore / iOS Keychain; JVM demo: file)
  SDK->>App: fetchCredentials()
  App-->>SDK: {endpoint, token}
  SDK->>PS: POST /sync/stream (Authorization: Token JWT)
  PS->>API: GET /.well-known/jwks.json (cached)
  PS->>PS: verify signature, aud, exp; streams use auth.parameter('tenant_id'/'location_id')
  PS-->>SDK: checkpoint + rows of this tenant/location only
  Note over App,API: access token < 60 s from exp, or a 401 from API or PowerSync
  App->>API: POST /v1/auth/refresh {refresh}
  API->>DB: lock session, rotate hash (previous kept for a 60 s lost-response grace)
  API-->>App: new access JWT + new refresh token
  SDK->>App: fetchCredentials() (SDK reconnects with the new token)
  Note over Admin,DB: revocation
  Admin->>API: POST /v1/admin/tenants/{t}/devices/{d}/revoke
  App->>API: upload / refresh
  API-->>App: 401 device_revoked (checked on every request)
  Note over SDK,PS: PowerSync only sees the JWT: the open stream keeps READ access<br/>until exp (≤ ACCESS_TOKEN_TTL), then fetchCredentials fails and sync stops
```

## Download: PostgreSQL → device

```mermaid
sequenceDiagram
  autonumber
  participant W as Writer (Clock API / Offline Clock Sync adapter / admin)
  participant DB as PostgreSQL
  participant PS as PowerSync Service
  participant ST as PowerSync storage
  participant SDK as PowerSync SDK (tablet)
  participant UI as UI

  W->>DB: COMMIT (punches, actual_clocks, clock_conflicts, employees, forecast_clocks, locations)
  DB-->>PS: WAL via logical replication slot (publication powersync)
  PS->>PS: evaluate Sync Streams → bucket per (stream, tenant_id, location_id)
  PS->>ST: append ops to bucket, new checkpoint
  alt first connection (initial sync)
    SDK->>PS: /sync/stream {buckets: []}
    PS-->>SDK: all ops of the device's buckets + checkpoint_complete (checksums)
  else reconnect after being offline
    SDK->>PS: /sync/stream {buckets: [{name, after: last op_id}]}
    PS-->>SDK: only ops after those positions
  end
  SDK->>SDK: apply to SQLite in one transaction per checkpoint (unless local writes are pending, see upload)
  SDK-->>UI: watched queries re-run
```

## Upload: offline punch → PostgreSQL

```mermaid
sequenceDiagram
  autonumber
  participant UI as UI
  participant SDK as PowerSync SDK
  participant C as ClockConnector (our code)
  participant API as Clock API
  participant DB as PostgreSQL
  participant PS as PowerSync Service

  UI->>SDK: INSERT punch (id=punch_id, op_id, device_seq) — one local transaction
  SDK->>SDK: trigger appends to ps_crud (survives restart / process kill)
  Note over SDK: offline: nothing else happens; the UI already shows the optimistic row
  SDK->>C: uploadData() when connected and ps_crud is non-empty
  C->>SDK: getCrudBatch(50)
  C->>API: POST /v1/clock/upload {ops:[...]} + Bearer JWT
  loop each op, in order
    API->>DB: BEGIN; INSERT processed_ops ON CONFLICT DO NOTHING
    alt op_id already committed (retry / lost response)
      API-->>API: replay stored result as DUPLICATE
    else new
      API->>DB: authorize employee in (tenant, location) from JWT; advisory lock(employee)
      API->>DB: punch + actual clock + conflict + outbox rows; store result; COMMIT
    end
  end
  alt response received
    API-->>C: results [ACCEPTED | DUPLICATE | REJECTED | RETRY | NOT_ATTEMPTED]
    C->>SDK: REJECTED → local-only rejected_uploads
    C->>SDK: batch.complete() (only if no RETRY / NOT_ATTEMPTED)
  else network error / 503 / response lost after commit
    C-->>SDK: throw → batch stays queued → SDK calls uploadData() again later → DUPLICATE
  end
  SDK->>PS: request write checkpoint
  PS-->>SDK: stream reaches that checkpoint (includes the committed rows)
  SDK->>SDK: server rows replace optimistic rows; rejected rows are removed
```

## Conflict resolution

```mermaid
sequenceDiagram
  autonumber
  participant A as Tablet A (offline)
  participant B as Tablet B (online)
  participant API as Clock API
  participant DB as PostgreSQL
  participant PS as PowerSync
  participant SNS as SNS actual-clock-conflict-notification
  participant M as Manager / LPM tooling

  B->>API: CLOCK_OUT e1 at 10:00:30
  API->>DB: lock(e1); close OPEN clock (clock_out 10:00:30); outbox APP-SYNC; COMMIT
  A->>API: (reconnects) CLOCK_OUT e1 at 10:00:00
  API->>DB: lock(e1); clock_out within 120 s window → keep earliest (10:00:00)
  API->>DB: conflict AUTO_RESOLVED + outbox CONFLICT + APP-SYNC; COMMIT
  DB-->>PS: replicate
  PS-->>A: clock (clock_out 10:00:00) + conflict row
  PS-->>B: same rows → both tablets converge
  API-->>SNS: outbox relay publishes ACTUAL-CLOCK-CONFLICT-001 (dedup_key attribute)
  Note over A,API: a contradiction (e.g. clock-out with no clock-in) becomes NEEDS_USER_ACTION
  M->>API: POST /v1/admin/tenants/{t}/conflicts/{id}/resolve {value}
  API->>DB: lock conflict + employee; set value; CHECK clock_out ≥ clock_in; RESOLVED; outbox; COMMIT
  DB-->>PS: replicate
  PS-->>A: resolved clock + conflict
  PS-->>B: resolved clock + conflict
```
