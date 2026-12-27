-- Offline punch clock: PostgreSQL is the AUTHORITATIVE store (replaces the AppSync DynamoDB table).
-- Synthetic local POC. Naming: tenant_id ~ existing group_id, location_id ~ existing brand_id (assumption,
-- see docs/postgres-powersync/assumptions.md).
--
-- Tables marked [synced] are in the `powersync` publication and streamed to devices by PowerSync.
-- Tables marked [server-only] never leave the backend.

-- ------------------------------------------------------------------ directory (written by adapters / seed)
CREATE TABLE IF NOT EXISTS locations (                       -- [synced] brand + offline settings (CORE_084 / OFFLINE-CLOCK-SYNC-001)
  id                 text NOT NULL,                          -- = location_id (brand_id); unique only within a tenant
  tenant_id          text NOT NULL,                          -- group_id
  name               text NOT NULL,
  offline_enabled    boolean NOT NULL DEFAULT false,
  offline_start_date date,
  updated_at         timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, id)                                -- two companies may both have location "1"
);
-- Upgrade databases created before location ids were tenant-scoped (old PK was id alone).
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'locations_pkey'
             AND conrelid = 'locations'::regclass AND array_length(conkey, 1) = 1) THEN
    ALTER TABLE locations DROP CONSTRAINT locations_pkey;
    ALTER TABLE locations ADD PRIMARY KEY (tenant_id, id);  -- old UNIQUE(tenant_id, id) stays: FKs depend on it
  END IF;
END $$;

CREATE TABLE IF NOT EXISTS employees (                       -- [synced] one row per employee per location
  id            text PRIMARY KEY,                            -- tenant:location:employee
  tenant_id     text NOT NULL,
  location_id   text NOT NULL,
  employee_id   text NOT NULL,
  user_id       text,
  display_name  text NOT NULL,
  position      text,
  status        text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'inactive')),
  updated_at    timestamptz NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, location_id, employee_id),
  FOREIGN KEY (tenant_id, location_id) REFERENCES locations (tenant_id, id)
);

CREATE TABLE IF NOT EXISTS forecast_clocks (                 -- [synced] scheduled shifts (Lpm Employee Clock Forecast)
  id               text PRIMARY KEY,                         -- tenant:location:shift
  tenant_id        text NOT NULL,
  location_id      text NOT NULL,
  employee_id      text NOT NULL,
  shift_id         text NOT NULL,
  position         text,
  scheduled_start  timestamptz NOT NULL,
  scheduled_end    timestamptz NOT NULL CHECK (scheduled_end > scheduled_start),
  source_version   bigint NOT NULL DEFAULT 0,                -- upstream version: stale messages are ignored
  updated_at       timestamptz NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, location_id, shift_id),
  FOREIGN KEY (tenant_id, location_id, employee_id) REFERENCES employees (tenant_id, location_id, employee_id)
);

-- ------------------------------------------------------------------ clock data (written ONLY by the backend API)
CREATE TABLE IF NOT EXISTS actual_clocks (                   -- [synced] authoritative clock record per shift
  id                text PRIMARY KEY,
  tenant_id         text NOT NULL,
  location_id       text NOT NULL,
  employee_id       text NOT NULL,
  shift_id          text,                                    -- matched forecast shift, if any
  position          text,
  clock_in          timestamptz,
  clock_out         timestamptz,
  clock_in_source   text,                                    -- TEAM_HUB | ADMIN | LPM
  clock_out_source  text,
  breaks            jsonb NOT NULL DEFAULT '[]',
  status            text NOT NULL CHECK (status IN ('OPEN', 'CLOSED', 'NEEDS_REVIEW')),
  version           integer NOT NULL DEFAULT 1,
  source_version    bigint NOT NULL DEFAULT 0,               -- upstream (LPM) version for inbound edits
  updated_at        timestamptz NOT NULL DEFAULT now(),
  CHECK (clock_out IS NULL OR clock_in IS NULL OR clock_out >= clock_in),
  FOREIGN KEY (tenant_id, location_id, employee_id) REFERENCES employees (tenant_id, location_id, employee_id)
);
-- Concurrency guarantee in the database itself: at most one OPEN clock per employee per location.
CREATE UNIQUE INDEX IF NOT EXISTS one_open_clock_per_employee
  ON actual_clocks (tenant_id, location_id, employee_id) WHERE status = 'OPEN';
CREATE INDEX IF NOT EXISTS actual_clocks_by_employee ON actual_clocks (tenant_id, location_id, employee_id, clock_in);

CREATE TABLE IF NOT EXISTS punches (                         -- [synced] immutable punch observations
  id              text PRIMARY KEY,                          -- punch_id (client UUID): duplicate guard
  tenant_id       text NOT NULL,
  location_id     text NOT NULL,
  employee_id     text NOT NULL,
  device_id       text NOT NULL,
  op_id           text NOT NULL,
  device_seq      bigint NOT NULL,
  punch_type      text NOT NULL CHECK (punch_type IN ('CLOCK_IN', 'CLOCK_OUT', 'BREAK_START', 'BREAK_END')),
  device_time     timestamptz NOT NULL,                      -- raw device observation, never rewritten
  effective_time  timestamptz NOT NULL,
  received_at     timestamptz NOT NULL DEFAULT now(),
  actual_clock_id text REFERENCES actual_clocks (id),
  outcome         text NOT NULL CHECK (outcome IN ('APPLIED', 'SUPERSEDED', 'NEEDS_REVIEW')),
  flags           jsonb NOT NULL DEFAULT '[]',
  UNIQUE (tenant_id, op_id),
  FOREIGN KEY (tenant_id, location_id, employee_id) REFERENCES employees (tenant_id, location_id, employee_id)
);

CREATE TABLE IF NOT EXISTS clock_conflicts (                 -- [synced] ACTUAL-CLOCK-CONFLICT-001 records
  id               text PRIMARY KEY,
  tenant_id        text NOT NULL,
  location_id      text NOT NULL,
  employee_id      text NOT NULL,
  actual_clock_id  text NOT NULL REFERENCES actual_clocks (id),
  punch_id         text REFERENCES punches (id),
  attribute        text NOT NULL,                            -- e.g. actual_clock.clock_in
  candidates       jsonb NOT NULL,                           -- [{source, value, punch_id}] (diagram: "values")
  resolution       text NOT NULL CHECK (resolution IN ('AUTO_RESOLVED', 'NEEDS_USER_ACTION', 'RESOLVED')),
  resolved_value   timestamptz,
  reason           text NOT NULL,
  created_at       timestamptz NOT NULL DEFAULT now(),
  resolved_at      timestamptz
);

-- ------------------------------------------------------------------ server-only
CREATE TABLE IF NOT EXISTS processed_ops (                   -- [server-only] idempotency ledger
  tenant_id     text NOT NULL,
  op_id         text NOT NULL,
  device_id     text NOT NULL,
  request_hash  text NOT NULL,
  result        jsonb,
  created_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, op_id)
);

CREATE TABLE IF NOT EXISTS outbox (                          -- [server-only] transactional outbox -> SNS
  id            bigserial PRIMARY KEY,
  topic         text NOT NULL,                             -- logical topic name, mapped to an SNS ARN by config
  message_code  text NOT NULL,                             -- ACTUAL-CLOCK-APP-SYNC-LAMBDA-001 | ACTUAL-CLOCK-CONFLICT-001
  dedup_key     text NOT NULL UNIQUE,                      -- consumers can de-duplicate at-least-once delivery
  payload       jsonb NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  attempts      integer NOT NULL DEFAULT 0,
  last_error    text,
  published_at  timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS inbound_messages (                -- [server-only] de-dup for SQS at-least-once
  message_id    text PRIMARY KEY,
  code          text NOT NULL,
  received_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS devices (                         -- [server-only]
  id           text PRIMARY KEY,
  tenant_id    text NOT NULL,
  location_id  text NOT NULL,
  label        text NOT NULL,
  status       text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'revoked')),
  created_at   timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (tenant_id, location_id) REFERENCES locations (tenant_id, id)
);

CREATE TABLE IF NOT EXISTS enrollment_codes (                -- [server-only] POC stand-in for IdP login
  code_hash    text PRIMARY KEY,
  tenant_id    text NOT NULL,
  location_id  text NOT NULL,
  expires_at   timestamptz NOT NULL,
  used_at      timestamptz,
  device_id    text
);

CREATE TABLE IF NOT EXISTS device_sessions (                 -- [server-only] rotating refresh-token family
  id             text PRIMARY KEY,
  device_id      text NOT NULL REFERENCES devices (id),
  tenant_id      text NOT NULL,
  current_hash   text NOT NULL,
  previous_hash  text,
  rotated_at     timestamptz NOT NULL DEFAULT now(),
  expires_at     timestamptz NOT NULL,
  revoked        boolean NOT NULL DEFAULT false,
  revoked_reason text
);

-- ------------------------------------------------------------------ Phase 1 (C1/C2): additive and idempotent
-- Re-applied on every start by `clockapi.cli seed` (apply_schema), so existing databases upgrade in place.
-- Nothing below drops, rewrites or deletes existing data.

-- C2: the authoritative record of a device's scope history. Any change of tenant_id/location_id stamps
-- scope_changed_at, whoever performs the UPDATE (API, admin SQL, future adapter). Used to decide whether a legacy
-- op (no capture metadata) can still be attributed to the device's current scope.
ALTER TABLE devices ADD COLUMN IF NOT EXISTS scope_changed_at timestamptz;

CREATE OR REPLACE FUNCTION devices_track_scope_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.tenant_id IS DISTINCT FROM OLD.tenant_id OR NEW.location_id IS DISTINCT FROM OLD.location_id THEN
    NEW.scope_changed_at := now();
  END IF;
  RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER devices_scope_change BEFORE UPDATE ON devices
  FOR EACH ROW EXECUTE FUNCTION devices_track_scope_change();

-- C1: validly formed, authenticated punch ops that must NOT change attendance. [server-only]
-- Not in the `powersync` publication and not granted to powersync_role (02-powersync.sql lists tables explicitly),
-- so review records never reach devices. Written in the same transaction as processed_ops.
CREATE TABLE IF NOT EXISTS punch_review_queue (
  id                   text PRIMARY KEY,
  tenant_id            text NOT NULL,                        -- authenticated tenant (JWT + devices row)
  device_id            text NOT NULL REFERENCES devices (id),-- authenticated device
  upload_location_id   text NOT NULL,                        -- authenticated location at upload time
  capture_tenant_id    text,                                 -- client-reported capture scope; NULL = legacy op
  capture_location_id  text,                                 --   (data only: never used to authorize)
  capture_device_id    text,
  op_id                text NOT NULL,
  punch_id             text NOT NULL,                        -- not unique here: PUNCH_ID_REUSED records repeat it
  employee_ref         text NOT NULL,                        -- as submitted; may match no employee
  punch_type           text NOT NULL,
  device_seq           bigint NOT NULL,
  device_time          timestamptz NOT NULL,                 -- raw device observation, never rewritten
  received_at          timestamptz NOT NULL,                 -- server receipt time
  reason               text NOT NULL CHECK (reason IN ('EMPLOYEE_INACTIVE', 'EMPLOYEE_NOT_FOUND', 'SCOPE_MISMATCH',
                                                       'CAPTURE_SCOPE_UNKNOWN', 'PUNCH_ID_REUSED')),
  review_status        text NOT NULL DEFAULT 'NEEDS_REVIEW' CHECK (review_status IN ('NEEDS_REVIEW', 'RESOLVED', 'DISMISSED')),
  payload              jsonb NOT NULL,                       -- the validated op exactly as hashed; no credentials
  resolved_at          timestamptz,
  resolution_note      text,
  UNIQUE (tenant_id, op_id),                                 -- one record per op, retries never add a second
  -- Another tenant's capture data is never stored under this tenant (those ops are rejected, see clocks.py).
  CHECK (capture_tenant_id IS NULL OR capture_tenant_id = tenant_id),
  FOREIGN KEY (tenant_id, upload_location_id) REFERENCES locations (tenant_id, id)
);
CREATE INDEX IF NOT EXISTS punch_review_queue_open
  ON punch_review_queue (tenant_id, received_at) WHERE review_status = 'NEEDS_REVIEW';

-- ------------------------------------------------------------------ Phase 1.1 (R5): additive and idempotent
-- scope_changed_at is only maintained since the devices_scope_change trigger exists. For a device created before
-- that, NULL does NOT prove it never moved. ADD COLUMN gives every existing row FALSE ("history unknown"); the
-- default then switches to TRUE for rows inserted afterwards, whose whole life the trigger covers. Re-running is a
-- no-op (the column exists, the default is already TRUE), so devices created later are never downgraded.
ALTER TABLE devices ADD COLUMN IF NOT EXISTS scope_history_complete boolean NOT NULL DEFAULT false;
ALTER TABLE devices ALTER COLUMN scope_history_complete SET DEFAULT true;

-- ------------------------------------------------------------------ Phase 1.1 (R4): recoverable enrollment
-- The client-generated id of the request that consumed the code. Lets the SAME request recover a response lost
-- after commit (same device identity, fresh secret) without making the code reusable by any other request.
ALTER TABLE enrollment_codes ADD COLUMN IF NOT EXISTS request_id text;

-- ------------------------------------------------------------------ Phase 1.2 (R11): session first use
-- Set once, the first time the session's credentials are presented to the API (access token) or rotated (refresh).
-- previous_hash IS NULL only proves "never refreshed"; this records "never used", which is what enrollment
-- recovery must require before it replaces a session's refresh secret.
ALTER TABLE device_sessions ADD COLUMN IF NOT EXISTS first_used_at timestamptz;
