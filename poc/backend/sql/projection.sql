-- PostgreSQL read projection of the DynamoDB punch journal (Option B only).
-- This database is NOT authoritative: every row is derived from a DynamoDB journal item and can be
-- dropped and rebuilt with `python -m punchclock.cli backfill`. No client or API writes business
-- data here; only the CDC projector does.
CREATE TABLE IF NOT EXISTS punches (
  id              text PRIMARY KEY,          -- punch_id; PowerSync requires an `id` column
  tenant_id       text   NOT NULL,
  org_id          text   NOT NULL,
  location_id     text   NOT NULL,
  rev             bigint NOT NULL CHECK (rev > 0),
  op_id           text   NOT NULL,
  employee_id     text   NOT NULL,
  device_id       text   NOT NULL,
  punch_type      text   NOT NULL,
  device_time     text   NOT NULL,           -- raw device observation, never rewritten
  effective_time  text   NOT NULL,
  server_time     text   NOT NULL,
  flags           text   NOT NULL DEFAULT '[]',
  schema_version  int    NOT NULL,
  projected_at    timestamptz NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, location_id, rev)
);

-- Highest revision R such that revisions 1..R are all projected, per location feed.
CREATE TABLE IF NOT EXISTS projection_watermarks (
  tenant_id      text   NOT NULL,
  location_id    text   NOT NULL,
  contiguous_rev bigint NOT NULL DEFAULT 0,
  max_rev        bigint NOT NULL DEFAULT 0,
  updated_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, location_id)
);

-- Stream position, written in the same transaction as the projected rows (local runner).
CREATE TABLE IF NOT EXISTS cdc_checkpoints (
  stream_arn      text NOT NULL,
  shard_id        text NOT NULL,
  sequence_number text,
  closed          boolean NOT NULL DEFAULT false,
  updated_at      timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (stream_arn, shard_id)
);

CREATE TABLE IF NOT EXISTS cdc_progress (
  shard_id               text PRIMARY KEY,
  last_sequence_number   text,
  last_approx_created_at timestamptz,
  last_applied_at        timestamptz,
  records_applied        bigint NOT NULL DEFAULT 0
);

-- Poison events: deterministic failures are parked (not silently dropped) and surfaced by
-- /v1/admin/projection/status; the source item stays in DynamoDB and can be re-projected.
CREATE TABLE IF NOT EXISTS cdc_dead_letters (
  shard_id        text NOT NULL,
  sequence_number text NOT NULL,
  payload         jsonb NOT NULL,
  error           text NOT NULL,
  status          text NOT NULL DEFAULT 'PARKED' CHECK (status IN ('PARKED','RESOLVED')),
  first_seen      timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (shard_id, sequence_number)
);

DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'powersync') THEN
    CREATE PUBLICATION powersync FOR TABLE punches;
  END IF;
  -- Least-privilege replication role for a local PowerSync service. Synthetic password.
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'powersync_role') THEN
    CREATE ROLE powersync_role WITH REPLICATION BYPASSRLS LOGIN PASSWORD 'powersync-local-only';
  END IF;
END $$;
GRANT SELECT ON punches TO powersync_role;
