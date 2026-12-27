-- Logical replication for the self-hosted PowerSync service (local, synthetic credentials).
-- Requires the server to run with wal_level=logical (see compose.yaml).

-- Only synced tables are published. Auth, idempotency and outbox tables never reach PowerSync.
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'powersync') THEN
    CREATE PUBLICATION powersync FOR TABLE locations, employees, forecast_clocks, actual_clocks, punches, clock_conflicts;
  END IF;
  -- Least-privilege role: replication + SELECT on published tables only. No write grants.
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'powersync_role') THEN
    CREATE ROLE powersync_role WITH REPLICATION LOGIN PASSWORD 'powersync-local-only';
  END IF;
END $$;
GRANT SELECT ON locations, employees, forecast_clocks, actual_clocks, punches, clock_conflicts TO powersync_role;

-- Separate database for PowerSync's own bucket storage (Postgres storage backend).
CREATE ROLE powersync_storage_user LOGIN PASSWORD 'powersync-storage-local-only';
CREATE DATABASE powersync_storage OWNER powersync_storage_user;

-- Disposable database for backend integration tests (schema applied by the test fixtures).
CREATE DATABASE clock_test;
