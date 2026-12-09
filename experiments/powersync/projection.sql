CREATE TABLE IF NOT EXISTS punch_records (
  id text PRIMARY KEY,
  tenant_id text NOT NULL,
  location_id text NOT NULL,
  employee_id text NOT NULL,
  clock_in text NOT NULL,
  clock_out text,
  version bigint NOT NULL CHECK (version > 0)
);
CREATE TABLE IF NOT EXISTS punch_commands (
  id text PRIMARY KEY,
  tenant_id text NOT NULL,
  location_id text NOT NULL,
  device_id text NOT NULL,
  record_id text NOT NULL,
  employee_id text NOT NULL,
  action text NOT NULL,
  wall_time text NOT NULL,
  expected_version bigint NOT NULL,
  seq bigint NOT NULL,
  status text NOT NULL CHECK (status IN ('ACCEPTED','CONFLICT','REJECTED')),
  result_version bigint NOT NULL,
  reason text NOT NULL
);
CREATE INDEX IF NOT EXISTS punch_records_scope ON punch_records(tenant_id,location_id);
CREATE INDEX IF NOT EXISTS punch_commands_device ON punch_commands(tenant_id,location_id,device_id,seq);
CREATE PUBLICATION powersync FOR TABLE punch_records,punch_commands;
