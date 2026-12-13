-- Separate database for PowerSync bucket storage (self-hosted, Postgres storage backend).
CREATE DATABASE powersync_storage;
CREATE ROLE powersync_storage_user LOGIN PASSWORD 'powersync-storage-local-only';
ALTER DATABASE powersync_storage OWNER TO powersync_storage_user;
