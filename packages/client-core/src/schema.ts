export const schema = `
CREATE TABLE IF NOT EXISTS installation(id INTEGER PRIMARY KEY CHECK(id=1), installation_id TEXT NOT NULL, token TEXT NOT NULL, location_id TEXT NOT NULL, location_tz TEXT NOT NULL,next_seq INTEGER NOT NULL DEFAULT 1);
CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY,event_id TEXT NOT NULL UNIQUE,employee_id TEXT NOT NULL,type TEXT NOT NULL CHECK(type IN ('CLOCK_IN','CLOCK_OUT')),wall_time TEXT NOT NULL,created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS active_batch(id INTEGER PRIMARY KEY CHECK(id=1),request_id TEXT NOT NULL,created_at TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS active_batch_member(seq INTEGER PRIMARY KEY REFERENCES outbox(seq));
CREATE TABLE IF NOT EXISTS snapshot_record(record_id TEXT PRIMARY KEY,employee_id TEXT NOT NULL,clock_in TEXT,clock_out TEXT,status TEXT NOT NULL,flags TEXT NOT NULL,version INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS snapshot_meta(id INTEGER PRIMARY KEY CHECK(id=1),business_date TEXT NOT NULL,window_start TEXT NOT NULL,window_end TEXT NOT NULL,generated_at TEXT NOT NULL,installed_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sync_state(id INTEGER PRIMARY KEY CHECK(id=1),status TEXT NOT NULL CHECK(status IN ('OK','BLOCKED')),blocked_code TEXT,blocked_event_id TEXT,last_error TEXT,last_success_at TEXT);
INSERT OR IGNORE INTO sync_state(id,status) VALUES(1,'OK');
`;
export const pragmas="PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;";
