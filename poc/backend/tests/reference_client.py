"""Reference implementation of the client sync algorithm used by the Kotlin and Swift engines.

Kept deliberately small so the model-based test can drive it through thousands of fault schedules.
Schema and state transitions are identical to poc/android/.../SyncEngine.kt and poc/ios/.../SyncEngine.swift.
"""
from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timezone

SCHEMA = """
CREATE TABLE IF NOT EXISTS outbox(
  seq INTEGER PRIMARY KEY, op_id TEXT NOT NULL UNIQUE, punch_id TEXT NOT NULL UNIQUE, body TEXT NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('PENDING','ACKED','REJECTED')), rev INTEGER, error TEXT,
  attempts INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS punches(
  punch_id TEXT PRIMARY KEY, rev INTEGER NOT NULL UNIQUE, employee_id TEXT NOT NULL, punch_type TEXT NOT NULL,
  device_time TEXT NOT NULL, effective_time TEXT NOT NULL, flags TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""


class TransportError(Exception):
    pass


class ReferenceClient:
    def __init__(self, path: str):
        self.path = path
        self.db = self._open()

    def _open(self):
        db = sqlite3.connect(self.path, isolation_level=None)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.executescript(SCHEMA)
        return db

    def restart(self):
        """Simulates process death: drop the connection without any shutdown hook."""
        self.db.close()
        self.db = self._open()

    def _meta(self, key, default):
        row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def _set(self, key, value):
        self.db.execute("INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (key, json.dumps(value)))

    # -- T1: record a punch (one local transaction) ---------------------------------------------
    def punch(self, employee: str, punch_type: str, now: datetime | None = None) -> str:
        self.db.execute("BEGIN IMMEDIATE")
        try:
            seq = self._meta("next_seq", 1)
            punch_id, op_id = str(uuid.uuid4()), str(uuid.uuid4())
            body = {"op_id": op_id, "seq": seq, "type": "PUNCH",
                    "payload": {"punch_id": punch_id, "employee_id": employee, "punch_type": punch_type,
                                "device_time": (now or datetime.now(timezone.utc)).isoformat(),
                                "clock_offset_ms": self._meta("clock_offset_ms", None)}}
            self.db.execute("INSERT INTO outbox(seq,op_id,punch_id,body,state,created_at) VALUES(?,?,?,?, 'PENDING',?)",
                            (seq, op_id, punch_id, json.dumps(body), datetime.now(timezone.utc).isoformat()))
            self._set("next_seq", seq + 1)
            self.db.execute("COMMIT")
            return punch_id
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    # -- T2/T3: push FIFO batch, apply acknowledgments atomically -------------------------------
    def push_once(self, transport, batch_size=20) -> bool:
        rows = self.db.execute("SELECT body FROM outbox WHERE state='PENDING' ORDER BY seq LIMIT ?",
                               (batch_size,)).fetchall()
        if not rows:
            return False
        ops = [json.loads(r[0]) for r in rows]
        status, body = transport("POST", "/v1/sync/push", {"ops": ops})  # may raise TransportError
        if status != 200:
            raise TransportError(f"push http {status}")
        results = {r["op_id"]: r for r in body["results"]}
        self.db.execute("BEGIN IMMEDIATE")
        try:
            for op in ops:
                r = results.get(op["op_id"])
                if not r:
                    continue
                if r["status"] in ("APPLIED", "DUPLICATE"):
                    self.db.execute("UPDATE outbox SET state='ACKED', rev=? WHERE op_id=? AND state='PENDING'",
                                    (r["rev"], op["op_id"]))
                elif r["status"] == "REJECTED":  # quarantined, kept for operator review, never deleted
                    self.db.execute("UPDATE outbox SET state='REJECTED', error=? WHERE op_id=?", (r["code"], op["op_id"]))
                else:  # RETRY / NOT_ATTEMPTED: stays pending in FIFO position
                    self.db.execute("UPDATE outbox SET attempts=attempts+1 WHERE op_id=?", (op["op_id"],))
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        return True

    # -- T4: pull authoritative changes; acked ops leave the outbox once their rev is local -------
    def pull_once(self, transport) -> bool:
        cursor = self._meta("cursor", 0)
        status, body = transport("GET", f"/v1/sync/pull?cursor={cursor}&limit=50", None)
        if status != 200:
            raise TransportError(f"pull http {status}")
        self.db.execute("BEGIN IMMEDIATE")
        try:
            for c in body["changes"]:
                self.db.execute("INSERT OR IGNORE INTO punches VALUES(?,?,?,?,?,?,?)",
                                (c["punch_id"], c["rev"], c["employee_id"], c["punch_type"], c["device_time"],
                                 c["effective_time"], json.dumps(c["flags"])))
            if body["cursor"] < cursor:
                raise TransportError("server cursor regressed")
            self._set("cursor", body["cursor"])
            self.db.execute("DELETE FROM outbox WHERE state='ACKED' AND rev <= ?", (body["cursor"],))
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        return body["has_more"]

    def sync(self, transport, max_rounds=50):
        for _ in range(max_rounds):
            self.push_once(transport)
            while self.pull_once(transport):
                pass
            if not self.pending() and not self.acked():
                return
        raise TransportError("sync did not converge")

    def acked(self):
        return [r[0] for r in self.db.execute("SELECT punch_id FROM outbox WHERE state='ACKED'")]

    def pending(self):
        return [r[0] for r in self.db.execute("SELECT punch_id FROM outbox WHERE state='PENDING' ORDER BY seq")]

    def visible_punches(self):
        """What the UI shows: authoritative rows plus pending/acked local rows not yet pulled."""
        server = {r[0] for r in self.db.execute("SELECT punch_id FROM punches")}
        local = {r[0] for r in self.db.execute("SELECT punch_id FROM outbox WHERE state IN ('PENDING','ACKED')")}
        return server | local
