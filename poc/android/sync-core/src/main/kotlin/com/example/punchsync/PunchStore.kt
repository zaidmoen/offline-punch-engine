package com.example.punchsync

import org.json.JSONArray
import org.json.JSONObject
import java.time.Duration
import java.time.Instant
import java.util.UUID

/** Minimal SQL abstraction: framework SQLite on Android (AndroidSqlDriver), sqlite-jdbc in JVM tests. */
interface SqlDriver : AutoCloseable {
    /** Runs [block] in one IMMEDIATE/exclusive transaction; rolls back on any exception. */
    fun <T> transaction(block: (Tx) -> T): T
}

interface Tx {
    fun execute(sql: String, vararg args: Any?)
    fun query(sql: String, vararg args: Any?): List<Map<String, Any?>>
}

data class LocalPunch(
    val punchId: String,
    val employeeId: String,
    val punchType: String,
    val deviceTime: String,
    val effectiveTime: String?,
    val rev: Long?,
    val flags: List<String>,
    /** SYNCED = authoritative row from the server; PENDING/ACKED = local overlay; REJECTED = quarantined. */
    val status: String,
)

/**
 * SQLite adapter for [OutboxRepository] and [LocalReplica], plus the UI read model.
 * Invariants:
 *  - A punch is written to the outbox and the device sequence advanced in ONE transaction (T1).
 *  - An outbox row leaves only after its server revision is in `punches` (T4); a trigger enforces it.
 *  - REJECTED rows are kept for operator review; nothing is silently discarded.
 *  - Op states follow [OpState.LEGAL]; a trigger enforces it.
 */
class PunchStore(
    private val db: SqlDriver,
    private val now: () -> Instant = Instant::now,
    private val stuckAfterAttempts: Int = 10,
) : OutboxRepository, LocalReplica {
    private val listeners = mutableListOf<() -> Unit>()

    init {
        db.transaction { tx -> migrate(tx) }
        recoverInterruptedUploads()
    }

    fun addListener(listener: () -> Unit) = synchronized(listeners) { listeners += listener }
    internal fun notifyChanged() = synchronized(listeners) { listeners.toList() }.forEach { it() }

    fun recordPunch(employeeId: String, punchType: String): String {
        require(punchType == "CLOCK_IN" || punchType == "CLOCK_OUT")
        require(Regex("^[A-Za-z0-9_-]{1,64}$").matches(employeeId))
        val punchId = UUID.randomUUID().toString()
        db.transaction { tx ->
            val seq = meta(tx, "next_seq")?.toLong() ?: 1L
            val payload = JSONObject()
                .put("punch_id", punchId).put("employee_id", employeeId).put("punch_type", punchType)
                .put("device_time", now().toString())
            meta(tx, "clock_offset_ms")?.let { payload.put("clock_offset_ms", it.toLong()) }
            val body = JSONObject().put("op_id", UUID.randomUUID().toString()).put("seq", seq)
                .put("type", "PUNCH").put("payload", payload)
            tx.execute(
                "INSERT INTO outbox(seq, op_id, punch_id, body, state, created_at) VALUES(?,?,?,?,'PENDING',?)",
                seq, body.getString("op_id"), punchId, body.toString(), now().toString(),
            )
            setMeta(tx, "next_seq", (seq + 1).toString())
        }
        notifyChanged()
        return punchId
    }

    /** Read-only peek at the next uploadable ops (diagnostics and tests). */
    fun pendingBatch(limit: Int): List<JSONObject> = db.transaction { tx ->
        tx.query("SELECT body FROM outbox WHERE state IN ${OpState.sqlIn(UPLOADABLE)} ORDER BY seq LIMIT ?", limit)
            .map { JSONObject(it["body"] as String) }
    }

    override fun claimBatch(limit: Int): List<OutboxEntry> = db.transaction { tx ->
        // Another upload holds older ops: claiming newer ones would let them overtake (FIFO).
        if (tx.query("SELECT 1 AS x FROM outbox WHERE state='UPLOADING' LIMIT 1").isNotEmpty()) return@transaction emptyList()
        val rows = tx.query(
            "SELECT op_id, seq, body, created_at, attempts FROM outbox WHERE state IN ${OpState.sqlIn(UPLOADABLE)} ORDER BY seq LIMIT ?",
            limit,
        )
        rows.forEach { tx.execute("UPDATE outbox SET state='UPLOADING' WHERE op_id=?", it["op_id"]) }
        rows.map {
            OutboxEntry(it["op_id"] as String, (it["seq"] as Number).toLong(), JSONObject(it["body"] as String),
                Instant.parse(it["created_at"] as String), (it["attempts"] as Number).toInt())
        }
    }

    /** T3: record per-op results atomically, using only legal transitions. */
    override fun applyResults(results: List<OpResult>) {
        db.transaction { tx ->
            for (r in results) when (r.status) {
                "APPLIED", "DUPLICATE" -> tx.execute(
                    "UPDATE outbox SET state='ACKED', rev=?, error=NULL WHERE op_id=? AND state IN ${OpState.sqlIn(OpState.sourcesOf(OpState.ACKED))}",
                    r.rev, r.opId)
                "REJECTED" -> tx.execute(
                    "UPDATE outbox SET state='REJECTED', error=? WHERE op_id=? AND state IN ${OpState.sqlIn(OpState.sourcesOf(OpState.REJECTED))}",
                    r.code ?: "REJECTED", r.opId)
                else -> tx.execute(
                    "UPDATE outbox SET state='RETRY_SCHEDULED', attempts=attempts+1, error=? WHERE op_id=? AND state='UPLOADING'",
                    r.code ?: r.status, r.opId)
            }
        }
        notifyChanged()
    }

    override fun releaseClaimed(reason: String): Int = db.transaction { tx ->
        val n = tx.query("SELECT COUNT(*) AS n FROM outbox WHERE state='UPLOADING'").first()["n"] as Number
        tx.execute("UPDATE outbox SET state='RETRY_SCHEDULED', attempts=attempts+1, error=? WHERE state='UPLOADING'", reason)
        n.toInt()
    }

    /** After a crash mid-upload, UPLOADING rows go back to PENDING: re-sending the same op_id is safe. */
    fun recoverInterruptedUploads(): Int = db.transaction { tx ->
        val n = (tx.query("SELECT COUNT(*) AS n FROM outbox WHERE state='UPLOADING'").first()["n"] as Number).toInt()
        if (n > 0) tx.execute("UPDATE outbox SET state='PENDING' WHERE state='UPLOADING'")
        n
    }

    /** T4: install authoritative changes, advance cursor, drop acknowledged ops now visible locally. */
    override fun applyPull(changes: List<JSONObject>, cursor: Long, serverOffsetMs: Long?): Int {
        val reconciled = db.transaction { tx ->
            val current = meta(tx, "cursor")?.toLong() ?: 0L
            check(cursor >= current) { "server cursor regressed" }
            for (c in changes) tx.execute(
                "INSERT OR IGNORE INTO punches(punch_id, rev, employee_id, punch_type, device_time, effective_time, flags) VALUES(?,?,?,?,?,?,?)",
                c.getString("punch_id"), c.getLong("rev"), c.getString("employee_id"), c.getString("punch_type"),
                c.getString("device_time"), c.getString("effective_time"), c.getJSONArray("flags").toString(),
            )
            setMeta(tx, "cursor", cursor.toString())
            serverOffsetMs?.let { setMeta(tx, "clock_offset_ms", it.toString()) }
            val done = tx.query(
                "SELECT COUNT(*) AS n FROM outbox WHERE state='ACKED' AND rev <= ? AND rev IN (SELECT rev FROM punches)", cursor,
            ).first()["n"] as Number
            tx.execute("DELETE FROM outbox WHERE state='ACKED' AND rev <= ? AND rev IN (SELECT rev FROM punches)", cursor)
            done.toInt()
        }
        notifyChanged()
        return reconciled
    }

    override fun cursor(): Long = db.transaction { meta(it, "cursor")?.toLong() ?: 0L }
    fun clockOffsetMs(): Long? = db.transaction { meta(it, "clock_offset_ms")?.toLong() }

    fun counts(): Map<OutboxState, Int> =
        diagnostics().byState.entries.groupBy({ it.key.coarse }, { it.value }).let { grouped ->
            OutboxState.entries.associateWith { grouped[it]?.sum() ?: 0 }
        }

    override fun diagnostics(): OutboxDiagnostics = db.transaction { tx ->
        val rows = tx.query("SELECT state, COUNT(*) AS n, MAX(attempts) AS a, SUM(attempts >= ?) AS s FROM outbox GROUP BY state",
            stuckAfterAttempts)
        val byState = OpState.entries.associateWith { s -> rows.firstOrNull { it["state"] == s.name }?.let { (it["n"] as Number).toInt() } ?: 0 }
        val oldest = tx.query("SELECT MIN(created_at) AS c FROM outbox WHERE state IN ${OpState.sqlIn(UPLOADABLE + OpState.UPLOADING)}")
            .first()["c"] as String?
        OutboxDiagnostics(
            byState = byState,
            oldestUnacknowledgedAgeMs = oldest?.let { Duration.between(Instant.parse(it), now()).toMillis() },
            maxAttempts = rows.maxOfOrNull { (it["a"] as Number?)?.toInt() ?: 0 } ?: 0,
            stuck = rows.filter { it["state"] != "REJECTED" }.sumOf { (it["s"] as Number?)?.toInt() ?: 0 },
            cursor = meta(tx, "cursor")?.toLong() ?: 0L,
        )
    }

    /** UI read model: authoritative rows merged with local overlay (pending/acked/rejected). */
    fun punches(employeeId: String? = null): List<LocalPunch> = db.transaction { tx ->
        val synced = tx.query("SELECT * FROM punches ORDER BY rev").map {
            LocalPunch(it["punch_id"] as String, it["employee_id"] as String, it["punch_type"] as String,
                it["device_time"] as String, it["effective_time"] as String, (it["rev"] as Number).toLong(),
                JSONArray(it["flags"] as String).let { a -> List(a.length()) { i -> a.getString(i) } }, "SYNCED")
        }
        val syncedIds = synced.map { it.punchId }.toSet()
        val overlay = tx.query("SELECT body, state, rev FROM outbox ORDER BY seq").mapNotNull {
            val p = JSONObject(it["body"] as String).getJSONObject("payload")
            if (p.getString("punch_id") in syncedIds) null else LocalPunch(
                p.getString("punch_id"), p.getString("employee_id"), p.getString("punch_type"),
                p.getString("device_time"), null, (it["rev"] as Number?)?.toLong(), emptyList(),
                OpState.valueOf(it["state"] as String).coarse.name)
        }
        (synced + overlay).filter { employeeId == null || it.employeeId == employeeId }
    }

    private fun meta(tx: Tx, key: String): String? =
        tx.query("SELECT value FROM meta WHERE key=?", key).firstOrNull()?.get("value") as String?

    private fun setMeta(tx: Tx, key: String, value: String) =
        tx.execute("INSERT INTO meta(key, value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", key, value)

    companion object {
        const val SCHEMA_VERSION = 2
        private val UPLOADABLE = listOf(OpState.PENDING, OpState.RETRY_SCHEDULED)

        private val OUTBOX_V2 = """CREATE TABLE outbox(seq INTEGER PRIMARY KEY, op_id TEXT NOT NULL UNIQUE,
               punch_id TEXT NOT NULL UNIQUE, body TEXT NOT NULL,
               state TEXT NOT NULL CHECK(state IN ${OpState.sqlIn(OpState.entries)}), rev INTEGER, error TEXT,
               attempts INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL)"""

        private val BASE = listOf(
            """CREATE TABLE IF NOT EXISTS punches(punch_id TEXT PRIMARY KEY, rev INTEGER NOT NULL UNIQUE,
               employee_id TEXT NOT NULL, punch_type TEXT NOT NULL, device_time TEXT NOT NULL,
               effective_time TEXT NOT NULL, flags TEXT NOT NULL)""",
            "CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
        )

        /**
         * v0 -> v2: fresh install. v1 (Phase I schema, 3-state CHECK) -> v2: rebuild the outbox table
         * with the 5-state CHECK, keeping every row. Runs inside the init transaction.
         */
        internal fun migrate(tx: Tx) {
            val version = (tx.query("PRAGMA user_version").first().values.first() as Number).toInt()
            if (version >= SCHEMA_VERSION) return
            BASE.forEach { tx.execute(it) }
            val hasOutbox = tx.query("SELECT name FROM sqlite_master WHERE type='table' AND name='outbox'").isNotEmpty()
            if (hasOutbox) {
                tx.execute("ALTER TABLE outbox RENAME TO outbox_v1")
                tx.execute(OUTBOX_V2)
                tx.execute("INSERT INTO outbox SELECT seq, op_id, punch_id, body, state, rev, error, attempts, created_at FROM outbox_v1")
                tx.execute("DROP TABLE outbox_v1")
            } else {
                tx.execute(OUTBOX_V2)
            }
            OpState.guardTriggers().forEach { tx.execute(it) }
            tx.execute("PRAGMA user_version = $SCHEMA_VERSION")
        }
    }
}

data class OpResult(val opId: String, val status: String, val rev: Long?, val code: String?, val retryAfterSeconds: Long? = null)
