package com.example.punchsync

import org.json.JSONObject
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

enum class OutboxState { PENDING, ACKED, REJECTED }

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
 * Local database: durable outbox + authoritative punch cache + sync metadata.
 * Invariants:
 *  - A punch is written to the outbox and the device sequence advanced in ONE transaction (T1).
 *  - An outbox row is deleted only after its server revision has been pulled into `punches` (T4),
 *    so the UI never loses a punch between acknowledgment and replication.
 *  - REJECTED rows are kept for operator review; nothing is silently discarded.
 */
class PunchStore(private val db: SqlDriver, private val now: () -> Instant = Instant::now) {
    private val listeners = mutableListOf<() -> Unit>()

    init {
        db.transaction { tx -> SCHEMA.forEach { tx.execute(it) } }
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

    fun pendingBatch(limit: Int): List<JSONObject> = db.transaction { tx ->
        tx.query("SELECT body FROM outbox WHERE state='PENDING' ORDER BY seq LIMIT ?", limit)
            .map { JSONObject(it["body"] as String) }
    }

    /** T3: record per-op results atomically. */
    fun applyResults(results: List<OpResult>) {
        db.transaction { tx ->
            for (r in results) when (r.status) {
                "APPLIED", "DUPLICATE" -> tx.execute(
                    "UPDATE outbox SET state='ACKED', rev=? WHERE op_id=? AND state='PENDING'", r.rev, r.opId)
                "REJECTED" -> tx.execute(
                    "UPDATE outbox SET state='REJECTED', error=? WHERE op_id=?", r.code ?: "REJECTED", r.opId)
                else -> tx.execute("UPDATE outbox SET attempts=attempts+1 WHERE op_id=?", r.opId)
            }
        }
        notifyChanged()
    }

    /** T4: install authoritative changes, advance cursor, drop acknowledged ops now visible locally. */
    fun applyPull(changes: List<JSONObject>, cursor: Long, serverOffsetMs: Long?) {
        db.transaction { tx ->
            val current = meta(tx, "cursor")?.toLong() ?: 0L
            check(cursor >= current) { "server cursor regressed" }
            for (c in changes) tx.execute(
                "INSERT OR IGNORE INTO punches(punch_id, rev, employee_id, punch_type, device_time, effective_time, flags) VALUES(?,?,?,?,?,?,?)",
                c.getString("punch_id"), c.getLong("rev"), c.getString("employee_id"), c.getString("punch_type"),
                c.getString("device_time"), c.getString("effective_time"), c.getJSONArray("flags").toString(),
            )
            setMeta(tx, "cursor", cursor.toString())
            serverOffsetMs?.let { setMeta(tx, "clock_offset_ms", it.toString()) }
            tx.execute("DELETE FROM outbox WHERE state='ACKED' AND rev <= ?", cursor)
        }
        notifyChanged()
    }

    fun cursor(): Long = db.transaction { meta(it, "cursor")?.toLong() ?: 0L }
    fun clockOffsetMs(): Long? = db.transaction { meta(it, "clock_offset_ms")?.toLong() }

    fun counts(): Map<OutboxState, Int> = db.transaction { tx ->
        val rows = tx.query("SELECT state, COUNT(*) AS n FROM outbox GROUP BY state")
        OutboxState.entries.associateWith { s -> rows.firstOrNull { it["state"] == s.name }?.let { (it["n"] as Number).toInt() } ?: 0 }
    }

    /** UI read model: authoritative rows merged with local overlay (pending/acked/rejected). */
    fun punches(employeeId: String? = null): List<LocalPunch> = db.transaction { tx ->
        val synced = tx.query("SELECT * FROM punches ORDER BY rev").map {
            LocalPunch(it["punch_id"] as String, it["employee_id"] as String, it["punch_type"] as String,
                it["device_time"] as String, it["effective_time"] as String, (it["rev"] as Number).toLong(),
                org.json.JSONArray(it["flags"] as String).let { a -> List(a.length()) { i -> a.getString(i) } }, "SYNCED")
        }
        val syncedIds = synced.map { it.punchId }.toSet()
        val overlay = tx.query("SELECT body, state, rev FROM outbox ORDER BY seq").mapNotNull {
            val p = JSONObject(it["body"] as String).getJSONObject("payload")
            if (p.getString("punch_id") in syncedIds) null else LocalPunch(
                p.getString("punch_id"), p.getString("employee_id"), p.getString("punch_type"),
                p.getString("device_time"), null, (it["rev"] as Number?)?.toLong(), emptyList(), it["state"] as String)
        }
        (synced + overlay).filter { employeeId == null || it.employeeId == employeeId }
    }

    private fun meta(tx: Tx, key: String): String? =
        tx.query("SELECT value FROM meta WHERE key=?", key).firstOrNull()?.get("value") as String?

    private fun setMeta(tx: Tx, key: String, value: String) =
        tx.execute("INSERT INTO meta(key, value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", key, value)

    companion object {
        val SCHEMA = listOf(
            """CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY, op_id TEXT NOT NULL UNIQUE,
               punch_id TEXT NOT NULL UNIQUE, body TEXT NOT NULL,
               state TEXT NOT NULL CHECK(state IN ('PENDING','ACKED','REJECTED')), rev INTEGER, error TEXT,
               attempts INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL)""",
            """CREATE TABLE IF NOT EXISTS punches(punch_id TEXT PRIMARY KEY, rev INTEGER NOT NULL UNIQUE,
               employee_id TEXT NOT NULL, punch_type TEXT NOT NULL, device_time TEXT NOT NULL,
               effective_time TEXT NOT NULL, flags TEXT NOT NULL)""",
            "CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
        )
    }
}

data class OpResult(val opId: String, val status: String, val rev: Long?, val code: String?)
