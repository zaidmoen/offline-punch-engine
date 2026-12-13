package com.example.punchsync.powersync

import com.example.punchsync.AuthManager
import com.example.punchsync.HttpSyncApi
import com.example.punchsync.InMemoryTokenStore
import com.powersync.DatabaseDriverFactory
import com.powersync.PowerSyncDatabase
import com.powersync.connectors.PowerSyncBackendConnector
import com.powersync.connectors.PowerSyncCredentials
import com.powersync.db.crud.UpdateType
import com.powersync.db.schema.Column
import com.powersync.db.schema.Schema
import com.powersync.db.schema.Table
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URL
import java.nio.file.Files
import java.time.Instant
import java.util.UUID
import kotlin.system.exitProcess

/**
 * Option B native evidence: the official PowerSync Kotlin SDK (JVM target of the library used on Android)
 * talking to the self-hosted PowerSync service, uploading through the punch write API into DynamoDB, and
 * receiving the authoritative rows back via DynamoDB Streams -> PostgreSQL -> PowerSync.
 * Scenario: offline punches -> process restart -> connect -> first upload response lost -> SDK retry ->
 * server idempotency -> projection gate -> checkpoint -> local rows replaced by server rows.
 */
val API = System.getenv("API_URL") ?: "http://127.0.0.1:18080"
val POWERSYNC = System.getenv("POWERSYNC_URL") ?: "http://127.0.0.1:18090"
const val ADMIN_KEY = "local-admin-key-not-a-secret"

val schema = Schema(
    Table(
        "punches",
        listOf(
            Column.text("tenant_id"), Column.text("org_id"), Column.text("location_id"), Column.integer("rev"),
            Column.text("op_id"), Column.text("employee_id"), Column.text("device_id"), Column.text("punch_type"),
            Column.text("device_time"), Column.text("effective_time"), Column.text("server_time"),
            Column.text("flags"), Column.integer("local_seq"),
        ),
    ),
    // Local-only tables are never uploaded or synced: device sequence counter and quarantined rejections.
    Table(name = "device_meta", columns = listOf(Column.integer("next_seq")), localOnly = true),
    Table(name = "rejected_ops", columns = listOf(Column.text("op"), Column.text("code")), localOnly = true),
)

class PunchConnector(private val auth: AuthManager, private val loseFirstResponse: Boolean) : PowerSyncBackendConnector() {
    var uploadCalls = 0
    private var lost = !loseFirstResponse

    override suspend fun fetchCredentials(): PowerSyncCredentials =
        withContext(Dispatchers.IO) { PowerSyncCredentials(endpoint = POWERSYNC, token = auth.accessToken()) }

    override suspend fun uploadData(database: PowerSyncDatabase) {
        val tx = database.getNextCrudTransaction() ?: return
        uploadCalls++
        val ops = tx.crud.filter { it.table == "punches" && it.op == UpdateType.PUT }.map { e ->
            val d = e.opData!!
            JSONObject().put("op_id", d["op_id"]).put("seq", d["local_seq"]!!.toLong()).put("type", "PUNCH")
                .put("payload", JSONObject().put("punch_id", e.id).put("employee_id", d["employee_id"])
                    .put("punch_type", d["punch_type"]).put("device_time", d["device_time"]))
        }
        require(ops.size == tx.crud.size) { "only immutable punch inserts are uploadable" }
        val response = withContext(Dispatchers.IO) { post("/v1/sync/push?wait_projection_ms=5000", JSONObject().put("ops", JSONArray(ops))) }
        if (!lost) { lost = true; throw IOException("simulated lost response after server commit") }
        val results = response.getJSONArray("results")
        for (i in 0 until results.length()) {
            val r = results.getJSONObject(i)
            when (r.getString("status")) {
                // PowerSync's write checkpoint only covers the PostgreSQL LSN. Completing before the CDC
                // projection is visible would let the next checkpoint drop the local row (flicker), so
                // the transaction completes only when the authoritative row is already projected.
                "APPLIED", "DUPLICATE" -> if (!r.optBoolean("projected")) throw IOException("committed, projection pending")
                "REJECTED" -> database.execute("INSERT INTO rejected_ops(id, op, code) VALUES(uuid(), ?, ?)",
                    listOf(ops[i].toString(), r.optString("code")))
                else -> throw IOException("server asked to retry: ${r.getString("status")}")
            }
        }
        tx.complete(null)
    }

    private fun post(path: String, body: JSONObject): JSONObject {
        val c = URL(API + path).openConnection() as HttpURLConnection
        c.requestMethod = "POST"; c.doOutput = true; c.connectTimeout = 10_000; c.readTimeout = 15_000
        c.setRequestProperty("Content-Type", "application/json")
        c.setRequestProperty("Authorization", "Bearer " + auth.accessToken())
        c.outputStream.use { it.write(body.toString().toByteArray()) }
        if (c.responseCode != 200) throw IOException("push HTTP ${c.responseCode}")
        return JSONObject(c.inputStream.bufferedReader().readText())
    }
}

fun enrollmentCode(): String {
    val c = URL("$API/v1/admin/enrollment-codes").openConnection() as HttpURLConnection
    c.requestMethod = "POST"; c.doOutput = true
    c.setRequestProperty("Content-Type", "application/json"); c.setRequestProperty("X-Admin-Key", ADMIN_KEY)
    c.outputStream.use { it.write("""{"tenant_id":"tenant-a","location_id":"loc-a2"}""".toByteArray()) }
    return JSONObject(c.inputStream.bufferedReader().readText()).getString("enrollment_code")
}

suspend fun recordPunch(db: PowerSyncDatabase, employee: String, type: String): String {
    val id = UUID.randomUUID().toString()
    db.writeTransaction { tx ->
        val seq = tx.getOptional("SELECT next_seq FROM device_meta WHERE id = 'seq'") { it.getLong(0)!! } ?: 1L
        tx.execute("INSERT OR REPLACE INTO device_meta(id, next_seq) VALUES('seq', ?)", listOf(seq + 1))
        tx.execute(
            "INSERT INTO punches(id, op_id, local_seq, employee_id, punch_type, device_time) VALUES(?,?,?,?,?,?)",
            listOf(id, UUID.randomUUID().toString(), seq, employee, type, Instant.now().toString()),
        )
    }
    return id
}

fun check(condition: Boolean, message: String) {
    if (!condition) { System.err.println("FAIL: $message"); exitProcess(1) }
    println("PASS: $message")
}

fun main(): Unit = runBlocking<Unit> {
    val dir = Files.createTempDirectory("powersync-check").toFile()
    val api = HttpSyncApi(API)
    val auth = AuthManager(api, InMemoryTokenStore())
    auth.enroll(enrollmentCode(), "powersync-kotlin-check")

    // 1. Offline: the database is never connected. Punches go to SQLite + the SDK's CRUD queue.
    var db = PowerSyncDatabase(factory = DatabaseDriverFactory(), schema = schema, dbFilename = "punch.db", dbDirectory = dir.absolutePath)
    val ids = listOf(recordPunch(db, "e101", "CLOCK_IN"), recordPunch(db, "e101", "CLOCK_OUT"), recordPunch(db, "e101", "CLOCK_IN"))
    db.close()

    // 2. Process restart: reopen from disk; queue and local rows must still be there.
    db = PowerSyncDatabase(factory = DatabaseDriverFactory(), schema = schema, dbFilename = "punch.db", dbDirectory = dir.absolutePath)
    val queued = db.get("SELECT count(*) FROM ps_crud") { it.getLong(0)!! }
    check(queued == 3L, "3 CRUD entries survive restart (found $queued)")
    check(db.getAll("SELECT id FROM punches ORDER BY local_seq") { it.getString(0)!! } == ids, "offline rows readable locally in order")

    // 3. Connect. First upload's response is lost after the server committed.
    val connector = PunchConnector(auth, loseFirstResponse = true)
    val t0 = System.nanoTime()
    db.connect(connector)
    var synced = false
    repeat(600) {
        val pending = db.get("SELECT count(*) FROM ps_crud") { it.getLong(0)!! }
        val withRev = db.get("SELECT count(*) FROM punches WHERE rev IS NOT NULL AND id IN (?,?,?)", ids) { it.getLong(0)!! }
        if (pending == 0L && withRev == 3L) { synced = true; return@repeat }
        delay(100)
    }
    val elapsedMs = (System.nanoTime() - t0) / 1_000_000
    check(synced, "queue drained and server rows (rev set) replaced local rows after ${elapsedMs} ms")
    check(connector.uploadCalls >= 2, "SDK retried the upload after the lost response (${connector.uploadCalls} calls)")
    val revs = db.getAll("SELECT rev FROM punches WHERE id IN (?,?,?) ORDER BY rev", ids) { it.getLong(0)!! }
    check(revs.toSet().size == 3, "one authoritative revision per punch: $revs")

    // 4. Cross-check the authoritative store through the Option C pull API: no duplicates in DynamoDB.
    val pulled = api.pull(0, 500, auth.accessToken()).changes.map { it.getString("punch_id") }
    check(ids.all { id -> pulled.count { it == id } == 1 }, "each punch exactly once in the DynamoDB journal")
    val status = db.currentStatus
    println("SDK status: connected=${status.connected} downloading=${status.downloading} lastSyncedAt=${status.lastSyncedAt}")
    db.disconnect(); db.close()
    dir.deleteRecursively()
    println("RESULT: PowerSync Kotlin SDK 1.16.3 (JVM) offline->restart->lost-response->sync verified in ${elapsedMs} ms")
    exitProcess(0)
}
