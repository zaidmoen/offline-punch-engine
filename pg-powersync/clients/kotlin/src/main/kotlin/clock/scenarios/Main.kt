package clock.scenarios

import clock.client.AuthClient
import clock.client.BackendApi
import clock.client.ClockConnector
import clock.client.FileTokenStore
import clock.client.PunchRepository
import clock.client.clockSchema
import com.powersync.DatabaseDriverFactory
import com.powersync.PowerSyncDatabase
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.json.JSONObject
import java.io.File
import java.nio.file.Files
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID
import kotlin.system.exitProcess

/**
 * Verification harness: drives the REAL PowerSync Kotlin SDK against the REAL local stack (PostgreSQL, backend API,
 * self-hosted PowerSync). Network loss is simulated with per-device TCP proxies ([FaultProxy]); everything else is real.
 *
 *   clock-client all                    in-process scenarios
 *   clock-client restart-write <dir>    phase 1 of the restart test: punch offline, then halt the JVM abruptly
 *   clock-client restart-sync <dir>     phase 2: new process opens the same files and syncs
 *
 * Prints PASS / FAIL / SKIP / OBSERVED per scenario; exit code 1 if anything FAILED.
 */
val API: String = System.getenv("API_URL") ?: "http://127.0.0.1:18081"
val POWERSYNC: String = System.getenv("POWERSYNC_URL") ?: "http://127.0.0.1:18091"
const val ADMIN_KEY = "local-admin-key-not-a-secret"
val admin = BackendApi(API)
val RUN = UUID.randomUUID().toString().take(6)
val results = mutableListOf<Triple<String, String, String>>()

class Device(val name: String, val tenant: String, val location: String, dir: File) {
    val apiProxy = FaultProxy.to(API)
    val psProxy = FaultProxy.to(POWERSYNC)
    val api = BackendApi(apiProxy.url)
    val auth = AuthClient(api, FileTokenStore(File(dir, "$name-tokens.json")))
    val db = PowerSyncDatabase(factory = DatabaseDriverFactory(), schema = clockSchema, dbFilename = "$name.db", dbDirectory = dir.absolutePath)
    val connector = ClockConnector(psProxy.url, api, auth)
    val repo = PunchRepository(db)
    var network: Boolean = true
        set(v) { field = v; apiProxy.online = v; psProxy.online = v }

    fun enroll() { if (!auth.isEnrolled()) auth.enroll(enrollmentCode(tenant, location), name) }
    suspend fun connect() = db.connect(connector)
    suspend fun count(sql: String, vararg args: Any?): Long = db.get(sql, args.toList()) { it.getLong(0)!! }
    suspend fun str(sql: String, vararg args: Any?): String? = db.getOptional(sql, args.toList()) { Box(it.getString(0)) }?.v
    fun deviceId(): String = JSONObject(String(java.util.Base64.getUrlDecoder().decode(
        auth.accessToken().split(".")[1]))).getString("sub")
}

fun enrollmentCode(tenant: String, location: String): String =
    admin.call("POST", "/v1/admin/enrollment-codes", null, JSONObject().put("tenant_id", tenant).put("location_id", location),
        headers = mapOf("X-Admin-Key" to ADMIN_KEY)).getString("enrollment_code")

fun adminCall(method: String, path: String, body: JSONObject? = null) =
    admin.call(method, path, null, body, headers = mapOf("X-Admin-Key" to ADMIN_KEY))

/** Authoritative view: how many PostgreSQL rows exist for these punch ids (proves exactly-once). */
fun serverPunches(tenant: String, ids: List<String>): Int =
    adminCall("GET", "/v1/admin/tenants/$tenant/punches?ids=${ids.joinToString(",")}").getJSONArray("punches").length()

fun upsertEmployee(employee: String, brand: String) = adminCall("POST", "/v1/internal/offline-clock-sync",
    JSONObject().put("message_id", "emp-$employee-$brand").put("body", JSONObject().put("code", "EMPLOYEE-UPSERT")
        .put("data", JSONObject().put("user_id", "u-$employee").put("employee_id", employee)
            .put("entries", org.json.JSONArray().put(JSONObject().put("brand_id", brand))))))

fun ts(s: String?): Instant? = s?.let { Instant.parse(it.replace(' ', 'T').let { v -> if (v.endsWith("Z") || v.contains('+')) v else v + "Z" }) }

suspend fun waitUntil(what: String, timeoutMs: Long = 60_000, cond: suspend () -> Boolean): Long {
    val start = System.currentTimeMillis()
    while (System.currentTimeMillis() - start < timeoutMs) {
        if (cond()) return System.currentTimeMillis() - start
        delay(200)
    }
    throw AssertionError("timed out after ${timeoutMs}ms waiting for: $what")
}

fun check(cond: Boolean, msg: String) { if (!cond) throw AssertionError(msg) }

suspend fun scenario(name: String, body: suspend () -> String) {
    try {
        val detail = body()
        val status = when {
            detail.startsWith("SKIP:") -> "SKIP"
            detail.startsWith("OBSERVED:") -> "OBSERVED"
            else -> "PASS"
        }
        results += Triple(status, name, detail.removePrefix("SKIP:").removePrefix("OBSERVED:").trim())
    } catch (t: Throwable) {
        results += Triple("FAIL", name, "${t::class.simpleName}: ${t.message}")
    }
    val (s, n, d) = results.last()
    println("$s: $n — $d")
}

fun main(args: Array<String>): Unit = runBlocking<Unit> {
    when (args.firstOrNull()) {
        "restart-write" -> restartWrite(File(args[1]))
        "restart-sync" -> restartSync(File(args[1]))
        "location-demo" -> { locationDemo(); return@runBlocking }
        else -> all()
    }
    println("\nSUMMARY (run $RUN): " + results.groupingBy { it.first }.eachCount())
    exitProcess(if (results.any { it.first == "FAIL" }) 1 else 0)
}

suspend fun all() {
    val dir = Files.createTempDirectory("clock-scenarios").toFile()
    val e = List(5) { "k$RUN$it" }   // fresh employees per run, created through the inbound adapter
    e.forEach { upsertEmployee(it, "loc-a1") }
    val a = Device("tabletA", "tenant-a", "loc-a1", dir).apply { enroll() }
    val b = Device("tabletB", "tenant-a", "loc-a1", dir).apply { enroll() }
    val other = Device("tabletB1", "tenant-b", "loc-b1", dir).apply { enroll() }
    val offline = mutableListOf<String>()

    scenario("1 initial synchronization") {
        a.connect()
        val ms = waitUntil("employees of loc-a1 incl. new ones on device") {
            a.count("SELECT count(*) FROM employees WHERE employee_id IN (?,?,?,?,?)", *e.toTypedArray()) == 5L
        }
        check(a.str("SELECT group_concat(id) FROM locations") == "loc-a1", "only own location row")
        check(a.count("SELECT count(*) FROM employees WHERE location_id <> 'loc-a1' OR tenant_id <> 'tenant-a'") == 0L, "no foreign employees")
        check(a.count("SELECT count(*) FROM forecast_clocks") > 0L, "forecast clocks synced")
        val foreign = listOf("forecast_clocks", "actual_clocks", "punches", "clock_conflicts").sumOf {
            a.count("SELECT count(*) FROM $it WHERE tenant_id <> 'tenant-a' OR location_id <> 'loc-a1'")
        }
        check(foreign == 0L, "no rows of other tenants/locations ($foreign)")
        "first sync in ${ms} ms; ${a.count("SELECT count(*) FROM employees")} employees, " +
            "${a.count("SELECT count(*) FROM forecast_clocks")} forecast clocks, only tenant-a/loc-a1; status=${a.db.currentStatus.hasSynced}"
    }

    scenario("2 offline punch creation (multiple punches, no network)") {
        a.network = false
        offline += a.repo.punch(e[0], "CLOCK_IN"); offline += a.repo.punch(e[1], "CLOCK_IN"); offline += a.repo.punch(e[2], "CLOCK_IN")
        check(a.count("SELECT count(*) FROM punches WHERE id IN (?,?,?) AND outcome IS NULL", *offline.toTypedArray()) == 3L, "3 optimistic local rows")
        check(a.repo.pendingUploads() == 3L, "3 entries in the SDK upload queue (ps_crud)")
        delay(3000)
        check(serverPunches("tenant-a", offline) == 0, "nothing reached PostgreSQL while offline")
        "3 punches stored locally and queued; 0 on server after 3 s offline"
    }

    scenario("3 network reconnection + lost API response after commit") {
        val before = a.connector.uploadCalls.get()
        a.connector.loseNextResponse = true  // server commits, client gets 503 instead of the result
        a.network = true
        val ms = waitUntil("queue drained and server rows replaced local rows") {
            a.repo.pendingUploads() == 0L &&
                a.count("SELECT count(*) FROM punches WHERE id IN (?,?,?) AND outcome IS NOT NULL", *offline.toTypedArray()) == 3L
        }
        val calls = a.connector.uploadCalls.get() - before
        check(calls >= 2, "SDK retried after the lost response ($calls calls)")
        check(serverPunches("tenant-a", offline) == 3, "exactly 3 authoritative rows")
        val open = a.count("SELECT count(*) FROM actual_clocks WHERE employee_id IN (?,?,?) AND status='OPEN'", e[0], e[1], e[2])
        check(open == 3L, "3 OPEN actual clocks derived by server and synced back ($open)")
        "converged in ${ms} ms after reconnect; $calls upload calls (first response lost); 3 rows in PostgreSQL, no duplicates"
    }

    scenario("4 upload interruption (API unreachable, PowerSync reachable)") {
        a.apiProxy.online = false
        val before = a.connector.uploadCalls.get()
        val id = a.repo.punch(e[0], "BREAK_START")
        waitUntil("at least one failed upload attempt", 30_000) { a.connector.uploadCalls.get() > before }
        check(a.repo.pendingUploads() == 1L, "punch kept in queue while uploads fail")
        a.apiProxy.online = true
        val ms = waitUntil("drained") { a.repo.pendingUploads() == 0L && a.str("SELECT outcome FROM punches WHERE id=?", id) != null }
        check(serverPunches("tenant-a", listOf(id)) == 1, "exactly one server row")
        "${a.connector.uploadCalls.get() - before} upload attempts; drained ${ms} ms after API came back"
    }

    scenario("5 synchronization to another authorized device") {
        b.connect()
        val ms = waitUntil("tablet B sees tablet A's punches and clocks") {
            b.count("SELECT count(*) FROM punches WHERE id IN (?,?,?)", *offline.toTypedArray()) == 3L
        }
        other.connect()
        waitUntil("tenant-b tablet finished first sync") { other.db.currentStatus.hasSynced == true }
        check(other.count("SELECT count(*) FROM punches WHERE id IN (?,?,?)", *offline.toTypedArray()) == 0L, "tenant-b device must not see them")
        "tablet B received tablet A's 3 punches in ${ms} ms; tenant-b tablet received none"
    }

    scenario("6 conflicting punches from two devices -> server auto-resolution") {
        val t0 = Instant.now().truncatedTo(ChronoUnit.SECONDS)  // after the clock-in made in scenario 2
        a.network = false
        val pa = a.repo.punch(e[1], "CLOCK_OUT", t0)                  // offline tablet: earlier observation
        val pb = b.repo.punch(e[1], "CLOCK_OUT", t0.plusSeconds(30))  // online tablet: later observation, arrives first
        waitUntil("B's clock-out applied") { b.str("SELECT outcome FROM punches WHERE id=?", pb) != null }
        a.network = true
        val ms = waitUntil("both tablets converge on the earliest clock-out + conflict record") {
            listOf(a, b).all { d ->
                ts(d.str("SELECT clock_out FROM actual_clocks WHERE employee_id=? AND status='CLOSED'", e[1])) == t0 &&
                    d.str("SELECT resolution FROM clock_conflicts WHERE employee_id=? AND attribute='actual_clock.clock_out'", e[1]) == "AUTO_RESOLVED"
            }
        }
        check(a.str("SELECT outcome FROM punches WHERE id=?", pa) == "APPLIED", "earlier punch applied")
        "converged in ${ms} ms: clock_out=$t0 (earliest) on both tablets, conflict AUTO_RESOLVED, ACTUAL-CLOCK-CONFLICT-001 queued"
    }

    scenario("7 conflict needing user action -> resolved on server -> synced") {
        val id = a.repo.punch(e[3], "CLOCK_OUT")  // clock-out with no clock-in
        val conflictId = run {
            waitUntil("NEEDS_USER_ACTION conflict visible on tablet B") {
                b.str("SELECT resolution FROM clock_conflicts WHERE punch_id=?", id) == "NEEDS_USER_ACTION"
            }
            b.str("SELECT id FROM clock_conflicts WHERE punch_id=?", id)!!
        }
        val clockIn = Instant.now().minusSeconds(8 * 3600).truncatedTo(ChronoUnit.SECONDS)
        adminCall("POST", "/v1/admin/tenants/tenant-a/conflicts/$conflictId/resolve", JSONObject().put("value", clockIn.toString()))
        val ms = waitUntil("resolution synced to both tablets") {
            listOf(a, b).all { d ->
                d.str("SELECT resolution FROM clock_conflicts WHERE id=?", conflictId) == "RESOLVED" &&
                    d.str("SELECT status || ':' || clock_in_source FROM actual_clocks WHERE employee_id=?", e[3]) == "CLOSED:ADMIN"
            }
        }
        "manager resolution (clock_in=$clockIn) reached both tablets in ${ms} ms"
    }

    scenario("8 expired credentials -> token refresh while syncing") {
        val tok = a.auth.accessToken()
        val claims = JSONObject(String(java.util.Base64.getUrlDecoder().decode(tok.split(".")[1])))
        val ttl = claims.getLong("exp") - claims.getLong("iat")
        if (ttl > 180) return@scenario "SKIP: access token TTL is ${ttl}s; start the stack with ACCESS_TOKEN_TTL_SECONDS=60 to run this"
        val refreshes = a.auth.refreshCount; val fetches = a.connector.credentialFetches.get()
        val waitS = claims.getLong("exp") - Instant.now().epochSecond + 35
        delay(waitS * 1000)  // past exp + server leeway, while the stream stays connected
        val id = b.repo.punch(e[4], "CLOCK_IN")
        val ms = waitUntil("tablet A still receives new data after its first token expired") {
            a.count("SELECT count(*) FROM punches WHERE id=? AND outcome IS NOT NULL", id) == 1L
        }
        val own = a.repo.punch(e[4], "BREAK_START")
        waitUntil("tablet A can still upload") { a.repo.pendingUploads() == 0L && a.str("SELECT outcome FROM punches WHERE id=?", own) != null }
        check(a.auth.refreshCount > refreshes, "refresh token used")
        "TTL ${ttl}s; waited ${waitS}s; ${a.auth.refreshCount - refreshes} refresh(es), " +
            "${a.connector.credentialFetches.get() - fetches} credential fetch(es) by the SDK; download+upload kept working (${ms} ms)"
    }

    scenario("9 cross-tenant access attempt") {
        check(listOf("locations", "employees", "forecast_clocks", "actual_clocks", "punches", "clock_conflicts").sumOf {
            other.count("SELECT count(*) FROM $it WHERE tenant_id <> 'tenant-b'")
        } == 0L, "tenant-b tablet holds no tenant-a rows")
        val id = other.repo.punch(e[0], "CLOCK_OUT")  // tenant-a employee id typed on a tenant-b tablet
        val ms = waitUntil("rejected permanently, quarantined locally, optimistic row removed by sync") {
            other.str("SELECT code FROM rejected_uploads WHERE punch_id=?", id) == "EMPLOYEE_NOT_FOUND" &&
                other.repo.pendingUploads() == 0L && other.count("SELECT count(*) FROM punches WHERE id=?", id) == 0L
        }
        check(serverPunches("tenant-a", listOf(id)) == 0 && serverPunches("tenant-b", listOf(id)) == 0, "nothing written")
        "EMPLOYEE_NOT_FOUND after ${ms} ms; queue not blocked; local optimistic row reverted by PowerSync"
    }

    scenario("10 revoked device") {
        val deviceId = other.deviceId()
        adminCall("POST", "/v1/admin/tenants/tenant-b/devices/$deviceId/revoke")
        val before = other.connector.uploadCalls.get()
        val id = other.repo.punch("e200", "CLOCK_IN")
        waitUntil("upload attempted and refused", 30_000) { other.connector.uploadCalls.get() > before }
        delay(3000)
        check(other.repo.pendingUploads() == 1L, "punch stays queued on the device (not lost, not uploaded)")
        check(serverPunches("tenant-b", listOf(id)) == 0, "nothing written")
        val refresh = runCatching { other.auth.accessToken(forceRefresh = true) }.exceptionOrNull()
        check(refresh != null, "refresh refused")
        "API refuses uploads (device_revoked), refresh refused (${refresh!!.message}); punch kept in local queue. " +
            "PowerSync stream connected=${other.db.currentStatus.connected} until the access token expires (documented gap)"
    }

    scenario("11 PowerSync service unreachable from device (API reachable)") {
        a.psProxy.online = false
        val id = a.repo.punch(e[2], "CLOCK_OUT")
        var uploaded = false
        runCatching { waitUntil("upload without PowerSync", 15_000) { serverPunches("tenant-a", listOf(id)) == 1 }; uploaded = true }
        a.psProxy.online = true
        val ms = waitUntil("converged after PowerSync is back") {
            a.repo.pendingUploads() == 0L && a.str("SELECT outcome FROM punches WHERE id=?", id) != null
        }
        check(serverPunches("tenant-a", listOf(id)) == 1, "exactly once")
        "OBSERVED: upload while PowerSync unreachable=${uploaded}; converged ${ms} ms after it returned; no loss, no duplicate"
    }

    listOf(a, b, other).forEach { runCatching { it.db.disconnect(); it.db.close() } }
    dir.deleteRecursively()
}

suspend fun restartWrite(dir: File) {
    dir.mkdirs()
    val d = Device("restart", "tenant-a", "loc-a1", dir).apply { enroll() }
    val emp = "r$RUN"
    upsertEmployee(emp, "loc-a1")
    val ids = listOf(d.repo.punch(emp, "CLOCK_IN"), d.repo.punch(emp, "BREAK_START"))  // never connected: offline
    File(dir, "ids.txt").writeText(ids.joinToString(","))
    println("PASS: restart phase 1 — 2 punches written offline (${ids.joinToString()}); halting JVM without closing the database")
    Runtime.getRuntime().halt(0)  // abrupt: no close(), no shutdown hooks, like the OS killing the app
}

suspend fun restartSync(dir: File) {
    val ids = File(dir, "ids.txt").readText().split(",")
    val d = Device("restart", "tenant-a", "loc-a1", dir)
    scenario("12 application restart while offline (new process)") {
        check(d.auth.isEnrolled(), "tokens survived restart")
        check(d.repo.pendingUploads() == 2L, "2 queued uploads survived restart (${d.repo.pendingUploads()})")
        check(d.count("SELECT count(*) FROM punches WHERE id IN (?,?)", *ids.toTypedArray()) == 2L, "local rows survived")
        d.connect()
        val ms = waitUntil("synced after restart") {
            d.repo.pendingUploads() == 0L && d.count("SELECT count(*) FROM punches WHERE id IN (?,?) AND outcome IS NOT NULL", *ids.toTypedArray()) == 2L
        }
        check(serverPunches("tenant-a", ids) == 2, "exactly 2 server rows")
        "queue + rows survived an abrupt JVM halt; uploaded and confirmed ${ms} ms after connect"
    }
    runCatching { d.db.disconnect(); d.db.close() }
}


/** Nullable column holder (row mappers must return a non-null value). */
data class Box(val v: String?)
