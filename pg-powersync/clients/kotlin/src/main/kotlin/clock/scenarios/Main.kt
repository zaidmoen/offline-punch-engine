package clock.scenarios

import clock.client.AuthClient
import clock.client.BackendApi
import clock.client.ClockConnector
import clock.client.DeviceReassignment
import clock.client.DeviceScopeStore
import clock.client.DeviceStatusReporter
import clock.client.RequiredAction
import clock.client.SwitchPhase
import clock.client.UploadHealthStore
import clock.client.UploadState
import clock.client.FileEnrollmentJournal
import clock.client.FileTokenStore
import clock.client.PunchRefused
import clock.client.ReassignmentBlocked
import clock.client.ReconnectFailed
import clock.client.RecoveryState
import clock.client.RecoveryStatusStore
import clock.client.TenantTransitionIncomplete
import clock.client.TransitionLocks
import clock.client.ScopeState
import clock.client.PunchRepository
import clock.client.clockSchema
import com.powersync.DatabaseDriverFactory
import com.powersync.PowerSyncDatabase
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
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
 *   clock-client reassign-crash <dir>   phase 1 of the reassignment restart test: begin(), then halt mid-switch
 *   clock-client reassign-resume <dir>  phase 2: new process resumes the reassignment
 *
 *   clock-client reassign-crash-enrolling <dir>  phase 1: halt right after the new tokens were persisted
 *   clock-client reassign-resume-enrolling <dir> phase 2: resume() finishes the switch
 *
 * Scenarios 13-19 (Phase 1), 20-25 (Phase 1.1), 26-28 plus the extended 18 (Phase 1.2) and 29 (Phase 1.3) are NOT RUN.
 *
 * Prints PASS / FAIL / SKIP / OBSERVED per scenario; exit code 1 if anything FAILED.
 */
val API: String = System.getenv("API_URL") ?: "http://127.0.0.1:18081"
val POWERSYNC: String = System.getenv("POWERSYNC_URL") ?: "http://127.0.0.1:18091"
const val ADMIN_KEY = "local-admin-key-not-a-secret"
val admin = BackendApi(API)
val RUN = UUID.randomUUID().toString().take(6)
val results = mutableListOf<Triple<String, String, String>>()

class Device(val name: String, val tenant: String, val location: String, dir: File, apiUrl: String = API) {
    val apiProxy = FaultProxy.to(apiUrl)
    val psProxy = FaultProxy.to(POWERSYNC)
    val api = BackendApi(apiProxy.url)
    // R13: the enrollment request id survives a lost response / restart (the code itself is never stored).
    val auth = AuthClient(api, FileTokenStore(File(dir, "$name-tokens.json")), FileEnrollmentJournal(File(dir, "$name-enrollment.json")))
    val db = PowerSyncDatabase(factory = DatabaseDriverFactory(), schema = clockSchema, dbFilename = "$name.db", dbDirectory = dir.absolutePath)
    val scopes = DeviceScopeStore(db)
    val connector = ClockConnector(psProxy.url, api, auth, scopes)
    val repo = PunchRepository(db)
    val reassignment = DeviceReassignment(db, auth, scopes)
    var network: Boolean = true
        set(v) { field = v; apiProxy.online = v; psProxy.online = v }

    /** In memory only, like a code typed into the enrollment screen: reused by retries, never written to disk. */
    private var heldCode: String? = null

    /**
     * R17: the demo follows the recovery contract. A retry reuses the held code (same process) and the journal's
     * request id. After a restart the held code is gone: if an attempt is pending, the ORIGINAL code must be supplied
     * (an operator re-enters it); a new code is never minted silently for a pending attempt.
     */
    suspend fun enroll(originalCode: String? = null) {
        if (!auth.isEnrolled()) {
            val code = originalCode ?: heldCode ?: if (auth.hasPendingEnrollment()) {
                throw IllegalStateException("$name: an enrollment attempt is pending; re-enter its ORIGINAL code to recover it")
            } else {
                enrollmentCode(tenant, location)
            }
            heldCode = code
            auth.enroll(code, name)
            heldCode = null
        }
        scopes.initializeIfMissing(auth.currentTokens())   // app start: adopt the token's scope for new punches
    }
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

fun setEmployeeStatus(employee: String, brand: String, status: String) = adminCall("POST", "/v1/internal/offline-clock-sync",
    JSONObject().put("message_id", "emp-$employee-$brand-$status-${UUID.randomUUID()}").put("body", JSONObject().put("code", "EMPLOYEE-UPSERT")
        .put("data", JSONObject().put("user_id", "u-$employee").put("employee_id", employee)
            .put("entries", org.json.JSONArray().put(JSONObject().put("brand_id", brand).put("status", status))))))

/** Review records (server-only table) for this tenant, by op_id. */
fun reviewReason(tenant: String, opId: String): String? {
    val list = adminCall("GET", "/v1/admin/tenants/$tenant/punch-reviews?limit=500").getJSONArray("reviews")
    return (0 until list.length()).map { list.getJSONObject(it) }.firstOrNull { it.optString("op_id") == opId }?.optString("reason")
}

/** Direct SQL for server-side changes the API does not expose (moving a device record). Synthetic local stack only. */
private val PG_URL_MAIN: String = System.getenv("PG_URL") ?: "jdbc:postgresql://postgres:5432/clock"
fun pgExec(sql: String, vararg args: Any?) = java.sql.DriverManager.getConnection(PG_URL_MAIN, "clock", "clock-local-only").use { c ->
    c.prepareStatement(sql).use { st -> args.forEachIndexed { i, v -> st.setObject(i + 1, v) }; st.executeUpdate() }
}

suspend fun Device.opIdOf(punchId: String): String? = str("SELECT op_id FROM rejected_uploads WHERE punch_id=?", punchId)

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
        "reassign-crash" -> reassignCrash(File(args[1]))
        "reassign-resume" -> reassignResume(File(args[1]))
        "reassign-crash-enrolling" -> reassignCrashEnrolling(File(args[1]))
        "reassign-resume-enrolling" -> reassignResumeEnrolling(File(args[1]))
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

    phaseOneScenarios(dir, a, e)
    phaseOneOneScenarios(dir, e)

    listOf(a, b, other).forEach { runCatching { it.db.disconnect(); it.db.close() } }
    dir.deleteRecursively()
}

/** Phase 1 (C1 punch preservation, C2 capture scope). NOT RUN: written, not yet executed. */
suspend fun phaseOneScenarios(dir: File, a: Device, e: List<String>) {
    scenario("13 capture scope stamped with the punch and accepted in the same scope") {
        // Invariant: the local row and its queued op carry the scope it was recorded under; same scope => applied.
        val id = a.repo.punch(e[0], "BREAK_END")
        check(a.str("SELECT capture_tenant_id || '/' || capture_location_id || '/' || capture_device_id FROM punches WHERE id=?", id) ==
            "tenant-a/loc-a1/${a.deviceId()}", "capture scope stamped atomically with the punch")
        waitUntil("accepted") { a.repo.pendingUploads() == 0L && a.str("SELECT outcome FROM punches WHERE id=?", id) != null }
        check(serverPunches("tenant-a", listOf(id)) == 1, "applied once in its capture scope")
        "capture tenant-a/loc-a1 stamped locally, sent, applied"
    }

    scenario("14 employee deactivated while an offline CLOCK_OUT is queued -> preserved for review") {
        // Invariant: the punch is durably on the server (review queue), not attendance; the OPEN clock is untouched.
        val emp = "k${RUN}d"; upsertEmployee(emp, "loc-a1")
        waitUntil("employee synced") { a.count("SELECT count(*) FROM employees WHERE employee_id=?", emp) == 1L }
        val cin = a.repo.punch(emp, "CLOCK_IN")
        waitUntil("clock-in applied") { a.str("SELECT outcome FROM punches WHERE id=?", cin) != null }
        a.network = false
        val out = a.repo.punch(emp, "CLOCK_OUT")
        setEmployeeStatus(emp, "loc-a1", "inactive")
        a.network = true
        waitUntil("quarantined and dequeued") {
            a.repo.pendingUploads() == 0L && a.str("SELECT code || ':' || server_preserved FROM rejected_uploads WHERE punch_id=?", out) == "EMPLOYEE_INACTIVE:1"
        }
        check(reviewReason("tenant-a", a.opIdOf(out)!!) == "EMPLOYEE_INACTIVE", "server review record exists")
        check(serverPunches("tenant-a", listOf(out)) == 0, "no attendance punch row")
        waitUntil("clock still OPEN on device") { a.str("SELECT status FROM actual_clocks WHERE employee_id=?", emp) == "OPEN" }
        "CLOCK_OUT preserved as EMPLOYEE_INACTIVE (server review + local receipt); clock left OPEN"
    }

    scenario("15 legacy queued punch without capture metadata (pre-upgrade queue) is preserved, not applied") {
        // Invariant (R5): an op queued by an older client has no provable capture scope: with the default policy it
        // is preserved for review (CAPTURE_SCOPE_UNKNOWN), never booked; the queue still drains.
        val id = UUID.randomUUID().toString()
        a.db.writeTransaction { tx ->
            tx.execute("INSERT INTO punches(id, op_id, device_seq, employee_id, punch_type, device_time) VALUES(?,?,?,?,?,?)",
                listOf(id, UUID.randomUUID().toString(), 900_000L, e[1], "BREAK_START", Instant.now().toString()))
        }
        waitUntil("legacy op drained and preserved") {
            a.repo.pendingUploads() == 0L && a.str("SELECT code || ':' || server_preserved FROM rejected_uploads WHERE punch_id=?", id) == "CAPTURE_SCOPE_UNKNOWN:1"
        }
        check(serverPunches("tenant-a", listOf(id)) == 0, "legacy op not applied")
        "legacy op (no capture) preserved as CAPTURE_SCOPE_UNKNOWN under the default quarantine policy"
    }

    val c = Device("tabletC", "tenant-a", "loc-a1", dir).apply { enroll() }
    scenario("16 reassignment blocked by pending uploads; punches refused while switching; same-tenant switch keeps local records") {
        // Invariant: nothing is cleared while ps_crud is non-empty, and no punch can be recorded mid-switch.
        c.connect()
        waitUntil("C synced") { c.db.currentStatus.hasSynced == true }
        val oldDevice = c.deviceId()
        c.network = false
        val queued = c.repo.punch(e[2], "BREAK_START")
        val before = c.reassignment.begin()
        check(before.pendingUploads == 1L, "pending upload visible")
        check(runCatching { c.reassignment.complete({ error("must not enroll") }, { }) }.exceptionOrNull()
            .let { it is ReassignmentBlocked && it.reason == "PENDING_UPLOADS" }, "complete() refused while pending")
        check(runCatching { c.repo.punch(e[2], "BREAK_END") }.exceptionOrNull() is PunchRefused, "punch refused while switching")
        c.db.writeTransaction { tx ->  // a historical (pre-upgrade) local rejection with no server copy
            tx.execute("INSERT INTO rejected_uploads(id, punch_id, op_id, code, payload) VALUES('legacy-c', 'p-legacy', 'o-legacy', 'EMPLOYEE_NOT_FOUND', '{}')")
        }
        c.network = true
        waitUntil("drained") { c.repo.pendingUploads() == 0L }
        c.reassignment.complete({ rid -> c.auth.enroll(enrollmentCode("tenant-a", "loc-a2"), "tabletC", rid) }, { c.connect() })
        check(c.scopes.current()?.let { it.state == ScopeState.ACTIVE && it.locationId == "loc-a2" } == true, "new scope active")
        check(c.count("SELECT count(*) FROM rejected_uploads WHERE id='legacy-c'") == 1L, "historical local record kept (same tenant)")
        waitUntil("only loc-a2 data") { c.count("SELECT count(*) FROM employees WHERE location_id <> 'loc-a2'") == 0L && c.count("SELECT count(*) FROM employees") > 0L }
        val row = adminCall("GET", "/v1/admin/tenants/tenant-a/punches?ids=$queued").getJSONArray("punches").getJSONObject(0)
        check(row.getString("device_id") == oldDevice, "queued punch committed under the OLD identity and scope before the switch")
        val fresh = c.repo.punch(e[2], "BREAK_END")
        check(c.str("SELECT capture_location_id FROM punches WHERE id=?", fresh) == "loc-a2", "new punches stamped with the new scope")
        "blocked while pending; refused mid-switch; old punch committed at loc-a1; legacy local record kept; now loc-a2"
    }

    val d = Device("tabletD", "tenant-a", "loc-a1", dir).apply { enroll() }
    scenario("17 server-side reassignment discovered by token refresh; employee in both locations not rebooked") {
        // Invariant: a punch recorded at loc-a1 is never applied at loc-a2, even though e101 exists in both.
        d.connect()
        waitUntil("D synced") { d.db.currentStatus.hasSynced == true }
        d.network = false
        val p = d.repo.punch("e101", "CLOCK_IN")
        pgExec("UPDATE devices SET location_id='loc-a2' WHERE id=?", d.deviceId())   // trigger stamps scope_changed_at
        d.network = true
        waitUntil("preserved as SCOPE_MISMATCH") {
            d.repo.pendingUploads() == 0L && d.str("SELECT code || ':' || server_preserved FROM rejected_uploads WHERE punch_id=?", p) == "SCOPE_MISMATCH:1"
        }
        check(serverPunches("tenant-a", listOf(p)) == 0, "no punch row at either location")
        check(d.scopes.current()?.state == ScopeState.SCOPE_CHANGED, "device stopped stamping the old scope")
        check(runCatching { d.repo.punch("e101", "CLOCK_OUT") }.exceptionOrNull() is PunchRefused, "punch refused until reassignment completes")
        d.reassignment.begin()
        d.reassignment.complete({ _ -> d.auth.currentTokens()!! }, { d.connect() })
        check(d.scopes.current()?.locationId == "loc-a2", "loc-a2 active after the guarded switch")
        "e101 punch from loc-a1 preserved (SCOPE_MISMATCH), not booked at loc-a2; guarded switch completed"
    }

    val f = Device("tabletF", "tenant-a", "loc-a1", dir).apply { enroll() }
    scenario("18 cross-tenant reassignment blocked until records without a server copy are exported") {
        // Invariant: a record that may be the only copy is never wiped; no tenant-a data stays on a tenant-b device.
        f.connect()
        waitUntil("F synced") { f.db.currentStatus.hasSynced == true }
        f.db.writeTransaction { tx ->
            tx.execute("INSERT INTO rejected_uploads(id, punch_id, op_id, code, payload) VALUES('legacy-f', 'p-f', 'o-f', 'INVALID_OP', '{}')")
        }
        f.reassignment.begin()
        val blocked = runCatching { f.reassignment.complete({ rid -> f.auth.enroll(enrollmentCode("tenant-b", "loc-b1"), "tabletF", rid) }, { f.connect() }) }.exceptionOrNull()
        check(blocked is ReassignmentBlocked && blocked.reason == "UNEXPORTED_UNPRESERVED_RECORDS", "blocked before clearing ($blocked)")
        check(f.count("SELECT count(*) FROM rejected_uploads WHERE id='legacy-f'") == 1L, "record still on device")
        // R10: tenant-b tokens are stored, the database still holds tenant-a: nothing may connect tenant-b.
        check(f.auth.currentTokens()?.scope?.tenantId == "tenant-b", "new tenant tokens already stored")
        check(f.scopes.current()?.let { it.tenantId == "tenant-a" && it.phase == SwitchPhase.CLEARING } == true, "database scope still tenant-a/CLEARING")
        check(RecoveryStatusStore.current(f.db).state == RecoveryState.RECONNECT_DEFERRED, "failure-path reconnect deferred, recorded")
        val tenantARows = f.count("SELECT count(*) FROM employees WHERE tenant_id='tenant-a'")
        f.connect()                                                   // the app's normal connect: must be refused
        check(runCatching { f.connector.fetchCredentials() }.exceptionOrNull() is TenantTransitionIncomplete, "credentials refused by the sync gate")
        delay(7_000)                                                  // > one SDK retry interval
        check(!f.db.currentStatus.connected, "SDK did not connect tenant-b")
        check(f.count("SELECT count(*) FROM employees WHERE tenant_id='tenant-b'") == 0L, "no tenant-b row arrived")
        check(f.count("SELECT count(*) FROM employees WHERE tenant_id='tenant-a'") == tenantARows, "tenant-a data untouched (no premature clear)")
        check(DeviceStatusReporter(f.db).status().requiredAction == RequiredAction.EXPORT_UNPRESERVED_RECORDS, "actionable state")
        check(f.reassignment.resume { f.connect() } == ScopeState.SWITCHING, "resume after a restart stays blocked, no connect")
        check(!f.db.currentStatus.connected && f.count("SELECT count(*) FROM rejected_uploads WHERE id='legacy-f'") == 1L, "still preserved, still offline")
        val exported = f.reassignment.exportUnpreserved()
        check(exported.length() == 1, "export contains the record")
        f.reassignment.markExported(listOf("legacy-f"))
        f.reassignment.complete({ error("tokens already stored; must not enroll again") }, { f.connect() })
        check(f.scopes.current()?.let { it.tenantId == "tenant-b" && it.state == ScopeState.ACTIVE } == true, "tenant-b active")
        check(f.count("SELECT count(*) FROM rejected_uploads") == 0L, "no tenant-a records left after export + full clear")
        check(RecoveryStatusStore.current(f.db).state == RecoveryState.OK, "recovery OK after activation")
        waitUntil("tenant-b synced only after activation") {
            f.count("SELECT count(*) FROM employees WHERE tenant_id='tenant-b'") > 0L && f.count("SELECT count(*) FROM employees WHERE tenant_id='tenant-a'") == 0L
        }
        "tenant-b refused while tenant-a data remained; resume stayed blocked; export -> clear -> tenant-b synced"
    }
    listOf(c, d, f).forEach { runCatching { it.db.disconnect(); it.db.close() } }
}

suspend fun reassignCrash(dir: File) {
    dir.mkdirs()
    val d = Device("reassign", "tenant-a", "loc-a1", dir).apply { enroll() }
    val id = d.repo.punch("e100", "BREAK_START")            // never connected: queued
    d.reassignment.begin()                                  // SWITCHING/DRAINING persisted
    File(dir, "ids.txt").writeText(id)
    println("PASS: reassignment restart phase 1 — punch queued, reassignment begun; halting JVM")
    Runtime.getRuntime().halt(0)
}

suspend fun reassignResume(dir: File) {
    val id = File(dir, "ids.txt").readText()
    val d = Device("reassign", "tenant-a", "loc-a1", dir)
    scenario("19 application restart during reassignment (new process)") {
        // Invariant: the switching state, the queued punch and the punch block all survive a crash.
        check(d.scopes.current()?.state == ScopeState.SWITCHING, "still switching after restart")
        check(d.repo.pendingUploads() == 1L, "queued punch survived")
        check(runCatching { d.repo.punch("e100", "BREAK_END") }.exceptionOrNull() is PunchRefused, "punch still refused")
        check(d.reassignment.resume { d.connect() } == ScopeState.SWITCHING, "resume keeps DRAINING until drained")
        d.connect()
        waitUntil("drained after restart") { d.repo.pendingUploads() == 0L }
        check(serverPunches("tenant-a", listOf(id)) == 1, "queued punch committed in its capture scope")
        d.reassignment.complete({ rid -> d.auth.enroll(enrollmentCode("tenant-a", "loc-a2"), "reassign", rid) }, { d.connect() })
        check(d.scopes.current()?.locationId == "loc-a2", "switch completed after restart")
        "state + queue survived halt(0); drained, then switched to loc-a2"
    }
    runCatching { d.db.disconnect(); d.db.close() }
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


/** Phase 1.1 (R1-R5, R9). NOT RUN: written, not yet executed. */
suspend fun phaseOneOneScenarios(dir: File, e: List<String>) {
    val stub = StubBackend(API)
    val g = Device("tabletG", "tenant-a", "loc-a1", dir, apiUrl = stub.url).apply { enroll() }
    scenario("20 backend without protocol support: queue kept, actionable state, automatic recovery") {
        // Invariant (R2): a protocol-less (pre-capture) backend never causes a dequeue; recovery needs no user action.
        g.connect()
        waitUntil("G synced") { g.db.currentStatus.hasSynced == true }
        stub.impersonateLegacyServer = true
        val id = g.repo.punch(e[0], "BREAK_START")
        waitUntil("legacy server answered at least twice", 30_000) { stub.uploadsSeen >= 2 }
        check(g.repo.pendingUploads() == 1L, "punch still queued")
        check(g.count("SELECT count(*) FROM rejected_uploads WHERE punch_id=?", id) == 0L, "no local rejection recorded")
        check(UploadHealthStore.current(g.db).state == UploadState.INCOMPATIBLE_BACKEND, "incompatibility persisted")
        check(DeviceStatusReporter(g.db).status().let { it.requiredAction == RequiredAction.RESTORE_COMPATIBLE_BACKEND && it.canRecordPunches },
            "actionable state; recording continues")
        stub.impersonateLegacyServer = false
        waitUntil("recovered") { g.repo.pendingUploads() == 0L && g.str("SELECT outcome FROM punches WHERE id=?", id) != null }
        check(UploadHealthStore.current(g.db).state == UploadState.OK, "state back to OK")
        check(serverPunches("tenant-a", listOf(id)) == 1, "applied exactly once after recovery")
        "kept ${stub.uploadsSeen} legacy answers queued; recovered automatically"
    }

    val h = Device("tabletH", "tenant-a", "loc-a1", dir).apply { enroll() }
    scenario("21 enrollment failure during reassignment reconnects and keeps a retryable ENROLLING state") {
        // Invariant (R1): a failed step never leaves sync disconnected; the persisted request id makes the retry safe.
        h.connect()
        waitUntil("H synced") { h.db.currentStatus.hasSynced == true }
        h.reassignment.begin()
        var firstRid: String? = null
        val failure = runCatching {
            h.reassignment.complete({ rid -> firstRid = rid; throw java.io.IOException("network down during enrollment") }, { h.connect() })
        }.exceptionOrNull()
        check(failure is java.io.IOException, "failure surfaced ($failure)")
        check(h.scopes.current()?.phase == SwitchPhase.ENROLLING, "phase stays ENROLLING")
        check(h.str("SELECT enroll_request_id FROM device_scope WHERE id='current'") == firstRid, "request id persisted")
        waitUntil("sync reconnected with the old identity") { h.db.currentStatus.connected }
        check(runCatching { h.repo.punch(e[0], "BREAK_END") }.exceptionOrNull() is PunchRefused, "punching still paused")
        var secondRid: String? = null
        h.reassignment.complete({ rid -> secondRid = rid; h.auth.enroll(enrollmentCode("tenant-a", "loc-a2"), "tabletH", rid) }, { h.connect() })
        check(secondRid == firstRid, "retry reused the same request id")
        check(h.scopes.current()?.locationId == "loc-a2", "switch completed")
        "failure reconnected; retry with the same request id completed"
    }

    val k = Device("tabletK", "tenant-a", "loc-a1", dir).apply { enroll() }
    scenario("22 lost enrollment response is recovered with the same identity") {
        // Invariant (R4): the server-side commit of a lost enrollment is recovered, not duplicated, and the code is not reusable.
        k.connect(); waitUntil("K synced") { k.db.currentStatus.hasSynced == true }
        val code = enrollmentCode("tenant-a", "loc-a2")
        var lostDevice: String? = null
        k.reassignment.begin()
        runCatching {
            k.reassignment.complete({ rid ->
                lostDevice = admin.enroll(code, "tabletK", rid).scope.deviceId   // committed on the server, response "lost"
                throw java.io.IOException("response lost")
            }, { k.connect() })
        }
        k.reassignment.complete({ rid -> k.auth.enroll(code, "tabletK", rid) }, { k.connect() })
        check(k.scopes.current()?.deviceId == lostDevice, "same device identity as the lost response")
        check(runCatching { admin.enroll(code, "attacker", UUID.randomUUID().toString()) }.isFailure, "code not reusable")
        "recovered device $lostDevice; code still single-use"
    }

    val m = Device("tabletM", "tenant-a", "loc-a1", dir).apply { enroll() }
    scenario("23 concurrent complete() calls perform the switch once") {
        // Invariant (R9): transitions are serialized; exactly one enrollment happens.
        m.connect(); waitUntil("M synced") { m.db.currentStatus.hasSynced == true }
        m.reassignment.begin()
        val enrollments = java.util.concurrent.atomic.AtomicInteger()
        val outcomes = coroutineScope {
            List(2) {
                async {
                    runCatching {
                        m.reassignment.complete({ rid -> enrollments.incrementAndGet(); m.auth.enroll(enrollmentCode("tenant-a", "loc-a2"), "tabletM", rid) }, { m.connect() })
                    }
                }
            }.map { it.await() }
        }
        check(outcomes.count { it.isSuccess } == 1 && enrollments.get() == 1, "one switch, one enrollment ($outcomes)")
        check((outcomes.first { it.isFailure }.exceptionOrNull() as? ReassignmentBlocked)?.reason == "NOT_STARTED", "the other saw the completed state")
        "one success, one NOT_STARTED, one enrollment"
    }

    val n = Device("tabletN", "tenant-a", "loc-a1", dir).apply { enroll() }
    scenario("24 server-side move while offline: explicit status, offline adoption with an empty queue") {
        // Invariant (R3): no punch is recorded under an unconfirmed scope; adoption is explicit and keeps pending ops.
        n.connect(); waitUntil("N synced") { n.db.currentStatus.hasSynced == true }
        pgExec("UPDATE devices SET location_id='loc-a2' WHERE id=?", n.deviceId())
        n.scopes.observeToken(n.auth.accessToken(forceRefresh = true).let { n.auth.currentTokens()!! })  // what the connector does
        n.network = false
        val st = DeviceStatusReporter(n.db).status()
        check(!st.canRecordPunches && st.requiredAction == RequiredAction.ADOPT_SERVER_SCOPE && st.observedLocationId == "loc-a2", "explicit state ($st)")
        check(runCatching { n.repo.punch("e103", "CLOCK_IN") }.exceptionOrNull() is PunchRefused, "refused before adoption")
        n.reassignment.adoptServerScope { n.connect() }                 // offline: no network call needed
        check(n.scopes.current()?.let { it.state == ScopeState.ACTIVE && it.locationId == "loc-a2" } == true, "adopted offline")
        val p = n.repo.punch("e103", "CLOCK_IN")                        // e103 is a loc-a2 employee
        n.network = true
        waitUntil("applied at loc-a2") { n.repo.pendingUploads() == 0L && serverPunches("tenant-a", listOf(p)) == 1 }
        "status ADOPT_SERVER_SCOPE; adopted offline; next punch applied at loc-a2"
    }
    val p = Device("tabletP", "tenant-a", "loc-a1", dir).apply { enroll() }
    scenario("26 reconnect failures are recorded and surfaced, never swallowed") {
        // Invariant (R14): every library reconnect attempt ends in a recorded, actionable outcome.
        p.connect(); waitUntil("P synced") { p.db.currentStatus.hasSynced == true }
        p.reassignment.begin()
        val stepFailure = runCatching {
            p.reassignment.complete({ throw java.io.IOException("enrollment endpoint unreachable") }, { throw IllegalStateException("radio off") })
        }.exceptionOrNull()
        check(stepFailure is java.io.IOException && stepFailure.suppressed.any { it.message == "radio off" }, "original kept, reconnect error attached")
        RecoveryStatusStore.current(p.db).let {
            check(it.state == RecoveryState.RECONNECT_FAILED && it.error!!.contains("enrollment endpoint") && it.reconnectError!!.contains("radio off"), "both recorded ($it)")
        }
        val afterSwitch = runCatching {
            p.reassignment.complete({ rid -> p.auth.enroll(enrollmentCode("tenant-a", "loc-a2"), "tabletP", rid) }, { throw IllegalStateException("radio off") })
        }.exceptionOrNull()
        check(afterSwitch is ReconnectFailed, "successful switch, failed reconnect is surfaced ($afterSwitch)")
        check(p.scopes.current()?.let { it.state == ScopeState.ACTIVE && it.locationId == "loc-a2" } == true, "state consistent: ACTIVE loc-a2")
        check(DeviceStatusReporter(p.db).status().requiredAction == RequiredAction.RETRY_RECONNECT, "status says RETRY_RECONNECT")
        check(p.reassignment.resume { p.connect() } == ScopeState.ACTIVE, "resume reconnects")
        check(RecoveryStatusStore.current(p.db).state == RecoveryState.OK, "recovered")
        waitUntil("connected") { p.db.currentStatus.connected }
        "step failure + reconnect failure recorded; ReconnectFailed after a good switch; resume recovered"
    }

    val q = Device("tabletQ", "tenant-a", "loc-a1", dir).apply { enroll() }
    val r = Device("tabletR", "tenant-a", "loc-a1", dir).apply { enroll() }
    scenario("27 transitions of independent databases do not serialize each other") {
        // Invariant (R12): the transition lock is per database; one device's slow enrollment never blocks another.
        q.reassignment.begin(); r.reassignment.begin()
        val release = kotlinx.coroutines.CompletableDeferred<Unit>()
        val ms = coroutineScope {
            val slow = async {
                q.reassignment.complete({ rid -> release.await(); q.auth.enroll(enrollmentCode("tenant-a", "loc-a2"), "tabletQ", rid) }, { q.connect() })
            }
            val start = System.currentTimeMillis()
            kotlinx.coroutines.withTimeout(30_000) {
                r.reassignment.complete({ rid -> r.auth.enroll(enrollmentCode("tenant-a", "loc-a2"), "tabletR", rid) }, { r.connect() })
            }
            val took = System.currentTimeMillis() - start
            check(!slow.isCompleted, "Q still waiting on its enrollment while R finished")
            release.complete(Unit)
            slow.await()
            took
        }
        check(listOf(q, r).all { it.scopes.current()?.locationId == "loc-a2" }, "both switched")
        check(TransitionLocks.activeKeys() == 0, "lock registry empty afterwards (no leak)")
        "R finished in ${ms} ms while Q held its own lock; registry drained"
    }
    scenario("28 initial enrollment survives a lost response and an application restart") {
        // Invariant (R13): the retry after a lost response, from a NEW process instance, presents the same request id
        // and recovers the identity the first attempt created; the enrollment code itself is never written to disk.
        val code = enrollmentCode("tenant-a", "loc-a1")
        val journalFile = File(dir, "tabletW-enrollment.json")
        fun newAuth() = AuthClient(BackendApi(stub.url), FileTokenStore(File(dir, "tabletW-tokens.json")), FileEnrollmentJournal(journalFile))
        stub.loseNextEnrollResponse = true
        val lost = runCatching { newAuth().enroll(code, "tabletW") }.exceptionOrNull()
        check(lost is clock.client.ApiException && lost.status == 504, "first response lost after commit ($lost)")
        val journaled = FileEnrollmentJournal(journalFile).pending()
        check(journaled != null && journaled.codeFingerprint != null && !journalFile.readText().contains(code),
            "request id + code fingerprint journaled; code not persisted")
        check(runCatching { newAuth().enroll(enrollmentCode("tenant-a", "loc-a1"), "tabletW") }.exceptionOrNull() is clock.client.EnrollmentCodeMismatch,
            "R17: a different code is refused before transmission")
        val tokens = newAuth().enroll(code, "tabletW")                     // "after restart": a fresh AuthClient
        check(tokens.scope.deviceId == stub.lostEnrollmentDeviceId, "recovered the identity the lost attempt created")
        check(FileEnrollmentJournal(journalFile).pendingRequestId() == null, "journal cleared after tokens were stored")
        check(runCatching { newAuth().enroll(code, "tabletW-again") }.isFailure, "code still single-use for a new attempt")
        "lost response recovered across instances as ${tokens.scope.deviceId}"
    }

    scenario("29 demo enrollment workflow follows the recovery contract across a restart") {
        // Invariant (R17): the normal Device.enroll() path keeps the request id durable and the code in memory only;
        // after a restart with an attempt pending it requires the ORIGINAL code instead of minting a new one.
        val code = enrollmentCode("tenant-a", "loc-a1")
        stub.loseNextEnrollResponse = true
        val first = Device("tabletW2", "tenant-a", "loc-a1", dir, apiUrl = stub.url)
        check(runCatching { first.enroll(code) }.isFailure, "first attempt: response lost after commit")
        runCatching { first.db.close() }
        val restarted = Device("tabletW2", "tenant-a", "loc-a1", dir, apiUrl = stub.url)   // same files, new process state
        check(runCatching { restarted.enroll() }.exceptionOrNull() is IllegalStateException, "no silent new code for a pending attempt")
        check(runCatching { restarted.enroll(enrollmentCode("tenant-a", "loc-a1")) }.exceptionOrNull() is clock.client.EnrollmentCodeMismatch,
            "a different code is refused before transmission")
        restarted.enroll(code)                                                              // operator re-enters the original code
        check(restarted.deviceId() == stub.lostEnrollmentDeviceId, "recovered the identity of the lost attempt")
        check(restarted.scopes.current()?.state == ScopeState.ACTIVE, "scope initialized after recovery")
        runCatching { restarted.db.close() }
        "restart required the original code; recovered ${stub.lostEnrollmentDeviceId}"
    }
    listOf(g, h, k, m, n, p, q, r).forEach { runCatching { it.db.disconnect(); it.db.close() } }
    stub.close()
}

suspend fun reassignCrashEnrolling(dir: File) {
    dir.mkdirs()
    val d = Device("reassign2", "tenant-a", "loc-a1", dir).apply { enroll() }
    d.reassignment.begin()
    d.reassignment.complete({ rid ->
        d.auth.enroll(enrollmentCode("tenant-a", "loc-a2"), "reassign2", rid)    // tokens persisted ...
        println("PASS: reassignment ENROLLING crash phase 1 — new tokens persisted; halting JVM before CLEARING")
        Runtime.getRuntime().halt(0)                                           // ... then the process dies
        error("unreachable")
    }, { d.connect() })
}

suspend fun reassignResumeEnrolling(dir: File) {
    val d = Device("reassign2", "tenant-a", "loc-a1", dir)
    scenario("25 crash after credential persistence during ENROLLING (new process)") {
        // Invariant (R9): resume() finishes a switch whose new tokens were persisted, and reconnects.
        check(d.scopes.current()?.phase == SwitchPhase.ENROLLING, "persisted ENROLLING")
        check(d.reassignment.resume { d.connect() } == ScopeState.ACTIVE, "resume completed the switch")
        check(d.scopes.current()?.locationId == "loc-a2", "new scope active")
        waitUntil("connected after resume") { d.db.currentStatus.connected }
        check(d.reassignment.resume { d.connect() } == ScopeState.ACTIVE, "repeated resume is a no-op")
        "ENROLLING crash resumed to ACTIVE loc-a2; second resume idempotent"
    }
    runCatching { d.db.disconnect(); d.db.close() }
}
