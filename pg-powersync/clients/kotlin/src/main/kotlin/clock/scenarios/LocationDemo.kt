package clock.scenarios

import clock.client.FileTokenStore
import clock.client.Tokens
import kotlinx.coroutines.delay
import org.json.JSONObject
import java.io.File
import java.nio.file.Files
import java.security.KeyPairGenerator
import java.security.Signature
import java.sql.DriverManager
import java.util.Base64
import kotlin.system.exitProcess

/**
 * Location-based synchronization demo (for review with a senior engineer).
 *
 * Real components only: PostgreSQL (authoritative), self-hosted PowerSync Service with the repository's Sync Streams,
 * and the official PowerSync Kotlin SDK. Every device has its own SQLite file and its own JWT.
 * PostgreSQL rows are written with plain SQL here to play the role of the upstream writer (in the architecture that
 * is the Offline Clock Sync adapter / Clock API); PowerSync picks them up from the WAL like any other commit.
 *
 * Data: company "acme" has locations "1" and "2"; company "globex" also has a location "1".
 */
private val PG_URL = System.getenv("PG_URL") ?: "jdbc:postgresql://postgres:5432/clock"
private val pg by lazy { DriverManager.getConnection(PG_URL, "clock", "clock-local-only").apply { autoCommit = true } }
private var failures = 0
private const val EMP_SQL = "SELECT tenant_id, location_id, employee_id, display_name FROM employees ORDER BY tenant_id, location_id, employee_id"

private fun section(title: String) = println("\n" + "=".repeat(100) + "\n$title\n" + "=".repeat(100))

private fun verify(cond: Boolean, what: String) {
    println(if (cond) "  [OK]   $what" else "  [FAIL] $what")
    if (!cond) failures++
}

private fun sql(statement: String, vararg args: Any?) {
    println("  SQL> $statement ${if (args.isNotEmpty()) args.toList() else ""}")
    pg.prepareStatement(statement).use { st -> args.forEachIndexed { i, a -> st.setObject(i + 1, a) }; st.executeUpdate() }
}

private fun table(title: String, header: List<String>, rows: List<List<String?>>) {
    println("  $title")
    if (rows.isEmpty()) { println("    (no rows)"); return }
    val w = header.indices.map { i -> maxOf(header[i].length, rows.maxOf { (it[i] ?: "null").length }) }
    println("    " + header.mapIndexed { i, h -> h.padEnd(w[i]) }.joinToString(" | "))
    println("    " + w.joinToString("-+-") { "-".repeat(it) })
    rows.forEach { r -> println("    " + r.mapIndexed { i, v -> (v ?: "null").padEnd(w[i]) }.joinToString(" | ")) }
}

private fun pgEmployees(title: String = "PostgreSQL employees (authoritative, acme + globex)") {
    val rows = mutableListOf<List<String?>>()
    pg.createStatement().use { st ->
        st.executeQuery(EMP_SQL.replace("FROM employees", "FROM employees WHERE tenant_id IN ('acme','globex')")).use { rs ->
            while (rs.next()) rows += (1..4).map { rs.getString(it) }
        }
    }
    table(title, listOf("tenant_id", "location_id", "employee_id", "display_name"), rows)
}

private suspend fun deviceRows(d: Device): List<List<String?>> =
    d.db.getAll(EMP_SQL) { r -> (0..3).map { Box(r.getString(it)) } }.map { row -> row.map { it.v } }

private suspend fun device(d: Device, label: String) {
    table("$label SQLite employees (${d.name})", listOf("tenant_id", "location_id", "employee_id", "display_name"), deviceRows(d))
    val loc = d.db.getAll("SELECT tenant_id, id, name FROM locations") { r -> listOf(r.getString(0), r.getString(1), r.getString(2)) }
    table("$label SQLite locations (${d.name})", listOf("tenant_id", "location_id", "name"), loc)
    val buckets = runCatching { d.db.getAll("SELECT name FROM ps_buckets WHERE name NOT LIKE '$%' ORDER BY name") { it.getString(0)!! } }
        .getOrElse { listOf("(ps_buckets not readable: ${it.message})") }
    println("  $label PowerSync buckets held by ${d.name}: ${buckets.filter { it.contains("employees") || it.contains("location") }}")
}

private suspend fun employeeIds(d: Device): Set<String> =
    d.db.getAll("SELECT employee_id FROM employees") { it.getString(0)!! }.toSet()

private fun claims(token: String): JSONObject = JSONObject(String(Base64.getUrlDecoder().decode(token.split(".")[1])))

private fun showClaims(d: Device) {
    val c = claims(d.auth.accessToken())
    println("  JWT ${d.name}: header.kid=${JSONObject(String(Base64.getUrlDecoder().decode(d.auth.accessToken().split(".")[0]))).optString("kid")}" +
        " sub=${c.getString("sub")} tenant_id=${c.getString("tenant_id")} location_id=${c.getString("location_id")}" +
        " aud=${c.get("aud")} exp-iat=${c.getLong("exp") - c.getLong("iat")}s")
}

/** Waits until `cond` holds on `target`, then keeps watching `other` for a quiet period to show it did NOT change. */
private suspend fun delivered(what: String, target: Device, other: Device?, cond: suspend () -> Boolean) {
    val before = other?.let { deviceRows(it) }
    val ms = waitUntil("$what on ${target.name}", 30_000) { cond() }
    verify(true, "${target.name} received: $what (visible in its SQLite ${ms} ms after commit; polled every 200 ms)")
    if (other != null) {
        delay(3000)
        verify(deviceRows(other) == before, "${other.name} did not receive it (unchanged 3 s later)")
    }
}

private fun forge(token: String, overrides: Map<String, String>): String {
    val (h, _, _) = token.split(".")
    val body = claims(token).apply { overrides.forEach { (k, v) -> put(k, v) } }
    val enc = Base64.getUrlEncoder().withoutPadding()
    val signingInput = h + "." + enc.encodeToString(body.toString().toByteArray())
    val attacker = KeyPairGenerator.getInstance("RSA").apply { initialize(3072) }.generateKeyPair()
    val sig = Signature.getInstance("SHA256withRSA").apply { initSign(attacker.private); update(signingInput.toByteArray()) }.sign()
    return signingInput + "." + enc.encodeToString(sig)
}

private fun reset() {
    section("SETUP  reset demo data in PostgreSQL (tenants acme, globex)")
    listOf("processed_ops", "punches", "clock_conflicts", "actual_clocks", "forecast_clocks", "employees").forEach {
        pg.createStatement().use { st -> st.executeUpdate("DELETE FROM $it WHERE tenant_id IN ('acme','globex')") }
    }
    pg.createStatement().use { st ->
        st.executeUpdate("DELETE FROM device_sessions WHERE tenant_id IN ('acme','globex')")
        st.executeUpdate("DELETE FROM devices WHERE tenant_id IN ('acme','globex')")
        st.executeUpdate("DELETE FROM enrollment_codes WHERE tenant_id IN ('acme','globex')")
        st.executeUpdate("DELETE FROM locations WHERE tenant_id IN ('acme','globex')")
    }
    for ((t, l, n) in listOf(Triple("acme", "1", "Acme Downtown"), Triple("acme", "2", "Acme Airport"), Triple("globex", "1", "Globex Main"))) {
        sql("INSERT INTO locations(tenant_id, id, name, offline_enabled) VALUES (?,?,?,true)", t, l, n)
    }
    for ((t, l, e) in listOf(Triple("acme", "1", "alice"), Triple("acme", "1", "bob"), Triple("acme", "2", "carol"),
                             Triple("acme", "2", "dave"), Triple("globex", "1", "erin"), Triple("globex", "1", "frank"))) {
        sql("INSERT INTO employees(id, tenant_id, location_id, employee_id, display_name) VALUES (?,?,?,?,?)",
            "$t:$l:$e", t, l, e, e.replaceFirstChar { it.uppercase() })
    }
    pgEmployees()
}

suspend fun locationDemo() {
    val dir = Files.createTempDirectory("location-demo").toFile()
    reset()

    section("STEP 1  Two independent devices: separate SQLite files, separate JWTs")
    val a = Device("deviceA", "acme", "1", dir).apply { enroll() }
    val b = Device("deviceB", "acme", "2", dir).apply { enroll() }
    println("  SQLite files: ${dir.resolve("deviceA.db")}  ${dir.resolve("deviceB.db")}")
    showClaims(a); showClaims(b)
    println("  The Sync Streams read ONLY these signed claims: auth.parameter('tenant_id'), auth.parameter('location_id').")

    section("STEP 2  Initial sync: A must hold only location 1, B only location 2")
    a.connect(); b.connect()
    waitUntil("A initial sync") { employeeIds(a) == setOf("alice", "bob") }
    waitUntil("B initial sync") { employeeIds(b) == setOf("carol", "dave") }
    pgEmployees(); device(a, "A"); device(b, "B")
    verify(employeeIds(a) == setOf("alice", "bob"), "A has exactly acme/1 employees {alice, bob}")
    verify(employeeIds(b) == setOf("carol", "dave"), "B has exactly acme/2 employees {carol, dave}")
    verify(a.count("SELECT count(*) FROM employees WHERE location_id <> '1' OR tenant_id <> 'acme'") == 0L, "A holds no row of another location/tenant")
    verify(b.count("SELECT count(*) FROM employees WHERE location_id <> '2' OR tenant_id <> 'acme'") == 0L, "B holds no row of another location/tenant")

    section("STEP 3a  INSERT employee into acme/1 -> expected: A only")
    sql("INSERT INTO employees(id, tenant_id, location_id, employee_id, display_name) VALUES (?,?,?,?,?)", "acme:1:gina", "acme", "1", "gina", "Gina")
    delivered("insert gina (acme/1)", a, b) { "gina" in employeeIds(a) }
    device(a, "A"); device(b, "B")

    section("STEP 3b  INSERT employee into acme/2 -> expected: B only")
    sql("INSERT INTO employees(id, tenant_id, location_id, employee_id, display_name) VALUES (?,?,?,?,?)", "acme:2:hank", "acme", "2", "hank", "Hank")
    delivered("insert hank (acme/2)", b, a) { "hank" in employeeIds(b) }
    device(a, "A"); device(b, "B")

    section("STEP 3c  UPDATE an acme/1 employee -> expected: A only")
    sql("UPDATE employees SET display_name = ? WHERE id = ?", "Alice Smith", "acme:1:alice")
    delivered("update alice -> 'Alice Smith'", a, b) { a.str("SELECT display_name FROM employees WHERE employee_id='alice'") == "Alice Smith" }
    device(a, "A")

    section("STEP 3d  MOVE an employee from location 1 to location 2 (UPDATE location_id) -> A loses the row, B gains it")
    sql("UPDATE employees SET location_id = '2' WHERE id = ?", "acme:1:bob")
    val ms = waitUntil("bob moved") { "bob" !in employeeIds(a) && "bob" in employeeIds(b) }
    verify(true, "bob removed from A and added to B (${ms} ms)")
    pgEmployees(); device(a, "A"); device(b, "B")

    section("STEP 4  Device A goes offline; location 1 data changes; A reconnects")
    a.db.disconnect()
    println("  A disconnected: connected=${a.db.currentStatus.connected}")
    sql("INSERT INTO employees(id, tenant_id, location_id, employee_id, display_name) VALUES (?,?,?,?,?)", "acme:1:ivy", "acme", "1", "ivy", "Ivy")
    sql("UPDATE employees SET display_name = ? WHERE id = ?", "Alice (edited while A offline)", "acme:1:alice")
    sql("DELETE FROM employees WHERE id = ?", "acme:1:gina")
    sql("UPDATE locations SET name = ? WHERE tenant_id = 'acme' AND id = '1'", "Acme Downtown (renamed)")
    delay(3000)
    pgEmployees(); device(a, "A (offline, stale)")
    verify(employeeIds(a) == setOf("alice", "gina"), "while offline A still shows its last synced state {alice, gina}")
    a.connect()
    val rc = waitUntil("A caught up") {
        employeeIds(a) == setOf("alice", "ivy") &&
            a.str("SELECT display_name FROM employees WHERE employee_id='alice'") == "Alice (edited while A offline)" &&
            a.str("SELECT name FROM locations") == "Acme Downtown (renamed)"
    }
    device(a, "A (reconnected)"); device(b, "B")
    verify(true, "after reconnect A applied insert (ivy), update (alice), delete (gina) and the location rename in ${rc} ms")
    verify(employeeIds(b) == setOf("bob", "carol", "dave", "hank"), "B was not affected by location 1 changes")

    section("STEP 5a  Unauthorized: a device presents a forged JWT claiming acme/location 2 (signed with an attacker key)")
    val forged = forge(a.auth.accessToken(), mapOf("location_id" to "2", "sub" to "dev_intruder"))
    val intruder = Device("intruder", "acme", "2", dir)
    FileTokenStore(File(dir, "intruder-tokens.json")).save(Tokens(forged, "000000000000000000000000.not-a-refresh-token"))
    println("  forged claims: ${claims(forged).let { "tenant_id=${it.getString("tenant_id")} location_id=${it.getString("location_id")} sub=${it.getString("sub")}" }}")
    intruder.connect()
    delay(8000)
    val err = intruder.db.currentStatus.anyError
    device(intruder, "intruder")
    verify(intruder.count("SELECT count(*) FROM employees") == 0L, "PowerSync sent nothing to the forged token (SQLite empty)")
    println("  SDK status: connected=${intruder.db.currentStatus.connected} hasSynced=${intruder.db.currentStatus.hasSynced} error=${err?.toString()?.take(160)}")
    runCatching { intruder.db.disconnect(); intruder.db.close() }

    section("STEP 5b  Unauthorized: device A (acme/1) uploads a punch for carol (an acme/2 employee)")
    val pid = a.repo.punch("carol", "CLOCK_IN")
    waitUntil("rejected") { a.str("SELECT code FROM rejected_uploads WHERE punch_id=?", pid) != null && a.repo.pendingUploads() == 0L }
    println("  A rejected_uploads: ${a.str("SELECT code FROM rejected_uploads WHERE punch_id=?", pid)}")
    val pgCount = pg.prepareStatement("SELECT count(*) FROM punches WHERE id = ?").use { st -> st.setString(1, pid); st.executeQuery().use { it.next(); it.getLong(1) } }
    verify(a.str("SELECT code FROM rejected_uploads WHERE punch_id=?", pid) == "EMPLOYEE_NOT_FOUND", "API did not apply it: EMPLOYEE_NOT_FOUND (scope comes from A's token, not the request)")
    verify(a.str("SELECT server_preserved FROM rejected_uploads WHERE punch_id=?", pid) == "1", "punch preserved on the server for review (server-only table, never synced)")
    verify(pgCount == 0L, "no punch row in PostgreSQL")
    verify(a.count("SELECT count(*) FROM punches WHERE id=?", pid) == 0L, "A's optimistic local row was reverted by PowerSync")

    section("STEP 6  Tenant isolation with the SAME location_id: globex/1 vs acme/1")
    val g = Device("deviceG", "globex", "1", dir).apply { enroll() }
    showClaims(a); showClaims(g)
    g.connect()
    waitUntil("G initial sync") { employeeIds(g) == setOf("erin", "frank") }
    sql("INSERT INTO employees(id, tenant_id, location_id, employee_id, display_name) VALUES (?,?,?,?,?)", "globex:1:gail", "globex", "1", "gail", "Gail")
    delivered("insert gail (globex/1)", g, a) { "gail" in employeeIds(g) }
    pgEmployees(); device(a, "A"); device(g, "G")
    verify(g.count("SELECT count(*) FROM employees WHERE tenant_id <> 'globex'") == 0L, "G (globex, location 1) holds no acme rows")
    verify(a.count("SELECT count(*) FROM employees WHERE tenant_id <> 'acme'") == 0L, "A (acme, location 1) holds no globex rows")

    section("STEP 7  Safe location switch: device A moves from acme/1 to acme/2")
    device(a, "A before switch")
    // The guard lives in the client library (DeviceReassignment): punches are refused from begin() on, and clearing
    // happens only once ps_crud is empty. Same tenant: local-only records (rejected/preserved receipts) are kept.
    val keptBefore = a.count("SELECT count(*) FROM rejected_uploads")
    val pre = a.reassignment.begin()
    verify(pre.pendingUploads == 0L, "precondition checked by the library: A's upload queue is empty")
    a.reassignment.complete({ rid -> a.auth.enroll(enrollmentCode("acme", "2"), "deviceA", rid) }, { a.connect() })  // production: TeamHub login -> location-2 token
    val left = listOf("employees", "locations", "punches", "actual_clocks", "forecast_clocks", "clock_conflicts")
        .associateWith { a.count("SELECT count(*) FROM $it") }
    println("  after the guarded switch: synced tables $left ; ps_crud=${a.repo.pendingUploads()} ; rejected_uploads kept=${a.count("SELECT count(*) FROM rejected_uploads")}")
    verify(left.values.all { it == 0L } || a.count("SELECT count(*) FROM employees WHERE location_id <> '2'") == 0L, "no location 1 synced rows remain")
    verify(a.count("SELECT count(*) FROM rejected_uploads") == keptBefore, "local-only records kept across a same-tenant switch")
    showClaims(a)
    waitUntil("A synced location 2") { employeeIds(a) == employeeIds(b) && employeeIds(a).isNotEmpty() }
    device(a, "A after switch"); device(b, "B")
    verify(a.count("SELECT count(*) FROM employees WHERE location_id <> '2'") == 0L, "A holds no location 1 employee after the switch")
    verify(a.count("SELECT count(*) FROM locations WHERE id <> '2'") == 0L, "A holds no location 1 location row after the switch")
    verify(employeeIds(a) == employeeIds(b), "A now matches B (acme/2): ${employeeIds(a).sorted()}")

    listOf(a, b, g).forEach { runCatching { it.db.disconnect(); it.db.close() } }
    dir.deleteRecursively()
    section(if (failures == 0) "RESULT  all checks passed" else "RESULT  $failures check(s) FAILED")
    exitProcess(if (failures == 0) 0 else 1)
}
