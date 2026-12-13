package com.example.punchsync

import org.json.JSONObject
import org.junit.jupiter.api.Assumptions
import java.io.File
import java.net.HttpURLConnection
import java.net.URL
import java.nio.file.Files
import java.time.Instant
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

/** Runs against the real Docker Compose API when API_URL is set (skipped otherwise, never faked). */
class LiveApiTest {
    private val base = System.getenv("API_URL").orEmpty()

    private fun enrollmentCode(location: String = "loc-a1"): String {
        val c = URL("$base/v1/admin/enrollment-codes").openConnection() as HttpURLConnection
        c.requestMethod = "POST"; c.doOutput = true
        c.setRequestProperty("Content-Type", "application/json")
        c.setRequestProperty("X-Admin-Key", "local-admin-key-not-a-secret")
        c.outputStream.use { it.write("""{"tenant_id":"tenant-a","location_id":"$location"}""".toByteArray()) }
        return JSONObject(c.inputStream.bufferedReader().readText()).getString("enrollment_code")
    }

    @Test fun offlineThenOnlineAgainstRealBackend() {
        Assumptions.assumeTrue(base.isNotEmpty(), "API_URL not set: live test skipped, not faked")
        val dir = Files.createTempDirectory("live").toFile()
        val path = File(dir, "kiosk.sqlite").absolutePath
        val api = HttpSyncApi(base)
        val tokens = InMemoryTokenStore()
        val auth = AuthManager(api, tokens)
        auth.enroll(enrollmentCode(), "kotlin-live-test")

        // Offline: the API base points to a closed port.
        var driver = JdbcSqlDriver(path)
        var store = PunchStore(driver)
        val offline = SyncEngine(store, HttpSyncApi("http://127.0.0.1:9", 500), AuthManager(HttpSyncApi("http://127.0.0.1:9", 500), tokens))
        val ids = listOf(store.recordPunch("e100", "CLOCK_IN"), store.recordPunch("e101", "CLOCK_IN"), store.recordPunch("e100", "CLOCK_OUT"))
        assertIs<SyncOutcome.RetryLater>(offline.syncOnce())

        // Device restart, connectivity returns, first response is lost after the server commits.
        driver.close(); driver = JdbcSqlDriver(path); store = PunchStore(driver)
        var lose = true
        val lossy = object : SyncApi by api {
            override fun push(ops: List<JSONObject>, accessToken: String, traceparent: String?): PushResponse {
                val r = api.push(ops, accessToken, traceparent)
                if (lose) { lose = false; throw java.io.IOException("response lost") }
                return r
            }
        }
        assertIs<SyncOutcome.RetryLater>(SyncEngine(store, lossy, auth).syncOnce())
        assertEquals(SyncOutcome.UpToDate, SyncEngine(store, lossy, auth).syncOnce())
        val synced = store.punches().filter { it.punchId in ids }
        assertEquals(ids, synced.map { it.punchId })
        assertTrue(synced.all { it.status == "SYNCED" && it.rev != null })
        assertEquals(3, synced.map { it.rev }.toSet().size, "one authoritative revision per punch, no duplicates")
        assertEquals(0, store.counts().values.sum())
        driver.close(); dir.deleteRecursively()
    }

    /** Event-driven read path against the real API: B punches, A learns via SSE and pulls, no polling. */
    @Test fun serverSentEventsDeliverOtherDevicesPunchesWithoutPolling() {
        Assumptions.assumeTrue(base.isNotEmpty(), "API_URL not set: live test skipped, not faked")
        val dir = Files.createTempDirectory("live-sse").toFile()
        val api = HttpSyncApi(base)
        fun device(name: String): Triple<PunchStore, AuthManager, JdbcSqlDriver> {
            val driver = JdbcSqlDriver(File(dir, "$name.sqlite").absolutePath)
            val auth = AuthManager(api, InMemoryTokenStore()).also { it.enroll(enrollmentCode("loc-a2"), name) }
            return Triple(PunchStore(driver), auth, driver)
        }
        val (storeA, authA, driverA) = device("watcher")
        val (storeB, authB, driverB) = device("writer")
        val metrics = SyncMetrics()
        val engineA = SyncEngine(storeA, storeA, api, authA, observer = metrics)
        val coordinator = SyncCoordinator({ c, t -> engineA.syncOnce(c, t) }, EventDrivenStrategy(fallbackPollMs = 600_000),
            ExecutorTaskScheduler(), storeA::diagnostics, observer = metrics)
        coordinator.start()
        val listener = SseChangeListener(base, authA, coordinator::trigger)
        listener.start()
        try {
            val deadline = System.currentTimeMillis() + 10_000
            while (!coordinator.currentConditions.notificationsConnected && System.currentTimeMillis() < deadline) Thread.sleep(20)
            assertTrue(coordinator.currentConditions.notificationsConnected, "stream connected")
            Thread.sleep(300)
            val id = storeB.recordPunch("e101", "CLOCK_IN")
            val committed = System.currentTimeMillis()
            assertEquals(SyncOutcome.UpToDate, SyncEngine(storeB, api, authB).syncOnce())
            while (storeA.punches().none { it.punchId == id } && System.currentTimeMillis() < committed + 10_000) Thread.sleep(10)
            val latency = System.currentTimeMillis() - committed
            assertTrue(storeA.punches().any { it.punchId == id && it.status == "SYNCED" }, "watcher received the punch")
            assertTrue(metrics.counter("notifications_received") >= 2, "hello + changed")
            println("SSE: punch visible on another device ${latency} ms after the writer started syncing")
        } finally {
            listener.stop(); coordinator.stop(); driverA.close(); driverB.close(); dir.deleteRecursively()
        }
    }
}

/** Child-process entry for ProcessKillTest: records punches then halts the JVM without cleanup. */
object CrashChild {
    @JvmStatic fun main(args: Array<String>) {
        val store = PunchStore(JdbcSqlDriver(args[0]))
        repeat(args[1].toInt()) { store.recordPunch("e100", if (it % 2 == 0) "CLOCK_IN" else "CLOCK_OUT") }
        if (args.getOrNull(2) == "mid-upload") {
            val batch = store.claimBatch(10)              // ops are UPLOADING
            File(args[0] + ".sent").writeText(batch.first().body.toString())  // first op reached the server
        }
        Runtime.getRuntime().halt(137) // like SIGKILL: no finally blocks, no connection close
    }
}

class ProcessKillTest {
    @Test fun committedPunchesSurviveAbruptProcessTermination() {
        val path = File(Files.createTempDirectory("kill").toFile(), "k.sqlite").absolutePath
        val java = File(System.getProperty("java.home"), "bin/java").absolutePath
        val p = ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), "com.example.punchsync.CrashChild", path, "5")
            .inheritIO().start()
        assertTrue(p.waitFor(60, TimeUnit.SECONDS))
        assertEquals(137, p.exitValue())
        val store = PunchStore(JdbcSqlDriver(path))
        assertEquals(5, store.counts()[OutboxState.PENDING])
        assertEquals((1L..5L).toList(), store.pendingBatch(10).map { it.getLong("seq") })
    }

    /** Real OS-level kill while a batch is claimed for upload (state UPLOADING, outcome unknown). */
    @Test fun processKilledMidUploadRecoversAndSyncsExactlyOnce() {
        val path = File(Files.createTempDirectory("kill-upload").toFile(), "k.sqlite").absolutePath
        val java = File(System.getProperty("java.home"), "bin/java").absolutePath
        val p = ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), "com.example.punchsync.CrashChild", path, "5", "mid-upload")
            .inheritIO().start()
        assertTrue(p.waitFor(60, TimeUnit.SECONDS))
        assertEquals(137, p.exitValue())
        val server = FakeServer()
        server.push(listOf(org.json.JSONObject(File("$path.sent").readText())), "at")  // the server had committed op 1
        val store = PunchStore(JdbcSqlDriver(path))
        assertEquals(5, store.diagnostics().byState[OpState.PENDING], "UPLOADING ops recovered to PENDING")
        val tokens = InMemoryTokenStore(StoredTokens("at", "rt", Instant.now().plusSeconds(600)))
        assertEquals(SyncOutcome.UpToDate, SyncEngine(store, server, AuthManager(server, tokens)).syncOnce())
        assertEquals((1L..5L).toList(), server.journal.map { it.getLong("seq") }, "one effect per op, FIFO")
    }
}
