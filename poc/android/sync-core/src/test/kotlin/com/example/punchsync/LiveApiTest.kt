package com.example.punchsync

import org.json.JSONObject
import org.junit.jupiter.api.Assumptions
import java.io.File
import java.net.HttpURLConnection
import java.net.URL
import java.nio.file.Files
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
            override fun push(ops: List<JSONObject>, accessToken: String): PushResponse {
                val r = api.push(ops, accessToken)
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
}

/** Child-process entry for ProcessKillTest: records punches then halts the JVM without cleanup. */
object CrashChild {
    @JvmStatic fun main(args: Array<String>) {
        val store = PunchStore(JdbcSqlDriver(args[0]))
        repeat(args[1].toInt()) { store.recordPunch("e100", if (it % 2 == 0) "CLOCK_IN" else "CLOCK_OUT") }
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
}
