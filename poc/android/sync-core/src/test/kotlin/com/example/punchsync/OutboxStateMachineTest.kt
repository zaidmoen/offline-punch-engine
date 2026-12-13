package com.example.punchsync

import java.io.File
import java.nio.file.Files
import java.sql.DriverManager
import java.time.Instant
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class OutboxStateMachineTest {
    private val dir = Files.createTempDirectory("sm").toFile()
    private val path = File(dir, "o.sqlite").absolutePath
    private var driver = JdbcSqlDriver(path)
    private var store = PunchStore(driver)

    @AfterTest fun cleanup() { driver.close(); dir.deleteRecursively() }

    private fun restart() { driver.close(); driver = JdbcSqlDriver(path); store = PunchStore(driver) }

    @Test fun transitionTableIsClosedAndTerminalStatesAreTerminal() {
        assertTrue(OpState.LEGAL.getValue(OpState.REJECTED).isEmpty())
        assertTrue(OpState.LEGAL.getValue(OpState.ACKED).isEmpty())
        assertTrue(OpState.canTransition(OpState.UPLOADING, OpState.RETRY_SCHEDULED))
        assertTrue(!OpState.canTransition(OpState.REJECTED, OpState.PENDING))
        assertEquals(setOf(OpState.PENDING, OpState.RETRY_SCHEDULED, OpState.UPLOADING), OpState.sourcesOf(OpState.ACKED).toSet())
    }

    @Test fun databaseRejectsIllegalTransitionsAndSilentDiscards() {
        store.recordPunch("e100", "CLOCK_IN")
        store.claimBatch(10)
        store.applyResults(listOf(OpResult(opId(), "REJECTED", null, "EMPLOYEE_NOT_FOUND")))
        // Raw SQL, bypassing the repository: the trigger still refuses.
        assertFailsWith<Exception> { driver.transaction { it.execute("UPDATE outbox SET state='PENDING'") } }
        assertFailsWith<Exception> { driver.transaction { it.execute("DELETE FROM outbox") } }
        assertEquals(1, store.diagnostics().rejected)
    }

    @Test fun claimingIsFifoSafeAndCrashRecoveryReturnsInFlightOpsToPending() {
        repeat(5) { store.recordPunch("e100", "CLOCK_IN") }
        assertEquals(listOf(1L, 2L), store.claimBatch(2).map { it.seq })
        assertEquals(emptyList(), store.claimBatch(2), "newer ops must not overtake an in-flight batch")
        restart()  // process died while uploading
        assertEquals(5, store.diagnostics().byState[OpState.PENDING])
        assertEquals(listOf(1L, 2L, 3L), store.claimBatch(3).map { it.seq })
    }

    @Test fun phaseOneDatabaseIsMigratedWithoutLosingRows() {
        driver.close()
        File(path).delete()
        DriverManager.getConnection("jdbc:sqlite:$path").use { c ->
            c.createStatement().use { s ->
                s.execute("""CREATE TABLE outbox(seq INTEGER PRIMARY KEY, op_id TEXT NOT NULL UNIQUE, punch_id TEXT NOT NULL UNIQUE,
                    body TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('PENDING','ACKED','REJECTED')), rev INTEGER, error TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL)""")
                s.execute("""CREATE TABLE punches(punch_id TEXT PRIMARY KEY, rev INTEGER NOT NULL UNIQUE, employee_id TEXT NOT NULL,
                    punch_type TEXT NOT NULL, device_time TEXT NOT NULL, effective_time TEXT NOT NULL, flags TEXT NOT NULL)""")
                s.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
                val body = """{"op_id":"op-1","seq":1,"type":"PUNCH","payload":{"punch_id":"p-1","employee_id":"e100","punch_type":"CLOCK_IN","device_time":"2026-01-01T00:00:00Z"}}"""
                s.execute("INSERT INTO outbox VALUES(1,'op-1','p-1','$body','PENDING',NULL,NULL,2,'${Instant.now()}')")
                s.execute("INSERT INTO meta VALUES('next_seq','2')")
            }
        }
        driver = JdbcSqlDriver(path)
        store = PunchStore(driver)
        assertEquals(1, store.diagnostics().byState[OpState.PENDING])
        assertEquals("op-1", store.claimBatch(5).single().opId)
        assertEquals(2, driver.transaction { (it.query("PRAGMA user_version").first().values.first() as Number).toInt() })
        assertFailsWith<Exception> { driver.transaction { it.execute("DELETE FROM outbox") } }  // guards installed
    }

    /** Model-based: random interleavings of local and server events never reach an illegal state and lose nothing. */
    @Test fun randomInterleavingsPreserveEveryPunchExactlyOnce() {
        repeat(60) { seed ->
            val r = Random(seed)
            val server = FakeServer()
            val recorded = mutableListOf<String>()
            val tokens = InMemoryTokenStore(StoredTokens("at", "rt", Instant.now().plusSeconds(3600)))
            val batch = 1 + r.nextInt(4)
            fun engine() = SyncEngine(store, server, AuthManager(server, tokens), batchSize = batch, random = Random(seed))
            repeat(25) {
                when (r.nextInt(6)) {
                    0, 1 -> recorded += store.recordPunch("e100", if (r.nextBoolean()) "CLOCK_IN" else "CLOCK_OUT")
                    2 -> { server.failNextRequests = r.nextInt(3); engine().syncOnce() }
                    3 -> { server.loseNextResponses = r.nextInt(2); engine().syncOnce() }
                    4 -> restart()
                    else -> { store.claimBatch(1 + r.nextInt(3)); if (r.nextBoolean()) restart() else store.releaseClaimed("test") }
                }
            }
            server.failNextRequests = 0; server.loseNextResponses = 0
            assertEquals(SyncOutcome.UpToDate, SyncEngine(store, server, AuthManager(server, tokens)).syncOnce(), "seed $seed")
            val serverIds = server.journal.map { it.getString("punch_id") }
            assertEquals(recorded.toSet(), serverIds.filter { it in recorded }.toSet(), "seed $seed: every punch reached the server")
            assertEquals(serverIds.size, serverIds.toSet().size, "seed $seed: no duplicate business effect")
            assertEquals(0, store.diagnostics().pending, "seed $seed")
            restart()
        }
    }

    private fun opId() = driver.transaction { it.query("SELECT op_id FROM outbox").first()["op_id"] as String }
}
