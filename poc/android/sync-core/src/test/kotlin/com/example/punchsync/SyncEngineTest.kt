package com.example.punchsync

import java.io.File
import java.nio.file.Files
import java.time.Instant
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

class SyncEngineTest {
    private val dir = Files.createTempDirectory("punch").toFile()
    private val dbFile = File(dir, "punch.sqlite").absolutePath
    private val server = FakeServer()
    private val tokens = InMemoryTokenStore(StoredTokens("at-0", "rt-0", Instant.now().plusSeconds(600)))
    private var driver = JdbcSqlDriver(dbFile)
    private var store = PunchStore(driver)

    private fun engine() = SyncEngine(store, server, AuthManager(server, tokens), batchSize = 3, random = Random(1))

    /** Simulates process death / device reboot: the connection is dropped with no shutdown hook. */
    private fun restart() {
        driver.close()
        driver = JdbcSqlDriver(dbFile)
        store = PunchStore(driver)
    }

    @AfterTest fun cleanup() { driver.close(); dir.deleteRecursively() }

    @Test fun offlinePunchesSurviveRestartAndSyncInFifoOrder() {
        server.failNextRequests = 100 // offline
        val ids = listOf(store.recordPunch("e100", "CLOCK_IN"), store.recordPunch("e101", "CLOCK_IN"),
            store.recordPunch("e100", "CLOCK_OUT"), store.recordPunch("e101", "CLOCK_OUT"))
        assertIs<SyncOutcome.RetryLater>(engine().syncOnce())
        restart()
        assertEquals(4, store.counts()[OutboxState.PENDING])
        assertEquals(ids, store.punches().map { it.punchId }) // visible while offline, in order
        server.failNextRequests = 0
        assertEquals(SyncOutcome.UpToDate, engine().syncOnce())
        assertEquals(ids, server.journal.map { it.getString("punch_id") })
        assertEquals(listOf(1L, 2L, 3L, 4L), server.journal.map { it.getLong("seq") })
        assertEquals(0, store.counts().values.sum())
        assertTrue(store.punches().all { it.status == "SYNCED" })
    }

    @Test fun lostResponseIsRetriedWithoutDuplicateEffect() {
        val id = store.recordPunch("e100", "CLOCK_IN")
        server.loseNextResponses = 1
        assertIs<SyncOutcome.RetryLater>(engine().syncOnce())
        assertEquals(1, server.journal.size)                 // committed on the server
        assertEquals(1, store.counts()[OutboxState.PENDING]) // but not acknowledged locally
        restart()
        assertEquals(SyncOutcome.UpToDate, engine().syncOnce())
        assertEquals(listOf(id), server.journal.map { it.getString("punch_id") })
    }

    @Test fun ackedOpStaysVisibleUntilAuthoritativeRowIsPulled() {
        val id = store.recordPunch("e100", "CLOCK_IN")
        server.failNextRequests = 0
        val e = engine()
        // Push succeeds, then the pull fails: the op is ACKED and still shown from the overlay.
        val api = object : SyncApi by server {
            override fun pull(cursor: Long, limit: Int, accessToken: String): PullResponse = throw java.io.IOException("offline")
        }
        assertIs<SyncOutcome.RetryLater>(SyncEngine(store, api, AuthManager(api, tokens)).syncOnce())
        assertEquals(1, store.counts()[OutboxState.ACKED])
        assertEquals("ACKED", store.punches().single { it.punchId == id }.status)
        assertEquals(SyncOutcome.UpToDate, e.syncOnce())
        assertEquals("SYNCED", store.punches().single().status)
        assertEquals(0, store.counts().values.sum())
    }

    @Test fun partialBatchFailureQuarantinesOnlyRejectedOps() {
        server.rejectEmployees = setOf("ghost")
        store.recordPunch("e100", "CLOCK_IN"); store.recordPunch("ghost", "CLOCK_IN"); store.recordPunch("e101", "CLOCK_IN")
        assertEquals(SyncOutcome.UpToDate, engine().syncOnce())
        assertEquals(2, server.journal.size)
        assertEquals(mapOf(OutboxState.PENDING to 0, OutboxState.ACKED to 0, OutboxState.REJECTED to 1), store.counts())
        assertEquals("REJECTED", store.punches().single { it.employeeId == "ghost" }.status)
    }

    @Test fun expiredAccessTokenIsRefreshedTransparently() {
        store.recordPunch("e100", "CLOCK_IN")
        server.expireTokens = true
        assertEquals(SyncOutcome.UpToDate, engine().syncOnce())
        assertEquals(1, server.refreshCalls)
        assertEquals("rt-1", tokens.load()!!.refreshToken)
    }

    @Test fun proactiveRefreshBeforeExpiry() {
        tokens.save(StoredTokens("old", "rt-0", Instant.now().plusSeconds(30)))
        store.recordPunch("e100", "CLOCK_IN")
        assertEquals(SyncOutcome.UpToDate, engine().syncOnce())
        assertEquals(1, server.refreshCalls)
    }

    @Test fun revokedSessionStopsSyncButKeepsOutbox() {
        store.recordPunch("e100", "CLOCK_IN")
        server.expireTokens = true
        server.refreshFails = "refresh_invalid"
        val outcome = engine().syncOnce()
        assertIs<SyncOutcome.ReauthRequired>(outcome)
        assertEquals("refresh_invalid", outcome.code)
        assertEquals(1, store.counts()[OutboxState.PENDING])
        store.recordPunch("e100", "CLOCK_OUT") // punching still works offline
        assertEquals(2, store.counts()[OutboxState.PENDING])
    }

    @Test fun clockOffsetIsMeasuredAndAttachedToLaterPunches() {
        server.serverClock = { Instant.now().plusSeconds(7200) } // device is 2h behind
        engine().syncOnce()
        val offset = store.clockOffsetMs()!!
        assertTrue(offset in 7_190_000..7_210_000, "offset=$offset")
        store.recordPunch("e100", "CLOCK_IN")
        val op = store.pendingBatch(1).single()
        assertEquals(offset, op.getJSONObject("payload").getLong("clock_offset_ms"))
    }

    @Test fun manyPunchesAcrossBatchesAndPages() {
        repeat(25) { store.recordPunch(if (it % 2 == 0) "e100" else "e101", if (it % 4 < 2) "CLOCK_IN" else "CLOCK_OUT") }
        assertEquals(SyncOutcome.UpToDate, engine().syncOnce())
        assertEquals((1L..25L).toList(), server.journal.map { it.getLong("seq") })
        assertEquals(25, store.punches().count { it.status == "SYNCED" })
    }

    @Test fun backoffIsJitteredAndCapped() {
        val r = Random(42)
        val samples = (0..30).map { backoffMs(it, 1_000, 60_000, r) }
        assertTrue(samples.all { it in 0..60_000 })
        assertTrue(samples.toSet().size > 20, "jitter should spread retries")
        assertTrue((0..200).map { backoffMs(1, random = r) }.all { it <= 2_000 })
    }

    @Test fun failedTransactionLeavesNoPartialLocalState() {
        runCatching { driver.transaction { tx -> tx.execute("INSERT INTO meta VALUES('x','1')"); error("crash mid-transaction") } }
        assertTrue(driver.transaction { it.query("SELECT * FROM meta WHERE key='x'") }.isEmpty())
    }
}
