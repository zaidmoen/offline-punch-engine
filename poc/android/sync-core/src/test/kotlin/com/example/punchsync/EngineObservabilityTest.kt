package com.example.punchsync

import org.json.JSONObject
import java.io.File
import java.nio.file.Files
import java.time.Instant
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class EngineObservabilityTest {
    private val dir = Files.createTempDirectory("obs").toFile()
    private val driver = JdbcSqlDriver(File(dir, "o.sqlite").absolutePath)
    private val store = PunchStore(driver)
    private val server = FakeServer()
    private val auth = AuthManager(server, InMemoryTokenStore(StoredTokens("at", "rt", Instant.now().plusSeconds(3600))))
    private val events = mutableListOf<SyncEvent>()
    private val metrics = SyncMetrics()

    @AfterTest fun cleanup() { driver.close(); dir.deleteRecursively() }

    private fun engine(transport: SyncTransport = server, batch: Int = 50) = SyncEngine(store, store, transport, auth,
        FullJitterBackoff(random = Random(3)), SyncObserver.all({ events += it }, metrics), batchSize = batch)

    @Test fun lifecycleEventsMetricsAndTraceContextArePublished() {
        repeat(3) { store.recordPunch("e100", "CLOCK_IN") }
        assertEquals(SyncOutcome.UpToDate, engine().syncOnce(trigger = "manual"))
        val started = events.filterIsInstance<SyncEvent.CycleStarted>().single()
        assertEquals("manual", started.trigger)
        assertTrue(server.lastTraceparent!!.matches(Regex("00-${started.traceId}-[0-9a-f]{16}-01")))
        assertEquals(3, events.filterIsInstance<SyncEvent.OpAcknowledged>().count { !it.duplicate })
        assertEquals(3, events.filterIsInstance<SyncEvent.PullCompleted>().sumOf { it.reconciled })
        val snap = metrics.snapshot(store.diagnostics())
        assertEquals(3, snap["ops_applied"]); assertEquals(1, snap["cycles_succeeded"]); assertEquals(0, snap["outbox_pending"])
        assertNotNull(snap["ack_latency_ms_p99"])
        assertTrue(snap.keys.none { it.contains("e100") || it.contains("op-") }, "no high-cardinality metric names")
    }

    @Test fun serverRetryAfterIsHonouredAndDeferredOpsStayQueued() {
        repeat(2) { store.recordPunch("e100", "CLOCK_IN") }
        val throttled = object : SyncTransport by server {
            override fun push(ops: List<JSONObject>, accessToken: String, traceparent: String?) = PushResponse(
                listOf(OpResult(ops[0].getString("op_id"), "RETRY", null, "BACKEND_UNAVAILABLE", retryAfterSeconds = 45),
                    OpResult(ops[1].getString("op_id"), "NOT_ATTEMPTED", null, null)), Instant.now().toString())
        }
        val outcome = engine(throttled).syncOnce()
        assertIs<SyncOutcome.RetryLater>(outcome)
        assertTrue(outcome.delayMs >= 45_000, "Retry-After respected: ${outcome.delayMs}")
        assertEquals(2, store.diagnostics().byState[OpState.RETRY_SCHEDULED])
        assertEquals(SyncOutcome.UpToDate, engine().syncOnce())
        assertEquals(2, server.journal.size)
    }

    @Test fun cancellationBetweenBatchesLeavesAConsistentOutbox() {
        repeat(6) { store.recordPunch("e100", "CLOCK_IN") }
        val cancel = CancellationSignal()
        val cancelling = object : SyncTransport by server {
            override fun push(ops: List<JSONObject>, accessToken: String, traceparent: String?) =
                server.push(ops, accessToken, traceparent).also { cancel.cancel() }  // cancel after the first batch commits
        }
        assertEquals(SyncOutcome.Cancelled, engine(cancelling, batch = 2).syncOnce(cancel))
        val d = store.diagnostics()
        assertEquals(2, d.awaitingReconciliation)      // first batch acknowledged, not yet pulled
        assertEquals(4, d.byState[OpState.PENDING])   // never claimed
        assertEquals(0, d.byState[OpState.UPLOADING])
        assertEquals(SyncOutcome.UpToDate, engine(batch = 2).syncOnce())
        assertEquals(6, server.journal.size)
        assertEquals(6, server.journal.map { it.getString("punch_id") }.toSet().size)
    }

    @Test fun diagnosticsReportAgeAttemptsAndStuckOps() {
        var now = Instant.parse("2026-01-01T00:00:00Z")
        driver.transaction { it.execute("DELETE FROM meta") }
        val timed = PunchStore(driver, { now }, stuckAfterAttempts = 3)
        timed.recordPunch("e100", "CLOCK_IN")
        now = now.plusSeconds(600)
        repeat(3) { timed.claimBatch(1); timed.releaseClaimed("IOException") }
        val d = timed.diagnostics()
        assertEquals(600_000, d.oldestUnacknowledgedAgeMs)
        assertEquals(3, d.maxAttempts)
        assertEquals(1, d.stuck)
        assertEquals(1, d.pending)  // stuck ops keep retrying: they are flagged, never dropped
    }
}
