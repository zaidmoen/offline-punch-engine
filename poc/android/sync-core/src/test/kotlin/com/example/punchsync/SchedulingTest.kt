package com.example.punchsync

import java.io.File
import java.nio.file.Files
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

private fun diag(pending: Int = 0, cursor: Long = 0) =
    OutboxDiagnostics(mapOf(OpState.PENDING to pending), null, 0, 0, cursor)

class AdaptiveStrategyTest {
    private val cfg = AdaptiveConfig()
    private val adaptive = AdaptiveStrategy(cfg)
    private fun state(pending: Int = 0, foreground: Boolean = true, idleMs: Long = 0, battery: Boolean = false, notif: Boolean = false) =
        SchedulerState(DeviceConditions(true, foreground, battery, notif), pending, 0, 0, nowMs = 1_000_000, lastUserActivityMs = 1_000_000 - idleMs)

    @Test fun policyTable() {
        assertEquals(cfg.pendingRetryMs, adaptive.nextDelayMs(state(pending = 3)))
        assertEquals(cfg.activePullMs, adaptive.nextDelayMs(state(idleMs = 10_000)))
        assertEquals(cfg.idlePullMs, adaptive.nextDelayMs(state(idleMs = 10 * 60_000)))
        assertEquals(cfg.backgroundPullMs, adaptive.nextDelayMs(state(foreground = false)))
        assertEquals(cfg.notifiedFallbackMs, adaptive.nextDelayMs(state(notif = true)))
        assertEquals(cfg.idlePullMs * cfg.batteryLowFactor, adaptive.nextDelayMs(state(idleMs = 10 * 60_000, battery = true)))
    }

    @Test fun notificationsOnlyTriggerWhenAhead() {
        val s = state().copy(cursor = 10)
        assertTrue(adaptive.syncOn(SyncTrigger.ServerNotification(11), s))
        assertTrue(!adaptive.syncOn(SyncTrigger.ServerNotification(10), s))  // duplicate
        assertTrue(!adaptive.syncOn(SyncTrigger.ServerNotification(7), s))   // stale / reordered
    }
}

class SyncCoordinatorTest {
    private val clock = VirtualScheduler()
    private val outcomes = ArrayDeque<SyncOutcome>()
    private val runs = mutableListOf<String>()
    private var pending = 0
    private val runner = SyncRunner { _, trigger -> runs += trigger; outcomes.removeFirstOrNull() ?: SyncOutcome.UpToDate }

    private fun coordinator(strategy: SchedulingStrategy = AdaptiveStrategy(), budget: RetryBudget? = null, online: Boolean = true) =
        SyncCoordinator(runner, strategy, clock, { diag(pending) }, budget, initial = DeviceConditions(online = online)).also { it.start() }

    @Test fun offlineDeviceMakesNoNetworkAttemptsUntilConnectivityReturns() {
        val c = coordinator(online = false)
        pending = 3
        c.trigger(SyncTrigger.PunchRecorded)
        clock.advance(60 * 60_000)
        assertEquals(emptyList(), runs)
        assertNull(clock.nextTimerIn(), "no timers while offline")
        c.trigger(SyncTrigger.ConnectivityRegained)
        clock.runReady()
        assertEquals(listOf("connectivity_regained"), runs)
    }

    @Test fun failuresBackOffAndSuccessOrConnectivityResetsTheBackoff() {
        val c = coordinator()
        pending = 1
        outcomes += SyncOutcome.RetryLater(30_000, "http 503")
        c.trigger(SyncTrigger.PunchRecorded); clock.runReady()
        c.trigger(SyncTrigger.PunchRecorded); clock.runReady()          // inside backoff: skipped
        assertEquals(1, runs.size)
        assertEquals(30_000, clock.nextTimerIn())
        c.trigger(SyncTrigger.ConnectivityRegained); clock.runReady()   // reset rule: try now
        assertEquals(2, runs.size)
    }

    @Test fun retryBudgetBoundsAutomaticAttemptsButNotManualOnes() {
        val c = coordinator(budget = RetryBudget(maxAttempts = 3, windowMs = 60_000))
        pending = 1
        repeat(10) {
            outcomes += SyncOutcome.RetryLater(0, "flapping")
            c.trigger(SyncTrigger.ConnectivityRegained); clock.runReady()
        }
        assertEquals(3, runs.size)
        c.trigger(SyncTrigger.Manual); clock.runReady()
        assertEquals(4, runs.size)
        clock.advance(61_000)  // window slides: automatic attempts resume
        assertTrue(runs.size > 4)
    }

    @Test fun reauthRequiredStopsAutomaticSyncUntilReauthenticated() {
        val c = coordinator()
        outcomes += SyncOutcome.ReauthRequired("session_revoked")
        c.trigger(SyncTrigger.PunchRecorded); clock.runReady()
        clock.advance(24 * 3_600_000)
        c.trigger(SyncTrigger.PunchRecorded); clock.runReady()
        assertEquals(1, runs.size)
        c.onReauthenticated(); clock.runReady()
        assertEquals(2, runs.size)
    }

    @Test fun eventDrivenIgnoresDuplicateNotificationsAndRecoversLostOnesByFallbackPoll() {
        val c = coordinator(EventDrivenStrategy(fallbackPollMs = 300_000, disconnectedPollMs = 60_000))
        c.trigger(SyncTrigger.NotificationStreamUp); clock.runReady()
        val afterConnect = runs.size
        c.trigger(SyncTrigger.ServerNotification(0)); clock.runReady()   // not ahead of cursor 0
        assertEquals(afterConnect, runs.size)
        repeat(29) { clock.advance(10_000); c.trigger(SyncTrigger.UserActivity) }  // must not postpone the safety net
        clock.advance(9_000)
        assertEquals(afterConnect, runs.size)
        clock.advance(2_000)  // a notification was lost: the fallback poll still runs
        assertEquals(afterConnect + 1, runs.size)
        assertEquals("timer", runs.last())
    }

    @Test fun notificationBurstsAreDebouncedIntoOnePull() {
        val c = coordinator(EventDrivenStrategy(debounceMs = 2_000))
        c.trigger(SyncTrigger.ServerNotification(1)); clock.runReady()         // t=0: pull now
        clock.advance(300); c.trigger(SyncTrigger.ServerNotification(2)); clock.runReady()
        clock.advance(300); c.trigger(SyncTrigger.ServerNotification(3)); clock.runReady()
        assertEquals(1, runs.size, "hints inside the debounce window do not pull immediately")
        clock.advance(1_400)                                                    // t=2000: one pull for the burst
        assertEquals(2, runs.size)
        assertEquals("timer", runs.last())
    }

    @Test fun debouncedHintsDoNotConsumeTheRetryBudget() {
        val skipped = mutableListOf<String>()
        val c = SyncCoordinator(runner, EventDrivenStrategy(debounceMs = 2_000), clock, { diag() },
            RetryBudget(maxAttempts = 30, windowMs = 600_000), SyncObserver { e -> if (e is SyncEvent.SyncSkipped) skipped += e.reason })
        c.start()
        repeat(60) { i -> c.trigger(SyncTrigger.ServerNotification(i + 1L)); clock.runReady(); clock.advance(500) }
        // 60 hints in 30 s: about one pull per 2 s. If deferred hints consumed budget slots, the
        // budget of 30 would be gone after 15 s and pulls would stop.
        assertEquals(emptyList(), skipped)
        assertTrue(runs.size in 14..16, "one pull per debounce window: ${runs.size}")
    }

    @Test fun triggersDuringACycleAreCoalescedIntoOneFollowUp() {
        lateinit var c: SyncCoordinator
        val nested = SyncRunner { _, trigger ->
            runs += trigger
            if (runs.size == 1) repeat(5) { c.trigger(SyncTrigger.Manual) }  // arrive mid-cycle
            SyncOutcome.UpToDate
        }
        c = SyncCoordinator(nested, ManualStrategy(), clock, { diag() }, null)
        c.trigger(SyncTrigger.Manual); clock.runReady()
        assertEquals(listOf("manual", "manual"), runs)
    }
}

/** Single-flight under real threads: many concurrent triggers, never two cycles at once. */
class SingleFlightConcurrencyTest {
    @Test fun neverOverlapsAndCoalesces() {
        val active = AtomicInteger()
        val maxActive = AtomicInteger()
        val cycles = AtomicInteger()
        val runner = SyncRunner { _, _ ->
            val n = active.incrementAndGet()
            maxActive.accumulateAndGet(n) { a, b -> maxOf(a, b) }
            Thread.sleep(5)
            cycles.incrementAndGet()
            active.decrementAndGet()
            SyncOutcome.UpToDate
        }
        val scheduler = ExecutorTaskScheduler(Executors.newScheduledThreadPool(4))
        val c = SyncCoordinator(runner, ManualStrategy(), scheduler, { diag() }, null)
        val pool = Executors.newFixedThreadPool(8)
        val go = CountDownLatch(1)
        repeat(200) { pool.execute { go.await(); c.trigger(SyncTrigger.Manual) } }
        go.countDown()
        pool.shutdown(); pool.awaitTermination(10, TimeUnit.SECONDS)
        Thread.sleep(300)
        assertEquals(1, maxActive.get(), "cycles overlapped")
        assertTrue(cycles.get() in 1..199, "200 triggers coalesced into ${cycles.get()} cycles")
    }
}

/**
 * Liskov contract for SchedulingStrategy: whichever strategy decides *when* to sync, the same fault
 * scenario converges to the same server state — every punch exactly once, FIFO, outbox drained.
 */
class SchedulingStrategyContractTest {
    private val dir = Files.createTempDirectory("contract").toFile()
    @AfterTest fun cleanup() { dir.deleteRecursively() }

    private val strategies = listOf(ManualStrategy(), PollingStrategy(30_000), EventDrivenStrategy(), AdaptiveStrategy())

    @Test fun everyStrategyPreservesCorrectness() {
        for (strategy in strategies) {
            val server = FakeServer()
            val driver = JdbcSqlDriver(File(dir, "${strategy.name}.sqlite").absolutePath)
            val store = PunchStore(driver)
            val tokens = InMemoryTokenStore(StoredTokens("at", "rt", Instant.now().plusSeconds(86_400)))
            val engine = SyncEngine(store, server, AuthManager(server, tokens), batchSize = 2, random = Random(7))
            val clock = VirtualScheduler()
            val c = SyncCoordinator({ cancel, t -> engine.syncOnce(cancel, t) }, strategy, clock, store::diagnostics, null,
                initial = DeviceConditions(online = false))
            c.start()
            val ids = (1..7).map { store.recordPunch("e10${it % 2}", if (it % 2 == 0) "CLOCK_OUT" else "CLOCK_IN").also { c.trigger(SyncTrigger.PunchRecorded) } }
            server.failNextRequests = 2
            server.loseNextResponses = 1
            c.trigger(SyncTrigger.ConnectivityRegained); clock.advance(10 * 60_000)
            c.trigger(SyncTrigger.ServerNotification(99)); clock.advance(10 * 60_000)
            c.trigger(SyncTrigger.Manual); clock.advance(10 * 60_000)
            c.trigger(SyncTrigger.Manual); clock.runReady()
            assertEquals(ids, server.journal.map { it.getString("punch_id") }, strategy.name)
            assertEquals((1L..7L).toList(), server.journal.map { it.getLong("seq") }, strategy.name)
            assertEquals(0, store.diagnostics().pending + store.diagnostics().awaitingReconciliation, strategy.name)
            assertTrue(store.punches().all { it.status == "SYNCED" }, strategy.name)
            c.stop()
            driver.close()
        }
    }
}
