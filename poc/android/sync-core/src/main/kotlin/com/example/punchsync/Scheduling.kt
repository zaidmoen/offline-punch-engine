package com.example.punchsync

import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit

/** Something that may justify a sync. Strategies decide which ones start a cycle. */
sealed class SyncTrigger(val name: String) {
    data object PunchRecorded : SyncTrigger("punch_recorded")
    data object ConnectivityRegained : SyncTrigger("connectivity_regained")
    data object ConnectivityLost : SyncTrigger("connectivity_lost")
    data object AppForegrounded : SyncTrigger("app_foregrounded")
    data object AppBackgrounded : SyncTrigger("app_backgrounded")
    data object UserActivity : SyncTrigger("user_activity")
    data object BatteryLow : SyncTrigger("battery_low")
    data object BatteryOk : SyncTrigger("battery_ok")
    data object NotificationStreamUp : SyncTrigger("notifications_up")
    data object NotificationStreamDown : SyncTrigger("notifications_down")
    data object Manual : SyncTrigger("manual")
    data object Timer : SyncTrigger("timer")
    data class ServerNotification(val rev: Long) : SyncTrigger("server_notification")
}

data class DeviceConditions(
    val online: Boolean = true,
    val foreground: Boolean = true,
    val batteryLow: Boolean = false,
    val notificationsConnected: Boolean = false,
)

/** Read-only view a strategy decides on. */
data class SchedulerState(
    val conditions: DeviceConditions,
    val pendingOps: Int,
    val cursor: Long,
    val consecutiveFailures: Int,
    val nowMs: Long,
    val lastUserActivityMs: Long,
)

/**
 * Strategy pattern: decides *when* to sync. It cannot affect *what* a sync does, so every strategy
 * keeps the same correctness guarantees (verified by SchedulingStrategyContractTest). Rules that
 * must hold for all strategies (offline, failure backoff, retry budget, re-auth) live in
 * [SyncCoordinator], not here.
 */
interface SchedulingStrategy {
    val name: String
    /** Should this trigger start a sync now? (Timer always does.) */
    fun syncOn(trigger: SyncTrigger, state: SchedulerState): Boolean
    /** Delay until the next automatic sync after a successful one, or null to wait for a trigger. */
    fun nextDelayMs(state: SchedulerState): Long?
    /**
     * Minimum spacing of notification-driven cycles. At high write rates every hint would otherwise
     * cost one pull per device (measured: more requests than 5 s polling); a short debounce turns a
     * burst of commits into one pull. 0 = pull on every hint.
     */
    fun notificationDebounceMs(): Long = 0
}

/** Only the "Sync now" button. Useful for kiosks under operator control and as the baseline in tests. */
class ManualStrategy : SchedulingStrategy {
    override val name = "manual"
    override fun syncOn(trigger: SyncTrigger, state: SchedulerState) = trigger is SyncTrigger.Manual
    override fun nextDelayMs(state: SchedulerState): Long? = null
}

/** Phase I behaviour: a fixed interval. The baseline for request-volume comparisons. */
class PollingStrategy(private val intervalMs: Long = 30_000) : SchedulingStrategy {
    override val name = "polling"
    override fun syncOn(trigger: SyncTrigger, state: SchedulerState) = trigger is SyncTrigger.Manual
    override fun nextDelayMs(state: SchedulerState) = intervalMs
}

/** Pull when the server says the feed moved; poll rarely as a safety net for lost notifications. */
class EventDrivenStrategy(
    private val fallbackPollMs: Long = 5 * 60_000,
    private val disconnectedPollMs: Long = 60_000,
    private val debounceMs: Long = 2_000,
) : SchedulingStrategy {
    override val name = "event_driven"
    override fun notificationDebounceMs() = debounceMs
    override fun syncOn(trigger: SyncTrigger, state: SchedulerState) = when (trigger) {
        is SyncTrigger.ServerNotification -> trigger.rev > state.cursor  // duplicates and stale hints ignored
        SyncTrigger.Manual, SyncTrigger.PunchRecorded, SyncTrigger.ConnectivityRegained,
        SyncTrigger.NotificationStreamUp -> true  // reconnect: catch up on anything missed while down
        else -> false
    }
    override fun nextDelayMs(state: SchedulerState) =
        if (state.conditions.notificationsConnected) fallbackPollMs else disconnectedPollMs
}

data class AdaptiveConfig(
    val pendingRetryMs: Long = 2_000,
    val activePullMs: Long = 15_000,
    val idlePullMs: Long = 60_000,
    val backgroundPullMs: Long = 15 * 60_000,  // WorkManager's minimum periodic interval
    val notifiedFallbackMs: Long = 5 * 60_000,
    val activeWindowMs: Long = 2 * 60_000,
    val batteryLowFactor: Long = 4,
    val notificationDebounceMs: Long = 2_000,
)

/**
 * Adapts to the device: uploads first, frequent pulls only while someone is using the kiosk,
 * long intervals when idle, in the background or on low battery, and rare safety-net polls while
 * a notification stream is connected.
 */
class AdaptiveStrategy(private val config: AdaptiveConfig = AdaptiveConfig()) : SchedulingStrategy {
    override val name = "adaptive"
    override fun notificationDebounceMs() = config.notificationDebounceMs

    override fun syncOn(trigger: SyncTrigger, state: SchedulerState) = when (trigger) {
        is SyncTrigger.ServerNotification -> trigger.rev > state.cursor
        SyncTrigger.Manual, SyncTrigger.PunchRecorded, SyncTrigger.ConnectivityRegained,
        SyncTrigger.AppForegrounded, SyncTrigger.NotificationStreamUp -> true
        else -> false
    }

    override fun nextDelayMs(state: SchedulerState): Long {
        if (state.pendingOps > 0) return config.pendingRetryMs  // punches recorded during the last cycle
        val c = state.conditions
        var delay = when {
            !c.foreground -> config.backgroundPullMs
            state.nowMs - state.lastUserActivityMs < config.activeWindowMs -> config.activePullMs
            else -> config.idlePullMs
        }
        if (c.notificationsConnected) delay = maxOf(delay, config.notifiedFallbackMs)
        if (c.batteryLow) delay *= config.batteryLowFactor
        return delay
    }
}

fun interface Cancellable { fun cancel() }

/** Clock and executor port. Production: [ExecutorTaskScheduler]; tests: a virtual-time scheduler. */
interface TaskScheduler {
    fun nowMs(): Long
    fun execute(task: () -> Unit)
    fun schedule(delayMs: Long, task: () -> Unit): Cancellable
}

class ExecutorTaskScheduler(
    private val executor: ScheduledExecutorService = Executors.newSingleThreadScheduledExecutor { r ->
        Thread(r, "punch-sync").apply { isDaemon = true }
    },
) : TaskScheduler {
    override fun nowMs() = System.currentTimeMillis()
    override fun execute(task: () -> Unit) { executor.execute(task) }
    override fun schedule(delayMs: Long, task: () -> Unit): Cancellable {
        val f = executor.schedule(task, delayMs, TimeUnit.MILLISECONDS)
        return Cancellable { f.cancel(false) }
    }
}

/** Runs one sync cycle. Production: SyncEngine::syncOnce. */
fun interface SyncRunner {
    fun run(cancel: CancellationSignal, trigger: String): SyncOutcome
}

/**
 * Single-flight coordinator: at most one cycle at a time per process; triggers that arrive during
 * a cycle are coalesced into one follow-up cycle. Enforces, for every strategy:
 *  - offline: no network attempts until connectivity returns (punching continues locally);
 *  - failure backoff (from the engine's RetryPolicy), reset by success or regained connectivity;
 *  - a retry budget on automatic attempts; Manual bypasses backoff and budget;
 *  - after ReauthRequired, nothing automatic until [onReauthenticated].
 */
class SyncCoordinator(
    private val runner: SyncRunner,
    private val strategy: SchedulingStrategy,
    private val scheduler: TaskScheduler,
    private val status: () -> OutboxDiagnostics,
    private val budget: RetryBudget? = RetryBudget(maxAttempts = 30, windowMs = 10 * 60_000),
    private val observer: SyncObserver = SyncObserver.NONE,
    initial: DeviceConditions = DeviceConditions(),
) {
    private var conditions = initial
    private var failures = 0
    private var retryAtMs = 0L
    private var lastActivityMs = scheduler.nowMs()
    private var running = false
    private var rerun: SyncTrigger? = null
    private var reauthRequired = false
    private var stopped = false
    private var timer: Cancellable? = null
    private var timerDueMs = Long.MAX_VALUE
    private var lastCycleStartMs = Long.MIN_VALUE / 2
    private var cancel: CancellationSignal? = null
    var cyclesStarted = 0
        private set

    val currentConditions get() = synchronized(this) { conditions }
    val isReauthRequired get() = synchronized(this) { reauthRequired }

    fun start() = synchronized(this) { rescheduleLocked() }

    fun trigger(t: SyncTrigger) {
        val start: Boolean
        synchronized(this) {
            if (stopped) return
            observe(t)
            val wants = t is SyncTrigger.Timer || strategy.syncOn(t, stateLocked())
            if (!wants) { rescheduleLocked(); return }
            // Debounce before the gate: a deferred hint must not consume retry budget.
            val debounceUntil = lastCycleStartMs + strategy.notificationDebounceMs()
            if (t is SyncTrigger.ServerNotification && (running || scheduler.nowMs() < debounceUntil)) {
                if (!running) armLocked(debounceUntil - scheduler.nowMs()) else rerun = rerun ?: t
                return
            }
            val skip = gateLocked(t)
            if (skip != null) {
                observer.onEvent(SyncEvent.SyncSkipped(t.name, skip))
                rescheduleLocked()
                return
            }
            if (running) { rerun = if (rerun is SyncTrigger.Manual) rerun else t; return }
            running = true
            lastCycleStartMs = scheduler.nowMs()
            cyclesStarted++
            cancelTimerLocked()
            cancel = CancellationSignal()
            start = true
        }
        if (start) scheduler.execute { runCycle(t) }
    }

    fun onReauthenticated() {
        synchronized(this) { reauthRequired = false; failures = 0; retryAtMs = 0 }
        trigger(SyncTrigger.Manual)
    }

    /** Stops scheduling and asks a running cycle to stop at its next step boundary. */
    fun stop() = synchronized(this) {
        stopped = true
        cancelTimerLocked()
        cancel?.cancel()
    }

    private fun runCycle(t: SyncTrigger) {
        val signal = synchronized(this) { cancel!! }
        val outcome = try {
            runner.run(signal, t.name)
        } catch (e: RuntimeException) {
            SyncOutcome.RetryLater(FullJitterBackoff().delayMs(failures + 1), "unexpected: ${e.javaClass.simpleName}")
        }
        val next: SyncTrigger?
        synchronized(this) {
            running = false
            val now = scheduler.nowMs()
            when (outcome) {
                SyncOutcome.UpToDate -> { failures = 0; retryAtMs = 0 }
                is SyncOutcome.RetryLater -> { failures++; retryAtMs = now + outcome.delayMs }
                is SyncOutcome.ReauthRequired -> reauthRequired = true
                SyncOutcome.Cancelled -> Unit
            }
            next = rerun.also { rerun = null }
            if (next == null || stopped) rescheduleLocked()
        }
        if (next != null && !stopped) trigger(next)
    }

    private fun observe(t: SyncTrigger) {
        conditions = when (t) {
            SyncTrigger.ConnectivityRegained -> { retryAtMs = 0; conditions.copy(online = true) }  // backoff reset rule
            SyncTrigger.ConnectivityLost -> conditions.copy(online = false, notificationsConnected = false)
            SyncTrigger.AppForegrounded -> { lastActivityMs = scheduler.nowMs(); conditions.copy(foreground = true) }
            SyncTrigger.AppBackgrounded -> conditions.copy(foreground = false)
            SyncTrigger.BatteryLow -> conditions.copy(batteryLow = true)
            SyncTrigger.BatteryOk -> conditions.copy(batteryLow = false)
            SyncTrigger.NotificationStreamUp -> conditions.copy(notificationsConnected = true)
            SyncTrigger.NotificationStreamDown -> conditions.copy(notificationsConnected = false)
            SyncTrigger.UserActivity, SyncTrigger.PunchRecorded -> { lastActivityMs = scheduler.nowMs(); conditions }
            is SyncTrigger.ServerNotification -> { observer.onEvent(SyncEvent.NotificationReceived(t.rev)); conditions }
            else -> conditions
        }
    }

    private fun gateLocked(t: SyncTrigger): String? {
        val manual = t is SyncTrigger.Manual
        val now = scheduler.nowMs()
        return when {
            manual -> null
            reauthRequired -> "reauth_required"
            !conditions.online -> "offline"
            now < retryAtMs -> "backoff"
            budget != null && !budget.tryAcquire(now) -> "budget_exhausted"
            else -> null
        }
    }

    private fun stateLocked(): SchedulerState {
        val d = status()
        return SchedulerState(conditions, d.pending, d.cursor, failures, scheduler.nowMs(), lastActivityMs)
    }

    /**
     * Arms the next automatic sync. An already-armed earlier timer is kept: otherwise a stream of
     * triggers that do not start a sync (user activity every few seconds) would keep pushing the
     * safety-net poll into the future and it would never run.
     */
    private fun rescheduleLocked() {
        if (stopped || reauthRequired || !conditions.online || running) { cancelTimerLocked(); return }
        val now = scheduler.nowMs()
        val state = stateLocked()
        val delay: Long? = when {
            retryAtMs > now -> retryAtMs - now
            failures > 0 && state.pendingOps > 0 -> 0L
            else -> strategy.nextDelayMs(state)
        }?.let { maxOf(it, budget?.waitMs(now) ?: 0) }
        if (delay == null) { cancelTimerLocked(); return }
        armLocked(delay)
    }

    private fun armLocked(delay: Long) {
        val due = scheduler.nowMs() + delay
        if (timer != null && timerDueMs <= due) return
        cancelTimerLocked()
        timerDueMs = due
        timer = scheduler.schedule(delay) {
            synchronized(this) { timer = null; timerDueMs = Long.MAX_VALUE }
            trigger(SyncTrigger.Timer)
        }
    }

    private fun cancelTimerLocked() {
        timer?.cancel()
        timer = null
        timerDueMs = Long.MAX_VALUE
    }
}
