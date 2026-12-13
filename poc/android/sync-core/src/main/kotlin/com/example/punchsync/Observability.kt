package com.example.punchsync

import java.security.SecureRandom

/**
 * Sync lifecycle events (observer pattern). The engine and coordinator publish; metrics, logging
 * and UI diagnostics subscribe. Events carry operational identifiers (trace id, op id) but never
 * tokens or employee data, so any observer may log them.
 */
sealed interface SyncEvent {
    data class CycleStarted(val traceId: String, val trigger: String?) : SyncEvent
    data class UploadStarted(val traceId: String, val ops: Int) : SyncEvent
    data class OpAcknowledged(val traceId: String, val opId: String, val rev: Long?, val duplicate: Boolean, val localAgeMs: Long) : SyncEvent
    data class OpRejected(val traceId: String, val opId: String, val code: String?) : SyncEvent
    data class OpDeferred(val traceId: String, val opId: String, val status: String) : SyncEvent
    data class PullCompleted(val traceId: String, val changes: Int, val reconciled: Int, val cursor: Long) : SyncEvent
    data class CycleCompleted(val traceId: String, val durationMs: Long, val uploaded: Int, val pulled: Int) : SyncEvent
    data class RetryScheduled(val traceId: String, val delayMs: Long, val reason: String, val consecutiveFailures: Int) : SyncEvent
    data class AuthFailed(val traceId: String, val code: String?) : SyncEvent
    data class Cancelled(val traceId: String) : SyncEvent
    data class NotificationReceived(val rev: Long) : SyncEvent
    data class SyncSkipped(val trigger: String, val reason: String) : SyncEvent
}

fun interface SyncObserver {
    fun onEvent(event: SyncEvent)

    companion object {
        val NONE = SyncObserver { }
        fun all(vararg observers: SyncObserver) = SyncObserver { e -> observers.forEach { it.onEvent(e) } }
    }
}

/** W3C trace context: one trace per sync cycle, one span per request. */
object Trace {
    private val random = SecureRandom()
    private fun hex(bytes: Int) = ByteArray(bytes).also(random::nextBytes).joinToString("") { "%02x".format(it) }
    fun newTraceId() = hex(16)
    fun traceparent(traceId: String) = "00-$traceId-${hex(8)}-01"
}

/**
 * In-process client metrics. Counters plus bounded latency samples (percentiles are computed on
 * the last [window] samples). An app exports [snapshot] to its telemetry backend periodically.
 */
class SyncMetrics(private val window: Int = 1_024) : SyncObserver {
    private val counters = linkedMapOf<String, Long>()
    private val samples = mutableMapOf<String, ArrayDeque<Long>>()

    @Synchronized override fun onEvent(event: SyncEvent) {
        when (event) {
            is SyncEvent.CycleStarted -> inc("cycles_started")
            is SyncEvent.CycleCompleted -> { inc("cycles_succeeded"); sample("cycle_ms", event.durationMs) }
            is SyncEvent.OpAcknowledged -> {
                inc(if (event.duplicate) "ops_duplicate" else "ops_applied")
                sample("ack_latency_ms", event.localAgeMs)
            }
            is SyncEvent.OpRejected -> inc("ops_rejected")
            is SyncEvent.OpDeferred -> inc("ops_deferred")
            is SyncEvent.RetryScheduled -> inc("retries_scheduled")
            is SyncEvent.AuthFailed -> inc("auth_failures")
            is SyncEvent.PullCompleted -> { inc("pull_pages"); add("changes_pulled", event.changes.toLong()) }
            is SyncEvent.NotificationReceived -> inc("notifications_received")
            is SyncEvent.SyncSkipped -> inc("skipped_" + event.reason)
            is SyncEvent.Cancelled -> inc("cycles_cancelled")
            is SyncEvent.UploadStarted -> add("ops_uploaded", event.ops.toLong())
        }
    }

    @Synchronized fun counter(name: String) = counters[name] ?: 0L

    @Synchronized fun percentile(name: String, p: Double): Long? {
        val values = samples[name]?.sorted() ?: return null
        if (values.isEmpty()) return null
        return values[((p / 100.0) * (values.size - 1)).let { kotlin.math.round(it).toInt() }]
    }

    /** Counters, latency percentiles and outbox gauges in one flat map (low-cardinality names only). */
    fun snapshot(outbox: OutboxDiagnostics? = null): Map<String, Long> = synchronized(this) {
        val out = LinkedHashMap(counters)
        for (name in samples.keys) for (p in listOf(50.0, 95.0, 99.0)) percentile(name, p)?.let { out["${name}_p${p.toInt()}"] = it }
        outbox?.let {
            out["outbox_pending"] = it.pending.toLong()
            out["outbox_awaiting_reconciliation"] = it.awaitingReconciliation.toLong()
            out["outbox_rejected"] = it.rejected.toLong()
            out["outbox_stuck"] = it.stuck.toLong()
            it.oldestUnacknowledgedAgeMs?.let { age -> out["outbox_oldest_pending_age_ms"] = age }
        }
        out
    }

    private fun inc(name: String) = add(name, 1)
    private fun add(name: String, n: Long) { counters[name] = (counters[name] ?: 0) + n }
    private fun sample(name: String, v: Long) {
        val q = samples.getOrPut(name) { ArrayDeque() }
        q.addLast(v)
        if (q.size > window) q.removeFirst()
    }
}
