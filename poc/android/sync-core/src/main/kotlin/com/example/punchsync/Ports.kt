package com.example.punchsync

import org.json.JSONObject
import java.time.Instant

/*
 * Ports used by SyncEngine (dependency inversion). Each one has at least two implementations in
 * this repository or its tests; that is the bar for introducing an interface here.
 *
 * Transactions stay inside the repository implementation: "claim a batch", "apply results" and
 * "apply a pulled page" are each one SQLite transaction. Splitting them across interfaces would
 * let a caller break atomicity, so the interfaces expose units of work, not tables.
 */

/** One claimed outbox entry, ready to upload. */
data class OutboxEntry(val opId: String, val seq: Long, val body: JSONObject, val createdAt: Instant, val attempts: Int)

/** Durable FIFO queue of local operations (transactional outbox). */
interface OutboxRepository {
    /** Moves the oldest uploadable ops to UPLOADING and returns them in seq order. Empty when another upload is in flight. */
    fun claimBatch(limit: Int): List<OutboxEntry>
    /** Records per-op server results atomically. */
    fun applyResults(results: List<OpResult>)
    /** Returns ops still UPLOADING (request failed or cancelled) to RETRY_SCHEDULED. */
    fun releaseClaimed(reason: String): Int
    fun diagnostics(): OutboxDiagnostics
}

/** Local replica of the authoritative feed. */
interface LocalReplica {
    fun cursor(): Long
    /** Installs a page, advances the cursor and removes reconciled ops, atomically. Returns ops reconciled. */
    fun applyPull(changes: List<JSONObject>, cursor: Long, serverOffsetMs: Long?): Int
}

/** Credentials for sync calls; refreshes as needed. */
interface TokenProvider {
    fun accessToken(forceRefresh: Boolean = false): String
}

/** Device enrollment and token refresh endpoints. */
interface AuthTransport {
    fun enroll(enrollmentCode: String, deviceLabel: String): Tokens
    fun refresh(refreshToken: String): Tokens
}

/** Sync endpoints. Implementations: HttpSyncApi (production), FakeServer (tests). */
interface SyncTransport {
    /**
     * One method, not an overload pair: a decorator that overrode only an older two-argument push
     * was silently bypassed when the engine called the traced variant (caught by LiveApiTest).
     */
    fun push(ops: List<JSONObject>, accessToken: String, traceparent: String? = null): PushResponse
    fun pull(cursor: Long, limit: Int, accessToken: String): PullResponse
}

data class OutboxDiagnostics(
    val byState: Map<OpState, Int>,
    val oldestUnacknowledgedAgeMs: Long?,
    val maxAttempts: Int,
    /** Ops whose attempts reached the "needs attention" threshold. They keep retrying; nothing is dropped. */
    val stuck: Int,
    val cursor: Long,
) {
    val pending get() = byState.filterKeys { it.coarse == OutboxState.PENDING }.values.sum()
    val awaitingReconciliation get() = byState[OpState.ACKED] ?: 0
    val rejected get() = byState[OpState.REJECTED] ?: 0
}
