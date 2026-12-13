package com.example.punchsync

import java.io.IOException
import java.time.Duration
import java.time.Instant
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock
import kotlin.random.Random

/** Secure credential storage. Android: Keystore-wrapped (KeystoreTokenStore); iOS: Keychain. */
interface TokenStore {
    fun load(): StoredTokens?
    fun save(tokens: StoredTokens)
    fun clear()
}

data class StoredTokens(val accessToken: String, val refreshToken: String, val accessExpiresAt: Instant)

class InMemoryTokenStore(private var value: StoredTokens? = null) : TokenStore {
    override fun load() = value
    override fun save(tokens: StoredTokens) { value = tokens }
    override fun clear() { value = null }
}

sealed interface SyncOutcome {
    data object UpToDate : SyncOutcome
    /** Transient (offline, 5xx, throttled, contention). Caller schedules [delayMs] later; outbox untouched. */
    data class RetryLater(val delayMs: Long, val reason: String) : SyncOutcome
    /** Refresh token invalid/reused, session or device revoked. Punching continues offline; sync stops. */
    data class ReauthRequired(val code: String?) : SyncOutcome
    /** Stopped between steps on request; every completed step is committed, the rest is retried later. */
    data object Cancelled : SyncOutcome
}

class AuthManager(
    private val api: AuthTransport,
    private val store: TokenStore,
    private val now: () -> Instant = Instant::now,
) : TokenProvider {
    private val lock = ReentrantLock()

    fun enroll(code: String, label: String) = save(api.enroll(code, label))

    /** Returns a token valid for at least 60 s, refreshing (single-flight) when needed. Offline-safe: throws IOException. */
    override fun accessToken(forceRefresh: Boolean): String = lock.withLock {
        val t = store.load() ?: throw ApiException(401, "not_enrolled")
        if (!forceRefresh && t.accessExpiresAt.isAfter(now().plusSeconds(60))) return t.accessToken
        save(api.refresh(t.refreshToken)).accessToken
    }

    private fun save(t: Tokens): StoredTokens =
        StoredTokens(t.accessToken, t.refreshToken, now().plusSeconds(t.expiresInSeconds)).also(store::save)
}

private class ServerAskedRetry(val retryAfterMs: Long, reason: String) : IOException(reason)

/**
 * One sync cycle: upload the outbox in FIFO batches, then pull the feed to the head.
 *
 * Owns the algorithm only. Persistence, transport, credentials, retry timing and observation are
 * injected ports; *when* to run is decided by [SyncCoordinator] and a [SchedulingStrategy].
 * Every state change is one repository transaction, so cancellation or a crash between steps
 * leaves a consistent outbox that the next cycle completes (idempotent op_id on the server).
 */
class SyncEngine(
    private val outbox: OutboxRepository,
    private val replica: LocalReplica,
    private val transport: SyncTransport,
    private val tokens: TokenProvider,
    private val retryPolicy: RetryPolicy = FullJitterBackoff(),
    private val observer: SyncObserver = SyncObserver.NONE,
    private val batchSize: Int = 50,
    private val pageSize: Int = 200,
    private val clock: () -> Instant = Instant::now,
) {
    /** Phase I constructor, kept for existing callers. */
    constructor(
        store: PunchStore, api: SyncApi, auth: AuthManager, batchSize: Int = 50,
        clock: () -> Instant = Instant::now, random: Random = Random.Default,
    ) : this(store, store, api, auth, FullJitterBackoff(random = random), SyncObserver.NONE, batchSize, 200, clock)

    private val lock = ReentrantLock()
    @Volatile var consecutiveFailures = 0
        private set

    fun syncOnce(cancel: CancellationSignal = CancellationSignal(), trigger: String? = null): SyncOutcome = lock.withLock {
        val traceId = Trace.newTraceId()
        val started = clock()
        observer.onEvent(SyncEvent.CycleStarted(traceId, trigger))
        try {
            val uploaded = withAuthRetry { token -> pushAll(token, traceId, cancel) }
            val pulled = withAuthRetry { token -> pullAll(token, traceId, cancel) }
            consecutiveFailures = 0
            observer.onEvent(SyncEvent.CycleCompleted(traceId, Duration.between(started, clock()).toMillis(), uploaded, pulled))
            SyncOutcome.UpToDate
        } catch (e: SyncCancelledException) {
            observer.onEvent(SyncEvent.Cancelled(traceId))
            SyncOutcome.Cancelled
        } catch (e: ServerAskedRetry) {
            retry(traceId, e.message ?: "retry", e.retryAfterMs)
        } catch (e: ApiException) {
            when (e.status) {
                401, 403 -> {
                    observer.onEvent(SyncEvent.AuthFailed(traceId, e.code))
                    SyncOutcome.ReauthRequired(e.code)
                }
                else -> retry(traceId, "http ${e.status}", (e.retryAfterSeconds ?: 0) * 1000)
            }
        } catch (e: IOException) {
            retry(traceId, e.javaClass.simpleName, 0)
        } catch (e: org.json.JSONException) {
            retry(traceId, "malformed response", 0)
        } finally {
            outbox.releaseClaimed("interrupted")  // no-op unless a request failed after claiming
        }
    }

    private fun retry(traceId: String, reason: String, serverDelayMs: Long): SyncOutcome {
        consecutiveFailures++
        val delay = maxOf(retryPolicy.delayMs(consecutiveFailures), serverDelayMs)
        observer.onEvent(SyncEvent.RetryScheduled(traceId, delay, reason, consecutiveFailures))
        return SyncOutcome.RetryLater(delay, reason)
    }

    private fun <T> withAuthRetry(block: (String) -> T): T = try {
        block(tokens.accessToken())
    } catch (e: ApiException) {
        if (e.status == 401 && e.code == "token_expired") block(tokens.accessToken(forceRefresh = true)) else throw e
    }

    private fun pushAll(token: String, traceId: String, cancel: CancellationSignal): Int {
        var uploaded = 0
        while (true) {
            cancel.throwIfCancelled()
            val batch = outbox.claimBatch(batchSize)
            if (batch.isEmpty()) return uploaded
            observer.onEvent(SyncEvent.UploadStarted(traceId, batch.size))
            val response = try {
                transport.push(batch.map { it.body }, token, Trace.traceparent(traceId))
            } catch (e: Exception) {
                outbox.releaseClaimed(e.javaClass.simpleName)  // outcome unknown: same op_ids are re-sent later
                throw e
            }
            outbox.applyResults(response.results)
            uploaded += batch.size
            val created = batch.associate { it.opId to it.createdAt }
            var retryAfterMs = 0L
            var deferred = false
            for (r in response.results) when (r.status) {
                "APPLIED", "DUPLICATE" -> observer.onEvent(SyncEvent.OpAcknowledged(traceId, r.opId, r.rev,
                    r.status == "DUPLICATE", created[r.opId]?.let { Duration.between(it, clock()).toMillis() } ?: 0))
                "REJECTED" -> observer.onEvent(SyncEvent.OpRejected(traceId, r.opId, r.code))
                else -> {
                    deferred = true
                    retryAfterMs = maxOf(retryAfterMs, (r.retryAfterSeconds ?: 0) * 1000)
                    observer.onEvent(SyncEvent.OpDeferred(traceId, r.opId, r.status))
                }
            }
            if (deferred) throw ServerAskedRetry(retryAfterMs, "server deferred ops (contention or backend unavailable)")
        }
    }

    private fun pullAll(token: String, traceId: String, cancel: CancellationSignal): Int {
        var pulled = 0
        do {
            cancel.throwIfCancelled()
            val started = clock()
            val page = transport.pull(replica.cursor(), pageSize, token)
            val ended = clock()
            // NTP-style offset estimate: server time minus the midpoint of the request.
            val midpoint = started.toEpochMilli() + (ended.toEpochMilli() - started.toEpochMilli()) / 2
            val offset = Instant.parse(page.serverTime).toEpochMilli() - midpoint
            val reconciled = replica.applyPull(page.changes, page.cursor, offset)
            pulled += page.changes.size
            observer.onEvent(SyncEvent.PullCompleted(traceId, page.changes.size, reconciled, page.cursor))
        } while (page.hasMore)
        return pulled
    }
}
