package com.example.punchsync

import java.io.IOException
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
    /** Transient (offline, 5xx, contention). Caller schedules [delayMs] later; outbox untouched. */
    data class RetryLater(val delayMs: Long, val reason: String) : SyncOutcome
    /** Refresh token invalid/reused, session or device revoked. Punching continues offline; sync stops. */
    data class ReauthRequired(val code: String?) : SyncOutcome
}

/** Full-jitter exponential backoff: uniform(0, min(cap, base * 2^attempt)). */
fun backoffMs(attempt: Int, baseMs: Long = 1_000, capMs: Long = 120_000, random: Random = Random.Default): Long {
    val ceiling = minOf(capMs, baseMs shl minOf(attempt, 20))
    return random.nextLong(0, ceiling + 1)
}

class AuthManager(private val api: SyncApi, private val store: TokenStore, private val now: () -> Instant = Instant::now) {
    private val lock = ReentrantLock()

    fun enroll(code: String, label: String) = save(api.enroll(code, label))

    /** Returns a token valid for at least 60 s, refreshing (single-flight) when needed. Offline-safe: throws IOException. */
    fun accessToken(forceRefresh: Boolean = false): String = lock.withLock {
        val t = store.load() ?: throw ApiException(401, "not_enrolled")
        if (!forceRefresh && t.accessExpiresAt.isAfter(now().plusSeconds(60))) return t.accessToken
        save(api.refresh(t.refreshToken)).accessToken
    }

    private fun save(t: Tokens): StoredTokens =
        StoredTokens(t.accessToken, t.refreshToken, now().plusSeconds(t.expiresInSeconds)).also(store::save)
}

/**
 * Upload/download loop. One sync at a time per process (lock); the server tolerates concurrent
 * duplicates anyway (idempotent op_id), which covers a second process or a WorkManager overlap.
 */
class SyncEngine(
    private val store: PunchStore,
    private val api: SyncApi,
    private val auth: AuthManager,
    private val batchSize: Int = 50,
    private val clock: () -> Instant = Instant::now,
    private val random: Random = Random.Default,
) {
    private val lock = ReentrantLock()
    @Volatile var consecutiveFailures = 0
        private set

    fun syncOnce(): SyncOutcome = lock.withLock {
        try {
            withAuthRetry { token -> pushAll(token) }
            withAuthRetry { token -> pullAll(token) }
            consecutiveFailures = 0
            SyncOutcome.UpToDate
        } catch (e: ApiException) {
            when {
                e.status == 401 -> SyncOutcome.ReauthRequired(e.code)
                e.status == 403 -> SyncOutcome.ReauthRequired(e.code)
                else -> retry("http ${e.status}")
            }
        } catch (e: IOException) {
            retry(e.javaClass.simpleName)
        } catch (e: org.json.JSONException) {
            retry("malformed response")
        }
    }

    private fun retry(reason: String): SyncOutcome {
        consecutiveFailures++
        return SyncOutcome.RetryLater(backoffMs(consecutiveFailures, random = random), reason)
    }

    private fun <T> withAuthRetry(block: (String) -> T): T = try {
        block(auth.accessToken())
    } catch (e: ApiException) {
        if (e.status == 401 && e.code == "token_expired") block(auth.accessToken(forceRefresh = true)) else throw e
    }

    private fun pushAll(token: String) {
        while (true) {
            val ops = store.pendingBatch(batchSize)
            if (ops.isEmpty()) return
            val response = api.push(ops, token)
            store.applyResults(response.results)
            if (response.results.any { it.status == "RETRY" || it.status == "NOT_ATTEMPTED" }) {
                throw IOException("server asked to retry (contention)")
            }
        }
    }

    private fun pullAll(token: String) {
        do {
            val started = clock()
            val page = api.pull(store.cursor(), 200, token)
            val ended = clock()
            // NTP-style offset estimate: server time minus the midpoint of the request.
            val midpoint = started.toEpochMilli() + (ended.toEpochMilli() - started.toEpochMilli()) / 2
            val offset = Instant.parse(page.serverTime).toEpochMilli() - midpoint
            store.applyPull(page.changes, page.cursor, offset)
        } while (page.hasMore)
    }
}
