package com.example.punchsync

import kotlin.random.Random

/** Decides how long to wait after the n-th consecutive failure. */
fun interface RetryPolicy {
    fun delayMs(consecutiveFailures: Int): Long
}

/** Full-jitter exponential backoff: uniform(0, min(cap, base * 2^attempt)). Spreads reconnect storms. */
class FullJitterBackoff(
    private val baseMs: Long = 1_000,
    private val capMs: Long = 120_000,
    private val random: Random = Random.Default,
) : RetryPolicy {
    override fun delayMs(consecutiveFailures: Int) = backoffMs(consecutiveFailures, baseMs, capMs, random)
}

/** Full-jitter exponential backoff: uniform(0, min(cap, base * 2^attempt)). */
fun backoffMs(attempt: Int, baseMs: Long = 1_000, capMs: Long = 120_000, random: Random = Random.Default): Long {
    val ceiling = minOf(capMs, baseMs shl minOf(attempt, 20))
    return random.nextLong(0, ceiling + 1)
}

/**
 * Caps automatic sync attempts per sliding window. Backoff alone still lets a device that keeps
 * reconnecting (flapping Wi-Fi resets the backoff) hit the server every few seconds; the budget
 * bounds that. Manual syncs are not counted against it.
 */
class RetryBudget(private val maxAttempts: Int, private val windowMs: Long) {
    private val attempts = ArrayDeque<Long>()

    @Synchronized fun tryAcquire(nowMs: Long): Boolean {
        while (attempts.isNotEmpty() && attempts.first() <= nowMs - windowMs) attempts.removeFirst()
        if (attempts.size >= maxAttempts) return false
        attempts.addLast(nowMs)
        return true
    }

    /** Milliseconds until the next attempt fits in the window (0 if it fits now). */
    @Synchronized fun waitMs(nowMs: Long): Long =
        if (attempts.size < maxAttempts) 0 else maxOf(0, attempts.first() + windowMs - nowMs)
}

/** Cooperative cancellation checked between transactional steps; a step is never half-applied. */
class CancellationSignal {
    @Volatile var isCancelled = false
        private set

    fun cancel() { isCancelled = true }

    fun throwIfCancelled() { if (isCancelled) throw SyncCancelledException() }
}

class SyncCancelledException : RuntimeException("sync cancelled")
