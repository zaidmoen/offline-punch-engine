package com.example.punchsync

import org.json.JSONObject
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URL

/**
 * Server-Sent Events client for GET /v1/sync/events (adapter).
 *
 * Emits [SyncTrigger.ServerNotification] for `hello` and `changed` events and
 * NotificationStreamUp/Down for connection state. A notification is only a hint; the coordinator
 * still pulls by revision, and the `hello` event on every (re)connect carries the current head so
 * anything missed while disconnected is caught up immediately.
 *
 * The token goes in the Authorization header (never the URL). The read timeout is several
 * heartbeats long, so a silently dead connection is detected and replaced.
 */
class SseChangeListener(
    private val baseUrl: String,
    private val tokens: TokenProvider,
    private val emit: (SyncTrigger) -> Unit,
    private val reconnect: RetryPolicy = FullJitterBackoff(baseMs = 1_000, capMs = 60_000),
    private val connectTimeoutMs: Int = 10_000,
    private val readTimeoutMs: Int = 60_000,
    private val sleep: (Long) -> Unit = Thread::sleep,
) {
    @Volatile private var running = false
    @Volatile private var generation = 0
    @Volatile private var connection: HttpURLConnection? = null
    private var thread: Thread? = null

    @Volatile var connects = 0
        private set

    @Synchronized fun start() {
        if (running) return
        running = true
        val mine = ++generation  // a quick stop()/start() must not leave the old reader alive
        thread = Thread({ loop(mine) }, "punch-sse").apply { isDaemon = true; start() }
    }

    @Synchronized fun stop() {
        running = false
        generation++
        connection?.disconnect()
        thread?.interrupt()
    }

    private fun alive(mine: Int) = running && generation == mine

    private fun loop(mine: Int) {
        var failures = 0
        var forceRefresh = false
        while (alive(mine)) {
            val result = try {
                connectAndRead(forceRefresh, mine)
            } catch (e: IOException) {
                StreamEnd.Retry
            } catch (e: org.json.JSONException) {
                StreamEnd.Retry
            }
            emit(SyncTrigger.NotificationStreamDown)
            forceRefresh = result == StreamEnd.RefreshToken
            when (result) {
                StreamEnd.Stop -> { if (generation == mine) running = false; return }
                StreamEnd.RefreshToken -> failures = 0
                StreamEnd.Retry -> failures++
            }
            if (!alive(mine)) return
            try { sleep(if (failures == 0) 0 else reconnect.delayMs(failures)) } catch (_: InterruptedException) { return }
        }
    }

    private enum class StreamEnd { Retry, RefreshToken, Stop }

    private fun connectAndRead(forceRefresh: Boolean, mine: Int): StreamEnd {
        val token = try { tokens.accessToken(forceRefresh) } catch (e: ApiException) { return StreamEnd.Stop }
        val conn = URL(baseUrl.trimEnd('/') + "/v1/sync/events").openConnection() as HttpURLConnection
        connection = conn
        try {
            conn.connectTimeout = connectTimeoutMs
            conn.readTimeout = readTimeoutMs
            conn.setRequestProperty("Accept", "text/event-stream")
            conn.setRequestProperty("Authorization", "Bearer $token")
            when (conn.responseCode) {
                200 -> Unit
                401 -> return if (forceRefresh) StreamEnd.Stop else StreamEnd.RefreshToken
                403 -> return StreamEnd.Stop
                else -> return StreamEnd.Retry
            }
            connects++
            emit(SyncTrigger.NotificationStreamUp)
            var event: String? = null
            var data: String? = null
            conn.inputStream.bufferedReader().useLines { lines ->
                for (line in lines) {
                    if (!alive(mine)) return StreamEnd.Stop
                    when {
                        line.startsWith("event: ") -> event = line.substring(7)
                        line.startsWith("data: ") -> data = line.substring(6)
                        line.isEmpty() && event != null -> {
                            val payload = data?.let { JSONObject(it) }
                            when (event) {
                                "hello", "changed" -> payload?.optLong("rev", -1)?.takeIf { it >= 0 }
                                    ?.let { emit(SyncTrigger.ServerNotification(it)) }
                                "reauth" -> return if (payload?.optString("code") == "token_expired") StreamEnd.RefreshToken else StreamEnd.Stop
                                "closed" -> return if (payload?.optString("code") == "replaced") StreamEnd.Stop else StreamEnd.Retry
                            }
                            event = null
                            data = null
                        }
                    }
                }
            }
            return StreamEnd.Retry  // server closed the stream
        } finally {
            conn.disconnect()
            connection = null
        }
    }
}
