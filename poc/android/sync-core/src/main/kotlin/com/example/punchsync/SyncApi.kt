package com.example.punchsync

import org.json.JSONArray
import org.json.JSONObject
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URL

/** HTTP status error from the API. `code` is the machine-readable error from the JSON body. */
class ApiException(val status: Int, val code: String?) : IOException("HTTP $status ${code ?: ""}")

data class Tokens(val accessToken: String, val refreshToken: String, val expiresInSeconds: Long)
data class PushResponse(val results: List<OpResult>, val serverTime: String)
data class PullResponse(val changes: List<JSONObject>, val cursor: Long, val hasMore: Boolean, val serverTime: String)

interface SyncApi {
    fun enroll(enrollmentCode: String, deviceLabel: String): Tokens
    fun refresh(refreshToken: String): Tokens
    fun push(ops: List<JSONObject>, accessToken: String): PushResponse
    fun pull(cursor: Long, limit: Int, accessToken: String): PullResponse
}

/** HttpURLConnection works unchanged on Android and the JVM; production would add TLS pinning policy. */
class HttpSyncApi(private val baseUrl: String, private val timeoutMs: Int = 15_000) : SyncApi {
    override fun enroll(enrollmentCode: String, deviceLabel: String): Tokens =
        tokens(call("POST", "/v1/auth/enroll", null,
            JSONObject().put("enrollment_code", enrollmentCode).put("device_label", deviceLabel)))

    override fun refresh(refreshToken: String): Tokens =
        tokens(call("POST", "/v1/auth/refresh", null, JSONObject().put("refresh_token", refreshToken)))

    override fun push(ops: List<JSONObject>, accessToken: String): PushResponse {
        val body = call("POST", "/v1/sync/push", accessToken, JSONObject().put("ops", JSONArray(ops)))
        val results = body.getJSONArray("results")
        return PushResponse(List(results.length()) { i ->
            val r = results.getJSONObject(i)
            OpResult(r.optString("op_id"), r.getString("status"),
                if (r.has("rev")) r.getLong("rev") else null, r.optString("code").ifEmpty { null })
        }, body.getString("server_time"))
    }

    override fun pull(cursor: Long, limit: Int, accessToken: String): PullResponse {
        val body = call("GET", "/v1/sync/pull?cursor=$cursor&limit=$limit", accessToken, null)
        val changes = body.getJSONArray("changes")
        return PullResponse(List(changes.length()) { changes.getJSONObject(it) }, body.getLong("cursor"),
            body.getBoolean("has_more"), body.getString("server_time"))
    }

    private fun tokens(o: JSONObject) = Tokens(o.getString("access_token"), o.getString("refresh_token"), o.getLong("expires_in"))

    private fun call(method: String, path: String, bearer: String?, body: JSONObject?): JSONObject {
        val conn = URL(baseUrl.trimEnd('/') + path).openConnection() as HttpURLConnection
        try {
            conn.requestMethod = method
            conn.connectTimeout = timeoutMs
            conn.readTimeout = timeoutMs
            conn.setRequestProperty("Accept", "application/json")
            bearer?.let { conn.setRequestProperty("Authorization", "Bearer $it") }
            if (body != null) {
                conn.doOutput = true
                conn.setRequestProperty("Content-Type", "application/json")
                conn.outputStream.use { it.write(body.toString().toByteArray()) }
            }
            val status = conn.responseCode
            val stream = if (status in 200..299) conn.inputStream else conn.errorStream
            val text = stream?.bufferedReader()?.use { it.readText() } ?: ""
            if (status !in 200..299) {
                val code = runCatching { JSONObject(text).optString("code") }.getOrNull()?.ifEmpty { null }
                throw ApiException(status, code)
            }
            return JSONObject(text)
        } finally {
            conn.disconnect()
        }
    }
}
