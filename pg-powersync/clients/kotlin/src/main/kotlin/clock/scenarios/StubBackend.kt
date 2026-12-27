package clock.scenarios

import com.sun.net.httpserver.HttpServer
import org.json.JSONArray
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.InetSocketAddress
import java.net.URL

/**
 * Test harness only: an HTTP front for the real API that can impersonate a backend OLDER than capture support
 * (protocol-less responses that answer every capture-bearing op with REJECTED INVALID_OP, exactly what the
 * pre-Phase-1 server returns). In forward mode every request goes to the real API unchanged.
 */
class StubBackend(private val target: String) : AutoCloseable {
    @Volatile var impersonateLegacyServer = false
    @Volatile var uploadsSeen = 0
    /** Forward the next enrollment to the real API (it commits), then answer 504: a lost response after commit. */
    @Volatile var loseNextEnrollResponse = false
    @Volatile var lostEnrollmentDeviceId: String? = null
    private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    val url get() = "http://127.0.0.1:${server.address.port}"

    init {
        server.createContext("/") { ex ->
            val body = ex.requestBody.readBytes()
            val (status, response) = if (impersonateLegacyServer && ex.requestURI.path == "/v1/clock/upload") {
                uploadsSeen++
                val ops = JSONObject(String(body)).getJSONArray("ops")
                val results = JSONArray((0 until ops.length()).map {
                    JSONObject().put("op_id", ops.getJSONObject(it).optString("op_id")).put("status", "REJECTED").put("code", "INVALID_OP")
                })
                200 to JSONObject().put("results", results).put("server_time", "2026-12-27T00:00:00.000Z").toString().toByteArray()
            } else if (loseNextEnrollResponse && ex.requestURI.path == "/v1/auth/enroll") {
                loseNextEnrollResponse = false
                val (_, committed) = forward(ex.requestMethod, ex.requestURI.toString(), ex.requestHeaders.mapValues { it.value.firstOrNull() }, body)
                lostEnrollmentDeviceId = runCatching { JSONObject(String(committed)).getString("device_id") }.getOrNull()
                504 to JSONObject().put("code", "simulated_lost_enrollment_response").toString().toByteArray()
            } else {
                forward(ex.requestMethod, ex.requestURI.toString(), ex.requestHeaders.mapValues { it.value.firstOrNull() }, body)
            }
            ex.responseHeaders.add("Content-Type", "application/json")
            ex.sendResponseHeaders(status, response.size.toLong())
            ex.responseBody.use { it.write(response) }
        }
        server.start()
    }

    private fun forward(method: String, path: String, headers: Map<String, String?>, body: ByteArray): Pair<Int, ByteArray> {
        val conn = URL(target.trimEnd('/') + path).openConnection() as HttpURLConnection
        conn.requestMethod = method
        listOf("Authorization", "Content-Type", "X-Clock-Protocol", "X-Debug-Fault", "X-Admin-Key").forEach { h ->
            headers.entries.firstOrNull { it.key.equals(h, ignoreCase = true) }?.value?.let { conn.setRequestProperty(h, it) }
        }
        if (body.isNotEmpty()) { conn.doOutput = true; conn.outputStream.use { it.write(body) } }
        val status = conn.responseCode
        val bytes = (if (status in 200..299) conn.inputStream else conn.errorStream)?.use { it.readBytes() } ?: ByteArray(0)
        conn.disconnect()
        return status to bytes
    }

    override fun close() = server.stop(0)
}
