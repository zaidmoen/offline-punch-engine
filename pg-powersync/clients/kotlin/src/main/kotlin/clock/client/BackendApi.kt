package clock.client

import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URL
import java.util.Base64

/** HTTP error from our backend. `code` is the machine-readable error in the JSON body. */
class ApiException(val status: Int, val code: String?) : IOException("HTTP $status ${code ?: ""}")

data class Tokens(val accessToken: String, val refreshToken: String) {
    /** `exp` claim of the access token (seconds). Read only to schedule refreshes; the servers validate the JWT. */
    val expiresAt: Long
        get() = JSONObject(String(Base64.getUrlDecoder().decode(accessToken.split(".")[1]))).getLong("exp")
}

/** Thin client for OUR backend API (not PowerSync). HttpURLConnection works unchanged on Android and the JVM. */
class BackendApi(private val baseUrl: String, private val timeoutMs: Int = 15_000) {
    fun enroll(code: String, label: String): Tokens =
        tokens(call("POST", "/v1/auth/enroll", null, JSONObject().put("enrollment_code", code).put("device_label", label)))

    fun refresh(refreshToken: String): Tokens =
        tokens(call("POST", "/v1/auth/refresh", null, JSONObject().put("refresh_token", refreshToken)))

    /** Upload queued mutations. Returns the per-op results array. */
    fun upload(ops: List<JSONObject>, accessToken: String, debugFault: String? = null): JSONArray =
        call("POST", "/v1/clock/upload", accessToken, JSONObject().put("ops", JSONArray(ops)), debugFault).getJSONArray("results")

    private fun tokens(o: JSONObject) = Tokens(o.getString("access_token"), o.getString("refresh_token"))

    fun call(method: String, path: String, bearer: String?, body: JSONObject?, debugFault: String? = null,
             headers: Map<String, String> = emptyMap()): JSONObject {
        val conn = URL(baseUrl.trimEnd('/') + path).openConnection() as HttpURLConnection
        try {
            conn.requestMethod = method
            conn.connectTimeout = timeoutMs
            conn.readTimeout = timeoutMs
            conn.setRequestProperty("Accept", "application/json")
            bearer?.let { conn.setRequestProperty("Authorization", "Bearer $it") }
            debugFault?.let { conn.setRequestProperty("X-Debug-Fault", it) }
            headers.forEach { (k, v) -> conn.setRequestProperty(k, v) }
            if (body != null) {
                conn.doOutput = true
                conn.setRequestProperty("Content-Type", "application/json")
                conn.outputStream.use { it.write(body.toString().toByteArray()) }
            }
            val status = conn.responseCode
            val text = (if (status in 200..299) conn.inputStream else conn.errorStream)?.bufferedReader()?.use { it.readText() } ?: ""
            if (status !in 200..299) {
                throw ApiException(status, runCatching { JSONObject(text).optString("code") }.getOrNull()?.ifEmpty { null })
            }
            return JSONObject(text)
        } finally {
            conn.disconnect()
        }
    }
}

/** Token persistence. JVM demo: a file. Android: the existing Keystore-backed store (poc/android/app). */
interface TokenStore {
    fun load(): Tokens?
    fun save(tokens: Tokens?)
}

class FileTokenStore(private val file: File) : TokenStore {
    override fun load(): Tokens? = if (!file.exists()) null else JSONObject(file.readText()).let {
        Tokens(it.getString("access"), it.getString("refresh"))
    }

    override fun save(tokens: Tokens?) {
        if (tokens == null) file.delete() else file.writeText(JSONObject().put("access", tokens.accessToken).put("refresh", tokens.refreshToken).toString())
    }
}

/** Device revoked or session invalid: retrying cannot help; the app must re-enroll (sign in again). */
class DeviceUnauthorized(val code: String?) : IOException("device unauthorized: $code")

/** Proactive refresh shortly before expiry, forced refresh after a 401; one refresh at a time. */
class AuthClient(private val api: BackendApi, private val store: TokenStore, private val now: () -> Long = { System.currentTimeMillis() / 1000 }) {
    @Volatile var refreshCount = 0
        private set
    private val lock = Any()

    fun enroll(code: String, label: String) = store.save(api.enroll(code, label))

    fun isEnrolled() = store.load() != null

    fun accessToken(forceRefresh: Boolean = false): String = synchronized(lock) {
        val current = store.load() ?: throw DeviceUnauthorized("not_enrolled")
        if (!forceRefresh && current.expiresAt - now() > 60) return current.accessToken
        val next = try {
            api.refresh(current.refreshToken)
        } catch (e: ApiException) {
            if (e.status == 401) throw DeviceUnauthorized(e.code) // revoked / reused / expired refresh token
            throw e                                               // server or network problem: retry later
        }
        store.save(next)
        refreshCount++
        next.accessToken
    }
}
