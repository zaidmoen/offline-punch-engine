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
    /** Unverified claims. Read only to schedule refreshes and to stamp capture scope; the servers validate the JWT. */
    private val claims: JSONObject
        get() = JSONObject(String(Base64.getUrlDecoder().decode(accessToken.split(".")[1])))

    /** `exp` claim of the access token (seconds). */
    val expiresAt: Long
        get() = claims.getLong("exp")

    /** Scope the server granted this token. Never sent back as authority: the server reads it from the signed JWT. */
    val scope: TokenScope
        get() = claims.let { TokenScope(it.getString("tenant_id"), it.getString("location_id"), it.getString("sub")) }
}

data class TokenScope(val tenantId: String, val locationId: String, val deviceId: String)

/** Thin client for OUR backend API (not PowerSync). HttpURLConnection works unchanged on Android and the JVM. */
class BackendApi(private val baseUrl: String, private val timeoutMs: Int = 15_000) {
    /** [requestId] identifies this enrollment attempt; resending it after a lost response recovers the same identity. */
    fun enroll(code: String, label: String, requestId: String): Tokens =
        tokens(call("POST", "/v1/auth/enroll", null, JSONObject().put("enrollment_code", code).put("device_label", label)
            .put("enrollment_request_id", requestId)))

    fun refresh(refreshToken: String): Tokens =
        tokens(call("POST", "/v1/auth/refresh", null, JSONObject().put("refresh_token", refreshToken)))

    /**
     * Upload queued mutations. Returns the WHOLE response; the caller validates it ([Acknowledgements.validate])
     * before trusting any result. `X-Clock-Protocol: 2` asks for QUARANTINED results (punch preserved for review on
     * the server) instead of the protocol-1 rendering REJECTED + stored_for_review.
     */
    fun upload(ops: List<JSONObject>, accessToken: String, debugFault: String? = null): JSONObject =
        call("POST", "/v1/clock/upload", accessToken, JSONObject().put("ops", JSONArray(ops)), debugFault,
            headers = mapOf("X-Clock-Protocol" to UPLOAD_PROTOCOL.toString()))

    companion object {
        const val UPLOAD_PROTOCOL = 2
    }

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

/**
 * R13: durable identity of the enrollment attempt in progress. Holds ONLY the client-generated request id, never the
 * enrollment code (a secret the user re-enters on retry). The id alone grants nothing: the server recovers an
 * enrollment only for the same code AND id, within its window, while the session is unused (ADR-003).
 * Production Android/iOS: app-private storage (or the Keystore/Keychain-backed store next to the tokens).
 */
/**
 * A pending enrollment attempt. [codeFingerprint] = SHA-256 of "requestId:code": it lets the client insist on the
 * ORIGINAL code for a retry (R17) without storing the code. The code is a high-entropy single-use secret and the
 * request id salts the hash, so the fingerprint does not reveal it. Null for entries written before R17.
 */
data class PendingEnrollment(val requestId: String, val codeFingerprint: String?)

fun enrollmentCodeFingerprint(requestId: String, code: String): String =
    java.security.MessageDigest.getInstance("SHA-256").digest("$requestId:$code".toByteArray()).joinToString("") { "%02x".format(it) }

/** R17: a pending attempt exists for another code; recovering it requires its original code. Nothing was sent. */
class EnrollmentCodeMismatch : IOException(
    "an enrollment attempt is pending for a different code: re-enter the ORIGINAL code to recover it, " +
        "or call abandonPendingEnrollment() if that code is no longer valid")

interface EnrollmentJournal {
    /** null = no attempt pending. Throws [EnrollmentJournalException] (CORRUPTED / UNREADABLE); never guesses. */
    fun pending(): PendingEnrollment?
    fun pendingRequestId(): String? = pending()?.requestId
    /** Durable on return, or throws [EnrollmentJournalException] (WRITE_FAILED): the request must then not be sent. */
    fun begin(requestId: String, codeFingerprint: String)
    /** Removes the entry; an absent entry is success. Throws [EnrollmentJournalException] (CLEANUP_FAILED). */
    fun clear()
}

/** R16: why the enrollment journal could not be used. A missing journal is NOT an error (no attempt pending). */
object JournalProblem {
    const val CORRUPTED = "CORRUPTED"          // present but not a valid entry: the pending id cannot be trusted
    const val UNREADABLE = "UNREADABLE"        // present but cannot be read (I/O, permissions, not a file)
    const val WRITE_FAILED = "WRITE_FAILED"    // the id could not be made durable: do not transmit
    const val CLEANUP_FAILED = "CLEANUP_FAILED" // enrollment succeeded but the entry could not be removed
}

class EnrollmentJournalException(val kind: String, message: String, cause: Throwable? = null) : IOException("enrollment journal $kind: $message", cause)

/**
 * JVM/demo journal: one small file. Written to a temporary file, fsync'ed, then moved into place atomically, so a
 * crash leaves either the previous entry or the new one, never a partial id. Errors are explicit (R16).
 */
class FileEnrollmentJournal(private val file: File) : EnrollmentJournal {
    override fun pending(): PendingEnrollment? {
        if (!file.exists()) return null
        val text = try {
            file.readText()
        } catch (e: IOException) {
            throw EnrollmentJournalException(JournalProblem.UNREADABLE, "${file.path}: ${e.message}", e)
        }
        val obj = try { JSONObject(text) } catch (e: org.json.JSONException) {
            throw EnrollmentJournalException(JournalProblem.CORRUPTED, "${file.path} is not valid JSON", e)
        }
        val id = obj.opt("request_id")
        if (id !is String || id.isBlank()) throw EnrollmentJournalException(JournalProblem.CORRUPTED, "${file.path} has no request_id")
        val fp = obj.opt("code_fingerprint")
        if (fp != null && fp !is String) throw EnrollmentJournalException(JournalProblem.CORRUPTED, "${file.path} has a malformed code_fingerprint")
        return PendingEnrollment(id, fp as String?)
    }

    override fun begin(requestId: String, codeFingerprint: String) {
        val tmp = File(file.parentFile, file.name + ".tmp")
        try {
            java.io.FileOutputStream(tmp).use { out ->
                out.write(JSONObject().put("request_id", requestId).put("code_fingerprint", codeFingerprint).toString().toByteArray())
                out.fd.sync()                                          // durable before it becomes visible
            }
            try {
                java.nio.file.Files.move(tmp.toPath(), file.toPath(), java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING)
            } catch (e: java.nio.file.AtomicMoveNotSupportedException) {
                java.nio.file.Files.move(tmp.toPath(), file.toPath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING)
            }
        } catch (e: Exception) {
            tmp.delete()
            throw EnrollmentJournalException(JournalProblem.WRITE_FAILED, "${file.path}: ${e.message}", e)
        }
    }

    override fun clear() {
        if (!file.exists()) return
        if (!file.delete()) throw EnrollmentJournalException(JournalProblem.CLEANUP_FAILED, "cannot delete ${file.path}")
    }
}

/** Device revoked or session invalid: retrying cannot help; the app must re-enroll (sign in again). */
class DeviceUnauthorized(val code: String?) : IOException("device unauthorized: $code")

/** Proactive refresh shortly before expiry, forced refresh after a 401; one refresh at a time. */
class AuthClient(
    private val api: BackendApi,
    private val store: TokenStore,
    private val journal: EnrollmentJournal? = null,
    private val now: () -> Long = { System.currentTimeMillis() / 1000 },
) {
    @Volatile var refreshCount = 0
        private set
    private val lock = Any()

    /**
     * Enrolls a NEW device identity and stores its tokens. Use [DeviceReassignment] when the device already holds data.
     *
     * Retry-safe (R4, R13): every attempt carries an enrollment request id that survives a lost response, a timeout,
     * an app kill or a reboot:
     *  - [requestId] given (DeviceReassignment passes the id it persisted in `device_scope`): used as is;
     *  - otherwise the [journal]'s pending id is reused, or a new one is journaled BEFORE the request is sent and
     *    cleared only after the tokens are stored.
     * Without a journal the id is random per call and a lost initial response is not recoverable (documented).
     * One enrollment at a time: serialized by the same lock as refresh.
     */
    fun enroll(code: String, label: String, requestId: String? = null): Tokens = synchronized(lock) {
        // R16: a corrupted/unreadable journal or a failed durable write throws BEFORE anything is transmitted.
        val rid = requestId ?: journal?.let { j ->
            val pending = j.pending()
            if (pending != null) {
                // R17: a retry must present the ORIGINAL code; a different code would consume it under this request
                // id and leave the earlier attempt's identity orphaned.
                if (pending.codeFingerprint != null && pending.codeFingerprint != enrollmentCodeFingerprint(pending.requestId, code)) {
                    throw EnrollmentCodeMismatch()
                }
                pending.requestId
            } else {
                java.util.UUID.randomUUID().toString().also { j.begin(it, enrollmentCodeFingerprint(it, code)) }
            }
        } ?: java.util.UUID.randomUUID().toString()
        val tokens = api.enroll(code, label, rid)
        store.save(tokens)
        if (requestId == null && journal != null) {
            // The enrollment succeeded and its tokens are stored; a leftover id is harmless (it is only ever
            // redeemable together with this already-spent code), so a cleanup failure is reported, not thrown.
            lastJournalCleanupError = try { journal.clear(); null } catch (e: EnrollmentJournalException) { e }
        }
        tokens
    }

    /** R16: set when the last successful enrollment could not remove its journal entry (harmless, observable). */
    @Volatile var lastJournalCleanupError: EnrollmentJournalException? = null
        private set

    /**
     * Explicit operator decision: drop a pending attempt, e.g. after [JournalProblem.CORRUPTED] or when the original
     * code has expired and a new one was issued. The server may hold an unclaimed identity for it (ADR-003).
     */
    fun abandonPendingEnrollment() = synchronized(lock) { journal?.clear() }

    /** True while an enrollment attempt is journaled but its tokens were not stored yet (retry with the same code). */
    fun hasPendingEnrollment(): Boolean = synchronized(lock) { journal?.pending() != null }

    fun isEnrolled() = store.load() != null

    /** Stored tokens without refreshing (may be expired). */
    fun currentTokens(): Tokens? = synchronized(lock) { store.load() }

    fun accessToken(forceRefresh: Boolean = false): String = credentials(forceRefresh).accessToken

    /**
     * R15: the exact token pair whose access token the caller is about to transmit, chosen atomically under the
     * AuthClient lock (stored, proactively refreshed, or force-refreshed). Callers validate THIS object, never a
     * separate [currentTokens] read that a concurrent refresh or enrollment may already have replaced.
     */
    fun credentials(forceRefresh: Boolean = false): Tokens = synchronized(lock) {
        val current = store.load() ?: throw DeviceUnauthorized("not_enrolled")
        if (!forceRefresh && current.expiresAt - now() > 60) return current
        val next = try {
            api.refresh(current.refreshToken)
        } catch (e: ApiException) {
            if (e.status == 401) throw DeviceUnauthorized(e.code) // revoked / reused / expired refresh token
            throw e                                               // server or network problem: retry later
        }
        store.save(next)
        refreshCount++
        next
    }
}
