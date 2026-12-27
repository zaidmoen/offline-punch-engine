package clock.client

import com.powersync.PowerSyncDatabase
import com.powersync.connectors.PowerSyncBackendConnector
import com.powersync.connectors.PowerSyncCredentials
import com.powersync.db.crud.CrudEntry
import com.powersync.db.crud.UpdateType
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject
import java.io.IOException
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

/**
 * The only glue between the PowerSync SDK and our systems. The SDK calls:
 *  - [fetchCredentials] whenever it (re)connects to the PowerSync service or the token is rejected/near expiry;
 *  - [uploadData] whenever its persistent CRUD queue (`ps_crud`) is non-empty, for EVERY queued mutation.
 *
 * uploadData always calls OUR backend API (never PowerSync, never PostgreSQL). Contract with the SDK:
 *  - return normally after `batch.complete()`  -> the SDK removes the batch from its queue;
 *  - throw                                     -> the SDK keeps the batch and calls uploadData again later.
 *
 * An op leaves the queue only after the server acknowledged it for THAT op (matched by position and op_id):
 *  - ACCEPTED / DUPLICATE: committed as attendance;
 *  - QUARANTINED: committed as a server-side review record (review_id); a local receipt is kept;
 *  - REJECTED: kept locally in `rejected_uploads` BEFORE completing (server_preserved = 0: possibly the only copy).
 * A missing, mismatched or unknown result keeps the whole batch queued. Local records use a deterministic id per CRUD
 * entry, so a crash between recording and `complete()` cannot create a second record on retry.
 */
class ClockConnector(
    private val powerSyncUrl: String,
    private val api: BackendApi,
    private val auth: AuthClient,
    private val scopes: DeviceScopeStore,
    private val batchSize: Int = 50,
) : PowerSyncBackendConnector() {
    val uploadCalls = AtomicInteger()
    val credentialFetches = AtomicInteger()

    /** Test-only fault injection (honoured by the local backend only): next upload commits but the response is lost. */
    @Volatile var loseNextResponse = false

    override suspend fun fetchCredentials(): PowerSyncCredentials {
        credentialFetches.incrementAndGet()
        val token = withContext(Dispatchers.IO) { auth.accessToken() }
        auth.currentTokens()?.let { scopes.observeToken(it) }
        return PowerSyncCredentials(endpoint = powerSyncUrl, token = token)
    }

    override suspend fun uploadData(database: PowerSyncDatabase) {
        val batch = database.getCrudBatch(batchSize) ?: return
        uploadCalls.incrementAndGet()
        val uploadable = mutableListOf<CrudEntry>()
        for (e in batch.crud) {
            if (e.table == "punches" && e.op == UpdateType.PUT) uploadable += e
            else record(database, e, null, "UNSUPPORTED_LOCAL_MUTATION", "${e.table}:${e.op}", preserved = false, reviewId = null)  // punches are immutable
        }
        if (uploadable.isNotEmpty()) {
            val ops = uploadable.map(::toOp)
            val results = withContext(Dispatchers.IO) { send(ops) }
            auth.currentTokens()?.let { scopes.observeToken(it) }   // a refresh may have revealed a new scope
            if (results.length() != ops.size) throw IOException("acknowledged ${results.length()} of ${ops.size} ops; batch kept")
            for (i in ops.indices) {
                val r = results.getJSONObject(i)
                val sent = opIdOf(ops[i])
                if (!opIdOf(r).equals(sent, ignoreCase = true)) throw IOException("result $i is not for op $sent; batch kept")
                when (r.optString("status")) {
                    "ACCEPTED", "DUPLICATE" -> Unit
                    "QUARANTINED" -> record(database, uploadable[i], sent, r.optString("code"), ops[i].toString(), preserved = true, reviewId = r.optString("review_id"))
                    "REJECTED" -> record(database, uploadable[i], sent, r.optString("code"), ops[i].toString(),
                        preserved = r.optBoolean("stored_for_review", false), reviewId = r.optString("review_id").ifEmpty { null })
                    else -> throw IOException("server asked to retry (${r.optString("status")}); batch kept in queue")
                }
            }
        }
        batch.complete(null)
    }

    /** JSON null / missing op_id (a corrupt local row) compares as "", so its INVALID_OP result still matches. */
    private fun opIdOf(o: JSONObject): String = if (o.isNull("op_id")) "" else o.optString("op_id")

    private fun send(ops: List<JSONObject>): JSONArray {
        val fault = if (loseNextResponse) "after-commit".also { loseNextResponse = false } else null
        return try {
            api.upload(ops, auth.accessToken(), fault)
        } catch (e: ApiException) {
            if (e.status != 401) throw e                    // 5xx / 503 database_unavailable: SDK retries later
            api.upload(ops, auth.accessToken(forceRefresh = true), fault)  // expired/rotated token or new scope: refresh once
        }
    }

    /** Legacy queued rows (recorded before capture support) have no capture columns: sent without `capture`. */
    private fun toOp(e: CrudEntry): JSONObject {
        val d = e.opData ?: throw IOException("punch without data")
        val op = JSONObject()
            .put("op_id", d["op_id"])
            .put("seq", d["device_seq"]!!.toLong())
            .put("payload", JSONObject().put("punch_id", e.id).put("employee_id", d["employee_id"])
                .put("punch_type", d["punch_type"]).put("device_time", d["device_time"]))
        val tenant = d["capture_tenant_id"]
        val location = d["capture_location_id"]
        if (tenant != null && location != null) {
            op.put("capture", JSONObject().put("tenant_id", tenant).put("location_id", location)
                .also { c -> d["capture_device_id"]?.let { c.put("device_id", it) } })
        }
        return op
    }

    private suspend fun record(
        db: PowerSyncDatabase, e: CrudEntry, opId: String?, code: String?, payload: String, preserved: Boolean, reviewId: String?,
    ) {
        val id = "crud-${e.clientId}"
        val d = e.opData
        db.execute(
            "INSERT INTO rejected_uploads(id, punch_id, op_id, code, payload, server_preserved, review_id, " +
                "capture_tenant_id, capture_location_id, recorded_at) " +
                "SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM rejected_uploads WHERE id = ?)",
            listOf(id, e.id, opId, code, payload, if (preserved) 1L else 0L, reviewId,
                d?.get("capture_tenant_id"), d?.get("capture_location_id"), Instant.now().toString(), id),
        )
    }
}
