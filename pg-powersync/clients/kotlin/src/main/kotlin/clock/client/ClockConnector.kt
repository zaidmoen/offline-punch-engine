package clock.client

import com.powersync.PowerSyncDatabase
import com.powersync.connectors.PowerSyncBackendConnector
import com.powersync.connectors.PowerSyncCredentials
import com.powersync.db.crud.CrudEntry
import com.powersync.db.crud.UpdateType
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.json.JSONObject
import java.io.IOException
import java.util.concurrent.atomic.AtomicInteger

/**
 * The only glue between the PowerSync SDK and our systems. The SDK calls:
 *  - [fetchCredentials] whenever it (re)connects to the PowerSync service or the token is rejected/near expiry;
 *  - [uploadData] whenever its persistent CRUD queue (`ps_crud`) is non-empty, for EVERY queued mutation.
 *
 * uploadData always calls OUR backend API (never PowerSync, never PostgreSQL). Contract with the SDK:
 *  - return normally after `batch.complete()`  -> the SDK removes the batch from its queue;
 *  - throw                                     -> the SDK keeps the batch and calls uploadData again later.
 * Permanent rejections are moved to the local-only `rejected_uploads` table and completed, so one bad punch can never
 * block the queue. The server's punch row then replaces (or, if rejected, removes) the optimistic local row once the
 * SDK's write checkpoint has been passed by the download stream.
 */
class ClockConnector(
    private val powerSyncUrl: String,
    private val api: BackendApi,
    private val auth: AuthClient,
    private val batchSize: Int = 50,
) : PowerSyncBackendConnector() {
    val uploadCalls = AtomicInteger()
    val credentialFetches = AtomicInteger()

    /** Test-only fault injection (honoured by the local backend only): next upload commits but the response is lost. */
    @Volatile var loseNextResponse = false

    override suspend fun fetchCredentials(): PowerSyncCredentials = withContext(Dispatchers.IO) {
        credentialFetches.incrementAndGet()
        PowerSyncCredentials(endpoint = powerSyncUrl, token = auth.accessToken())
    }

    override suspend fun uploadData(database: PowerSyncDatabase) {
        val batch = database.getCrudBatch(batchSize) ?: return
        uploadCalls.incrementAndGet()
        val uploadable = mutableListOf<CrudEntry>()
        for (e in batch.crud) {
            if (e.table == "punches" && e.op == UpdateType.PUT) uploadable += e
            else reject(database, e.id, null, "UNSUPPORTED_LOCAL_MUTATION", "${e.table}:${e.op}")  // punches are immutable
        }
        if (uploadable.isNotEmpty()) {
            val ops = uploadable.map(::toOp)
            val results = withContext(Dispatchers.IO) { send(ops) }
            for (i in 0 until results.length()) {
                val r = results.getJSONObject(i)
                when (r.getString("status")) {
                    "ACCEPTED", "DUPLICATE" -> Unit
                    "REJECTED" -> reject(database, uploadable[i].id, r.optString("op_id"), r.optString("code"), ops[i].toString())
                    else -> throw IOException("server asked to retry (${r.getString("status")}); batch kept in queue")
                }
            }
        }
        batch.complete(null)
    }

    private fun send(ops: List<JSONObject>): org.json.JSONArray {
        val fault = if (loseNextResponse) "after-commit".also { loseNextResponse = false } else null
        return try {
            api.upload(ops, auth.accessToken(), fault)
        } catch (e: ApiException) {
            if (e.status != 401) throw e                    // 5xx / 503 database_unavailable: SDK retries later
            api.upload(ops, auth.accessToken(forceRefresh = true), fault)  // expired/rotated token: refresh once
        }
    }

    private fun toOp(e: CrudEntry): JSONObject {
        val d = e.opData ?: throw IOException("punch without data")
        return JSONObject()
            .put("op_id", d["op_id"])
            .put("seq", d["device_seq"]!!.toLong())
            .put("payload", JSONObject().put("punch_id", e.id).put("employee_id", d["employee_id"])
                .put("punch_type", d["punch_type"]).put("device_time", d["device_time"]))
    }

    private suspend fun reject(db: PowerSyncDatabase, punchId: String, opId: String?, code: String?, payload: String) {
        db.execute("INSERT INTO rejected_uploads(id, punch_id, op_id, code, payload) VALUES (uuid(), ?, ?, ?, ?)",
            listOf(punchId, opId, code, payload))
    }
}
