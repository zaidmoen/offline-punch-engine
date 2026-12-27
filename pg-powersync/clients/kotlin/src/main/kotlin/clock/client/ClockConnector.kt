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
 * The whole response is validated first ([Acknowledgements.validate]: protocol, structure, count, identities,
 * status-specific fields). Only a fully valid acknowledgement of every op leads to local side effects and dequeue:
 *  - ACCEPTED / DUPLICATE: committed as attendance;
 *  - QUARANTINED: committed as a server-side review record (review_id); a local receipt is kept;
 *  - REJECTED: kept locally in `rejected_uploads` BEFORE completing (server_preserved = 0: possibly the only copy).
 * An invalid or incompatible response keeps the whole batch queued and is recorded in `upload_health`
 * ([UploadHealthStore]); RETRY / NOT_ATTEMPTED keep it queued without side effects. Local records use a
 * deterministic id per CRUD entry, so a crash between recording and `complete()` cannot create a second record.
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

    /**
     * Every connection and credential refresh passes the [SyncGate] (R10): first on the stored tokens, before any
     * network refresh, then again on the refreshed tokens. A token of another tenant than the one whose data this
     * database holds is refused ([TenantTransitionIncomplete]), so PowerSync never starts tenant-B sync over tenant-A
     * data; the SDK keeps retrying, and the check is local only.
     */
    override suspend fun fetchCredentials(): PowerSyncCredentials {
        credentialFetches.incrementAndGet()
        auth.currentTokens()?.let { scopes.requireSyncAllowed(it) }          // cheap early refusal, before any refresh
        val tokens = withContext(Dispatchers.IO) { auth.credentials() }
        gate(tokens)                                                         // R15: the exact credential handed over
        return PowerSyncCredentials(endpoint = powerSyncUrl, token = tokens.accessToken)
    }

    /** Observe the scope of, and apply the sync gate to, the exact credential about to be used (R10, R15). */
    private suspend fun gate(tokens: Tokens) {
        scopes.observeToken(tokens)
        scopes.requireSyncAllowed(tokens)
    }

    override suspend fun uploadData(database: PowerSyncDatabase) {
        val batch = database.getCrudBatch(batchSize) ?: return
        uploadCalls.incrementAndGet()
        auth.currentTokens()?.let { scopes.requireSyncAllowed(it) }   // R10 early refusal; send() gates the exact credential
        val (uploadable, unsupported) = batch.crud.partition { it.table == "punches" && it.op == UpdateType.PUT }
        if (uploadable.isNotEmpty()) {
            val ops = uploadable.map(::toOp)
            val response = send(ops)
            val acks = try {
                Acknowledgements.validate(response, ops.mapIndexed { i, o -> SentOp(opIdOf(o), uploadable[i].id) })
            } catch (e: AcknowledgementInvalid) {
                UploadHealthStore.recordProblem(database, e)          // actionable state; batch stays queued
                throw e
            }
            acks.firstOrNull { it is OpAck.NotYet }?.let { throw IOException("server asked to retry (${(it as OpAck.NotYet).status}); batch kept") }
            // Every op is acknowledged: local side effects first, dequeue last.
            acks.forEachIndexed { i, ack ->
                when (ack) {
                    is OpAck.Committed -> Unit
                    is OpAck.Quarantined -> record(database, uploadable[i], ack.opId, ack.code, ops[i].toString(), preserved = true, reviewId = ack.reviewId)
                    is OpAck.Rejected -> record(database, uploadable[i], ack.opId, ack.code, ops[i].toString(), preserved = false, reviewId = null)
                    is OpAck.NotYet -> error("unreachable")
                }
            }
            UploadHealthStore.recordOk(database)
        }
        unsupported.forEach { record(database, it, null, "UNSUPPORTED_LOCAL_MUTATION", "${it.table}:${it.op}", preserved = false, reviewId = null) }  // punches are immutable
        batch.complete(null)
    }

    /** JSON null / missing op_id (a corrupt local row) compares as "", so its INVALID_OP result still matches. */
    private fun opIdOf(o: JSONObject): String = if (o.isNull("op_id")) "" else o.optString("op_id")

    private suspend fun send(ops: List<JSONObject>): JSONObject {
        val fault = if (loseNextResponse) "after-commit".also { loseNextResponse = false } else null
        return GatedSender(
            credentials = { force -> withContext(Dispatchers.IO) { auth.credentials(force) } },
            gate = ::gate,
            transmit = { accessToken -> withContext(Dispatchers.IO) { api.upload(ops, accessToken, fault) } },
        ).send()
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
