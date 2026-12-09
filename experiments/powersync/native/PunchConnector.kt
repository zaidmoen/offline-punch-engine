package poc.powersync

import com.powersync.PowerSyncDatabase
import com.powersync.connectors.PowerSyncBackendConnector
import com.powersync.connectors.PowerSyncCredentials
import com.powersync.db.crud.UpdateType

// Transport is injected so existing device authentication and HTTP client can be reused.
// Implement postCommand with the immutable wire fields in contract.md, not arbitrary SQL mutations.
class PunchConnector(
    private val syncEndpoint: String,
    private val token: suspend () -> String,
    private val postCommand: suspend (id: String, fields: Map<String, Any?>, bearer: String) -> Receipt,
    private val readFields: suspend (PowerSyncDatabase, String) -> Map<String, Any?>
) : PowerSyncBackendConnector() {
    data class Receipt(val id: String, val status: String)

    override suspend fun fetchCredentials(): PowerSyncCredentials =
        PowerSyncCredentials(endpoint = syncEndpoint, token = token())

    override suspend fun uploadData(database: PowerSyncDatabase) {
        val tx = database.getNextCrudTransaction() ?: return
        val entry = tx.crud.single() // one immutable punch per local transaction
        require(entry.table == "punch_commands" && entry.op == UpdateType.PUT)
        val fields = readFields(database, entry.id).filterKeys {
            it in setOf("record_id", "employee_id", "action", "wall_time", "expected_version", "seq")
        }
        val receipt = postCommand(entry.id, fields, token())
        check(receipt.id.equals(entry.id, ignoreCase = true))
        check(receipt.status in setOf("ACCEPTED", "CONFLICT", "REJECTED"))
        // HTTP transport must throw for non-200 or an unrecognized receipt.
        // No completion on timeout, invalid request, or network failure.
        tx.complete(null)
    }
}
