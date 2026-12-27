package clock.client

import com.powersync.PowerSyncDatabase
import java.time.Instant
import java.util.UUID

/**
 * What the UI calls. A punch is ONE local SQLite transaction: the optimistic `punches` row plus the SDK's CRUD
 * queue entry (written by PowerSync triggers in the same transaction). Works identically online and offline;
 * it never waits for the network.
 *
 * The same transaction reads `device_scope` and stamps the capture scope (tenant, location, device) on the row,
 * so the queued op carries the scope it was recorded under even if the device is reassigned before it uploads.
 * A punch is refused ([PunchRefused]) unless the scope is ACTIVE; reassignment flips that state in its own write
 * transaction, so the two can never interleave.
 */
class PunchRepository(private val db: PowerSyncDatabase) {
    suspend fun punch(employeeId: String, type: String, at: Instant = Instant.now()): String {
        val punchId = UUID.randomUUID().toString()
        db.writeTransaction { tx ->
            val scope = tx.getOptional("SELECT tenant_id, location_id, device_id, state FROM device_scope WHERE id = 'current'") {
                listOf(it.getString(0), it.getString(1), it.getString(2), it.getString(3))
            } ?: throw PunchRefused("NOT_ENROLLED")
            if (scope[3] != ScopeState.ACTIVE) throw PunchRefused(scope[3] ?: "UNKNOWN")  // rolls the transaction back
            val seq = tx.getOptional("SELECT next_seq FROM device_meta WHERE id = 'seq'") { it.getLong(0)!! } ?: 1L
            tx.execute("INSERT OR REPLACE INTO device_meta(id, next_seq) VALUES('seq', ?)", listOf(seq + 1))
            tx.execute(
                "INSERT INTO punches(id, op_id, device_seq, employee_id, punch_type, device_time, " +
                    "capture_tenant_id, capture_location_id, capture_device_id) VALUES(?,?,?,?,?,?,?,?,?)",
                listOf(punchId, UUID.randomUUID().toString(), seq, employeeId, type, at.toString(), scope[0], scope[1], scope[2]),
            )
        }
        return punchId
    }

    suspend fun pendingUploads(): Long = db.get("SELECT count(*) FROM ps_crud") { it.getLong(0)!! }

    /** The authoritative clock for an employee as last synced from PostgreSQL. */
    suspend fun clocks(employeeId: String): List<Map<String, String?>> =
        db.getAll("SELECT id, status, clock_in, clock_out, clock_in_source, version FROM actual_clocks WHERE employee_id = ? ORDER BY clock_in") {
            mapOf("id" to it.getString(0), "status" to it.getString(1), "clock_in" to it.getString(2),
                "clock_out" to it.getString(3), "clock_in_source" to it.getString(4), "version" to it.getString(5))
        }
}
