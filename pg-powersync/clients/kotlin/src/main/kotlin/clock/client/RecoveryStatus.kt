package clock.client

import com.powersync.PowerSyncDatabase
import java.io.IOException
import java.time.Instant

/**
 * R14: observable outcome of the library's own (re)connection attempts, persisted in the local-only row
 * `recovery_status (id = 'current')`. Nothing here retries: the SDK keeps its own retry loop and the app decides
 * when to call [DeviceReassignment.resume]. The point is that a failure is never swallowed: the original error,
 * the step it happened in and any reconnect error are kept and surfaced by [DeviceStatusReporter].
 */
object RecoveryState {
    const val OK = "OK"
    const val TRANSITION_FAILED = "TRANSITION_FAILED"          // a reassignment step failed; see error
    const val RECONNECT_DEFERRED = "RECONNECT_DEFERRED"        // SyncGate refused: tenant transition unfinished (R10)
    const val RECONNECT_FAILED = "RECONNECT_FAILED"            // reconnect() threw; see reconnect_error
}

data class RecoveryStatus(val state: String, val step: String?, val error: String?, val reconnectError: String?, val updatedAt: String?)

/** Thrown when the transition itself succeeded (state is consistent) but reconnecting afterwards failed. */
class ReconnectFailed(val step: String, cause: Throwable) : IOException("reconnect after $step failed: ${cause.message}", cause)

object RecoveryStatusStore {
    suspend fun current(db: PowerSyncDatabase): RecoveryStatus =
        db.getOptional("SELECT state, step, error, reconnect_error, updated_at FROM recovery_status WHERE id = 'current'") {
            RecoveryStatus(it.getString(0) ?: RecoveryState.OK, it.getString(1), it.getString(2), it.getString(3), it.getString(4))
        } ?: RecoveryStatus(RecoveryState.OK, null, null, null, null)

    /** Writes only when something changes, so callers on hot paths (credential fetches) do not write every retry. */
    suspend fun record(db: PowerSyncDatabase, state: String, step: String?, error: Throwable? = null, reconnectError: Throwable? = null) {
        val err = error?.let { describe(it) }
        val rerr = reconnectError?.let { describe(it) }
        db.writeTransaction { tx ->
            val prev = tx.getOptional("SELECT state, step, error, reconnect_error FROM recovery_status WHERE id = 'current'") {
                listOf(it.getString(0), it.getString(1), it.getString(2), it.getString(3))
            }
            when {
                prev == null && state == RecoveryState.OK -> Unit
                prev == listOf(state, step, err, rerr) -> Unit
                prev == null -> tx.execute(
                    "INSERT INTO recovery_status(id, state, step, error, reconnect_error, updated_at) VALUES('current', ?, ?, ?, ?, ?)",
                    listOf(state, step, err, rerr, Instant.now().toString()))
                else -> tx.execute(
                    "UPDATE recovery_status SET state = ?, step = ?, error = ?, reconnect_error = ?, updated_at = ? WHERE id = 'current'",
                    listOf(state, step, err, rerr, Instant.now().toString()))
            }
        }
    }

    private fun describe(t: Throwable): String = "${t::class.simpleName}: ${t.message}".take(500)
}
