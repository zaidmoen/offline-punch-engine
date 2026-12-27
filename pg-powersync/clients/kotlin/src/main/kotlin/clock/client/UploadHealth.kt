package clock.client

import com.powersync.PowerSyncDatabase
import java.time.Instant

/**
 * Persisted, actionable upload state (local-only table `upload_health`, row id='current').
 *
 * When the backend's acknowledgement cannot be trusted (another protocol, malformed, partial), the connector keeps
 * the batch queued and records why here, so the app can show "update the backend / contact support" instead of a
 * silent stall. The SDK keeps calling uploadData; the first fully valid acknowledgement sets the state back to OK,
 * so recovery is automatic once a compatible backend answers again.
 */
object UploadState {
    const val OK = "OK"
    const val INCOMPATIBLE_BACKEND = "INCOMPATIBLE_BACKEND"           // action: deploy/restore a protocol-2 backend
    const val MALFORMED_ACKNOWLEDGEMENT = "MALFORMED_ACKNOWLEDGEMENT" // action: investigate backend / proxy
}

data class UploadHealth(val state: String, val detail: String?, val since: String?)

object UploadHealthStore {
    suspend fun current(db: PowerSyncDatabase): UploadHealth =
        db.getOptional("SELECT state, detail, since FROM upload_health WHERE id = 'current'") {
            UploadHealth(it.getString(0) ?: UploadState.OK, it.getString(1), it.getString(2))
        } ?: UploadHealth(UploadState.OK, null, null)

    suspend fun recordProblem(db: PowerSyncDatabase, e: AcknowledgementInvalid) {
        val state = if (e.kind == AckProblem.INCOMPATIBLE_PROTOCOL) UploadState.INCOMPATIBLE_BACKEND else UploadState.MALFORMED_ACKNOWLEDGEMENT
        set(db, state, e.message)
    }

    suspend fun recordOk(db: PowerSyncDatabase) = set(db, UploadState.OK, null)

    private suspend fun set(db: PowerSyncDatabase, state: String, detail: String?) {
        val now = Instant.now().toString()
        db.writeTransaction { tx ->
            val prev = tx.getOptional("SELECT state FROM upload_health WHERE id = 'current'") { Box(it.getString(0)) }
            when {
                prev == null -> if (state != UploadState.OK) {
                    tx.execute("INSERT INTO upload_health(id, state, detail, since, updated_at) VALUES('current', ?, ?, ?, ?)",
                        listOf(state, detail, now, now))
                }
                prev.v == state -> if (state != UploadState.OK) {   // same problem: keep `since`, refresh the detail
                    tx.execute("UPDATE upload_health SET detail = ?, updated_at = ? WHERE id = 'current'", listOf(detail, now))
                }
                else -> tx.execute("UPDATE upload_health SET state = ?, detail = ?, since = ?, updated_at = ? WHERE id = 'current'",
                    listOf(state, detail, now, now))
            }
        }
    }

    private data class Box(val v: String?)
}
