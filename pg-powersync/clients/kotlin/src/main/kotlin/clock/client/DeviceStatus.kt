package clock.client

import com.powersync.PowerSyncDatabase

/**
 * Explicit, actionable device state (R3). The app shows [DeviceStatus.requiredAction] instead of a silent failure.
 *
 * Punches are recorded ONLY while the scope is ACTIVE. In SCOPE_CHANGED (a server-issued token names another
 * tenant/location) the old scope is known to be stale and the new one has not been adopted, so punching is refused
 * rather than recorded under an uncertain scope. Pending operations are never touched by any of these states.
 * See docs/postgres-powersync/reassignment-state-machine.md for the transitions behind each action.
 */
object RequiredAction {
    const val NONE = "NONE"
    const val ENROLL = "ENROLL"                                      // no identity on this device
    const val CONNECT_TO_UPLOAD = "CONNECT_TO_UPLOAD"                // queued punches must drain first (network)
    const val ADOPT_SERVER_SCOPE = "ADOPT_SERVER_SCOPE"              // queue empty: DeviceReassignment.adoptServerScope() (works offline)
    const val COMPLETE_REASSIGNMENT = "COMPLETE_REASSIGNMENT"        // DeviceReassignment.complete()/resume()
    const val RETRY_ENROLLMENT = "RETRY_ENROLLMENT"                  // ENROLLING without new tokens: network + same code
    const val EXPORT_UNPRESERVED_RECORDS = "EXPORT_UNPRESERVED_RECORDS"
    const val RESTORE_COMPATIBLE_BACKEND = "RESTORE_COMPATIBLE_BACKEND"
    const val INVESTIGATE_BACKEND_RESPONSES = "INVESTIGATE_BACKEND_RESPONSES"
    const val RETRY_RECONNECT = "RETRY_RECONNECT"                    // reconnect failed: call DeviceReassignment.resume()
}

data class DeviceStatus(
    val canRecordPunches: Boolean,
    val scopeState: String?,
    val phase: String?,
    val activeTenantId: String?,
    val activeLocationId: String?,
    val observedTenantId: String?,
    val observedLocationId: String?,
    val pendingUploads: Long,
    val unexportedUnpreservedRecords: Long,
    val upload: UploadHealth,
    val recovery: RecoveryStatus,
    val requiredAction: String,
    val reason: String,
)

class DeviceStatusReporter(private val db: PowerSyncDatabase) {

    suspend fun status(): DeviceStatus {
        val row = db.getOptional(
            "SELECT tenant_id, location_id, state, phase, observed_tenant_id, observed_location_id FROM device_scope WHERE id = 'current'",
        ) { c -> List(6) { c.getString(it) } }
        val pending = db.get("SELECT count(*) FROM ps_crud") { it.getLong(0)!! }
        val unexported = db.get(
            "SELECT count(*) FROM rejected_uploads WHERE coalesce(server_preserved, 0) = 0 AND exported_at IS NULL",
        ) { it.getLong(0)!! }
        val upload = UploadHealthStore.current(db)
        val recovery = RecoveryStatusStore.current(db)
        val state = row?.get(2)
        val phase = row?.get(3)

        val (action, reason) = when {
            row == null -> RequiredAction.ENROLL to "No device identity: enroll this device."
            state == ScopeState.SCOPE_CHANGED && pending > 0 ->
                RequiredAction.CONNECT_TO_UPLOAD to "Device reassigned to ${row[4]}/${row[5]}; $pending queued punch(es) must upload " +
                    "first (they keep their original scope). Punching is paused."
            state == ScopeState.SCOPE_CHANGED ->
                RequiredAction.ADOPT_SERVER_SCOPE to "Device reassigned to ${row[4]}/${row[5]}; adopt the new scope to resume punching."
            state == ScopeState.SWITCHING && phase == SwitchPhase.DRAINING && pending > 0 ->
                RequiredAction.CONNECT_TO_UPLOAD to "Reassignment in progress; $pending queued punch(es) must upload first."
            state == ScopeState.SWITCHING && phase == SwitchPhase.ENROLLING ->
                RequiredAction.RETRY_ENROLLMENT to "Enrollment did not complete; retry with the same code when online (it is recoverable)."
            state == ScopeState.SWITCHING && phase == SwitchPhase.CLEARING && unexported > 0 ->
                RequiredAction.EXPORT_UNPRESERVED_RECORDS to "$unexported record(s) exist only on this device; export them before the move."
            state == ScopeState.SWITCHING -> RequiredAction.COMPLETE_REASSIGNMENT to
                "Reassignment in progress; complete it.${recovery.error?.let { " Last failure: $it" } ?: ""}"
            recovery.state == RecoveryState.RECONNECT_FAILED ->
                RequiredAction.RETRY_RECONNECT to "Sync is not connected: ${recovery.reconnectError} (after ${recovery.step}). Call resume()."
            upload.state == UploadState.INCOMPATIBLE_BACKEND ->
                RequiredAction.RESTORE_COMPATIBLE_BACKEND to "Uploads paused, punches kept: ${upload.detail}"
            upload.state == UploadState.MALFORMED_ACKNOWLEDGEMENT ->
                RequiredAction.INVESTIGATE_BACKEND_RESPONSES to "Uploads paused, punches kept: ${upload.detail}"
            else -> RequiredAction.NONE to "OK"
        }
        return DeviceStatus(
            canRecordPunches = state == ScopeState.ACTIVE,   // upload problems never block recording: punches queue
            scopeState = state, phase = phase,
            activeTenantId = row?.get(0), activeLocationId = row?.get(1),
            observedTenantId = row?.get(4), observedLocationId = row?.get(5),
            pendingUploads = pending, unexportedUnpreservedRecords = unexported, upload = upload, recovery = recovery,
            requiredAction = action, reason = reason,
        )
    }
}
