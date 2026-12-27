package clock.client

import com.powersync.PowerSyncDatabase
import org.json.JSONArray
import org.json.JSONObject
import java.io.IOException
import java.time.Instant

/**
 * Capture scope and safe device reassignment (Phase 1, C2).
 *
 * Every punch is stamped, inside its own SQLite write transaction, with the scope in `device_scope` (state ACTIVE).
 * Reassignment flips that row away from ACTIVE in another write transaction. SQLite serializes write transactions,
 * so a punch either commits before the flip (and is then drained by the normal SDK upload path) or is refused.
 * The state is persisted, so it survives an application restart. No second upload engine exists: draining is the
 * SDK's own `uploadData` loop.
 */

/** A punch could not be recorded: no active scope (not enrolled, reassignment in progress or server-side scope change). */
class PunchRefused(val reason: String) : IllegalStateException("punch refused: $reason")

/** Reassignment cannot proceed yet; nothing was cleared. */
class ReassignmentBlocked(val reason: String, val count: Long = 0) : IOException("reassignment blocked: $reason ($count)")

data class DeviceScope(
    val tenantId: String, val locationId: String, val deviceId: String?, val state: String, val phase: String?,
)

object ScopeState {
    const val ACTIVE = "ACTIVE"
    const val SCOPE_CHANGED = "SCOPE_CHANGED"   // a token with another scope was observed: stop stamping the old one
    const val SWITCHING = "SWITCHING"
}

object SwitchPhase {
    const val DRAINING = "DRAINING"     // punches refused; pending uploads still drain through the SDK
    const val ENROLLING = "ENROLLING"   // obtaining the new identity / scope
    const val CLEARING = "CLEARING"     // new tokens stored; old synced data being cleared
}

private const val SCOPE_SQL = "SELECT tenant_id, location_id, device_id, state, phase FROM device_scope WHERE id = 'current'"

private fun now() = Instant.now().toString()

class DeviceScopeStore(private val db: PowerSyncDatabase) {

    suspend fun current(): DeviceScope? = db.getOptional(SCOPE_SQL) {
        DeviceScope(it.getString(0)!!, it.getString(1)!!, it.getString(2), it.getString(3)!!, it.getString(4))
    }

    /**
     * First start after enrollment, or after upgrading from a client without capture support: adopt the stored
     * token's scope for NEW punches. Punches already queued keep no capture scope (legacy) and are judged by the
     * server's legacy policy; their location is never inferred here.
     */
    suspend fun initializeIfMissing(tokens: Tokens?) {
        val scope = tokens?.scope ?: return
        db.writeTransaction { tx ->
            val exists = tx.getOptional("SELECT 1 FROM device_scope WHERE id = 'current'") { it.getLong(0)!! } != null
            if (!exists) {
                tx.execute(
                    "INSERT INTO device_scope(id, tenant_id, location_id, device_id, state, updated_at) VALUES('current', ?, ?, ?, ?, ?)",
                    listOf(scope.tenantId, scope.locationId, scope.deviceId, ScopeState.ACTIVE, now()),
                )
            }
        }
    }

    /**
     * Called with every token the connector obtains (connect and upload). A token whose (tenant, location) differs
     * from the ACTIVE scope means the server moved this device: stop recording punches under the old scope until
     * [DeviceReassignment] completes. Punches already queued keep their capture scope; the server preserves them
     * for review (SCOPE_MISMATCH) instead of booking them at the new location.
     */
    suspend fun observeToken(tokens: Tokens) {
        val s = tokens.scope
        db.writeTransaction { tx ->
            tx.execute(
                "UPDATE device_scope SET state = ?, observed_tenant_id = ?, observed_location_id = ?, updated_at = ? " +
                    "WHERE id = 'current' AND state = ? AND (tenant_id <> ? OR location_id <> ?)",
                listOf(ScopeState.SCOPE_CHANGED, s.tenantId, s.locationId, now(), ScopeState.ACTIVE, s.tenantId, s.locationId),
            )
            // Same scope, new identity (re-enrollment in place): keep the diagnostic device id current.
            tx.execute(
                "UPDATE device_scope SET device_id = ?, updated_at = ? WHERE id = 'current' AND state = ? " +
                    "AND tenant_id = ? AND location_id = ? AND (device_id IS NULL OR device_id <> ?)",
                listOf(s.deviceId, now(), ScopeState.ACTIVE, s.tenantId, s.locationId, s.deviceId),
            )
        }
    }
}

/** Snapshot used to decide whether clearing is safe. */
data class ReassignmentCheck(
    val state: String?, val phase: String?, val pendingUploads: Long, val unpreservedRejections: Long, val unexportedUnpreserved: Long,
) {
    val drained: Boolean get() = pendingUploads == 0L
}

/**
 * Moves the device to another location (or tenant) without losing or misattributing punches.
 *
 *   begin()     ACTIVE|SCOPE_CHANGED -> SWITCHING/DRAINING. New punches are refused from this commit on.
 *   (online)    the SDK drains ps_crud as usual; every result is either committed or preserved before dequeue.
 *   complete()  requires ps_crud empty; obtains the new tokens; clears old synced data; activates the new scope.
 *   resume()    after a restart, continues from the persisted phase (or reports that begin() must be called again).
 *   abort()     only while DRAINING: back to ACTIVE (SCOPE_CHANGED if the stored token already has another scope).
 *
 * Same tenant: `disconnectAndClear(clearLocal = false)`; local-only tables (rejected records, device_meta) are kept.
 * Other tenant: everything is cleared (no tenant-A data may remain on a tenant-B device), so it requires that every
 * record without a server copy was exported first ([exportUnpreserved] then [markExported]).
 */
class DeviceReassignment(
    private val db: PowerSyncDatabase,
    private val auth: AuthClient,
    private val scopes: DeviceScopeStore,
) {
    suspend fun check(): ReassignmentCheck {
        val s = scopes.current()
        return ReassignmentCheck(
            s?.state, s?.phase,
            pendingUploads = db.get("SELECT count(*) FROM ps_crud") { it.getLong(0)!! },
            unpreservedRejections = db.get(UNPRESERVED_COUNT) { it.getLong(0)!! },
            unexportedUnpreserved = db.get("$UNPRESERVED_COUNT AND exported_at IS NULL") { it.getLong(0)!! },
        )
    }

    suspend fun begin(): ReassignmentCheck {
        db.writeTransaction { tx ->
            val state = tx.getOptional("SELECT state FROM device_scope WHERE id = 'current'") { Box(it.getString(0)) }?.v
                ?: throw ReassignmentBlocked("NOT_ENROLLED")
            if (state == ScopeState.ACTIVE || state == ScopeState.SCOPE_CHANGED) {
                tx.execute(
                    "UPDATE device_scope SET state = ?, phase = ?, updated_at = ? WHERE id = 'current'",
                    listOf(ScopeState.SWITCHING, SwitchPhase.DRAINING, now()),
                )
            } // already SWITCHING: idempotent
        }
        return check()
    }

    /**
     * @param obtainNewTokens returns and PERSISTS (via [AuthClient]) the tokens of the new scope, e.g.
     *   `{ auth.enroll(code, label) }` for a new identity, or `{ auth.accessToken(forceRefresh = true); auth.currentTokens()!! }`
     *   when the server already reassigned this device record.
     * @param reconnect reconnects the SDK with the connector once the new scope is active.
     */
    suspend fun complete(obtainNewTokens: suspend () -> Tokens, reconnect: suspend () -> Unit) {
        var s = scopes.current() ?: throw ReassignmentBlocked("NOT_ENROLLED")
        if (s.state != ScopeState.SWITCHING) throw ReassignmentBlocked("NOT_STARTED")
        if (s.phase == SwitchPhase.DRAINING) {
            requireDrained()
            db.disconnect()      // no further uploads or downloads under the old token
            requireDrained()     // nothing can enqueue meanwhile (punches are refused); re-check after disconnect
            setPhase(SwitchPhase.ENROLLING)
            obtainNewTokens()
            setPhase(SwitchPhase.CLEARING)
            s = scopes.current()!!
        }
        if (s.phase == SwitchPhase.ENROLLING) {   // restarted while obtaining tokens
            if (!tokensChanged(s)) {
                setPhase(SwitchPhase.DRAINING); throw ReassignmentBlocked("ENROLLMENT_NOT_COMPLETED")
            }
            setPhase(SwitchPhase.CLEARING)
        }
        clearAndActivate(s)
        reconnect()
    }

    /** After a restart: finish a reassignment whose new tokens are already stored. Returns the resulting state. */
    suspend fun resume(reconnect: suspend () -> Unit): String? {
        val s = scopes.current()
        if (s == null) {                       // a cross-tenant clear finished but activation did not
            scopes.initializeIfMissing(auth.currentTokens())
            return scopes.current()?.state
        }
        if (s.state != ScopeState.SWITCHING) return s.state
        when (s.phase) {
            SwitchPhase.ENROLLING -> if (tokensChanged(s)) { setPhase(SwitchPhase.CLEARING); clearAndActivate(s); reconnect() }
                                     else setPhase(SwitchPhase.DRAINING)
            SwitchPhase.CLEARING -> { clearAndActivate(s); reconnect() }
        }
        return scopes.current()?.state       // DRAINING stays: the app shows "reassignment in progress"
    }

    suspend fun abort() {
        val tokenScope = auth.currentTokens()?.scope
        db.writeTransaction { tx ->
            val row = tx.getOptional("SELECT tenant_id, location_id, state, phase FROM device_scope WHERE id = 'current'") {
                listOf(it.getString(0), it.getString(1), it.getString(2), it.getString(3))
            } ?: return@writeTransaction
            if (row[2] != ScopeState.SWITCHING || row[3] != SwitchPhase.DRAINING) throw ReassignmentBlocked("CANNOT_ABORT_${row[3]}")
            val same = tokenScope == null || (tokenScope.tenantId == row[0] && tokenScope.locationId == row[1])
            tx.execute(
                "UPDATE device_scope SET state = ?, phase = NULL, updated_at = ? WHERE id = 'current'",
                listOf(if (same) ScopeState.ACTIVE else ScopeState.SCOPE_CHANGED, now()),
            )
        }
    }

    /** Records with no known server copy, for the app to hand to support before a cross-tenant move. */
    suspend fun exportUnpreserved(): JSONArray {
        val rows = db.getAll(
            "SELECT id, punch_id, op_id, code, payload, capture_tenant_id, capture_location_id, recorded_at " +
                "FROM rejected_uploads WHERE coalesce(server_preserved, 0) = 0 ORDER BY recorded_at",
        ) { c -> JSONObject().apply { listOf("id", "punch_id", "op_id", "code", "payload", "capture_tenant_id", "capture_location_id", "recorded_at").forEachIndexed { i, k -> put(k, c.getString(i)) } } }
        return JSONArray(rows)
    }

    /** Marks exported records; only then may a cross-tenant reassignment clear them. The rows themselves stay. */
    suspend fun markExported(ids: List<String>) {
        db.writeTransaction { tx ->
            ids.forEach { tx.execute("UPDATE rejected_uploads SET exported_at = ? WHERE id = ? AND exported_at IS NULL", listOf(now(), it)) }
        }
    }

    // ------------------------------------------------------------------------------------------------ internals
    private suspend fun requireDrained() {
        val pending = db.get("SELECT count(*) FROM ps_crud") { it.getLong(0)!! }
        if (pending > 0) throw ReassignmentBlocked("PENDING_UPLOADS", pending)
    }

    private suspend fun setPhase(phase: String) {
        db.writeTransaction { tx ->
            tx.execute("UPDATE device_scope SET phase = ?, updated_at = ? WHERE id = 'current'", listOf(phase, now()))
        }
    }

    private fun tokensChanged(s: DeviceScope): Boolean {
        val t = auth.currentTokens()?.scope ?: return false
        return t.tenantId != s.tenantId || t.locationId != s.locationId || t.deviceId != s.deviceId
    }

    private suspend fun clearAndActivate(old: DeviceScope) {
        val target = auth.currentTokens()?.scope ?: throw ReassignmentBlocked("NO_TOKENS")
        requireDrained()
        val sameTenant = target.tenantId == old.tenantId
        if (!sameTenant) {
            val unexported = db.get("$UNPRESERVED_COUNT AND exported_at IS NULL") { it.getLong(0)!! }
            if (unexported > 0) throw ReassignmentBlocked("UNEXPORTED_UNPRESERVED_RECORDS", unexported)  // stays CLEARING
        }
        // Same tenant keeps local-only tables (including device_scope, still SWITCHING/CLEARING: a crash here resumes).
        // Other tenant also clears device_scope; a crash before the insert below is resumed by initializeIfMissing.
        db.disconnectAndClear(clearLocal = !sameTenant)
        db.writeTransaction { tx ->
            tx.execute("DELETE FROM device_scope WHERE id = 'current'")
            tx.execute(
                "INSERT INTO device_scope(id, tenant_id, location_id, device_id, state, updated_at) VALUES('current', ?, ?, ?, ?, ?)",
                listOf(target.tenantId, target.locationId, target.deviceId, ScopeState.ACTIVE, now()),
            )
        }
    }

    private data class Box(val v: String?)

    private companion object {
        const val UNPRESERVED_COUNT = "SELECT count(*) FROM rejected_uploads WHERE coalesce(server_preserved, 0) = 0"
    }
}
