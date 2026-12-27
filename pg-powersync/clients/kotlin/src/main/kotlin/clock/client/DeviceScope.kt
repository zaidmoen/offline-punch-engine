package clock.client

import com.powersync.PowerSyncDatabase
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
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

/** A token of another tenant may not sync or upload this database yet: its previous tenant transition is unfinished. */
class TenantTransitionIncomplete(val persistedTenant: String, val tokenTenant: String) :
    IOException("sync refused: database still holds tenant '$persistedTenant' data; token is for '$tokenTenant'")

/**
 * R10 invariant: never connect a new tenant identity to a database whose previous tenant transition has not safely
 * completed. The persisted `device_scope.tenant_id` names the tenant whose data (synced rows, local-only records)
 * the database holds. It changes to a new tenant only in [DeviceReassignment]'s activation, which runs after the
 * cross-tenant clear (and therefore after export of device-only records). Pure, so it is unit-tested.
 */
object SyncGate {
    /**
     * @param persistedTenant tenant of the `device_scope` row, or null when the database holds no tenant data
     *   (never enrolled, or a cross-tenant clear completed before activation).
     */
    fun allows(persistedTenant: String?, tokenTenant: String): Boolean = persistedTenant == null || persistedTenant == tokenTenant
}

class DeviceScopeStore(private val db: PowerSyncDatabase) {

    /** Throws [TenantTransitionIncomplete] unless [tokens] may sync/upload this database ([SyncGate]). */
    suspend fun requireSyncAllowed(tokens: Tokens) {
        val persisted = current()?.tenantId
        val tenant = tokens.scope.tenantId
        if (!SyncGate.allows(persisted, tenant)) {
            val refused = TenantTransitionIncomplete(persisted!!, tenant)
            RecoveryStatusStore.record(db, RecoveryState.RECONNECT_DEFERRED, "sync", refused)   // observable, written once
            throw refused
        }
        if (RecoveryStatusStore.current(db).state == RecoveryState.RECONNECT_DEFERRED) {
            RecoveryStatusStore.record(db, RecoveryState.OK, "sync")                          // gate open again
        }
    }

    suspend fun syncAllowed(tokens: Tokens?): Boolean =
        tokens == null || SyncGate.allows(current()?.tenantId, tokens.scope.tenantId)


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

/**
 * R12: reassignment transitions are serialized per DATABASE, not per process. Two instances that open the same
 * file share one lock (same identifier); independent devices (different files) never wait for each other. An entry
 * exists only while some caller holds or waits for it, so the registry cannot grow without bound. Across processes
 * the compare-and-set on `device_scope.phase` remains the guard.
 */
internal object TransitionLocks {
    private class Entry(val mutex: Mutex) { var users = 0 }
    private val entries = HashMap<String, Entry>()

    suspend fun <T> withLock(key: String, block: suspend () -> T): T {
        val entry = synchronized(entries) { entries.getOrPut(key) { Entry(Mutex()) }.also { it.users++ } }
        try {
            return entry.mutex.withLock { block() }
        } finally {
            synchronized(entries) { if (--entry.users == 0) entries.remove(key) }
        }
    }

    /** Test aid: number of keys currently held or awaited. */
    fun activeKeys(): Int = synchronized(entries) { entries.size }
}

/** Snapshot used to decide whether clearing is safe. */
data class ReassignmentCheck(
    val state: String?, val phase: String?, val pendingUploads: Long, val unpreservedRejections: Long, val unexportedUnpreserved: Long,
) {
    val drained: Boolean get() = pendingUploads == 0L
}

/**
 * Moves the device to another location (or tenant) without losing or misattributing punches.
 * Full state machine and recovery matrix: docs/postgres-powersync/reassignment-state-machine.md.
 *
 *   begin()     ACTIVE|SCOPE_CHANGED -> SWITCHING/DRAINING. New punches are refused from this commit on.
 *   (online)    the SDK drains ps_crud as usual; every result is either committed or preserved before dequeue.
 *   complete()  DRAINING -> ENROLLING -> CLEARING -> ACTIVE: requires ps_crud empty; obtains the new tokens with a
 *               persisted enrollment request id; clears old synced data; activates the new scope; reconnects.
 *   resume()    after a restart: finishes whatever needs no user input, and ALWAYS reconnects.
 *   abort()     while DRAINING, or ENROLLING before new tokens exist: back to ACTIVE (or SCOPE_CHANGED).
 *
 * Failure semantics (R1): any failure inside complete() leaves the persisted phase at the last committed step
 * (ENROLLING keeps its request id, so a retry recovers a lost enrollment response) and reconnects the SDK with the
 * identity currently stored: the old one before new tokens exist, the new one afterwards. The device is never left
 * disconnected by a failed transition.
 * Concurrency (R9, R12): transitions run under a lock scoped to the database file ([TransitionLocks], keyed by
 * PowerSyncDatabase.identifier = directory + file name) and advance the phase with compare-and-set on the
 * persisted row, so concurrent complete()/resume() calls (or two instances) cannot both perform a step.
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
        TransitionLocks.withLock(db.identifier) {
            db.writeTransaction { tx ->
                val state = tx.getOptional("SELECT state FROM device_scope WHERE id = 'current'") { Box(it.getString(0)) }?.v
                    ?: throw ReassignmentBlocked("NOT_ENROLLED")
                if (state == ScopeState.ACTIVE || state == ScopeState.SCOPE_CHANGED) {
                    tx.execute(
                        "UPDATE device_scope SET state = ?, phase = ?, enroll_request_id = NULL, updated_at = ? WHERE id = 'current'",
                        listOf(ScopeState.SWITCHING, SwitchPhase.DRAINING, now()),
                    )
                } // already SWITCHING: idempotent
            }
        }
        return check()
    }

    /**
     * @param obtainNewTokens returns and PERSISTS (via [AuthClient]) the tokens of the new scope. It receives the
     *   enrollment request id persisted for this reassignment; pass it on so a retry recovers a lost response:
     *   `{ rid -> auth.enroll(code, label, rid) }`. When the server already reassigned this device record:
     *   `{ _ -> auth.accessToken(forceRefresh = true); auth.currentTokens()!! }`.
     * @param reconnect (re)connects the SDK with the connector; called after success AND after any failure.
     */
    suspend fun complete(obtainNewTokens: suspend (enrollmentRequestId: String) -> Tokens, reconnect: suspend () -> Unit) {
        TransitionLocks.withLock(db.identifier) {
            val start = scopes.current() ?: throw ReassignmentBlocked("NOT_ENROLLED")
            if (start.state != ScopeState.SWITCHING) throw ReassignmentBlocked("NOT_STARTED")
            try {
                if (start.phase == SwitchPhase.DRAINING || (start.phase == SwitchPhase.ENROLLING && !tokensChanged(start))) {
                    requireDrained()
                    db.disconnect()      // no further uploads or downloads under the old token
                    requireDrained()     // nothing can enqueue meanwhile (punches are refused); re-check after disconnect
                    val rid = ensureRequestId()
                    if (start.phase == SwitchPhase.DRAINING) advance(SwitchPhase.DRAINING, SwitchPhase.ENROLLING)
                    obtainNewTokens(rid) // retried with the SAME id after a crash or lost response
                    if (!tokensChanged(start)) throw ReassignmentBlocked("ENROLLMENT_RETURNED_SAME_IDENTITY")
                    advance(SwitchPhase.ENROLLING, SwitchPhase.CLEARING)
                } else if (start.phase == SwitchPhase.ENROLLING) {   // new tokens were stored before a crash
                    advance(SwitchPhase.ENROLLING, SwitchPhase.CLEARING)
                }
                clearAndActivate(scopes.current() ?: start)
            } catch (e: Throwable) {
                reconnectAfterFailure(reconnect, "complete", e)   // records; never connects an unfinished tenant move
                throw e
            }
            reconnectAfterSuccess(reconnect, "complete")           // state is ACTIVE; a reconnect failure is surfaced
        }
    }

    /**
     * R3: adopt a scope the SERVER already assigned (state SCOPE_CHANGED: the stored, server-issued token names it).
     * Needs no network when the queue is empty: begin() + complete() with the stored tokens. Queued punches keep their
     * capture scope and must upload first (they are preserved for review as SCOPE_MISMATCH), so with a non-empty
     * queue this fails with PENDING_UPLOADS and changes nothing. Never invoked implicitly: punching under the new
     * scope starts only after this explicit, completed transition.
     */
    suspend fun adoptServerScope(reconnect: suspend () -> Unit) {
        val s = scopes.current() ?: throw ReassignmentBlocked("NOT_ENROLLED")
        val resumable = s.state == ScopeState.SWITCHING && s.phase == SwitchPhase.DRAINING
        if (s.state != ScopeState.SCOPE_CHANGED && !resumable) throw ReassignmentBlocked("NO_SERVER_SCOPE_CHANGE")
        if (!tokensChanged(s)) throw ReassignmentBlocked("NO_SERVER_SCOPE_CHANGE")
        requireDrained()          // before begin(): a non-empty queue leaves the state untouched
        begin()
        complete({ _ -> auth.currentTokens() ?: throw ReassignmentBlocked("NO_TOKENS") }, reconnect)
    }

    /** After a restart (or any time): finish what needs no user input, report the state, and always reconnect. */
    suspend fun resume(reconnect: suspend () -> Unit): String? = TransitionLocks.withLock(db.identifier) {
        var stepError: Throwable? = null
        try {
            val s = scopes.current()
            when {
                s == null -> scopes.initializeIfMissing(auth.currentTokens())   // cross-tenant clear done, activation not
                s.state != ScopeState.SWITCHING -> Unit
                s.phase == SwitchPhase.CLEARING -> clearAndActivate(s)
                s.phase == SwitchPhase.ENROLLING && tokensChanged(s) -> {
                    advance(SwitchPhase.ENROLLING, SwitchPhase.CLEARING); clearAndActivate(scopes.current() ?: s)
                }
                else -> Unit  // DRAINING, or ENROLLING without new tokens: needs network / the enrollment code
            }
        } catch (e: ReassignmentBlocked) {
            // e.g. UNEXPORTED_UNPRESERVED_RECORDS: the state stays CLEARING; status() tells the app what to do
            RecoveryStatusStore.record(db, RecoveryState.TRANSITION_FAILED, "resume", e)
        } catch (e: Throwable) {
            stepError = e
        }
        if (stepError != null) {
            reconnectAfterFailure(reconnect, "resume", stepError)
            throw stepError
        }
        reconnectAfterSuccess(reconnect, "resume")
        scopes.current()?.state
    }

    suspend fun abort() {
        TransitionLocks.withLock(db.identifier) {
            val tokenScope = auth.currentTokens()?.scope
            db.writeTransaction { tx ->
                val row = tx.getOptional("SELECT tenant_id, location_id, device_id, state, phase FROM device_scope WHERE id = 'current'") {
                    listOf(it.getString(0), it.getString(1), it.getString(2), it.getString(3), it.getString(4))
                } ?: return@writeTransaction
                val newIdentity = tokenScope != null &&
                    (tokenScope.tenantId != row[0] || tokenScope.locationId != row[1] || tokenScope.deviceId != row[2])
                val abortable = row[3] == ScopeState.SWITCHING &&
                    (row[4] == SwitchPhase.DRAINING || (row[4] == SwitchPhase.ENROLLING && !newIdentity))
                if (!abortable) throw ReassignmentBlocked("CANNOT_ABORT_${row[4]}")
                val sameScope = tokenScope == null || (tokenScope.tenantId == row[0] && tokenScope.locationId == row[1])
                tx.execute(
                    "UPDATE device_scope SET state = ?, phase = NULL, enroll_request_id = NULL, updated_at = ? WHERE id = 'current'",
                    listOf(if (sameScope) ScopeState.ACTIVE else ScopeState.SCOPE_CHANGED, now()),
                )
            }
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

    /** Compare-and-set on the persisted phase: exactly one caller performs each step. */
    private suspend fun advance(from: String, to: String) {
        val changed = db.writeTransaction { tx ->
            tx.execute(
                "UPDATE device_scope SET phase = ?, updated_at = ? WHERE id = 'current' AND state = ? AND phase = ?",
                listOf(to, now(), ScopeState.SWITCHING, from),
            )
        }
        if (changed != 1L) throw ReassignmentBlocked("CONCURRENT_TRANSITION")
    }

    /** One enrollment request id per reassignment, persisted before the first attempt and reused by every retry. */
    private suspend fun ensureRequestId(): String = db.writeTransaction { tx ->
        tx.getOptional("SELECT enroll_request_id FROM device_scope WHERE id = 'current'") { Box(it.getString(0)) }?.v
            ?: java.util.UUID.randomUUID().toString().also {
                tx.execute("UPDATE device_scope SET enroll_request_id = ?, updated_at = ? WHERE id = 'current'", listOf(it, now()))
            }
    }

    private fun tokensChanged(s: DeviceScope): Boolean {
        val t = auth.currentTokens()?.scope ?: return false
        return t.tenantId != s.tenantId || t.locationId != s.locationId || t.deviceId != s.deviceId
    }

    /**
     * After a failed step (R1, R10, R14): record the original failure, then reconnect with the stored identity
     * unless the [SyncGate] refuses it (recorded as RECONNECT_DEFERRED). A reconnect error is recorded and attached to
     * the original as suppressed; the original is what the caller rethrows. Non-cancellable, no retries.
     */
    private suspend fun reconnectAfterFailure(reconnect: suspend () -> Unit, step: String, original: Throwable) {
        withContext(NonCancellable) {
            RecoveryStatusStore.record(db, RecoveryState.TRANSITION_FAILED, step, original)
            if (!scopes.syncAllowed(auth.currentTokens())) {
                RecoveryStatusStore.record(db, RecoveryState.RECONNECT_DEFERRED, step, original)
                return@withContext
            }
            try {
                reconnect()
            } catch (e: Throwable) {
                original.addSuppressed(e)
                RecoveryStatusStore.record(db, RecoveryState.RECONNECT_FAILED, step, original, e)
            }
        }
    }

    /** After a successful step: reconnect if allowed; record OK, DEFERRED, or RECONNECT_FAILED (then throw it). */
    private suspend fun reconnectAfterSuccess(reconnect: suspend () -> Unit, step: String) {
        if (!scopes.syncAllowed(auth.currentTokens())) {
            val cur = scopes.current()
            RecoveryStatusStore.record(db, RecoveryState.RECONNECT_DEFERRED, step,
                TenantTransitionIncomplete(cur?.tenantId ?: "?", auth.currentTokens()?.scope?.tenantId ?: "?"))
            return
        }
        try {
            reconnect()
            RecoveryStatusStore.record(db, RecoveryState.OK, step)
        } catch (e: Throwable) {
            RecoveryStatusStore.record(db, RecoveryState.RECONNECT_FAILED, step, null, e)
            throw ReconnectFailed(step, e)
        }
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
        db.writeTransaction { tx ->   // idempotent: re-running after a crash yields the same single ACTIVE row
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
