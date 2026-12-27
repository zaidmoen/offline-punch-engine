package clock.client

import com.powersync.db.schema.Column
import com.powersync.db.schema.Schema
import com.powersync.db.schema.Table

/**
 * Client-side SQLite schema managed by the PowerSync SDK.
 *
 * Synced tables mirror the PostgreSQL tables published to PowerSync (column subsets; `id` is implicit).
 * `punches` is the only table the app writes to: an insert is queued by the SDK and uploaded by [ClockConnector].
 * Local-only tables are never uploaded and never overwritten by sync.
 *
 * Upgrading an existing device database needs no migration step and deletes nothing: PowerSync tables are views
 * over JSON rows, so added columns read as NULL on old rows (legacy punches without capture scope, historical
 * `rejected_uploads` with `server_preserved` NULL = "no server copy known").
 */
val clockSchema = Schema(
    Table("locations", listOf(Column.text("tenant_id"), Column.text("name"), Column.integer("offline_enabled"),
        Column.text("offline_start_date"))),
    Table("employees", listOf(Column.text("tenant_id"), Column.text("location_id"), Column.text("employee_id"),
        Column.text("user_id"), Column.text("display_name"), Column.text("position"), Column.text("status"))),
    Table("forecast_clocks", listOf(Column.text("tenant_id"), Column.text("location_id"), Column.text("employee_id"),
        Column.text("shift_id"), Column.text("position"), Column.text("scheduled_start"), Column.text("scheduled_end"))),
    Table("actual_clocks", listOf(Column.text("tenant_id"), Column.text("location_id"), Column.text("employee_id"),
        Column.text("shift_id"), Column.text("position"), Column.text("clock_in"), Column.text("clock_out"),
        Column.text("clock_in_source"), Column.text("clock_out_source"), Column.text("breaks"), Column.text("status"),
        Column.integer("version"))),
    Table("punches", listOf(Column.text("tenant_id"), Column.text("location_id"), Column.text("employee_id"),
        Column.text("device_id"), Column.text("op_id"), Column.integer("device_seq"), Column.text("punch_type"),
        Column.text("device_time"), Column.text("effective_time"), Column.text("actual_clock_id"), Column.text("outcome"),
        Column.text("flags"),
        // Capture scope, stamped in the same local transaction as the punch (and therefore in its ps_crud entry).
        // Immutable: punches are insert-only and any local UPDATE is quarantined by the connector, never uploaded.
        // Not in the PostgreSQL table: they travel in the op as `capture` and are NULL on rows synced down.
        Column.text("capture_tenant_id"), Column.text("capture_location_id"), Column.text("capture_device_id"))),
    Table("clock_conflicts", listOf(Column.text("tenant_id"), Column.text("location_id"), Column.text("employee_id"),
        Column.text("actual_clock_id"), Column.text("punch_id"), Column.text("attribute"), Column.text("candidates"),
        Column.text("resolution"), Column.text("resolved_value"), Column.text("reason"))),
    // Local only: the device's monotonic sequence counter.
    Table(name = "device_meta", columns = listOf(Column.integer("next_seq")), localOnly = true),
    // Local only: ops the server did not apply. server_preserved = 1: the server holds the punch (QUARANTINED,
    // review_id); 0 or NULL (rows written before protocol 2): THIS ROW MAY BE THE ONLY COPY, so it is never cleared
    // by a reassignment unless exported first (exported_at). See DeviceReassignment.
    Table(name = "rejected_uploads", columns = listOf(Column.text("punch_id"), Column.text("op_id"),
        Column.text("code"), Column.text("payload"), Column.integer("server_preserved"), Column.text("review_id"),
        Column.text("capture_tenant_id"), Column.text("capture_location_id"), Column.text("recorded_at"),
        Column.text("exported_at")), localOnly = true),
    // Local only, single row id='current': why uploads are stalled (UploadHealthStore). OK when absent.
    Table(name = "upload_health", columns = listOf(Column.text("state"), Column.text("detail"), Column.text("since"),
        Column.text("updated_at")), localOnly = true),
    // Local only, single row id='current': outcome of the library's own reconnect attempts (RecoveryStatusStore).
    Table(name = "recovery_status", columns = listOf(Column.text("state"), Column.text("step"), Column.text("error"),
        Column.text("reconnect_error"), Column.text("updated_at")), localOnly = true),
    // Local only, single row id='current': the scope new punches are stamped with, and the reassignment state
    // machine (state ACTIVE | SCOPE_CHANGED | SWITCHING; phase DRAINING | ENROLLING | CLEARING while SWITCHING).
    // Punches are recorded only while state = ACTIVE; the check runs inside the punch's own write transaction.
    Table(name = "device_scope", columns = listOf(Column.text("tenant_id"), Column.text("location_id"),
        Column.text("device_id"), Column.text("state"), Column.text("phase"), Column.text("observed_tenant_id"),
        Column.text("observed_location_id"), Column.text("updated_at"),
        // Persisted before the first enrollment attempt of a reassignment and reused by every retry (R4/R9).
        Column.text("enroll_request_id")), localOnly = true),
)
