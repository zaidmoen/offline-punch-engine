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
        Column.text("flags"))),
    Table("clock_conflicts", listOf(Column.text("tenant_id"), Column.text("location_id"), Column.text("employee_id"),
        Column.text("actual_clock_id"), Column.text("punch_id"), Column.text("attribute"), Column.text("candidates"),
        Column.text("resolution"), Column.text("resolved_value"), Column.text("reason"))),
    // Local only: the device's monotonic sequence counter, and uploads the server rejected permanently.
    Table(name = "device_meta", columns = listOf(Column.integer("next_seq")), localOnly = true),
    Table(name = "rejected_uploads", columns = listOf(Column.text("punch_id"), Column.text("op_id"),
        Column.text("code"), Column.text("payload")), localOnly = true),
)
