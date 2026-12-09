# Native SDK contract (Kotlin and Swift)
Use one persistent database per device/tenant/location. The SDK manages SQLite and the FIFO CRUD queue.
Do not use an insert-only table: receipts must sync back into the same `punch_commands` table.
Declare the projection columns from projection.sql (text or integer; SDK adds id).
Only insert commands; records and terminal receipts are read-only to the app.
After an initial online sync, allocate the next per-device sequence and insert one command in one SQLite transaction.
Use UUIDs for command IDs and record IDs; reuse record ID for clock-out.
Use the latest local authoritative version (or predicted version for an earlier pending clock-in) as expected_version.
Local rows show pending when status is NULL. Accepted/rejected/conflict rows come from the authoritative projection.
Use the signed device ID in local filtering, never use unsigned local scope as backend authorization.
Do not complete the CRUD transaction until the API returns HTTP 200 with a matching command ID and terminal status.
503, network error and token expiry retain the pending entry. Invalid data/ID collisions quarantine and alert the operator; do not silently discard.
A device reset must preserve or recover sequence and pending data. Fresh enrollment, token rotation, secure storage, logout and cache cleanup must be integrated with existing authentication.
Native examples are integration scaffolds, not compiled Android/Xcode apps.
