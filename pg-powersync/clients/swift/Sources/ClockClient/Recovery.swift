// R10 sync gate and R14 recovery status, same rules as clients/kotlin/.../DeviceScope.kt and RecoveryStatus.kt.
// UNVERIFIED: not compiled or executed here.
import Foundation
import PowerSync

/// A token of another tenant may not sync or upload this database: its previous tenant transition is unfinished.
public struct TenantTransitionIncomplete: Error, Sendable { public let persistedTenant: String; public let tokenTenant: String }

/// Thrown when a transition succeeded (state consistent) but reconnecting afterwards failed.
public struct ReconnectFailed: Error, Sendable { public let step: String; public let underlying: String }

/// Never connect a new tenant identity to a database whose previous tenant transition has not safely completed.
public enum SyncGate {
    public static func allows(persistedTenant: String?, tokenTenant: String) -> Bool {
        persistedTenant == nil || persistedTenant == tokenTenant
    }
}

public enum RecoveryState {
    public static let ok = "OK", transitionFailed = "TRANSITION_FAILED"
    public static let reconnectDeferred = "RECONNECT_DEFERRED", reconnectFailed = "RECONNECT_FAILED"
}

public struct RecoveryStatus: Sendable {
    public let state: String; public let step: String?; public let error: String?; public let reconnectError: String?
}

public enum RecoveryStatusStore {
    public static func current(_ db: PowerSyncDatabaseProtocol) async throws -> RecoveryStatus {
        try await db.getOptional(sql: "SELECT state, step, error, reconnect_error FROM recovery_status WHERE id = 'current'", parameters: []) { c in
            RecoveryStatus(state: try c.getStringOptional(index: 0) ?? RecoveryState.ok, step: try c.getStringOptional(index: 1),
                           error: try c.getStringOptional(index: 2), reconnectError: try c.getStringOptional(index: 3))
        } ?? RecoveryStatus(state: RecoveryState.ok, step: nil, error: nil, reconnectError: nil)
    }

    /// Writes only on change, so hot paths (credential fetches on every SDK retry) do not write repeatedly.
    static func record(_ db: PowerSyncDatabaseProtocol, _ state: String, step: String?, error: Error? = nil, reconnectError: Error? = nil) async throws {
        let err = error.map { String(String(describing: $0).prefix(500)) }
        let rerr = reconnectError.map { String(String(describing: $0).prefix(500)) }
        let now = ISO8601DateFormatter().string(from: Date())
        _ = try await db.writeTransaction { tx in
            let prev = try tx.getOptional(sql: "SELECT state, step, error, reconnect_error FROM recovery_status WHERE id = 'current'", parameters: [],
                                          mapper: { c in [try c.getStringOptional(index: 0), try c.getStringOptional(index: 1),
                                                          try c.getStringOptional(index: 2), try c.getStringOptional(index: 3)] })
            if prev == nil {
                if state != RecoveryState.ok {
                    _ = try tx.execute(sql: "INSERT INTO recovery_status(id, state, step, error, reconnect_error, updated_at) VALUES('current', ?, ?, ?, ?, ?)",
                                       parameters: [state, step, err, rerr, now])
                }
            } else if prev! != [state, step, err, rerr] {
                _ = try tx.execute(sql: "UPDATE recovery_status SET state = ?, step = ?, error = ?, reconnect_error = ?, updated_at = ? WHERE id = 'current'",
                                   parameters: [state, step, err, rerr, now])
            }
        }
    }
}

extension DeviceScopeStore {
    public func syncAllowed(_ tokens: Tokens?) async throws -> Bool {
        guard let tenant = tokens?.scope?.tenantId else { return true }
        return SyncGate.allows(persistedTenant: try await current()?.tenantId, tokenTenant: tenant)
    }

    /// Throws TenantTransitionIncomplete (recorded once as RECONNECT_DEFERRED) unless the tokens may sync this database.
    public func requireSyncAllowed(_ tokens: Tokens) async throws {
        guard let tenant = tokens.scope?.tenantId else { return }
        let persisted = try await current()?.tenantId
        if !SyncGate.allows(persistedTenant: persisted, tokenTenant: tenant) {
            let refused = TenantTransitionIncomplete(persistedTenant: persisted ?? "?", tokenTenant: tenant)
            try await RecoveryStatusStore.record(db, RecoveryState.reconnectDeferred, step: "sync", error: refused)
            throw refused
        }
        if try await RecoveryStatusStore.current(db).state == RecoveryState.reconnectDeferred {
            try await RecoveryStatusStore.record(db, RecoveryState.ok, step: "sync")
        }
    }
}
