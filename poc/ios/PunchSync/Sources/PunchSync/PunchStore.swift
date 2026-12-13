import Foundation

public struct PunchPayload: Codable, Equatable {
    public let punch_id: String
    public let employee_id: String
    public let punch_type: String
    public let device_time: String
    public let clock_offset_ms: Int64?
}

/// Durable outbox entry; serialized verbatim as the push wire format.
public struct PushOp: Codable, Equatable {
    public let op_id: String
    public let seq: Int64
    public let type: String
    public let payload: PunchPayload
}

public struct OpResult: Codable, Equatable {
    public let op_id: String?
    public let status: String
    public let rev: Int64?
    public let code: String?
    public var retry_after_seconds: Int64? = nil

    public init(op_id: String?, status: String, rev: Int64?, code: String?, retry_after_seconds: Int64? = nil) {
        self.op_id = op_id; self.status = status; self.rev = rev; self.code = code
        self.retry_after_seconds = retry_after_seconds
    }
}

public struct Change: Codable, Equatable {
    public let rev: Int64
    public let punch_id: String
    public let employee_id: String
    public let punch_type: String
    public let device_time: String
    public let effective_time: String
    public let flags: [String]
}

public struct LocalPunch: Equatable {
    public let punchId: String
    public let employeeId: String
    public let punchType: String
    public let rev: Int64?
    /// SYNCED (authoritative) or the coarse outbox state PENDING / ACKED / REJECTED.
    public let status: String
}

/// SQLite adapter for OutboxRepository and LocalReplica. Same schema, states and transactions as
/// the Kotlin PunchStore.
public final class PunchStore: OutboxRepository, LocalReplica {
    let db: Database
    private let now: () -> Date
    private let stuckAfterAttempts: Int
    private let encoder = JSONEncoder()
    private let decoder = JSONDecoder()
    public var onChange: (() -> Void)?

    static let schemaVersion: Int64 = 2
    static let uploadable: [OpState] = [.pending, .retryScheduled]
    static let outboxV2 = """
        CREATE TABLE outbox(seq INTEGER PRIMARY KEY, op_id TEXT NOT NULL UNIQUE,
          punch_id TEXT NOT NULL UNIQUE, body TEXT NOT NULL,
          state TEXT NOT NULL CHECK(state IN \(OpState.sqlIn(OpState.allCases))), rev INTEGER, error TEXT,
          attempts INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL)
        """
    static let base = [
        """
        CREATE TABLE IF NOT EXISTS punches(punch_id TEXT PRIMARY KEY, rev INTEGER NOT NULL UNIQUE,
          employee_id TEXT NOT NULL, punch_type TEXT NOT NULL, device_time TEXT NOT NULL,
          effective_time TEXT NOT NULL, flags TEXT NOT NULL)
        """,
        "CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    ]

    public init(db: Database, now: @escaping () -> Date = Date.init, stuckAfterAttempts: Int = 10) throws {
        self.db = db
        self.now = now
        self.stuckAfterAttempts = stuckAfterAttempts
        try db.transaction { tx in try Self.migrate(tx) }
        try recoverInterruptedUploads()
    }

    /// v0 -> v2 fresh install; v1 (Phase I, 3-state CHECK) -> v2 rebuilds the outbox keeping every row.
    static func migrate(_ tx: Database) throws {
        let version = try tx.query("PRAGMA user_version")[0]["user_version"] as? Int64 ?? 0
        if version >= schemaVersion { return }
        for s in base { try tx.execute(s) }
        let hasOutbox = !(try tx.query("SELECT name FROM sqlite_master WHERE type='table' AND name='outbox'")).isEmpty
        if hasOutbox {
            try tx.execute("ALTER TABLE outbox RENAME TO outbox_v1")
            try tx.execute(outboxV2)
            try tx.execute("INSERT INTO outbox SELECT seq, op_id, punch_id, body, state, rev, error, attempts, created_at FROM outbox_v1")
            try tx.execute("DROP TABLE outbox_v1")
        } else {
            try tx.execute(outboxV2)
        }
        for s in OpState.guardTriggers() { try tx.execute(s) }
        try tx.execute("PRAGMA user_version = \(schemaVersion)")
    }

    static func iso(_ d: Date) -> String {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return f.string(from: d)
    }

    static func parse(_ s: String) -> Date? {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return f.date(from: s) ?? ISO8601DateFormatter().date(from: s)
    }

    @discardableResult
    public func recordPunch(employeeId: String, punchType: String) throws -> String {
        precondition(punchType == "CLOCK_IN" || punchType == "CLOCK_OUT")
        let punchId = UUID().uuidString.lowercased()
        try db.transaction { tx in
            let seq = Int64(try meta(tx, "next_seq") ?? "1")!
            let offset = try meta(tx, "clock_offset_ms").flatMap { Int64($0) }
            let op = PushOp(op_id: UUID().uuidString.lowercased(), seq: seq, type: "PUNCH",
                            payload: PunchPayload(punch_id: punchId, employee_id: employeeId, punch_type: punchType,
                                                  device_time: Self.iso(now()), clock_offset_ms: offset))
            let body = String(data: try encoder.encode(op), encoding: .utf8)!
            try tx.execute("INSERT INTO outbox(seq, op_id, punch_id, body, state, created_at) VALUES(?,?,?,?,'PENDING',?)",
                           [seq, op.op_id, punchId, body, Self.iso(now())])
            try setMeta(tx, "next_seq", String(seq + 1))
        }
        onChange?()
        return punchId
    }

    /// Read-only peek at the next uploadable ops.
    public func pendingBatch(limit: Int) throws -> [PushOp] {
        try db.query("SELECT body FROM outbox WHERE state IN \(OpState.sqlIn(Self.uploadable)) ORDER BY seq LIMIT ?", [limit]).map {
            try decoder.decode(PushOp.self, from: ($0["body"] as! String).data(using: .utf8)!)
        }
    }

    public func claimBatch(limit: Int) throws -> [OutboxEntry] {
        try db.transaction { tx in
            if !(try tx.query("SELECT 1 AS x FROM outbox WHERE state='UPLOADING' LIMIT 1")).isEmpty { return [] }  // FIFO
            let rows = try tx.query("SELECT op_id, body, created_at, attempts FROM outbox WHERE state IN \(OpState.sqlIn(Self.uploadable)) ORDER BY seq LIMIT ?", [limit])
            for r in rows { try tx.execute("UPDATE outbox SET state='UPLOADING' WHERE op_id=?", [r["op_id"] as! String]) }
            return try rows.map {
                OutboxEntry(op: try decoder.decode(PushOp.self, from: ($0["body"] as! String).data(using: .utf8)!),
                            createdAt: Self.parse($0["created_at"] as! String) ?? now(), attempts: Int($0["attempts"] as! Int64))
            }
        }
    }

    public func applyResults(_ results: [OpResult]) throws {
        try db.transaction { tx in
            for r in results {
                guard let id = r.op_id else { continue }
                switch r.status {
                case "APPLIED", "DUPLICATE":
                    try tx.execute("UPDATE outbox SET state='ACKED', rev=?, error=NULL WHERE op_id=? AND state IN \(OpState.sqlIn(OpState.sources(of: .acked)))", [r.rev, id])
                case "REJECTED":
                    try tx.execute("UPDATE outbox SET state='REJECTED', error=? WHERE op_id=? AND state IN \(OpState.sqlIn(OpState.sources(of: .rejected)))", [r.code ?? "REJECTED", id])
                default:
                    try tx.execute("UPDATE outbox SET state='RETRY_SCHEDULED', attempts=attempts+1, error=? WHERE op_id=? AND state='UPLOADING'", [r.code ?? r.status, id])
                }
            }
        }
        onChange?()
    }

    @discardableResult
    public func releaseClaimed(reason: String) throws -> Int {
        try db.transaction { tx in
            let n = try tx.query("SELECT COUNT(*) AS n FROM outbox WHERE state='UPLOADING'")[0]["n"] as! Int64
            try tx.execute("UPDATE outbox SET state='RETRY_SCHEDULED', attempts=attempts+1, error=? WHERE state='UPLOADING'", [reason])
            return Int(n)
        }
    }

    /// After a crash mid-upload, UPLOADING rows return to PENDING: re-sending the same op_id is safe.
    @discardableResult
    public func recoverInterruptedUploads() throws -> Int {
        try db.transaction { tx in
            let n = try tx.query("SELECT COUNT(*) AS n FROM outbox WHERE state='UPLOADING'")[0]["n"] as! Int64
            if n > 0 { try tx.execute("UPDATE outbox SET state='PENDING' WHERE state='UPLOADING'") }
            return Int(n)
        }
    }

    @discardableResult
    public func applyPull(_ changes: [Change], cursor: Int64, serverOffsetMs: Int64?) throws -> Int {
        let reconciled: Int = try db.transaction { tx in
            let current = Int64(try meta(tx, "cursor") ?? "0")!
            guard cursor >= current else { throw SyncError.protocolViolation("server cursor regressed") }
            for c in changes {
                let flags = String(data: try encoder.encode(c.flags), encoding: .utf8)!
                try tx.execute("INSERT OR IGNORE INTO punches VALUES(?,?,?,?,?,?,?)",
                               [c.punch_id, c.rev, c.employee_id, c.punch_type, c.device_time, c.effective_time, flags])
            }
            try setMeta(tx, "cursor", String(cursor))
            if let o = serverOffsetMs { try setMeta(tx, "clock_offset_ms", String(o)) }
            let done = try tx.query("SELECT COUNT(*) AS n FROM outbox WHERE state='ACKED' AND rev <= ? AND rev IN (SELECT rev FROM punches)", [cursor])[0]["n"] as! Int64
            try tx.execute("DELETE FROM outbox WHERE state='ACKED' AND rev <= ? AND rev IN (SELECT rev FROM punches)", [cursor])
            return Int(done)
        }
        onChange?()
        return reconciled
    }

    public func cursor() throws -> Int64 { Int64(try meta(db, "cursor") ?? "0")! }
    public func clockOffsetMs() throws -> Int64? { try meta(db, "clock_offset_ms").flatMap { Int64($0) } }

    /// Count by coarse state ("PENDING" includes UPLOADING and RETRY_SCHEDULED) or by exact OpState raw value.
    public func count(_ state: String) throws -> Int {
        let d = try diagnostics()
        if let exact = OpState(rawValue: state), state != "PENDING" { return d.byState[exact] ?? 0 }
        return d.byState.filter { $0.key.coarse == state }.values.reduce(0, +)
    }

    public func diagnostics() throws -> OutboxDiagnostics {
        let rows = try db.query("SELECT state, COUNT(*) AS n, MAX(attempts) AS a, SUM(attempts >= ?) AS s FROM outbox GROUP BY state", [stuckAfterAttempts])
        var byState: [OpState: Int] = [:]
        for s in OpState.allCases { byState[s] = 0 }
        var maxAttempts = 0, stuck = 0
        for r in rows {
            let s = OpState(rawValue: r["state"] as! String)!
            byState[s] = Int(r["n"] as! Int64)
            maxAttempts = max(maxAttempts, Int((r["a"] as? Int64) ?? 0))
            if s != .rejected { stuck += Int((r["s"] as? Int64) ?? 0) }
        }
        let oldest = try db.query("SELECT MIN(created_at) AS c FROM outbox WHERE state IN \(OpState.sqlIn(Self.uploadable + [.uploading]))")[0]["c"] as? String
        let age = oldest.flatMap(Self.parse).map { Int64((now().timeIntervalSince($0) * 1000).rounded()) }
        return OutboxDiagnostics(byState: byState, oldestUnacknowledgedAgeMs: age, maxAttempts: maxAttempts, stuck: stuck,
                                 cursor: try cursor())
    }

    /// UI read model: authoritative rows plus the local overlay for punches not yet pulled.
    public func punches() throws -> [LocalPunch] {
        let synced = try db.query("SELECT punch_id, employee_id, punch_type, rev FROM punches ORDER BY rev").map {
            LocalPunch(punchId: $0["punch_id"] as! String, employeeId: $0["employee_id"] as! String,
                       punchType: $0["punch_type"] as! String, rev: $0["rev"] as? Int64, status: "SYNCED")
        }
        let ids = Set(synced.map(\.punchId))
        let overlay = try db.query("SELECT body, state, rev FROM outbox ORDER BY seq").compactMap { row -> LocalPunch? in
            let op = try decoder.decode(PushOp.self, from: (row["body"] as! String).data(using: .utf8)!)
            if ids.contains(op.payload.punch_id) { return nil }
            return LocalPunch(punchId: op.payload.punch_id, employeeId: op.payload.employee_id,
                              punchType: op.payload.punch_type, rev: row["rev"] as? Int64,
                              status: OpState(rawValue: row["state"] as! String)!.coarse)
        }
        return synced + overlay
    }

    private func meta(_ tx: Database, _ key: String) throws -> String? {
        try tx.query("SELECT value FROM meta WHERE key=?", [key]).first?["value"] as? String
    }

    private func setMeta(_ tx: Database, _ key: String, _ value: String) throws {
        try tx.execute("INSERT INTO meta(key, value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", [key, value])
    }
}
