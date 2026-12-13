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
    /// SYNCED (authoritative) or the outbox state PENDING / ACKED / REJECTED.
    public let status: String
}

/// Same schema and transactions as the Kotlin PunchStore and the Python reference client.
public final class PunchStore {
    let db: Database
    private let now: () -> Date
    private let encoder = JSONEncoder()
    private let decoder = JSONDecoder()
    public var onChange: (() -> Void)?

    static let schema = [
        """
        CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY, op_id TEXT NOT NULL UNIQUE,
          punch_id TEXT NOT NULL UNIQUE, body TEXT NOT NULL,
          state TEXT NOT NULL CHECK(state IN ('PENDING','ACKED','REJECTED')), rev INTEGER, error TEXT,
          attempts INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS punches(punch_id TEXT PRIMARY KEY, rev INTEGER NOT NULL UNIQUE,
          employee_id TEXT NOT NULL, punch_type TEXT NOT NULL, device_time TEXT NOT NULL,
          effective_time TEXT NOT NULL, flags TEXT NOT NULL)
        """,
        "CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    ]

    public init(db: Database, now: @escaping () -> Date = Date.init) throws {
        self.db = db
        self.now = now
        try db.transaction { tx in for s in Self.schema { try tx.execute(s) } }
    }

    static func iso(_ d: Date) -> String {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return f.string(from: d)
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

    public func pendingBatch(limit: Int) throws -> [PushOp] {
        try db.query("SELECT body FROM outbox WHERE state='PENDING' ORDER BY seq LIMIT ?", [limit]).map {
            try decoder.decode(PushOp.self, from: ($0["body"] as! String).data(using: .utf8)!)
        }
    }

    public func applyResults(_ results: [OpResult]) throws {
        try db.transaction { tx in
            for r in results {
                guard let id = r.op_id else { continue }
                switch r.status {
                case "APPLIED", "DUPLICATE":
                    try tx.execute("UPDATE outbox SET state='ACKED', rev=? WHERE op_id=? AND state='PENDING'", [r.rev, id])
                case "REJECTED":
                    try tx.execute("UPDATE outbox SET state='REJECTED', error=? WHERE op_id=?", [r.code ?? "REJECTED", id])
                default:
                    try tx.execute("UPDATE outbox SET attempts=attempts+1 WHERE op_id=?", [id])
                }
            }
        }
        onChange?()
    }

    public func applyPull(_ changes: [Change], cursor: Int64, serverOffsetMs: Int64?) throws {
        try db.transaction { tx in
            let current = Int64(try meta(tx, "cursor") ?? "0")!
            guard cursor >= current else { throw SyncError.protocolViolation("server cursor regressed") }
            for c in changes {
                let flags = String(data: try encoder.encode(c.flags), encoding: .utf8)!
                try tx.execute("INSERT OR IGNORE INTO punches VALUES(?,?,?,?,?,?,?)",
                               [c.punch_id, c.rev, c.employee_id, c.punch_type, c.device_time, c.effective_time, flags])
            }
            try setMeta(tx, "cursor", String(cursor))
            if let o = serverOffsetMs { try setMeta(tx, "clock_offset_ms", String(o)) }
            try tx.execute("DELETE FROM outbox WHERE state='ACKED' AND rev <= ?", [cursor])
        }
        onChange?()
    }

    public func cursor() throws -> Int64 { Int64(try meta(db, "cursor") ?? "0")! }
    public func clockOffsetMs() throws -> Int64? { try meta(db, "clock_offset_ms").flatMap { Int64($0) } }

    public func count(_ state: String) throws -> Int {
        Int(try db.query("SELECT COUNT(*) AS n FROM outbox WHERE state=?", [state])[0]["n"] as! Int64)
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
                              punchType: op.payload.punch_type, rev: row["rev"] as? Int64, status: row["state"] as! String)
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
