// Swift counterpart of clients/kotlin/src/main/kotlin/clock/client (same schema, same upload contract).
// UNVERIFIED: not compiled or executed here (see Package.swift). Behaviour was verified with the Kotlin SDK.
import Foundation
import PowerSync

// MARK: - Schema (mirrors the PostgreSQL tables published to PowerSync)

public let clockSchema = Schema(tables: [
    Table(name: "locations", columns: [.text("tenant_id"), .text("name"), .integer("offline_enabled"), .text("offline_start_date")]),
    Table(name: "employees", columns: [.text("tenant_id"), .text("location_id"), .text("employee_id"), .text("user_id"),
                                       .text("display_name"), .text("position"), .text("status")]),
    Table(name: "forecast_clocks", columns: [.text("tenant_id"), .text("location_id"), .text("employee_id"), .text("shift_id"),
                                             .text("position"), .text("scheduled_start"), .text("scheduled_end")]),
    Table(name: "actual_clocks", columns: [.text("tenant_id"), .text("location_id"), .text("employee_id"), .text("shift_id"),
                                           .text("position"), .text("clock_in"), .text("clock_out"), .text("clock_in_source"),
                                           .text("clock_out_source"), .text("breaks"), .text("status"), .integer("version")]),
    Table(name: "punches", columns: [.text("tenant_id"), .text("location_id"), .text("employee_id"), .text("device_id"),
                                     .text("op_id"), .integer("device_seq"), .text("punch_type"), .text("device_time"),
                                     .text("effective_time"), .text("actual_clock_id"), .text("outcome"), .text("flags")]),
    Table(name: "clock_conflicts", columns: [.text("tenant_id"), .text("location_id"), .text("employee_id"),
                                             .text("actual_clock_id"), .text("punch_id"), .text("attribute"),
                                             .text("candidates"), .text("resolution"), .text("resolved_value"), .text("reason")]),
    Table(name: "device_meta", columns: [.integer("next_seq")], localOnly: true),
    Table(name: "rejected_uploads", columns: [.text("punch_id"), .text("op_id"), .text("code"), .text("payload")], localOnly: true),
])

// MARK: - Our backend API (not PowerSync)

public struct Tokens: Codable, Sendable {
    public let accessToken: String
    public let refreshToken: String
    var expiresAt: TimeInterval {   // read only to schedule refreshes; the servers validate the JWT
        let part = accessToken.split(separator: ".")[1]
        var b64 = part.replacingOccurrences(of: "-", with: "+").replacingOccurrences(of: "_", with: "/")
        b64 += String(repeating: "=", count: (4 - b64.count % 4) % 4)
        let claims = (try? JSONSerialization.jsonObject(with: Data(base64Encoded: b64) ?? Data())) as? [String: Any]
        return (claims?["exp"] as? TimeInterval) ?? 0
    }
}

public enum ClockError: Error { case http(Int, String?), deviceUnauthorized(String?), retryLater(String) }

public protocol TokenStore: Sendable {   // production iOS: Keychain (see poc/ios/PunchSync PlatformAdapters.swift)
    func load() -> Tokens?
    func save(_ tokens: Tokens?)
}

public struct BackendApi: Sendable {
    let baseURL: URL
    public init(baseURL: URL) { self.baseURL = baseURL }

    func call(_ path: String, body: [String: Any], bearer: String? = nil) async throws -> [String: Any] {
        var req = URLRequest(url: baseURL.appendingPathComponent(path))
        req.httpMethod = "POST"
        req.timeoutInterval = 15
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        if let bearer { req.setValue("Bearer \(bearer)", forHTTPHeaderField: "Authorization") }
        req.httpBody = try JSONSerialization.data(withJSONObject: body)
        let (data, response) = try await URLSession.shared.data(for: req)
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        let json = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any] ?? [:]
        guard (200..<300).contains(status) else { throw ClockError.http(status, json["code"] as? String) }
        return json
    }

    func tokens(_ j: [String: Any]) -> Tokens {
        Tokens(accessToken: j["access_token"] as? String ?? "", refreshToken: j["refresh_token"] as? String ?? "")
    }
}

/// Proactive refresh 60 s before expiry; forced refresh after a 401; one refresh at a time (actor).
public actor AuthClient {
    let api: BackendApi
    let store: TokenStore
    public init(api: BackendApi, store: TokenStore) { self.api = api; self.store = store }

    public func enroll(code: String, label: String) async throws {
        store.save(api.tokens(try await api.call("v1/auth/enroll", body: ["enrollment_code": code, "device_label": label])))
    }

    public func accessToken(forceRefresh: Bool = false) async throws -> String {
        guard let current = store.load() else { throw ClockError.deviceUnauthorized("not_enrolled") }
        if !forceRefresh && current.expiresAt - Date().timeIntervalSince1970 > 60 { return current.accessToken }
        do {
            let next = api.tokens(try await api.call("v1/auth/refresh", body: ["refresh_token": current.refreshToken]))
            store.save(next)
            return next.accessToken
        } catch ClockError.http(401, let code) {
            throw ClockError.deviceUnauthorized(code)   // revoked / reused: the user must sign in again
        }
    }
}

// MARK: - PowerSync connector: the only glue between the SDK and our systems

/// The SDK calls `fetchCredentials` to (re)connect to the PowerSync service and `uploadData` for EVERY queued local
/// mutation. Upload always goes to our backend API. Return normally after `complete()` to dequeue; throw to keep the
/// batch and let the SDK retry. Permanent rejections are quarantined locally so they never block the queue.
public final class ClockConnector: PowerSyncBackendConnector {
    let powerSyncURL: String
    let api: BackendApi
    let auth: AuthClient

    public init(powerSyncURL: String, api: BackendApi, auth: AuthClient) {
        self.powerSyncURL = powerSyncURL; self.api = api; self.auth = auth
        super.init()
    }

    public override func fetchCredentials() async throws -> PowerSyncCredentials? {
        PowerSyncCredentials(endpoint: powerSyncURL, token: try await auth.accessToken())
    }

    public override func uploadData(database: PowerSyncDatabaseProtocol) async throws {
        guard let batch = try await database.getCrudBatch(limit: 50) else { return }
        var uploadable: [CrudEntry] = []
        for entry in batch.crud {
            if entry.table == "punches" && entry.op == .put { uploadable.append(entry) }
            else { try await reject(database, punchId: entry.id, opId: nil, code: "UNSUPPORTED_LOCAL_MUTATION", payload: entry.table) }
        }
        if !uploadable.isEmpty {
            let ops: [[String: Any]] = try uploadable.map { e in
                guard let d = e.opData, let opId = d["op_id"] ?? nil, let seq = (d["device_seq"] ?? nil).flatMap(Int64.init) else {
                    throw ClockError.retryLater("punch without data")
                }
                return ["op_id": opId, "seq": seq,
                        "payload": ["punch_id": e.id, "employee_id": (d["employee_id"] ?? nil) ?? "",
                                    "punch_type": (d["punch_type"] ?? nil) ?? "", "device_time": (d["device_time"] ?? nil) ?? ""]]
            }
            let results = try await send(ops)
            for (i, r) in results.enumerated() {
                switch r["status"] as? String {
                case "ACCEPTED", "DUPLICATE": continue
                case "REJECTED":
                    try await reject(database, punchId: uploadable[i].id, opId: r["op_id"] as? String,
                                     code: r["code"] as? String ?? "REJECTED", payload: "\(ops[i])")
                default:
                    throw ClockError.retryLater(r["status"] as? String ?? "?")   // RETRY / NOT_ATTEMPTED: keep batch
                }
            }
        }
        try await batch.complete()
    }

    private func send(_ ops: [[String: Any]]) async throws -> [[String: Any]] {
        do {
            return try await api.call("v1/clock/upload", body: ["ops": ops], bearer: try await auth.accessToken())["results"] as? [[String: Any]] ?? []
        } catch ClockError.http(401, _) {
            return try await api.call("v1/clock/upload", body: ["ops": ops],
                                      bearer: try await auth.accessToken(forceRefresh: true))["results"] as? [[String: Any]] ?? []
        }
    }

    private func reject(_ db: PowerSyncDatabaseProtocol, punchId: String, opId: String?, code: String, payload: String) async throws {
        _ = try await db.execute(sql: "INSERT INTO rejected_uploads(id, punch_id, op_id, code, payload) VALUES (uuid(), ?, ?, ?, ?)",
                                 parameters: [punchId, opId, code, payload])
    }
}

// MARK: - What the UI calls

public struct PunchRepository {
    let db: PowerSyncDatabaseProtocol
    public init(db: PowerSyncDatabaseProtocol) { self.db = db }

    /// One local transaction: optimistic row + SDK queue entry. Identical online and offline.
    @discardableResult
    public func punch(employeeId: String, type: String, at: Date = Date()) async throws -> String {
        let punchId = UUID().uuidString.lowercased()
        let time = ISO8601DateFormatter().string(from: at)
        _ = try await db.writeTransaction { tx in
            let seq = try tx.getOptional(sql: "SELECT next_seq FROM device_meta WHERE id = 'seq'", parameters: []) { try $0.getInt64(index: 0) } ?? 1
            _ = try tx.execute(sql: "INSERT OR REPLACE INTO device_meta(id, next_seq) VALUES('seq', ?)", parameters: [seq + 1])
            _ = try tx.execute(sql: "INSERT INTO punches(id, op_id, device_seq, employee_id, punch_type, device_time) VALUES(?,?,?,?,?,?)",
                               parameters: [punchId, UUID().uuidString.lowercased(), seq, employeeId, type, time])
        }
        return punchId
    }
}
