// Swift counterpart of clients/kotlin/src/main/kotlin/clock/client (same schema, same upload contract).
// UNVERIFIED: not compiled or executed here (see Package.swift). The pre-Phase-1 contract was verified with the Kotlin
// SDK; the Phase 1 additions (capture scope, QUARANTINED, DeviceReassignment) are NOT RUN on either client yet.
// SDK API names used below (getStringOptional, disconnectAndClear(clearLocal:), CrudEntry.clientId) are unverified.
import CryptoKit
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
    // capture_*: scope stamped in the punch's own local transaction (immutable; travels in the op as `capture`).
    Table(name: "punches", columns: [.text("tenant_id"), .text("location_id"), .text("employee_id"), .text("device_id"),
                                     .text("op_id"), .integer("device_seq"), .text("punch_type"), .text("device_time"),
                                     .text("effective_time"), .text("actual_clock_id"), .text("outcome"), .text("flags"),
                                     .text("capture_tenant_id"), .text("capture_location_id"), .text("capture_device_id")]),
    Table(name: "clock_conflicts", columns: [.text("tenant_id"), .text("location_id"), .text("employee_id"),
                                             .text("actual_clock_id"), .text("punch_id"), .text("attribute"),
                                             .text("candidates"), .text("resolution"), .text("resolved_value"), .text("reason")]),
    Table(name: "device_meta", columns: [.integer("next_seq")], localOnly: true),
    // server_preserved 1 = the server holds the punch (QUARANTINED); 0/NULL = this row may be the only copy.
    Table(name: "rejected_uploads", columns: [.text("punch_id"), .text("op_id"), .text("code"), .text("payload"),
                                              .integer("server_preserved"), .text("review_id"), .text("capture_tenant_id"),
                                              .text("capture_location_id"), .text("recorded_at"), .text("exported_at")], localOnly: true),
    // Single row id='current': why uploads are stalled (UploadHealthStore). OK when absent.
    Table(name: "upload_health", columns: [.text("state"), .text("detail"), .text("since"), .text("updated_at")], localOnly: true),
    // Single row id='current': outcome of the library's own reconnect attempts (RecoveryStatusStore).
    Table(name: "recovery_status", columns: [.text("state"), .text("step"), .text("error"), .text("reconnect_error"), .text("updated_at")], localOnly: true),
    // Single row id='current': scope stamped on new punches + reassignment state (same as the Kotlin client).
    Table(name: "device_scope", columns: [.text("tenant_id"), .text("location_id"), .text("device_id"), .text("state"),
                                          .text("phase"), .text("observed_tenant_id"), .text("observed_location_id"),
                                          .text("updated_at"), .text("enroll_request_id")], localOnly: true),
])

// MARK: - Our backend API (not PowerSync)

public struct TokenScope: Sendable, Equatable { public let tenantId: String; public let locationId: String; public let deviceId: String }

public struct Tokens: Codable, Sendable {
    public let accessToken: String
    public let refreshToken: String
    private var claims: [String: Any] {   // unverified: read only to schedule refreshes and stamp capture scope
        let parts = accessToken.split(separator: ".")
        guard parts.count > 1 else { return [:] }
        var b64 = parts[1].replacingOccurrences(of: "-", with: "+").replacingOccurrences(of: "_", with: "/")
        b64 += String(repeating: "=", count: (4 - b64.count % 4) % 4)
        return ((try? JSONSerialization.jsonObject(with: Data(base64Encoded: b64) ?? Data())) as? [String: Any]) ?? [:]
    }
    var expiresAt: TimeInterval { (claims["exp"] as? TimeInterval) ?? 0 }
    public var scope: TokenScope? {
        guard let t = claims["tenant_id"] as? String, let l = claims["location_id"] as? String, let d = claims["sub"] as? String else { return nil }
        return TokenScope(tenantId: t, locationId: l, deviceId: d)
    }
}

public enum ClockError: Error {
    case http(Int, String?), deviceUnauthorized(String?), retryLater(String)
    case punchRefused(String)                       // no ACTIVE scope: not enrolled, switching, or scope changed
    case reassignmentBlocked(String, Int64)         // nothing was cleared
    case serialization(String)                      // a payload could not be preserved faithfully: batch kept
}

public protocol TokenStore: Sendable {   // production iOS: Keychain (see poc/ios/PunchSync PlatformAdapters.swift)
    func load() -> Tokens?
    func save(_ tokens: Tokens?)
}

public struct BackendApi: Sendable {
    let baseURL: URL
    public init(baseURL: URL) { self.baseURL = baseURL }

    static let uploadProtocol = 2

    func call(_ path: String, body: [String: Any], bearer: String? = nil, headers: [String: String] = [:]) async throws -> [String: Any] {
        var req = URLRequest(url: baseURL.appendingPathComponent(path))
        req.httpMethod = "POST"
        req.timeoutInterval = 15
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        if let bearer { req.setValue("Bearer \(bearer)", forHTTPHeaderField: "Authorization") }
        headers.forEach { req.setValue($1, forHTTPHeaderField: $0) }
        req.httpBody = try JSONSerialization.data(withJSONObject: body)
        let (data, response) = try await URLSession.shared.data(for: req)
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        let parsed = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any]
        guard (200..<300).contains(status) else { throw ClockError.http(status, parsed?["code"] as? String) }
        // A 2xx that is not our JSON (captive portal, proxy) is NOT an acknowledgement: never treat it as one.
        guard let json = parsed else { throw ClockError.retryLater("non-JSON \(status) response") }
        return json
    }

    func tokens(_ j: [String: Any]) -> Tokens {
        Tokens(accessToken: j["access_token"] as? String ?? "", refreshToken: j["refresh_token"] as? String ?? "")
    }
}

/// Proactive refresh 60 s before expiry; forced refresh after a 401; one refresh at a time (actor).
/// R13: durable identity of the enrollment attempt in progress. Holds ONLY the client-generated request id, never the
/// enrollment code. The id alone grants nothing (server: same code AND id, within the window, unused session).
/// A pending attempt. codeFingerprint = SHA-256 of "requestId:code" (R17): lets the client insist on the ORIGINAL
/// code without storing it. nil for entries written before R17.
public struct PendingEnrollment: Equatable, Sendable { public let requestId: String; public let codeFingerprint: String? }

public func enrollmentCodeFingerprint(requestId: String, code: String) -> String {
    SHA256.hash(data: Data("\(requestId):\(code)".utf8)).map { String(format: "%02x", $0) }.joined()
}

public protocol EnrollmentJournal: Sendable {
    /// nil = no attempt pending. Throws EnrollmentJournalError (.corrupted / .unreadable); never guesses.
    func pending() throws -> PendingEnrollment?
    /// Durable on return, or throws .writeFailed: the enrollment request must then not be sent.
    func begin(_ requestId: String, codeFingerprint: String) throws
    /// Removes the entry; an absent entry is success. Throws .cleanupFailed.
    func clear() throws
}

/// R16: why the journal could not be used. A missing journal is not an error.
public enum EnrollmentJournalError: Error, Equatable, Sendable {
    case corrupted(String)      // present but not a valid entry
    case unreadable(String)     // present but cannot be read
    case writeFailed(String)    // could not be made durable: do not transmit
    case cleanupFailed(String)  // enrollment succeeded, entry could not be removed
    case codeMismatch           // R17: a pending attempt exists for another code; nothing was sent
}

/// File-backed journal (app-private container); `.atomic` writes go to a temporary file that replaces the target.
public struct FileEnrollmentJournal: EnrollmentJournal {
    let url: URL
    public init(url: URL) { self.url = url }

    public func pending() throws -> PendingEnrollment? {
        guard FileManager.default.fileExists(atPath: url.path) else { return nil }
        let data: Data
        do { data = try Data(contentsOf: url) } catch { throw EnrollmentJournalError.unreadable("\(url.path): \(error)") }
        guard let obj = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any] else {
            throw EnrollmentJournalError.corrupted("\(url.path) is not a JSON object")
        }
        guard let id = obj["request_id"] as? String, !id.isEmpty else { throw EnrollmentJournalError.corrupted("\(url.path) has no request_id") }
        if let fp = obj["code_fingerprint"], !(fp is String) { throw EnrollmentJournalError.corrupted("\(url.path) has a malformed code_fingerprint") }
        return PendingEnrollment(requestId: id, codeFingerprint: obj["code_fingerprint"] as? String)
    }

    public func begin(_ requestId: String, codeFingerprint: String) throws {
        do {
            let data = try JSONSerialization.data(withJSONObject: ["request_id": requestId, "code_fingerprint": codeFingerprint], options: [.sortedKeys])
            try data.write(to: url, options: [.atomic])
        } catch { throw EnrollmentJournalError.writeFailed("\(url.path): \(error)") }
    }

    public func clear() throws {
        guard FileManager.default.fileExists(atPath: url.path) else { return }
        do { try FileManager.default.removeItem(at: url) } catch { throw EnrollmentJournalError.cleanupFailed("\(url.path): \(error)") }
    }
}

public actor AuthClient {
    let api: BackendApi
    let store: TokenStore
    let journal: EnrollmentJournal?
    public init(api: BackendApi, store: TokenStore, journal: EnrollmentJournal? = nil) { self.api = api; self.store = store; self.journal = journal }

    /// Retry-safe (R4, R13): an explicit requestId (reassignment) is used as is; otherwise the journal's pending id is
    /// reused, or a new one is journaled BEFORE sending and cleared only after the tokens are stored, so retries after a
    /// lost response, a kill or a reboot recover the same identity. Without a journal the id is random per call.
    /// Note: actor methods interleave at `await`; callers must not run two enrollments concurrently (audit M2).
    @discardableResult
    public func enroll(code: String, label: String, requestId: String? = nil) async throws -> Tokens {
        // R16: a corrupted/unreadable journal or a failed durable write throws BEFORE anything is transmitted.
        let rid: String
        if let requestId { rid = requestId }
        else if let journal {
            if let pending = try journal.pending() {
                // R17: a retry must present the ORIGINAL code (checked by fingerprint; the code is never stored).
                if let fp = pending.codeFingerprint, fp != enrollmentCodeFingerprint(requestId: pending.requestId, code: code) {
                    throw EnrollmentJournalError.codeMismatch
                }
                rid = pending.requestId
            } else {
                rid = UUID().uuidString.lowercased()
                try journal.begin(rid, codeFingerprint: enrollmentCodeFingerprint(requestId: rid, code: code))
            }
        } else { rid = UUID().uuidString.lowercased() }
        let t = api.tokens(try await api.call("v1/auth/enroll", body: ["enrollment_code": code, "device_label": label,
                                                                        "enrollment_request_id": rid]))
        store.save(t)
        if requestId == nil, let journal {
            // Tokens are stored; a leftover id is harmless (redeemable only with this spent code): report, do not throw.
            do { try journal.clear(); lastJournalCleanupError = nil } catch { lastJournalCleanupError = error as? EnrollmentJournalError }
        }
        return t
    }

    /// R16: set when the last successful enrollment could not remove its journal entry (harmless, observable).
    public private(set) var lastJournalCleanupError: EnrollmentJournalError?

    /// Explicit operator decision: drop a pending attempt (corrupted journal, or the original code expired).
    public func abandonPendingEnrollment() throws { try journal?.clear() }

    /// True while an attempt is journaled but its tokens were not stored yet (retry with the original code).
    public func hasPendingEnrollment() throws -> Bool { try journal?.pending() != nil }

    public func currentTokens() -> Tokens? { store.load() }

    public func accessToken(forceRefresh: Bool = false) async throws -> String {
        try await credentials(forceRefresh: forceRefresh).accessToken
    }

    /// R15: the exact token pair whose access token the caller will transmit (stored, proactively refreshed or
    /// force-refreshed). Callers gate THIS value, not a separate currentTokens() read.
    public func credentials(forceRefresh: Bool = false) async throws -> Tokens {
        guard let current = store.load() else { throw ClockError.deviceUnauthorized("not_enrolled") }
        if !forceRefresh && current.expiresAt - Date().timeIntervalSince1970 > 60 { return current }
        do {
            let next = api.tokens(try await api.call("v1/auth/refresh", body: ["refresh_token": current.refreshToken]))
            store.save(next)
            return next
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
    let scopes: DeviceScopeStore

    public init(powerSyncURL: String, api: BackendApi, auth: AuthClient, scopes: DeviceScopeStore) {
        self.powerSyncURL = powerSyncURL; self.api = api; self.auth = auth; self.scopes = scopes
        super.init()
    }

    /// R10: every connection and credential refresh passes the sync gate, before and after a network refresh.
    public override func fetchCredentials() async throws -> PowerSyncCredentials? {
        if let t = await auth.currentTokens() { try await scopes.requireSyncAllowed(t) }   // cheap early refusal
        let tokens = try await auth.credentials()
        try await gate(tokens)                                                            // R15: the exact credential
        return PowerSyncCredentials(endpoint: powerSyncURL, token: tokens.accessToken)
    }

    /// Observe the scope of, and apply the sync gate to, the exact credential about to be used (R10, R15).
    private func gate(_ tokens: Tokens) async throws {
        try await scopes.observeToken(tokens)
        try await scopes.requireSyncAllowed(tokens)
    }

    /// The whole response is validated first (Acknowledgements.validate: protocol 2, structure, count, identities,
    /// status-specific fields). Only then: QUARANTINED -> local receipt, REJECTED -> local record (possibly the only
    /// copy), and finally dequeue. Anything invalid keeps the whole batch queued and is recorded in upload_health.
    public override func uploadData(database: PowerSyncDatabaseProtocol) async throws {
        guard let batch = try await database.getCrudBatch(limit: 50) else { return }
        if let t = await auth.currentTokens() { try await scopes.requireSyncAllowed(t) }   // R10
        let uploadable = batch.crud.filter { $0.table == "punches" && $0.op == .put }
        let unsupported = batch.crud.filter { !($0.table == "punches" && $0.op == .put) }
        if !uploadable.isEmpty {
            let ops: [[String: Any]] = try uploadable.map { e in
                guard let d = e.opData, let opId = d["op_id"] ?? nil, let seq = (d["device_seq"] ?? nil).flatMap(Int64.init) else {
                    throw ClockError.retryLater("punch without data")
                }
                var op: [String: Any] = ["op_id": opId, "seq": seq,
                                         "payload": ["punch_id": e.id, "employee_id": (d["employee_id"] ?? nil) ?? "",
                                                     "punch_type": (d["punch_type"] ?? nil) ?? "", "device_time": (d["device_time"] ?? nil) ?? ""]]
                if let t = d["capture_tenant_id"] ?? nil, let l = d["capture_location_id"] ?? nil {   // absent on legacy rows
                    var c: [String: Any] = ["tenant_id": t, "location_id": l]
                    if let dev = d["capture_device_id"] ?? nil { c["device_id"] = dev }
                    op["capture"] = c
                }
                return op
            }
            let payloads = try ops.map { try PayloadJSON.encode($0) }   // fail before any side effect if not representable
            let response = try await send(ops)
            let acks: [OpAck]
            do {
                acks = try Acknowledgements.validate(response, sent: ops.enumerated().map { i, o in
                    SentOp(opId: o["op_id"] as? String ?? "", punchId: uploadable[i].id) })
            } catch let invalid as AcknowledgementInvalid {
                try await UploadHealthStore.recordProblem(database, invalid)   // actionable state; batch stays queued
                throw invalid
            }
            if case let .notYet(_, status)? = acks.first(where: { if case .notYet = $0 { return true } else { return false } }) {
                throw ClockError.retryLater(status)                           // RETRY / NOT_ATTEMPTED: no side effects
            }
            for (i, ack) in acks.enumerated() {   // every op acknowledged: local records first, dequeue last
                switch ack {
                case .committed: continue
                case let .quarantined(opId, code, reviewId):
                    try await record(database, uploadable[i], opId: opId, code: code, payload: payloads[i], preserved: true, reviewId: reviewId)
                case let .rejected(opId, code):
                    try await record(database, uploadable[i], opId: opId, code: code, payload: payloads[i], preserved: false, reviewId: nil)
                case .notYet: continue   // unreachable (handled above)
                }
            }
            try await UploadHealthStore.recordOk(database)
        }
        for entry in unsupported {   // local decision, recorded only after the acknowledgement was validated
            let payload = try PayloadJSON.encode(["table": entry.table, "id": entry.id, "op": "\(entry.op)"])
            try await record(database, entry, opId: nil, code: "UNSUPPORTED_LOCAL_MUTATION", payload: payload, preserved: false, reviewId: nil)
        }
        try await batch.complete()
    }

    /// Returns the WHOLE response; the caller validates it before trusting any result.
    private func send(_ ops: [[String: Any]]) async throws -> [String: Any] {
        let headers = ["X-Clock-Protocol": String(BackendApi.uploadProtocol)]
        return try await GatedSender(
            credentials: { force in try await self.auth.credentials(forceRefresh: force) },
            gate: { tokens in try await self.gate(tokens) },
            transmit: { access in try await self.api.call("v1/clock/upload", body: ["ops": ops], bearer: access, headers: headers) }
        ).send()
    }

    /// Deterministic id per CRUD entry: a crash between recording and complete() cannot create a second record.
    private func record(_ db: PowerSyncDatabaseProtocol, _ e: CrudEntry, opId: String?, code: String, payload: String,
                        preserved: Bool, reviewId: String?) async throws {
        let id = "crud-\(e.clientId)"
        let d = e.opData
        _ = try await db.execute(
            sql: "INSERT INTO rejected_uploads(id, punch_id, op_id, code, payload, server_preserved, review_id, capture_tenant_id, " +
                 "capture_location_id, recorded_at) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM rejected_uploads WHERE id = ?)",
            parameters: [id, e.id, opId, code, payload, preserved ? 1 : 0, reviewId, (d?["capture_tenant_id"] ?? nil),
                         (d?["capture_location_id"] ?? nil), ISO8601DateFormatter().string(from: Date()), id])
    }
}

// MARK: - What the UI calls

public struct PunchRepository {
    let db: PowerSyncDatabaseProtocol
    public init(db: PowerSyncDatabaseProtocol) { self.db = db }

    /// One local transaction: optimistic row + SDK queue entry + capture scope read from device_scope in the SAME
    /// transaction. Refused unless the scope is ACTIVE (reassignment flips it in its own write transaction).
    @discardableResult
    public func punch(employeeId: String, type: String, at: Date = Date()) async throws -> String {
        let punchId = UUID().uuidString.lowercased()
        let time = ISO8601DateFormatter().string(from: at)
        _ = try await db.writeTransaction { tx in
            guard let scope = try tx.getOptional(sql: "SELECT tenant_id, location_id, device_id, state FROM device_scope WHERE id = 'current'",
                                                 parameters: [], mapper: { c in
                [try c.getStringOptional(index: 0), try c.getStringOptional(index: 1), try c.getStringOptional(index: 2), try c.getStringOptional(index: 3)]
            }) else { throw ClockError.punchRefused("NOT_ENROLLED") }
            guard scope[3] == ScopeState.active else { throw ClockError.punchRefused(scope[3] ?? "UNKNOWN") }
            let seq = try tx.getOptional(sql: "SELECT next_seq FROM device_meta WHERE id = 'seq'", parameters: []) { try $0.getInt64(index: 0) } ?? 1
            _ = try tx.execute(sql: "INSERT OR REPLACE INTO device_meta(id, next_seq) VALUES('seq', ?)", parameters: [seq + 1])
            _ = try tx.execute(sql: "INSERT INTO punches(id, op_id, device_seq, employee_id, punch_type, device_time, capture_tenant_id, " +
                                    "capture_location_id, capture_device_id) VALUES(?,?,?,?,?,?,?,?,?)",
                               parameters: [punchId, UUID().uuidString.lowercased(), seq, employeeId, type, time, scope[0], scope[1], scope[2]])
        }
        return punchId
    }
}

// MARK: - Capture scope and safe reassignment (same contract as clients/kotlin/.../DeviceScope.kt)

public enum ScopeState {
    public static let active = "ACTIVE", scopeChanged = "SCOPE_CHANGED", switching = "SWITCHING"
    static let draining = "DRAINING", enrolling = "ENROLLING", clearing = "CLEARING"
}

private func nowISO() -> String { ISO8601DateFormatter().string(from: Date()) }

public struct DeviceScopeRow: Sendable { public let tenantId: String; public let locationId: String; public let deviceId: String?; public let state: String; public let phase: String? }

public struct DeviceScopeStore: Sendable {
    let db: PowerSyncDatabaseProtocol
    public init(db: PowerSyncDatabaseProtocol) { self.db = db }

    public func current() async throws -> DeviceScopeRow? {
        try await db.getOptional(sql: "SELECT tenant_id, location_id, device_id, state, phase FROM device_scope WHERE id = 'current'", parameters: []) { c in
            DeviceScopeRow(tenantId: try c.getString(index: 0), locationId: try c.getString(index: 1), deviceId: try c.getStringOptional(index: 2),
                           state: try c.getString(index: 3), phase: try c.getStringOptional(index: 4))
        }
    }

    /// Adopt the stored token's scope for NEW punches only; already-queued legacy punches keep no capture scope.
    public func initializeIfMissing(_ tokens: Tokens?) async throws {
        guard let s = tokens?.scope else { return }
        _ = try await db.writeTransaction { tx in
            if try tx.getOptional(sql: "SELECT 1 FROM device_scope WHERE id = 'current'", parameters: [], mapper: { try $0.getInt64(index: 0) }) == nil {
                _ = try tx.execute(sql: "INSERT INTO device_scope(id, tenant_id, location_id, device_id, state, updated_at) VALUES('current', ?, ?, ?, ?, ?)",
                                   parameters: [s.tenantId, s.locationId, s.deviceId, ScopeState.active, nowISO()])
            }
        }
    }

    /// A token with another (tenant, location) than the ACTIVE scope: stop stamping the old scope.
    public func observeToken(_ tokens: Tokens) async throws {
        guard let s = tokens.scope else { return }
        _ = try await db.writeTransaction { tx in
            _ = try tx.execute(sql: "UPDATE device_scope SET state = ?, observed_tenant_id = ?, observed_location_id = ?, updated_at = ? " +
                                    "WHERE id = 'current' AND state = ? AND (tenant_id <> ? OR location_id <> ?)",
                               parameters: [ScopeState.scopeChanged, s.tenantId, s.locationId, nowISO(), ScopeState.active, s.tenantId, s.locationId])
            _ = try tx.execute(sql: "UPDATE device_scope SET device_id = ?, updated_at = ? WHERE id = 'current' AND state = ? AND tenant_id = ? " +
                                    "AND location_id = ? AND (device_id IS NULL OR device_id <> ?)",
                               parameters: [s.deviceId, nowISO(), ScopeState.active, s.tenantId, s.locationId, s.deviceId])
        }
    }
}

/// Serializes reassignment transitions per DATABASE (R12). An actor alone is not enough: actor methods interleave at
/// every `await`, so waiters are parked on continuations. Instances that open the same file pass the same key and
/// share one lock; independent databases never wait for each other. An entry exists only while a caller holds or
/// waits for it, so the registry is bounded by concurrent callers.
actor TransitionLocks {
    static let shared = TransitionLocks()
    private struct Entry { var busy = false; var users = 0; var waiters: [CheckedContinuation<Void, Never>] = [] }
    private var entries: [String: Entry] = [:]

    func acquire(_ key: String) async {
        entries[key, default: Entry()].users += 1
        if !entries[key]!.busy { entries[key]!.busy = true; return }
        await withCheckedContinuation { entries[key]!.waiters.append($0) }   // resumed holding the lock
    }

    func release(_ key: String) {
        guard var e = entries[key] else { return }
        e.users -= 1
        if e.waiters.isEmpty { e.busy = false } else { e.waiters.removeFirst().resume() }
        entries[key] = e.users == 0 ? nil : e
    }

    func activeKeys() -> Int { entries.count }   // test aid
}

/// Same state machine as clients/kotlin/.../DeviceScope.kt (docs/postgres-powersync/reassignment-state-machine.md):
/// begin() -> (drain via the SDK) -> complete(); resume() after a restart; abort() while DRAINING or ENROLLING
/// without new tokens. Any failure inside complete() reconnects with the identity actually stored (R1); phases advance
/// by compare-and-set and transitions are serialized per database (R9, R12); ENROLLING retries reuse a persisted
/// request id (R4).
/// Same tenant keeps local-only tables; another tenant requires every record without a server copy to be exported.
public struct DeviceReassignment {
    let db: PowerSyncDatabaseProtocol
    let auth: AuthClient
    let scopes: DeviceScopeStore
    private static let unpreserved = "SELECT count(*) FROM rejected_uploads WHERE coalesce(server_preserved, 0) = 0"

    /// The database's identity, e.g. the SQLite file path: every instance over the same file must pass the same key.
    let databaseKey: String

    public init(db: PowerSyncDatabaseProtocol, auth: AuthClient, scopes: DeviceScopeStore, databaseKey: String) {
        self.db = db; self.auth = auth; self.scopes = scopes; self.databaseKey = databaseKey
    }

    private func serialized<T>(_ body: () async throws -> T) async throws -> T {
        await TransitionLocks.shared.acquire(databaseKey)
        do { let r = try await body(); await TransitionLocks.shared.release(databaseKey); return r }
        catch { await TransitionLocks.shared.release(databaseKey); throw error }
    }

    public func pendingUploads() async throws -> Int64 {
        try await db.get(sql: "SELECT count(*) FROM ps_crud", parameters: []) { try $0.getInt64(index: 0) }
    }

    public func begin() async throws {
        try await serialized {
            _ = try await db.writeTransaction { tx in
                guard let state = try tx.getOptional(sql: "SELECT state FROM device_scope WHERE id = 'current'", parameters: [],
                                                     mapper: { try $0.getString(index: 0) }) else { throw ClockError.reassignmentBlocked("NOT_ENROLLED", 0) }
                if state == ScopeState.active || state == ScopeState.scopeChanged {
                    _ = try tx.execute(sql: "UPDATE device_scope SET state = ?, phase = ?, enroll_request_id = NULL, updated_at = ? WHERE id = 'current'",
                                       parameters: [ScopeState.switching, ScopeState.draining, nowISO()])
                }
            }
        }
    }

    /// obtainNewTokens receives the persisted enrollment request id: `{ rid in try await auth.enroll(code: c, label: l, requestId: rid) }`.
    public func complete(obtainNewTokens: (String) async throws -> Tokens, reconnect: () async throws -> Void) async throws {
        try await serialized {
            guard let start = try await scopes.current() else { throw ClockError.reassignmentBlocked("NOT_ENROLLED", 0) }
            guard start.state == ScopeState.switching else { throw ClockError.reassignmentBlocked("NOT_STARTED", 0) }
            do {
                let unchanged = !(try await tokensChanged(start))
                if start.phase == ScopeState.draining || (start.phase == ScopeState.enrolling && unchanged) {
                    try await requireDrained()
                    try await db.disconnect()
                    try await requireDrained()
                    let rid = try await ensureRequestId()
                    if start.phase == ScopeState.draining { try await advance(from: ScopeState.draining, to: ScopeState.enrolling) }
                    _ = try await obtainNewTokens(rid)
                    guard try await tokensChanged(start) else { throw ClockError.reassignmentBlocked("ENROLLMENT_RETURNED_SAME_IDENTITY", 0) }
                    try await advance(from: ScopeState.enrolling, to: ScopeState.clearing)
                } else if start.phase == ScopeState.enrolling {
                    try await advance(from: ScopeState.enrolling, to: ScopeState.clearing)
                }
                try await clearAndActivate(try await scopes.current() ?? start)
            } catch {
                try await reconnectAfterFailure(reconnect, step: "complete", original: error)
                throw error
            }
            try await reconnectAfterSuccess(reconnect, step: "complete")
        }
    }

    /// R3: explicitly adopt a scope the SERVER already assigned (SCOPE_CHANGED: the stored, server-issued token names
    /// it). With an empty queue this needs no network; with queued punches it refuses before changing any state.
    public func adoptServerScope(reconnect: () async throws -> Void) async throws {
        guard let s = try await scopes.current() else { throw ClockError.reassignmentBlocked("NOT_ENROLLED", 0) }
        let resumable = s.state == ScopeState.switching && s.phase == ScopeState.draining
        guard s.state == ScopeState.scopeChanged || resumable, try await tokensChanged(s) else {
            throw ClockError.reassignmentBlocked("NO_SERVER_SCOPE_CHANGE", 0)
        }
        try await requireDrained()
        try await begin()
        try await complete(obtainNewTokens: { _ in
            guard let t = await auth.currentTokens() else { throw ClockError.reassignmentBlocked("NO_TOKENS", 0) }
            return t
        }, reconnect: reconnect)
    }

    /// Finishes what needs no user input and ALWAYS reconnects.
    public func resume(reconnect: () async throws -> Void) async throws -> String? {
        try await serialized {
            do {
                if let s = try await scopes.current() {
                    if s.state == ScopeState.switching {
                        if s.phase == ScopeState.clearing {
                            try await clearAndActivate(s)
                        } else if s.phase == ScopeState.enrolling, try await tokensChanged(s) {
                            try await advance(from: ScopeState.enrolling, to: ScopeState.clearing)
                            try await clearAndActivate(try await scopes.current() ?? s)
                        }
                    }
                } else {
                    try await scopes.initializeIfMissing(await auth.currentTokens())
                }
            } catch let blocked as ClockError {
                guard case .reassignmentBlocked = blocked else {
                    try await reconnectAfterFailure(reconnect, step: "resume", original: blocked); throw blocked
                }
                // e.g. UNEXPORTED_UNPRESERVED_RECORDS: stays CLEARING; DeviceStatusReporter says what to do
                try await RecoveryStatusStore.record(db, RecoveryState.transitionFailed, step: "resume", error: blocked)
            } catch {
                try await reconnectAfterFailure(reconnect, step: "resume", original: error); throw error
            }
            try await reconnectAfterSuccess(reconnect, step: "resume")
            return try await scopes.current()?.state
        }
    }

    public func abort() async throws {
        try await serialized {
            let t = await auth.currentTokens()?.scope
            _ = try await db.writeTransaction { tx in
                guard let row = try tx.getOptional(sql: "SELECT tenant_id, location_id, device_id, state, phase FROM device_scope WHERE id = 'current'",
                                                   parameters: [], mapper: { c in
                    [try c.getStringOptional(index: 0), try c.getStringOptional(index: 1), try c.getStringOptional(index: 2),
                     try c.getStringOptional(index: 3), try c.getStringOptional(index: 4)] }) else { return }
                let newIdentity = t != nil && (t!.tenantId != row[0] || t!.locationId != row[1] || t!.deviceId != row[2])
                let abortable = row[3] == ScopeState.switching && (row[4] == ScopeState.draining || (row[4] == ScopeState.enrolling && !newIdentity))
                guard abortable else { throw ClockError.reassignmentBlocked("CANNOT_ABORT", 0) }
                let same = t == nil || (t!.tenantId == row[0] && t!.locationId == row[1])
                _ = try tx.execute(sql: "UPDATE device_scope SET state = ?, phase = NULL, enroll_request_id = NULL, updated_at = ? WHERE id = 'current'",
                                   parameters: [same ? ScopeState.active : ScopeState.scopeChanged, nowISO()])
            }
        }
    }

    /// Records with no known server copy, for the app to hand to support before a cross-tenant move.
    public func exportUnpreserved() async throws -> [[String: String?]] {
        let keys = ["id", "punch_id", "op_id", "code", "payload", "capture_tenant_id", "capture_location_id", "recorded_at"]
        return try await db.getAll(sql: "SELECT \(keys.joined(separator: ", ")) FROM rejected_uploads WHERE coalesce(server_preserved, 0) = 0 ORDER BY recorded_at",
                                   parameters: []) { c in
            var row: [String: String?] = [:]
            for (i, k) in keys.enumerated() { row[k] = try c.getStringOptional(index: i) }
            return row
        }
    }

    public func markExported(_ ids: [String]) async throws {
        _ = try await db.writeTransaction { tx in
            for id in ids { _ = try tx.execute(sql: "UPDATE rejected_uploads SET exported_at = ? WHERE id = ? AND exported_at IS NULL", parameters: [nowISO(), id]) }
        }
    }

    /// After a failed step: record the original failure; skip reconnect when the sync gate refuses (R10); otherwise
    /// reconnect and record a reconnect failure next to the original (R14). The caller rethrows the original.
    private func reconnectAfterFailure(_ reconnect: () async throws -> Void, step: String, original: Error) async throws {
        try await RecoveryStatusStore.record(db, RecoveryState.transitionFailed, step: step, error: original)
        guard try await scopes.syncAllowed(await auth.currentTokens()) else {
            try await RecoveryStatusStore.record(db, RecoveryState.reconnectDeferred, step: step, error: original)
            return
        }
        do { try await reconnect() } catch {
            try await RecoveryStatusStore.record(db, RecoveryState.reconnectFailed, step: step, error: original, reconnectError: error)
        }
    }

    /// After a successful step: reconnect if allowed and record OK, RECONNECT_DEFERRED, or RECONNECT_FAILED (thrown).
    private func reconnectAfterSuccess(_ reconnect: () async throws -> Void, step: String) async throws {
        guard try await scopes.syncAllowed(await auth.currentTokens()) else {
            try await RecoveryStatusStore.record(db, RecoveryState.reconnectDeferred, step: step,
                                                 error: TenantTransitionIncomplete(persistedTenant: try await scopes.current()?.tenantId ?? "?",
                                                                                   tokenTenant: await auth.currentTokens()?.scope?.tenantId ?? "?"))
            return
        }
        do {
            try await reconnect()
            try await RecoveryStatusStore.record(db, RecoveryState.ok, step: step)
        } catch {
            try await RecoveryStatusStore.record(db, RecoveryState.reconnectFailed, step: step, reconnectError: error)
            throw ReconnectFailed(step: step, underlying: String(describing: error))
        }
    }

    private func requireDrained() async throws {
        let n = try await pendingUploads()
        if n > 0 { throw ClockError.reassignmentBlocked("PENDING_UPLOADS", n) }
    }

    /// Compare-and-set on the persisted phase: exactly one caller performs each step.
    private func advance(from: String, to: String) async throws {
        let changed = try await db.execute(sql: "UPDATE device_scope SET phase = ?, updated_at = ? WHERE id = 'current' AND state = ? AND phase = ?",
                                           parameters: [to, nowISO(), ScopeState.switching, from])
        if changed != 1 { throw ClockError.reassignmentBlocked("CONCURRENT_TRANSITION", 0) }
    }

    private func ensureRequestId() async throws -> String {
        try await db.writeTransaction { tx in
            if let existing = try tx.getOptional(sql: "SELECT enroll_request_id FROM device_scope WHERE id = 'current'", parameters: [],
                                                 mapper: { try $0.getStringOptional(index: 0) ?? "" }), !existing.isEmpty {
                return existing
            }
            let rid = UUID().uuidString.lowercased()
            _ = try tx.execute(sql: "UPDATE device_scope SET enroll_request_id = ?, updated_at = ? WHERE id = 'current'", parameters: [rid, nowISO()])
            return rid
        }
    }

    private func tokensChanged(_ s: DeviceScopeRow) async throws -> Bool {
        guard let t = await auth.currentTokens()?.scope else { return false }
        return t.tenantId != s.tenantId || t.locationId != s.locationId || t.deviceId != s.deviceId
    }

    private func clearAndActivate(_ old: DeviceScopeRow) async throws {
        guard let target = await auth.currentTokens()?.scope else { throw ClockError.reassignmentBlocked("NO_TOKENS", 0) }
        try await requireDrained()
        let sameTenant = target.tenantId == old.tenantId
        if !sameTenant {
            let n = try await db.get(sql: Self.unpreserved + " AND exported_at IS NULL", parameters: []) { try $0.getInt64(index: 0) }
            if n > 0 { throw ClockError.reassignmentBlocked("UNEXPORTED_UNPRESERVED_RECORDS", n) }
        }
        try await db.disconnectAndClear(clearLocal: !sameTenant)
        _ = try await db.writeTransaction { tx in
            _ = try tx.execute(sql: "DELETE FROM device_scope WHERE id = 'current'", parameters: [])
            _ = try tx.execute(sql: "INSERT INTO device_scope(id, tenant_id, location_id, device_id, state, updated_at) VALUES('current', ?, ?, ?, ?, ?)",
                               parameters: [target.tenantId, target.locationId, target.deviceId, ScopeState.active, nowISO()])
        }
    }
}

// MARK: - Explicit device availability (R3), same rules as clients/kotlin/.../DeviceStatus.kt

public enum RequiredAction {
    public static let none = "NONE", enroll = "ENROLL", connectToUpload = "CONNECT_TO_UPLOAD", adoptServerScope = "ADOPT_SERVER_SCOPE"
    public static let completeReassignment = "COMPLETE_REASSIGNMENT", retryEnrollment = "RETRY_ENROLLMENT"
    public static let exportUnpreservedRecords = "EXPORT_UNPRESERVED_RECORDS", restoreCompatibleBackend = "RESTORE_COMPATIBLE_BACKEND"
    public static let investigateBackendResponses = "INVESTIGATE_BACKEND_RESPONSES"
    public static let retryReconnect = "RETRY_RECONNECT"
}

public struct DeviceStatus: Sendable {
    public let canRecordPunches: Bool
    public let scopeState: String?, phase: String?
    public let observedTenantId: String?, observedLocationId: String?
    public let pendingUploads: Int64, unexportedUnpreservedRecords: Int64
    public let upload: UploadHealth
    public let recovery: RecoveryStatus
    public let requiredAction: String, reason: String
}

public struct DeviceStatusReporter: Sendable {
    let db: PowerSyncDatabaseProtocol
    public init(db: PowerSyncDatabaseProtocol) { self.db = db }

    /// Punches are recorded only while ACTIVE; upload problems never block recording (punches queue).
    public func status() async throws -> DeviceStatus {
        let row = try await db.getOptional(sql: "SELECT state, phase, observed_tenant_id, observed_location_id FROM device_scope WHERE id = 'current'",
                                           parameters: []) { c in
            [try c.getStringOptional(index: 0), try c.getStringOptional(index: 1), try c.getStringOptional(index: 2), try c.getStringOptional(index: 3)]
        }
        let pending = try await db.get(sql: "SELECT count(*) FROM ps_crud", parameters: []) { try $0.getInt64(index: 0) }
        let unexported = try await db.get(sql: "SELECT count(*) FROM rejected_uploads WHERE coalesce(server_preserved, 0) = 0 AND exported_at IS NULL",
                                          parameters: []) { try $0.getInt64(index: 0) }
        let upload = try await UploadHealthStore.current(db)
        let recovery = try await RecoveryStatusStore.current(db)
        let state = row?[0] ?? nil, phase = row?[1] ?? nil
        let observed = "\((row?[2] ?? nil) ?? "?")/\((row?[3] ?? nil) ?? "?")"
        let (action, reason): (String, String)
        switch (state, phase) {
        case (nil, _): (action, reason) = (RequiredAction.enroll, "No device identity: enroll this device.")
        case (ScopeState.scopeChanged?, _) where pending > 0:
            (action, reason) = (RequiredAction.connectToUpload, "Device reassigned to \(observed); \(pending) queued punch(es) must upload first. Punching is paused.")
        case (ScopeState.scopeChanged?, _):
            (action, reason) = (RequiredAction.adoptServerScope, "Device reassigned to \(observed); adopt the new scope to resume punching.")
        case (ScopeState.switching?, ScopeState.draining?) where pending > 0:
            (action, reason) = (RequiredAction.connectToUpload, "Reassignment in progress; \(pending) queued punch(es) must upload first.")
        case (ScopeState.switching?, ScopeState.enrolling?):
            (action, reason) = (RequiredAction.retryEnrollment, "Enrollment did not complete; retry with the same code when online.")
        case (ScopeState.switching?, ScopeState.clearing?) where unexported > 0:
            (action, reason) = (RequiredAction.exportUnpreservedRecords, "\(unexported) record(s) exist only on this device; export them first.")
        case (ScopeState.switching?, _): (action, reason) = (RequiredAction.completeReassignment, "Reassignment in progress; complete it.")
        default:
            if recovery.state == RecoveryState.reconnectFailed {
                (action, reason) = (RequiredAction.retryReconnect, "Sync is not connected: \(recovery.reconnectError ?? "?") (after \(recovery.step ?? "?")). Call resume().")
            } else if upload.state == UploadState.incompatibleBackend {
                (action, reason) = (RequiredAction.restoreCompatibleBackend, "Uploads paused, punches kept: \(upload.detail ?? "")")
            } else if upload.state == UploadState.malformedAcknowledgement {
                (action, reason) = (RequiredAction.investigateBackendResponses, "Uploads paused, punches kept: \(upload.detail ?? "")")
            } else { (action, reason) = (RequiredAction.none, "OK") }
        }
        return DeviceStatus(canRecordPunches: state == ScopeState.active, scopeState: state, phase: phase,
                            observedTenantId: row?[2] ?? nil, observedLocationId: row?[3] ?? nil, pendingUploads: pending,
                            unexportedUnpreservedRecords: unexported, upload: upload, recovery: recovery, requiredAction: action, reason: reason)
    }
}

/// R15: every credential that is transmitted has passed the gate first; after HTTP 401 the force-refreshed credential
/// is gated again before the single retry. The gate receives the same Tokens value whose access token is sent.
struct GatedSender<R> {
    let credentials: (Bool) async throws -> Tokens
    let gate: (Tokens) async throws -> Void
    let transmit: (String) async throws -> R

    func send() async throws -> R {
        let first = try await credentials(false)
        try await gate(first)
        do {
            return try await transmit(first.accessToken)
        } catch ClockError.http(401, _) {
            let refreshed = try await credentials(true)
            try await gate(refreshed)            // may throw TenantTransitionIncomplete: nothing is sent
            return try await transmit(refreshed.accessToken)
        }
    }
}
