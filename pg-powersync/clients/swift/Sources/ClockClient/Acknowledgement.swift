// Upload acknowledgement contract, protocol 2 (docs/postgres-powersync/protocol-and-acknowledgements.md).
// Same rules as clients/kotlin/.../Acknowledgement.kt. UNVERIFIED: not compiled or executed here.
import Foundation
import PowerSync

public enum AckProblem: String, Sendable {
    case incompatibleProtocol = "INCOMPATIBLE_PROTOCOL", malformed = "MALFORMED", countMismatch = "COUNT_MISMATCH"
    case identityMismatch = "IDENTITY_MISMATCH", duplicateResult = "DUPLICATE_RESULT", unexpectedStatus = "UNEXPECTED_STATUS"
}

public struct AcknowledgementInvalid: Error, Sendable {
    public let problem: AckProblem
    public let detail: String
}

public struct SentOp: Sendable, Equatable { public let opId: String; public let punchId: String? }

public enum OpAck: Equatable, Sendable {
    case committed(opId: String)                                   // ACCEPTED / DUPLICATE
    case quarantined(opId: String, code: String, reviewId: String) // durably stored for review on the server
    case rejected(opId: String, code: String)                      // NOT stored by the server
    case notYet(opId: String, status: String)                      // RETRY / NOT_ATTEMPTED
}

public enum Acknowledgements {
    public static let requiredProtocol = 2

    /// Validates the WHOLE response before any side effect; throws AcknowledgementInvalid otherwise.
    public static func validate(_ response: [String: Any], sent: [SentOp]) throws -> [OpAck] {
        func fail(_ p: AckProblem, _ d: String) -> AcknowledgementInvalid { AcknowledgementInvalid(problem: p, detail: d) }
        guard let protocolNumber = response["protocol"] as? NSNumber, !isBool(protocolNumber),
              protocolNumber.doubleValue == Double(requiredProtocol) else {
            throw fail(.incompatibleProtocol, "protocol=\(response["protocol"].map { "\($0)" } ?? "missing"), required \(requiredProtocol)")
        }
        guard let results = response["results"] as? [Any] else { throw fail(.malformed, "results missing") }
        guard results.count == sent.count else { throw fail(.countMismatch, "\(results.count) results for \(sent.count) ops") }
        var seen = Set<String>()
        return try sent.enumerated().map { (i, op) -> OpAck in
            guard let r = results[i] as? [String: Any] else { throw fail(.malformed, "result \(i) is not an object") }
            let opId = r["op_id"] as? String ?? ""
            guard opId.lowercased() == op.opId.lowercased() else { throw fail(.identityMismatch, "result \(i) op_id '\(opId)' != '\(op.opId)'") }
            guard seen.insert(opId.lowercased()).inserted else { throw fail(.duplicateResult, "op_id \(opId) twice") }
            func code() throws -> String {
                guard let c = r["code"] as? String, !c.trimmingCharacters(in: .whitespaces).isEmpty else { throw fail(.malformed, "result \(i) without code") }
                return c
            }
            func punch(required: Bool) throws {
                guard let echoed = r["punch_id"] as? String else {
                    if required { throw fail(.malformed, "result \(i) without punch_id") }
                    return
                }
                guard let p = op.punchId, echoed.lowercased() == p.lowercased() else { throw fail(.identityMismatch, "result \(i) punch_id '\(echoed)'") }
            }
            switch r["status"] as? String ?? "" {
            case "ACCEPTED", "DUPLICATE":
                try punch(required: true); return .committed(opId: op.opId)
            case "QUARANTINED":
                try punch(required: true)
                guard let stored = r["stored_for_review"] as? NSNumber, isBool(stored), stored.boolValue else {
                    throw fail(.malformed, "result \(i) QUARANTINED without stored_for_review=true")
                }
                guard let review = r["review_id"] as? String, !review.trimmingCharacters(in: .whitespaces).isEmpty else {
                    throw fail(.malformed, "result \(i) QUARANTINED without review_id")
                }
                return .quarantined(opId: op.opId, code: try code(), reviewId: review)
            case "REJECTED":
                if let stored = r["stored_for_review"], !((stored as? NSNumber).map { isBool($0) && !$0.boolValue } ?? false) {
                    throw fail(.malformed, "result \(i) REJECTED with stored_for_review=\(stored)")
                }
                try punch(required: false)
                return .rejected(opId: op.opId, code: try code())
            case let s where s == "RETRY" || s == "NOT_ATTEMPTED":
                return .notYet(opId: op.opId, status: s)
            case let s:
                throw fail(.unexpectedStatus, "result \(i) status '\(s)'")
            }
        }
    }

    /// JSONSerialization bridges true/false to NSNumber too; only a real JSON boolean counts as one.
    static func isBool(_ n: NSNumber) -> Bool { CFGetTypeID(n) == CFBooleanGetTypeID() }
}

// MARK: - Persisted, actionable upload state (local-only table upload_health), as in the Kotlin client.

public enum UploadState {
    public static let ok = "OK", incompatibleBackend = "INCOMPATIBLE_BACKEND", malformedAcknowledgement = "MALFORMED_ACKNOWLEDGEMENT"
}

public struct UploadHealth: Sendable { public let state: String; public let detail: String?; public let since: String? }

public enum UploadHealthStore {
    public static func current(_ db: PowerSyncDatabaseProtocol) async throws -> UploadHealth {
        try await db.getOptional(sql: "SELECT state, detail, since FROM upload_health WHERE id = 'current'", parameters: []) { c in
            UploadHealth(state: try c.getStringOptional(index: 0) ?? UploadState.ok, detail: try c.getStringOptional(index: 1),
                         since: try c.getStringOptional(index: 2))
        } ?? UploadHealth(state: UploadState.ok, detail: nil, since: nil)
    }

    static func recordProblem(_ db: PowerSyncDatabaseProtocol, _ e: AcknowledgementInvalid) async throws {
        try await set(db, e.problem == .incompatibleProtocol ? UploadState.incompatibleBackend : UploadState.malformedAcknowledgement,
                      "\(e.problem.rawValue): \(e.detail)")
    }

    static func recordOk(_ db: PowerSyncDatabaseProtocol) async throws { try await set(db, UploadState.ok, nil) }

    private static func set(_ db: PowerSyncDatabaseProtocol, _ state: String, _ detail: String?) async throws {
        let now = ISO8601DateFormatter().string(from: Date())
        _ = try await db.writeTransaction { tx in
            let prev = try tx.getOptional(sql: "SELECT state FROM upload_health WHERE id = 'current'", parameters: [],
                                          mapper: { try $0.getStringOptional(index: 0) ?? "" })
            if prev == nil {
                if state != UploadState.ok {
                    _ = try tx.execute(sql: "INSERT INTO upload_health(id, state, detail, since, updated_at) VALUES('current', ?, ?, ?, ?)",
                                       parameters: [state, detail, now, now])
                }
            } else if prev == state {
                if state != UploadState.ok {
                    _ = try tx.execute(sql: "UPDATE upload_health SET detail = ?, updated_at = ? WHERE id = 'current'", parameters: [detail, now])
                }
            } else {
                _ = try tx.execute(sql: "UPDATE upload_health SET state = ?, detail = ?, since = ?, updated_at = ? WHERE id = 'current'",
                                   parameters: [state, detail, now, now])
            }
        }
    }
}
