import Foundation

// Ports used by SyncEngine (dependency inversion). Mirrors the Kotlin engine: each protocol has a
// production adapter and a test double. Repository methods are units of work (one transaction
// each), so callers cannot split an atomic step.

/// Lifecycle of one outbox operation, enforced in SQLite by triggers (see `OpState.guardTriggers`).
public enum OpState: String, CaseIterable, Sendable {
    case pending = "PENDING", uploading = "UPLOADING", retryScheduled = "RETRY_SCHEDULED"
    case acked = "ACKED", rejected = "REJECTED"

    /// Coarse state shown to users and used by existing callers: PENDING / ACKED / REJECTED.
    public var coarse: String {
        switch self {
        case .pending, .uploading, .retryScheduled: return "PENDING"
        case .acked: return "ACKED"
        case .rejected: return "REJECTED"
        }
    }

    public static let legal: [OpState: Set<OpState>] = [
        .pending: [.uploading, .acked, .rejected],
        .retryScheduled: [.uploading, .acked, .rejected],
        .uploading: [.pending, .retryScheduled, .acked, .rejected],
        .acked: [],
        .rejected: [],
    ]

    public static func canTransition(_ from: OpState, _ to: OpState) -> Bool { legal[from]!.contains(to) }
    static func sources(of to: OpState) -> [OpState] { allCases.filter { canTransition($0, to) } }
    static func sqlIn(_ states: [OpState]) -> String { "(" + states.map { "'\($0.rawValue)'" }.joined(separator: ",") + ")" }

    static func guardTriggers() -> [String] {
        let pairs = legal.flatMap { from, tos in tos.map { "(OLD.state='\(from.rawValue)' AND NEW.state='\($0.rawValue)')" } }
        return [
            "DROP TRIGGER IF EXISTS outbox_legal_transition",
            """
            CREATE TRIGGER outbox_legal_transition BEFORE UPDATE OF state ON outbox
            WHEN NEW.state <> OLD.state AND NOT (\(pairs.joined(separator: " OR ")))
            BEGIN SELECT RAISE(ABORT, 'illegal outbox state transition'); END
            """,
            "DROP TRIGGER IF EXISTS outbox_no_silent_discard",
            """
            CREATE TRIGGER outbox_no_silent_discard BEFORE DELETE ON outbox
            WHEN OLD.state <> 'ACKED' OR NOT EXISTS (SELECT 1 FROM punches WHERE punches.rev = OLD.rev)
            BEGIN SELECT RAISE(ABORT, 'only acknowledged and reconciled ops may leave the outbox'); END
            """,
        ]
    }
}

public struct OutboxEntry: Equatable {
    public let op: PushOp
    public let createdAt: Date
    public let attempts: Int
}

public struct OutboxDiagnostics: Equatable {
    public let byState: [OpState: Int]
    public let oldestUnacknowledgedAgeMs: Int64?
    public let maxAttempts: Int
    public let stuck: Int
    public let cursor: Int64
    public var pending: Int { byState.filter { $0.key.coarse == "PENDING" }.values.reduce(0, +) }
    public var awaitingReconciliation: Int { byState[.acked] ?? 0 }
    public var rejected: Int { byState[.rejected] ?? 0 }
}

public protocol OutboxRepository: AnyObject {
    func claimBatch(limit: Int) throws -> [OutboxEntry]
    func applyResults(_ results: [OpResult]) throws
    @discardableResult func releaseClaimed(reason: String) throws -> Int
    func diagnostics() throws -> OutboxDiagnostics
}

public protocol LocalReplica: AnyObject {
    func cursor() throws -> Int64
    @discardableResult func applyPull(_ changes: [Change], cursor: Int64, serverOffsetMs: Int64?) throws -> Int
}

public protocol TokenProvider {
    func accessToken(forceRefresh: Bool) async throws -> String
}

public protocol AuthTransport {
    func enroll(code: String, label: String) async throws -> Tokens
    func refresh(_ refreshToken: String) async throws -> Tokens
}

/// One push requirement (with trace context) rather than an overload pair: a decorator that
/// implemented only an older variant would otherwise be bypassed silently (found in the Kotlin port).
public protocol SyncTransport {
    func push(_ ops: [PushOp], token: String, traceparent: String?) async throws -> PushResponse
    func pull(cursor: Int64, limit: Int, token: String) async throws -> PullResponse
}

public extension SyncTransport {
    func push(_ ops: [PushOp], token: String) async throws -> PushResponse {
        try await push(ops, token: token, traceparent: nil)
    }
}

public protocol SyncAPI: AuthTransport, SyncTransport {}
