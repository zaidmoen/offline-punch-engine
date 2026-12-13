import Foundation
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif

public enum SyncError: Error, Equatable {
    case http(status: Int, code: String?)
    /// 429 / 503 with a Retry-After header: transient, wait at least that long.
    case retryAfter(status: Int, seconds: Int64)
    case transport(String)
    case protocolViolation(String)
}

public struct Tokens: Codable, Equatable {
    public let access_token: String
    public let refresh_token: String
    public let expires_in: Int64
}

public struct PushResponse: Codable { public let results: [OpResult]; public let server_time: String }
public struct PullResponse: Codable {
    public let changes: [Change]
    public let cursor: Int64
    public let has_more: Bool
    public let server_time: String
}

public final class HTTPSyncAPI: SyncAPI {
    private let base: URL
    private let session: URLSession

    public init(baseURL: URL, timeout: TimeInterval = 15) {
        base = baseURL
        let cfg = URLSessionConfiguration.ephemeral // no cookie/cache persistence of tokens
        cfg.timeoutIntervalForRequest = timeout
        session = URLSession(configuration: cfg)
    }

    public func enroll(code: String, label: String) async throws -> Tokens {
        try await call("POST", "/v1/auth/enroll", nil, ["enrollment_code": code, "device_label": label])
    }
    public func refresh(_ refreshToken: String) async throws -> Tokens {
        try await call("POST", "/v1/auth/refresh", nil, ["refresh_token": refreshToken])
    }
    public func push(_ ops: [PushOp], token: String, traceparent: String?) async throws -> PushResponse {
        try await call("POST", "/v1/sync/push", token, ["ops": ops], traceparent: traceparent)
    }
    public func pull(cursor: Int64, limit: Int, token: String) async throws -> PullResponse {
        try await call("GET", "/v1/sync/pull?cursor=\(cursor)&limit=\(limit)", token, Optional<[String: String]>.none)
    }

    private func call<B: Encodable, R: Decodable>(_ method: String, _ path: String, _ token: String?, _ body: B?,
                                                  traceparent: String? = nil) async throws -> R {
        var req = URLRequest(url: URL(string: base.absoluteString.trimmingCharacters(in: CharacterSet(charactersIn: "/")) + path)!)
        req.httpMethod = method
        req.setValue("application/json", forHTTPHeaderField: "Accept")
        if let token { req.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization") }
        if let traceparent { req.setValue(traceparent, forHTTPHeaderField: "traceparent") }
        if let body {
            req.setValue("application/json", forHTTPHeaderField: "Content-Type")
            req.httpBody = try JSONEncoder().encode(body)
        }
        let data: Data, response: URLResponse
        do { (data, response) = try await session.data(for: req) } catch { throw SyncError.transport("\(error)") }
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        guard (200..<300).contains(status) else {
            if status == 429 || status == 503,
               let after = (response as? HTTPURLResponse)?.value(forHTTPHeaderField: "Retry-After").flatMap({ Int64($0) }) {
                throw SyncError.retryAfter(status: status, seconds: after)
            }
            let code = (try? JSONSerialization.jsonObject(with: data) as? [String: Any])?["code"] as? String
            throw SyncError.http(status: status, code: code)
        }
        do { return try JSONDecoder().decode(R.self, from: data) } catch { throw SyncError.protocolViolation("decode: \(error)") }
    }
}

public struct StoredTokens: Codable, Equatable {
    public let accessToken: String
    public let refreshToken: String
    public let accessExpiresAt: Date
}

/// iOS: KeychainTokenStore (kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly). Tests: in-memory.
public protocol TokenStore: AnyObject {
    func load() throws -> StoredTokens?
    func save(_ tokens: StoredTokens) throws
    func clear() throws
}

public final class InMemoryTokenStore: TokenStore {
    private var value: StoredTokens?
    public init(_ value: StoredTokens? = nil) { self.value = value }
    public func load() throws -> StoredTokens? { value }
    public func save(_ tokens: StoredTokens) throws { value = tokens }
    public func clear() throws { value = nil }
}

public actor AuthManager: TokenProvider {
    private let api: AuthTransport
    private let store: TokenStore
    private let now: () -> Date

    public init(api: AuthTransport, store: TokenStore, now: @escaping () -> Date = Date.init) {
        self.api = api; self.store = store; self.now = now
    }

    public func enroll(code: String, label: String) async throws { try save(try await api.enroll(code: code, label: label)) }

    /// Single-flight (actor-isolated) refresh 60 s before expiry or when forced after a 401 token_expired.
    public func accessToken(forceRefresh: Bool = false) async throws -> String {
        guard let t = try store.load() else { throw SyncError.http(status: 401, code: "not_enrolled") }
        if !forceRefresh && t.accessExpiresAt > now().addingTimeInterval(60) { return t.accessToken }
        let fresh = try await api.refresh(t.refreshToken)
        try save(fresh)
        return fresh.access_token
    }

    private func save(_ t: Tokens) throws {
        try store.save(StoredTokens(accessToken: t.access_token, refreshToken: t.refresh_token,
                                    accessExpiresAt: now().addingTimeInterval(TimeInterval(t.expires_in))))
    }
}

public enum SyncOutcome: Equatable {
    case upToDate
    case retryLater(delayMs: Int64, reason: String)
    case reauthRequired(code: String?)
    /// Task cancelled between steps; every completed step is committed, the rest is retried later.
    case cancelled
}

/// One sync cycle: upload the outbox in FIFO batches, then pull to the head. Depends only on ports;
/// *when* to run is decided by SyncCoordinator. Actor isolation gives one cycle at a time per engine.
public actor SyncEngine {
    private let outbox: OutboxRepository
    private let replica: LocalReplica
    private let transport: SyncTransport
    private let tokens: TokenProvider
    private let retryPolicy: RetryPolicy
    private let observer: SyncObserver?
    private let batchSize: Int
    public private(set) var consecutiveFailures = 0

    public init(outbox: OutboxRepository, replica: LocalReplica, transport: SyncTransport, tokens: TokenProvider,
                retryPolicy: RetryPolicy = FullJitterBackoff(), observer: SyncObserver? = nil, batchSize: Int = 50) {
        self.outbox = outbox; self.replica = replica; self.transport = transport; self.tokens = tokens
        self.retryPolicy = retryPolicy; self.observer = observer; self.batchSize = batchSize
    }

    /// Phase I initializer, kept for existing callers.
    public init(store: PunchStore, api: SyncAPI, auth: AuthManager, batchSize: Int = 50) {
        self.init(outbox: store, replica: store, transport: api, tokens: auth, batchSize: batchSize)
    }

    private struct Deferred: Error { let retryAfterMs: Int64 }

    public func syncOnce(trigger: String? = nil) async -> SyncOutcome {
        let traceId = Trace.newTraceId()
        let started = Date()
        observer?.onEvent(.cycleStarted(traceId: traceId, trigger: trigger))
        defer { _ = try? outbox.releaseClaimed(reason: "interrupted") }
        do {
            try await withAuthRetry { try await self.pushAll($0, traceId) }
            try await withAuthRetry { try await self.pullAll($0, traceId) }
            consecutiveFailures = 0
            observer?.onEvent(.cycleCompleted(traceId: traceId, durationMs: Int64(Date().timeIntervalSince(started) * 1000)))
            return .upToDate
        } catch is CancellationError {
            observer?.onEvent(.cancelled(traceId: traceId))
            return .cancelled
        } catch SyncError.http(let status, let code) where status == 401 || status == 403 {
            observer?.onEvent(.authFailed(traceId: traceId, code: code))
            return .reauthRequired(code: code)
        } catch let d as Deferred {
            return retry(traceId, "server deferred ops", d.retryAfterMs)
        } catch SyncError.retryAfter(let status, let seconds) {
            return retry(traceId, "http \(status)", seconds * 1000)
        } catch {
            return retry(traceId, "\(error)", 0)
        }
    }

    private func retry(_ traceId: String, _ reason: String, _ serverDelayMs: Int64) -> SyncOutcome {
        consecutiveFailures += 1
        let delay = max(retryPolicy.delayMs(consecutiveFailures: consecutiveFailures), serverDelayMs)
        observer?.onEvent(.retryScheduled(traceId: traceId, delayMs: delay, reason: reason))
        return .retryLater(delayMs: delay, reason: reason)
    }

    private func withAuthRetry(_ body: (String) async throws -> Void) async throws {
        do { try await body(try await tokens.accessToken(forceRefresh: false)) } catch SyncError.http(401, "token_expired") {
            try await body(try await tokens.accessToken(forceRefresh: true))
        }
    }

    private func pushAll(_ token: String, _ traceId: String) async throws {
        while true {
            try Task.checkCancellation()
            let batch = try outbox.claimBatch(limit: batchSize)
            if batch.isEmpty { return }
            let response: PushResponse
            do {
                response = try await transport.push(batch.map(\.op), token: token, traceparent: Trace.traceparent(traceId))
            } catch {
                try outbox.releaseClaimed(reason: "\(type(of: error))")  // outcome unknown: same op_ids re-sent later
                throw error
            }
            try outbox.applyResults(response.results)
            let created = Dictionary(uniqueKeysWithValues: batch.map { ($0.op.op_id, $0.createdAt) })
            var deferred = false, retryAfterMs: Int64 = 0
            for r in response.results {
                let id = r.op_id ?? ""
                switch r.status {
                case "APPLIED", "DUPLICATE":
                    let age = created[id].map { Int64(Date().timeIntervalSince($0) * 1000) } ?? 0
                    observer?.onEvent(.opAcknowledged(traceId: traceId, opId: id, duplicate: r.status == "DUPLICATE", localAgeMs: age))
                case "REJECTED":
                    observer?.onEvent(.opRejected(traceId: traceId, opId: id, code: r.code))
                default:
                    deferred = true
                    retryAfterMs = max(retryAfterMs, (r.retry_after_seconds ?? 0) * 1000)
                    observer?.onEvent(.opDeferred(traceId: traceId, opId: id, status: r.status))
                }
            }
            if deferred { throw Deferred(retryAfterMs: retryAfterMs) }
        }
    }

    private func pullAll(_ token: String, _ traceId: String) async throws {
        var more = true
        while more {
            try Task.checkCancellation()
            let started = Date()
            let page = try await transport.pull(cursor: try replica.cursor(), limit: 200, token: token)
            let ended = Date()
            let midpoint = (started.timeIntervalSince1970 + ended.timeIntervalSince1970) / 2
            var offset: Int64?
            if let server = PunchStore.parse(page.server_time) {
                offset = Int64(((server.timeIntervalSince1970 - midpoint) * 1000).rounded())
            }
            let reconciled = try replica.applyPull(page.changes, cursor: page.cursor, serverOffsetMs: offset)
            observer?.onEvent(.pullCompleted(traceId: traceId, changes: page.changes.count, reconciled: reconciled, cursor: page.cursor))
            more = page.has_more
        }
    }

    static func parse(_ s: String) -> Date? { PunchStore.parse(s) }
}
