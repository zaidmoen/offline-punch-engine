import Foundation
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif

public enum SyncError: Error, Equatable {
    case http(status: Int, code: String?)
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

public protocol SyncAPI {
    func enroll(code: String, label: String) async throws -> Tokens
    func refresh(_ refreshToken: String) async throws -> Tokens
    func push(_ ops: [PushOp], token: String) async throws -> PushResponse
    func pull(cursor: Int64, limit: Int, token: String) async throws -> PullResponse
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
    public func push(_ ops: [PushOp], token: String) async throws -> PushResponse {
        try await call("POST", "/v1/sync/push", token, ["ops": ops])
    }
    public func pull(cursor: Int64, limit: Int, token: String) async throws -> PullResponse {
        try await call("GET", "/v1/sync/pull?cursor=\(cursor)&limit=\(limit)", token, Optional<[String: String]>.none)
    }

    private func call<B: Encodable, R: Decodable>(_ method: String, _ path: String, _ token: String?, _ body: B?) async throws -> R {
        var req = URLRequest(url: URL(string: base.absoluteString.trimmingCharacters(in: CharacterSet(charactersIn: "/")) + path)!)
        req.httpMethod = method
        req.setValue("application/json", forHTTPHeaderField: "Accept")
        if let token { req.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization") }
        if let body {
            req.setValue("application/json", forHTTPHeaderField: "Content-Type")
            req.httpBody = try JSONEncoder().encode(body)
        }
        let data: Data, response: URLResponse
        do { (data, response) = try await session.data(for: req) } catch { throw SyncError.transport("\(error)") }
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        guard (200..<300).contains(status) else {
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

public actor AuthManager {
    private let api: SyncAPI
    private let store: TokenStore
    private let now: () -> Date

    public init(api: SyncAPI, store: TokenStore, now: @escaping () -> Date = Date.init) {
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
}

/// Full-jitter exponential backoff, identical to the Kotlin engine.
public func backoffMs<G: RandomNumberGenerator>(attempt: Int, baseMs: Int64 = 1_000, capMs: Int64 = 120_000, using rng: inout G) -> Int64 {
    let ceiling = min(capMs, baseMs << Int64(min(attempt, 20)))
    return Int64.random(in: 0...ceiling, using: &rng)
}

public actor SyncEngine {
    private let store: PunchStore
    private let api: SyncAPI
    private let auth: AuthManager
    private let batchSize: Int
    private var rng = SystemRandomNumberGenerator()
    public private(set) var consecutiveFailures = 0

    public init(store: PunchStore, api: SyncAPI, auth: AuthManager, batchSize: Int = 50) {
        self.store = store; self.api = api; self.auth = auth; self.batchSize = batchSize
    }

    /// Actor isolation guarantees one sync at a time per engine; the server is idempotent beyond that.
    public func syncOnce() async -> SyncOutcome {
        do {
            try await withAuthRetry { try await self.pushAll($0) }
            try await withAuthRetry { try await self.pullAll($0) }
            consecutiveFailures = 0
            return .upToDate
        } catch SyncError.http(let status, let code) where status == 401 || status == 403 {
            return .reauthRequired(code: code)
        } catch {
            consecutiveFailures += 1
            return .retryLater(delayMs: backoffMs(attempt: consecutiveFailures, using: &rng), reason: "\(error)")
        }
    }

    private func withAuthRetry(_ body: (String) async throws -> Void) async throws {
        do { try await body(try await auth.accessToken()) } catch SyncError.http(401, "token_expired") {
            try await body(try await auth.accessToken(forceRefresh: true))
        }
    }

    private func pushAll(_ token: String) async throws {
        while true {
            let ops = try store.pendingBatch(limit: batchSize)
            if ops.isEmpty { return }
            let response = try await api.push(ops, token: token)
            try store.applyResults(response.results)
            if response.results.contains(where: { $0.status == "RETRY" || $0.status == "NOT_ATTEMPTED" }) {
                throw SyncError.transport("server asked to retry")
            }
        }
    }

    private func pullAll(_ token: String) async throws {
        var more = true
        while more {
            let started = Date()
            let page = try await api.pull(cursor: try store.cursor(), limit: 200, token: token)
            let ended = Date()
            let midpoint = (started.timeIntervalSince1970 + ended.timeIntervalSince1970) / 2
            var offset: Int64?
            if let server = Self.parse(page.server_time) {
                offset = Int64(((server.timeIntervalSince1970 - midpoint) * 1000).rounded())
            }
            try store.applyPull(page.changes, cursor: page.cursor, serverOffsetMs: offset)
            more = page.has_more
        }
    }

    static func parse(_ s: String) -> Date? {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return f.date(from: s) ?? ISO8601DateFormatter().date(from: s)
    }
}
