import Foundation
import XCTest
@testable import PunchSync
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif

/// In-memory model of the server contract (idempotent op_id, gap-free revisions) with fault injection.
final class FakeServer: SyncAPI, @unchecked Sendable {
    var journal: [Change] = []
    var seqs: [Int64] = []
    var ops: [String: OpResult] = [:]
    var failNextRequests = 0
    var loseNextResponses = 0
    var rejectEmployees: Set<String> = []
    var expireTokens = false
    var refreshFails: String?
    var refreshCalls = 0
    var serverClock: () -> Date = Date.init

    func enroll(code: String, label: String) async throws -> Tokens { Tokens(access_token: "at-0", refresh_token: "rt-0", expires_in: 600) }
    func refresh(_ refreshToken: String) async throws -> Tokens {
        refreshCalls += 1
        if let code = refreshFails { throw SyncError.http(status: 401, code: code) }
        expireTokens = false
        return Tokens(access_token: "at-\(refreshCalls)", refresh_token: "rt-\(refreshCalls)", expires_in: 600)
    }
    private func gate() throws {
        if failNextRequests > 0 { failNextRequests -= 1; throw SyncError.transport("connection reset") }
        if expireTokens { throw SyncError.http(status: 401, code: "token_expired") }
    }
    var lastTraceparent: String?

    func push(_ batch: [PushOp], token: String, traceparent: String?) async throws -> PushResponse {
        lastTraceparent = traceparent
        try gate()
        let results: [OpResult] = batch.map { op in
            if let prev = ops[op.op_id] {
                return prev.status == "APPLIED" ? OpResult(op_id: prev.op_id, status: "DUPLICATE", rev: prev.rev, code: nil) : prev
            }
            let r: OpResult
            if rejectEmployees.contains(op.payload.employee_id) {
                r = OpResult(op_id: op.op_id, status: "REJECTED", rev: nil, code: "EMPLOYEE_NOT_FOUND")
            } else {
                let rev = Int64(journal.count + 1)
                journal.append(Change(rev: rev, punch_id: op.payload.punch_id, employee_id: op.payload.employee_id,
                                      punch_type: op.payload.punch_type, device_time: op.payload.device_time,
                                      effective_time: op.payload.device_time, flags: []))
                seqs.append(op.seq)
                r = OpResult(op_id: op.op_id, status: "APPLIED", rev: rev, code: nil)
            }
            ops[op.op_id] = r
            return r
        }
        if loseNextResponses > 0 { loseNextResponses -= 1; throw SyncError.transport("timed out") }
        return PushResponse(results: results, server_time: PunchStore.iso(serverClock()))
    }
    func pull(cursor: Int64, limit: Int, token: String) async throws -> PullResponse {
        try gate()
        let after = journal.filter { $0.rev > cursor }
        let page = Array(after.prefix(limit))
        return PullResponse(changes: page, cursor: page.last?.rev ?? cursor, has_more: after.count > limit,
                            server_time: PunchStore.iso(serverClock()))
    }
}

final class SyncEngineTests: XCTestCase {
    var dir: URL!
    var path: String { dir.appendingPathComponent("punch.sqlite").path }
    var server: FakeServer!
    var tokens: InMemoryTokenStore!
    var db: Database!
    var store: PunchStore!

    override func setUpWithError() throws {
        dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        server = FakeServer()
        tokens = InMemoryTokenStore(StoredTokens(accessToken: "at-0", refreshToken: "rt-0", accessExpiresAt: Date().addingTimeInterval(600)))
        db = try Database(path: path)
        store = try PunchStore(db: db)
    }

    override func tearDownWithError() throws {
        db.close()
        try? FileManager.default.removeItem(at: dir)
    }

    func engine(api: SyncAPI? = nil) -> SyncEngine {
        let a = api ?? server!
        return SyncEngine(store: store, api: a, auth: AuthManager(api: a, store: tokens), batchSize: 3)
    }

    /// Process death / reboot: connection dropped without shutdown, database reopened from disk.
    func restart() throws {
        db.close()
        db = try Database(path: path)
        store = try PunchStore(db: db)
    }

    func testOfflinePunchesSurviveRestartAndSyncInFifoOrder() async throws {
        server.failNextRequests = 100
        var ids: [String] = []
        for (e, t) in [("e100", "CLOCK_IN"), ("e101", "CLOCK_IN"), ("e100", "CLOCK_OUT"), ("e101", "CLOCK_OUT")] {
            ids.append(try store.recordPunch(employeeId: e, punchType: t))
        }
        if case .retryLater = await engine().syncOnce() {} else { XCTFail("expected retry while offline") }
        try restart()
        XCTAssertEqual(try store.count("PENDING"), 4)
        XCTAssertEqual(try store.punches().map(\.punchId), ids)
        server.failNextRequests = 0
        let outcome = await engine().syncOnce()
        XCTAssertEqual(outcome, .upToDate)
        XCTAssertEqual(server.journal.map(\.punch_id), ids)
        XCTAssertEqual(server.seqs, [1, 2, 3, 4])
        XCTAssertEqual(try store.count("PENDING") + store.count("ACKED"), 0)
        XCTAssertTrue(try store.punches().allSatisfy { $0.status == "SYNCED" })
    }

    func testLostResponseIsRetriedWithoutDuplicateEffect() async throws {
        let id = try store.recordPunch(employeeId: "e100", punchType: "CLOCK_IN")
        server.loseNextResponses = 1
        if case .retryLater = await engine().syncOnce() {} else { XCTFail() }
        XCTAssertEqual(server.journal.count, 1)
        XCTAssertEqual(try store.count("PENDING"), 1)
        try restart()
        let outcome = await engine().syncOnce()
        XCTAssertEqual(outcome, .upToDate)
        XCTAssertEqual(server.journal.map(\.punch_id), [id])
    }

    func testPartialBatchFailureQuarantinesOnlyRejected() async throws {
        server.rejectEmployees = ["ghost"]
        try store.recordPunch(employeeId: "e100", punchType: "CLOCK_IN")
        try store.recordPunch(employeeId: "ghost", punchType: "CLOCK_IN")
        try store.recordPunch(employeeId: "e101", punchType: "CLOCK_IN")
        let outcome = await engine().syncOnce()
        XCTAssertEqual(outcome, .upToDate)
        XCTAssertEqual(server.journal.count, 2)
        XCTAssertEqual(try store.count("REJECTED"), 1)
        XCTAssertEqual(try store.punches().first { $0.employeeId == "ghost" }?.status, "REJECTED")
    }

    func testExpiredTokenRefreshAndRevocation() async throws {
        try store.recordPunch(employeeId: "e100", punchType: "CLOCK_IN")
        server.expireTokens = true
        let ok = await engine().syncOnce()
        XCTAssertEqual(ok, .upToDate)
        XCTAssertEqual(server.refreshCalls, 1)
        try store.recordPunch(employeeId: "e100", punchType: "CLOCK_OUT")
        server.expireTokens = true
        server.refreshFails = "session_revoked"
        let outcome = await engine().syncOnce()
        XCTAssertEqual(outcome, .reauthRequired(code: "session_revoked"))
        XCTAssertEqual(try store.count("PENDING"), 1) // nothing lost; punching continues offline
    }

    func testClockOffsetMeasuredAndAttached() async throws {
        server.serverClock = { Date().addingTimeInterval(7200) }
        _ = await engine().syncOnce()
        let offset = try XCTUnwrap(try store.clockOffsetMs())
        XCTAssertTrue((7_190_000...7_210_000).contains(offset), "offset \(offset)")
        try store.recordPunch(employeeId: "e100", punchType: "CLOCK_IN")
        XCTAssertEqual(try store.pendingBatch(limit: 1).first?.payload.clock_offset_ms, offset)
    }

    func testAckedStaysVisibleUntilPulled() async throws {
        final class PullFails: SyncAPI, @unchecked Sendable {
            let inner: FakeServer
            init(_ inner: FakeServer) { self.inner = inner }
            func enroll(code: String, label: String) async throws -> Tokens { try await inner.enroll(code: code, label: label) }
            func refresh(_ t: String) async throws -> Tokens { try await inner.refresh(t) }
            func push(_ ops: [PushOp], token: String, traceparent: String?) async throws -> PushResponse {
                try await inner.push(ops, token: token, traceparent: traceparent)
            }
            func pull(cursor: Int64, limit: Int, token: String) async throws -> PullResponse { throw SyncError.transport("offline") }
        }
        let id = try store.recordPunch(employeeId: "e100", punchType: "CLOCK_IN")
        _ = await engine(api: PullFails(server)).syncOnce()
        XCTAssertEqual(try store.punches().first { $0.punchId == id }?.status, "ACKED")
        let outcome = await engine().syncOnce()
        XCTAssertEqual(outcome, .upToDate)
        XCTAssertEqual(try store.punches().map(\.status), ["SYNCED"])
    }

    func testBackoffJitterBounds() {
        var rng = SystemRandomNumberGenerator()
        let samples = (0...30).map { backoffMs(attempt: $0, baseMs: 1_000, capMs: 60_000, using: &rng) }
        XCTAssertTrue(samples.allSatisfy { (0...60_000).contains($0) })
        XCTAssertGreaterThan(Set(samples).count, 20)
    }

    func testRolledBackTransactionLeavesNoTrace() throws {
        struct Boom: Error {}
        XCTAssertThrowsError(try db.transaction { tx in
            try tx.execute("INSERT INTO meta VALUES('x','1')")
            throw Boom()
        })
        XCTAssertTrue(try db.query("SELECT * FROM meta WHERE key='x'").isEmpty)
    }
}

/// Real backend over HTTP (Docker Compose stack). Skipped unless API_URL is set.
final class LiveAPITests: XCTestCase {
    func testOfflineRestartLostResponseAgainstRealBackend() async throws {
        guard let base = ProcessInfo.processInfo.environment["API_URL"], !base.isEmpty else {
            throw XCTSkip("API_URL not set")
        }
        var req = URLRequest(url: URL(string: base + "/v1/admin/enrollment-codes")!)
        req.httpMethod = "POST"
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        req.setValue("local-admin-key-not-a-secret", forHTTPHeaderField: "X-Admin-Key")
        req.httpBody = #"{"tenant_id":"tenant-a","location_id":"loc-a1"}"#.data(using: .utf8)
        let (data, _) = try await URLSession.shared.data(for: req)
        let code = (try JSONSerialization.jsonObject(with: data) as! [String: Any])["enrollment_code"] as! String

        let api = HTTPSyncAPI(baseURL: URL(string: base)!)
        let tokens = InMemoryTokenStore()
        let auth = AuthManager(api: api, store: tokens)
        try await auth.enroll(code: code, label: "swift-live-test")

        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        let path = dir.appendingPathComponent("kiosk.sqlite").path
        var db = try Database(path: path)
        var store = try PunchStore(db: db)
        let offline = HTTPSyncAPI(baseURL: URL(string: "http://127.0.0.1:9")!, timeout: 1)
        let ids = [try store.recordPunch(employeeId: "e100", punchType: "CLOCK_IN"),
                   try store.recordPunch(employeeId: "e101", punchType: "CLOCK_IN")]
        if case .retryLater = await SyncEngine(store: store, api: offline, auth: AuthManager(api: offline, store: tokens)).syncOnce() {} else { XCTFail() }

        db.close(); db = try Database(path: path); store = try PunchStore(db: db)

        final class LoseFirst: SyncAPI, @unchecked Sendable {
            let inner: HTTPSyncAPI; var lost = false
            init(_ inner: HTTPSyncAPI) { self.inner = inner }
            func enroll(code: String, label: String) async throws -> Tokens { try await inner.enroll(code: code, label: label) }
            func refresh(_ t: String) async throws -> Tokens { try await inner.refresh(t) }
            func push(_ ops: [PushOp], token: String, traceparent: String?) async throws -> PushResponse {
                let r = try await inner.push(ops, token: token, traceparent: traceparent)
                if !lost { lost = true; throw SyncError.transport("response lost") }
                return r
            }
            func pull(cursor: Int64, limit: Int, token: String) async throws -> PullResponse { try await inner.pull(cursor: cursor, limit: limit, token: token) }
        }
        let lossy = LoseFirst(api)
        if case .retryLater = await SyncEngine(store: store, api: lossy, auth: auth).syncOnce() {} else { XCTFail() }
        let outcome = await SyncEngine(store: store, api: lossy, auth: auth).syncOnce()
        XCTAssertEqual(outcome, .upToDate)
        let mine = try store.punches().filter { ids.contains($0.punchId) }
        XCTAssertEqual(mine.map(\.punchId), ids)
        XCTAssertTrue(mine.allSatisfy { $0.status == "SYNCED" })
        XCTAssertEqual(Set(mine.compactMap(\.rev)).count, 2)
        db.close()
    }
}
