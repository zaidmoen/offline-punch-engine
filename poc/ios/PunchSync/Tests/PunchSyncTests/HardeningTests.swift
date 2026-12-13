import Foundation
import XCTest
@testable import PunchSync

/// Deterministic virtual-time scheduler: nothing runs until the test advances the clock.
final class VirtualScheduler: TaskScheduler {
    private final class Timed: Cancellable { let at: Int64; let id: Int; let task: () -> Void; var cancelled = false
        init(_ at: Int64, _ id: Int, _ task: @escaping () -> Void) { self.at = at; self.id = id; self.task = task }
        func cancel() { cancelled = true } }
    var now: Int64 = 0
    private var timers: [Timed] = []
    private var ready: [() async -> Void] = []
    private var nextId = 0
    func nowMs() -> Int64 { now }
    func execute(_ task: @escaping () async -> Void) { ready.append(task) }
    func schedule(afterMs: Int64, _ task: @escaping () -> Void) -> Cancellable {
        let t = Timed(now + afterMs, nextId, task); nextId += 1; timers.append(t); return t
    }
    func runReady() async { while !ready.isEmpty { await ready.removeFirst()() } }
    func advance(_ ms: Int64) async {
        let end = now + ms
        await runReady()
        while let t = timers.filter({ !$0.cancelled && $0.at <= end }).min(by: { ($0.at, $0.id) < ($1.at, $1.id) }) {
            timers.removeAll { $0 === t }
            now = t.at
            t.task()
            await runReady()
        }
        now = end
    }
    var nextTimerIn: Int64? { timers.filter { !$0.cancelled }.map { $0.at - now }.min() }
}

final class HardeningTests: XCTestCase {
    var dir: URL!
    var path: String { dir.appendingPathComponent("h.sqlite").path }
    var db: Database!
    var store: PunchStore!
    let tokens = InMemoryTokenStore(StoredTokens(accessToken: "at", refreshToken: "rt", accessExpiresAt: Date().addingTimeInterval(86_400)))

    override func setUpWithError() throws {
        dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        db = try Database(path: path)
        store = try PunchStore(db: db)
    }
    override func tearDownWithError() throws { db.close(); try? FileManager.default.removeItem(at: dir) }

    func testDatabaseRejectsIllegalTransitionsAndSilentDiscards() throws {
        try store.recordPunch(employeeId: "e100", punchType: "CLOCK_IN")
        let op = try store.claimBatch(limit: 5)[0].op
        try store.applyResults([OpResult(op_id: op.op_id, status: "REJECTED", rev: nil, code: "EMPLOYEE_NOT_FOUND")])
        XCTAssertThrowsError(try db.transaction { try $0.execute("UPDATE outbox SET state='PENDING'") })
        XCTAssertThrowsError(try db.transaction { try $0.execute("DELETE FROM outbox") })
        XCTAssertEqual(try store.count("REJECTED"), 1)
        XCTAssertFalse(OpState.canTransition(.rejected, .pending))
    }

    func testFifoClaimingAndCrashRecovery() throws {
        for _ in 0..<4 { try store.recordPunch(employeeId: "e100", punchType: "CLOCK_IN") }
        XCTAssertEqual(try store.claimBatch(limit: 2).map(\.op.seq), [1, 2])
        XCTAssertEqual(try store.claimBatch(limit: 2).count, 0, "newer ops must not overtake an in-flight batch")
        db.close(); db = try Database(path: path); store = try PunchStore(db: db)
        XCTAssertEqual(try store.diagnostics().byState[.pending], 4)
    }

    func testPhaseOneDatabaseIsMigrated() throws {
        db.close(); try FileManager.default.removeItem(atPath: path)
        let old = try Database(path: path)
        try old.transaction { tx in
            try tx.execute("""
                CREATE TABLE outbox(seq INTEGER PRIMARY KEY, op_id TEXT NOT NULL UNIQUE, punch_id TEXT NOT NULL UNIQUE,
                  body TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('PENDING','ACKED','REJECTED')), rev INTEGER, error TEXT,
                  attempts INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL)
                """)
            let body = #"{"op_id":"op-1","seq":1,"type":"PUNCH","payload":{"punch_id":"p-1","employee_id":"e100","punch_type":"CLOCK_IN","device_time":"2026-01-01T00:00:00Z"}}"#
            try tx.execute("INSERT INTO outbox VALUES(1,'op-1','p-1',?,'PENDING',NULL,NULL,0,'2026-01-01T00:00:00.000Z')", [body])
        }
        old.close()
        db = try Database(path: path); store = try PunchStore(db: db)
        XCTAssertEqual(try store.claimBatch(limit: 5).map(\.op.op_id), ["op-1"])
        XCTAssertEqual(try db.query("PRAGMA user_version")[0]["user_version"] as? Int64, 2)
    }

    func testTraceContextObserverAndRetryAfter() async throws {
        let server = FakeServer()
        let events = ClosureObserverBox()
        let metrics = SyncMetrics()
        final class Both: SyncObserver { let a: SyncObserver, b: SyncObserver
            init(_ a: SyncObserver, _ b: SyncObserver) { self.a = a; self.b = b }
            func onEvent(_ e: SyncEvent) { a.onEvent(e); b.onEvent(e) } }
        for _ in 0..<3 { try store.recordPunch(employeeId: "e100", punchType: "CLOCK_IN") }
        let engine = SyncEngine(outbox: store, replica: store, transport: server, tokens: AuthManager(api: server, store: tokens),
                                observer: Both(events.observer, metrics))
        let outcome = await engine.syncOnce(trigger: "manual")
        XCTAssertEqual(outcome, .upToDate)
        guard case let .cycleStarted(traceId, trigger)? = events.events.first else { return XCTFail() }
        XCTAssertEqual(trigger, "manual")
        XCTAssertTrue(server.lastTraceparent?.hasPrefix("00-\(traceId)-") ?? false)
        XCTAssertEqual(metrics.counter("ops_applied"), 3)
        XCTAssertNotNil(metrics.percentile("ack_latency_ms", 99))

        final class Throttled: SyncAPI, @unchecked Sendable {
            let inner: FakeServer; init(_ i: FakeServer) { inner = i }
            func enroll(code: String, label: String) async throws -> Tokens { try await inner.enroll(code: code, label: label) }
            func refresh(_ t: String) async throws -> Tokens { try await inner.refresh(t) }
            func push(_ ops: [PushOp], token: String, traceparent: String?) async throws -> PushResponse {
                PushResponse(results: [OpResult(op_id: ops[0].op_id, status: "RETRY", rev: nil, code: "BACKEND_UNAVAILABLE", retry_after_seconds: 45)],
                             server_time: PunchStore.iso(Date()))
            }
            func pull(cursor: Int64, limit: Int, token: String) async throws -> PullResponse { try await inner.pull(cursor: cursor, limit: limit, token: token) }
        }
        try store.recordPunch(employeeId: "e100", punchType: "CLOCK_OUT")
        let throttled = Throttled(server)
        let deferred = await SyncEngine(outbox: store, replica: store, transport: throttled, tokens: AuthManager(api: throttled, store: tokens)).syncOnce()
        guard case let .retryLater(delay, _) = deferred else { return XCTFail("\(deferred)") }
        XCTAssertGreaterThanOrEqual(delay, 45_000)
        XCTAssertEqual(try store.diagnostics().byState[.retryScheduled], 1)
    }

    func testCancelledTaskStopsBetweenStepsAndResumesCleanly() async throws {
        let server = FakeServer()
        for _ in 0..<6 { try store.recordPunch(employeeId: "e100", punchType: "CLOCK_IN") }
        let auth = AuthManager(api: server, store: tokens)
        let engine = SyncEngine(outbox: store, replica: store, transport: server, tokens: auth, batchSize: 2)
        let task = Task { () -> SyncOutcome in
            withUnsafeCurrentTask { $0?.cancel() }  // cancelled before the first step
            return await engine.syncOnce()
        }
        let outcome = await task.value
        XCTAssertEqual(outcome, .cancelled)
        XCTAssertEqual(try store.diagnostics().byState[.uploading], 0)
        let done = await engine.syncOnce()
        XCTAssertEqual(done, .upToDate)
        XCTAssertEqual(server.journal.count, 6)
    }

    func testAdaptivePolicyTable() {
        let c = AdaptiveConfig(), a = AdaptiveStrategy()
        func st(pending: Int = 0, fg: Bool = true, idle: Int64 = 0, battery: Bool = false, notif: Bool = false) -> SchedulerState {
            SchedulerState(conditions: DeviceConditions(online: true, foreground: fg, batteryLow: battery, notificationsConnected: notif),
                           pendingOps: pending, cursor: 10, consecutiveFailures: 0, nowMs: 1_000_000, lastUserActivityMs: 1_000_000 - idle)
        }
        XCTAssertEqual(a.nextDelayMs(st(pending: 2)), c.pendingRetryMs)
        XCTAssertEqual(a.nextDelayMs(st(idle: 10_000)), c.activePullMs)
        XCTAssertEqual(a.nextDelayMs(st(idle: 600_000)), c.idlePullMs)
        XCTAssertEqual(a.nextDelayMs(st(fg: false)), c.backgroundPullMs)
        XCTAssertEqual(a.nextDelayMs(st(notif: true)), c.notifiedFallbackMs)
        XCTAssertEqual(a.nextDelayMs(st(idle: 600_000, battery: true)), c.idlePullMs * c.batteryLowFactor)
        XCTAssertTrue(a.syncOn(.serverNotification(rev: 11), st()))
        XCTAssertFalse(a.syncOn(.serverNotification(rev: 10), st()))
    }

    func testCoordinatorOfflineBackoffBudgetAndReauth() async throws {
        let clock = VirtualScheduler()
        var outcomes: [SyncOutcome] = []
        var runs: [String] = []
        let diag = OutboxDiagnostics(byState: [.pending: 1], oldestUnacknowledgedAgeMs: nil, maxAttempts: 0, stuck: 0, cursor: 0)
        let c = SyncCoordinator(runner: { t in runs.append(t); return outcomes.isEmpty ? .upToDate : outcomes.removeFirst() },
                                strategy: AdaptiveStrategy(), scheduler: clock, status: { diag },
                                budget: RetryBudget(maxAttempts: 3, windowMs: 60_000), initial: DeviceConditions(online: false))
        c.start()
        c.trigger(.punchRecorded); await clock.advance(3_600_000)
        XCTAssertEqual(runs, [], "no network attempts while offline")
        outcomes = [.retryLater(delayMs: 30_000, reason: "503")]
        c.trigger(.connectivityRegained); await clock.runReady()
        c.trigger(.punchRecorded); await clock.runReady()
        XCTAssertEqual(runs.count, 1, "second trigger is inside the backoff window")
        XCTAssertEqual(clock.nextTimerIn, 30_000)
        for _ in 0..<5 { outcomes.append(.retryLater(delayMs: 0, reason: "flap")); c.trigger(.connectivityRegained); await clock.runReady() }
        XCTAssertEqual(runs.count, 3, "budget of 3 automatic attempts per window")
        outcomes = [.reauthRequired(code: "session_revoked")]
        c.trigger(.manual); await clock.runReady()
        c.trigger(.punchRecorded); await clock.advance(3_600_000)
        XCTAssertEqual(runs.count, 4)
        XCTAssertTrue(c.isReauthRequired)
    }

    func testNotificationBurstsAreDebounced() async throws {
        let clock = VirtualScheduler()
        var runs: [String] = []
        let diag = OutboxDiagnostics(byState: [:], oldestUnacknowledgedAgeMs: nil, maxAttempts: 0, stuck: 0, cursor: 0)
        let c = SyncCoordinator(runner: { t in runs.append(t); return .upToDate }, strategy: EventDrivenStrategy(notificationDebounceMs: 2_000),
                                scheduler: clock, status: { diag }, budget: nil)
        c.start()
        c.trigger(.serverNotification(rev: 1)); await clock.runReady()
        await clock.advance(300); c.trigger(.serverNotification(rev: 2)); await clock.runReady()
        await clock.advance(300); c.trigger(.serverNotification(rev: 3)); await clock.runReady()
        XCTAssertEqual(runs.count, 1)
        await clock.advance(1_400)
        XCTAssertEqual(runs, ["server_notification", "timer"])
    }

    /// Strategy contract (Liskov): every strategy converges to the same server state.
    func testEveryStrategyPreservesCorrectness() async throws {
        let strategies: [SchedulingStrategy] = [ManualStrategy(), PollingStrategy(), EventDrivenStrategy(), AdaptiveStrategy()]
        for strategy in strategies {
            let server = FakeServer()
            let sdb = try Database(path: dir.appendingPathComponent("\(strategy.name).sqlite").path)
            let s = try PunchStore(db: sdb)
            let engine = SyncEngine(outbox: s, replica: s, transport: server, tokens: AuthManager(api: server, store: tokens), batchSize: 2)
            let clock = VirtualScheduler()
            let c = SyncCoordinator(runner: { t in await engine.syncOnce(trigger: t) }, strategy: strategy, scheduler: clock,
                                    status: { (try? s.diagnostics())! }, budget: nil, initial: DeviceConditions(online: false))
            c.start()
            var ids: [String] = []
            for i in 1...7 { ids.append(try s.recordPunch(employeeId: "e10\(i % 2)", punchType: i % 2 == 0 ? "CLOCK_OUT" : "CLOCK_IN")); c.trigger(.punchRecorded) }
            server.failNextRequests = 2; server.loseNextResponses = 1
            c.trigger(.connectivityRegained); await clock.advance(600_000)
            c.trigger(.serverNotification(rev: 99)); await clock.advance(600_000)
            c.trigger(.manual); await clock.advance(600_000)
            c.trigger(.manual); await clock.runReady()
            XCTAssertEqual(server.journal.map(\.punch_id), ids, strategy.name)
            XCTAssertEqual(server.seqs, Array(1...7), strategy.name)
            XCTAssertEqual(try s.diagnostics().pending + s.diagnostics().awaitingReconciliation, 0, strategy.name)
            c.stop(); sdb.close()
        }
    }
}

final class ClosureObserverBox {
    var events: [SyncEvent] = []
    lazy var observer: SyncObserver = ClosureObserver { [unowned self] in self.events.append($0) }
}
