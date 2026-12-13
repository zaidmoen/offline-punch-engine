import Foundation
import XCTest
@testable import PunchSync
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif

/// Event-driven read path against the real API (skipped, never faked, without API_URL).
final class LiveSSETests: XCTestCase {
    func enrollmentCode(_ base: String) async throws -> String {
        var req = URLRequest(url: URL(string: base + "/v1/admin/enrollment-codes")!)
        req.httpMethod = "POST"
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        req.setValue("local-admin-key-not-a-secret", forHTTPHeaderField: "X-Admin-Key")
        req.httpBody = #"{"tenant_id":"tenant-a","location_id":"loc-a2"}"#.data(using: .utf8)
        let (data, _) = try await URLSession.shared.data(for: req)
        return (try JSONSerialization.jsonObject(with: data) as! [String: Any])["enrollment_code"] as! String
    }

    func testServerSentEventsDeliverOtherDevicesPunchesWithoutPolling() async throws {
        guard let base = ProcessInfo.processInfo.environment["API_URL"], !base.isEmpty else { throw XCTSkip("API_URL not set") }
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: dir) }
        let api = HTTPSyncAPI(baseURL: URL(string: base)!)

        let watcherDB = try Database(path: dir.appendingPathComponent("w.sqlite").path)
        let watcher = try PunchStore(db: watcherDB)
        let watcherAuth = AuthManager(api: api, store: InMemoryTokenStore())
        try await watcherAuth.enroll(code: try await enrollmentCode(base), label: "swift-sse-watcher")
        let writerDB = try Database(path: dir.appendingPathComponent("r.sqlite").path)
        let writer = try PunchStore(db: writerDB)
        let writerAuth = AuthManager(api: api, store: InMemoryTokenStore())
        try await writerAuth.enroll(code: try await enrollmentCode(base), label: "swift-sse-writer")

        let metrics = SyncMetrics()
        let engine = SyncEngine(outbox: watcher, replica: watcher, transport: api, tokens: watcherAuth, observer: metrics)
        let coordinator = SyncCoordinator(runner: { t in await engine.syncOnce(trigger: t) },
                                          strategy: EventDrivenStrategy(fallbackPollMs: 600_000), scheduler: DispatchTaskScheduler(),
                                          status: { (try? watcher.diagnostics())! }, observer: metrics)
        coordinator.start()
        let listener = SSEChangeListener(baseURL: URL(string: base)!, tokens: watcherAuth) { coordinator.trigger($0) }
        listener.start()
        defer { listener.stop(); coordinator.stop() }

        var waited = 0
        while listener.connects == 0 && waited < 100 { try await Task.sleep(nanoseconds: 100_000_000); waited += 1 }
        XCTAssertEqual(listener.connects, 1, "stream connected")
        try await Task.sleep(nanoseconds: 300_000_000)

        let id = try writer.recordPunch(employeeId: "e101", punchType: "CLOCK_IN")
        let started = Date()
        let pushed = await SyncEngine(store: writer, api: api, auth: writerAuth).syncOnce()
        XCTAssertEqual(pushed, .upToDate)
        while try watcher.punches().first(where: { $0.punchId == id }) == nil && Date().timeIntervalSince(started) < 10 {
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTAssertEqual(try watcher.punches().first { $0.punchId == id }?.status, "SYNCED")
        XCTAssertGreaterThanOrEqual(metrics.counter("notifications_received"), 2, "hello + changed")
        print("Swift SSE: punch visible on the other device \(Int(Date().timeIntervalSince(started) * 1000)) ms after the writer started syncing")
    }
}
