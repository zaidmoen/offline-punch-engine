// Phase 1.2 regression tests (R10, R12, R13). Pure: no stack, no SDK database. STATUS: NOT RUN (never compiled).
import XCTest
@testable import ClockClient

final class RecoveryTests: XCTestCase {
    // R10: sync gate decision table.
    func testSyncGate() {
        XCTAssertTrue(SyncGate.allows(persistedTenant: "tenant-a", tokenTenant: "tenant-a"))   // same tenant, any location
        XCTAssertTrue(SyncGate.allows(persistedTenant: nil, tokenTenant: "tenant-b"))          // no tenant data yet / cleared
        XCTAssertFalse(SyncGate.allows(persistedTenant: "tenant-a", tokenTenant: "tenant-b"))  // unfinished cross-tenant move
    }

    // R12: independent keys do not block each other; one key serializes; the registry drains.
    func testTransitionLocksArePerDatabaseAndBounded() async {
        let locks = TransitionLocks()
        await locks.acquire("db-1")
        let otherKey = Task { await locks.acquire("db-2"); await locks.release("db-2"); return true }
        let finished = await otherKey.value
        XCTAssertTrue(finished, "another database is not blocked by db-1")
        let sameKey = Task { await locks.acquire("db-1"); await locks.release("db-1") }
        try? await Task.sleep(nanoseconds: 50_000_000)
        let active = await locks.activeKeys()
        XCTAssertEqual(active, 1, "db-1 held, one waiter queued on it")
        await locks.release("db-1")
        await sameKey.value
        let remaining = await locks.activeKeys()
        XCTAssertEqual(remaining, 0, "no leak after the last holder leaves")
    }

    // R13/R17: the journal keeps the request id and a code fingerprint, never the code, across new instances.
    func testEnrollmentJournalIsDurableAndHoldsNoCode() throws {
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("journal-\(UUID().uuidString).json")
        defer { try? FileManager.default.removeItem(at: url) }
        let fp = enrollmentCodeFingerprint(requestId: "rid-1", code: "synthetic-code")
        try FileEnrollmentJournal(url: url).begin("rid-1", codeFingerprint: fp)
        XCTAssertEqual(try FileEnrollmentJournal(url: url).pending(), PendingEnrollment(requestId: "rid-1", codeFingerprint: fp))
        XCTAssertFalse(try String(contentsOf: url, encoding: .utf8).contains("synthetic-code"))
        try FileEnrollmentJournal(url: url).clear()
        XCTAssertNil(try FileEnrollmentJournal(url: url).pending())
    }
}
