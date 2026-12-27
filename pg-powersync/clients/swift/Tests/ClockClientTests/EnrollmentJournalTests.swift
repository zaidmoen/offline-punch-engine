// R16/R17 regression tests. AuthClient points at an unreachable address, so a journal error (rather than a URL
// error) proves the enrollment was refused BEFORE anything was transmitted. STATUS: NOT RUN (never compiled).
import XCTest
@testable import ClockClient

final class EnrollmentJournalTests: XCTestCase {
    struct MemoryStore: TokenStore { func load() -> Tokens? { nil }; func save(_ tokens: Tokens?) {} }
    let code = "synthetic-enrollment-code"
    var dir: URL!

    override func setUpWithError() throws {
        dir = FileManager.default.temporaryDirectory.appendingPathComponent("journal-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
    }
    override func tearDownWithError() throws { try? FileManager.default.removeItem(at: dir) }

    func auth(_ journal: EnrollmentJournal) -> AuthClient {
        AuthClient(api: BackendApi(baseURL: URL(string: "http://127.0.0.1:9")!), store: MemoryStore(), journal: journal)
    }
    func journalError(_ body: () async throws -> Void) async -> EnrollmentJournalError? {
        do { try await body(); return nil } catch { return error as? EnrollmentJournalError }
    }

    func testMissingJournalIsNotAnError() throws {
        XCTAssertNil(try FileEnrollmentJournal(url: dir.appendingPathComponent("none.json")).pending())
    }

    func testCorruptedJournalIsReported() throws {
        let url = dir.appendingPathComponent("bad.json")
        try Data("{not json".utf8).write(to: url)
        XCTAssertThrowsError(try FileEnrollmentJournal(url: url).pending()) {
            guard case .corrupted = $0 as? EnrollmentJournalError else { return XCTFail("\($0)") }
        }
    }

    func testUnreadableJournalIsReported() throws {
        let url = dir.appendingPathComponent("isdir.json")
        try FileManager.default.createDirectory(at: url, withIntermediateDirectories: true)
        XCTAssertThrowsError(try FileEnrollmentJournal(url: url).pending()) {
            guard case .unreadable = $0 as? EnrollmentJournalError else { return XCTFail("\($0)") }
        }
    }

    func testFailedWriteIsReported() {
        let url = dir.appendingPathComponent("missing-parent/j.json")
        XCTAssertThrowsError(try FileEnrollmentJournal(url: url).begin("r", codeFingerprint: "fp")) {
            guard case .writeFailed = $0 as? EnrollmentJournalError else { return XCTFail("\($0)") }
        }
    }

    func testEnrollmentIsNotTransmittedWhenTheIdCannotBeMadeDurable() async {
        let err = await journalError { _ = try await self.auth(FileEnrollmentJournal(url: self.dir.appendingPathComponent("missing-parent/j.json"))).enroll(code: self.code, label: "kiosk") }
        guard case .writeFailed? = err else { return XCTFail("expected writeFailed before transmission, got \(String(describing: err))") }
    }

    func testEnrollmentIsNotTransmittedOverACorruptedJournal() async throws {
        let url = dir.appendingPathComponent("bad2.json")
        try Data("[]".utf8).write(to: url)
        let err = await journalError { _ = try await self.auth(FileEnrollmentJournal(url: url)).enroll(code: self.code, label: "kiosk") }
        guard case .corrupted? = err else { return XCTFail("expected corrupted, got \(String(describing: err))") }
    }

    func testPendingAttemptRequiresTheOriginalCode() async throws {
        let url = dir.appendingPathComponent("pending.json")
        try FileEnrollmentJournal(url: url).begin("rid-2", codeFingerprint: enrollmentCodeFingerprint(requestId: "rid-2", code: code))
        let client = auth(FileEnrollmentJournal(url: url))
        let pendingBefore = try await client.hasPendingEnrollment()
        XCTAssertTrue(pendingBefore)
        let err = await journalError { _ = try await client.enroll(code: "another-code-issued-later", label: "kiosk") }
        XCTAssertEqual(err, .codeMismatch)
        XCTAssertEqual(try FileEnrollmentJournal(url: url).pending()?.requestId, "rid-2")
        try await client.abandonPendingEnrollment()
        let pendingAfter = try await client.hasPendingEnrollment()
        XCTAssertFalse(pendingAfter)
    }
}
