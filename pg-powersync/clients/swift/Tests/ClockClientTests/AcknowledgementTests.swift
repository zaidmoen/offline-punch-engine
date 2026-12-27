// R2/R7 regression tests: an incomplete, malformed or incompatible response never yields an acknowledgement.
// STATUS: NOT RUN (never compiled here). Mirrors clients/kotlin/src/test/.../AcknowledgementTest.kt.
import XCTest
@testable import ClockClient

final class AcknowledgementTests: XCTestCase {
    let a = SentOp(opId: "aaaaaaaa-0000-4000-8000-000000000001", punchId: "11111111-0000-4000-8000-000000000001")
    let b = SentOp(opId: "aaaaaaaa-0000-4000-8000-000000000002", punchId: "11111111-0000-4000-8000-000000000002")

    func accepted(_ op: SentOp) -> [String: Any] { ["op_id": op.opId, "status": "ACCEPTED", "punch_id": op.punchId!] }
    func quarantined(_ op: SentOp) -> [String: Any] {
        ["op_id": op.opId, "status": "QUARANTINED", "punch_id": op.punchId!, "code": "EMPLOYEE_NOT_FOUND", "stored_for_review": true, "review_id": "rev-1"]
    }
    /// Parse real JSON text, so NSNumber/boolean bridging is exactly what the connector sees.
    func response(_ json: String) -> [String: Any] {
        try! JSONSerialization.jsonObject(with: Data(json.utf8)) as! [String: Any]
    }
    func json(_ results: [[String: Any]], protocol p: String? = "2") -> [String: Any] {
        let r = String(data: try! JSONSerialization.data(withJSONObject: results), encoding: .utf8)!
        return response("{\"results\":\(r)\(p.map { ",\"protocol\":\($0)" } ?? "")}")
    }
    func assertProblem(_ expected: AckProblem, _ resp: [String: Any], sent: [SentOp]? = nil, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertThrowsError(try Acknowledgements.validate(resp, sent: sent ?? [a, b]), file: file, line: line) {
            XCTAssertEqual(($0 as? AcknowledgementInvalid)?.problem, expected, file: file, line: line)
        }
    }

    func testCompleteResponse() throws {
        XCTAssertEqual(try Acknowledgements.validate(json([accepted(a), quarantined(b)]), sent: [a, b]),
                       [.committed(opId: a.opId), .quarantined(opId: b.opId, code: "EMPLOYEE_NOT_FOUND", reviewId: "rev-1")])
    }
    func testMissingProtocol() { assertProblem(.incompatibleProtocol, json([accepted(a), accepted(b)], protocol: nil)) }
    func testLegacyProtocol() { assertProblem(.incompatibleProtocol, json([accepted(a), accepted(b)], protocol: "1")) }
    func testFutureProtocol() { assertProblem(.incompatibleProtocol, json([accepted(a), accepted(b)], protocol: "3")) }
    func testBooleanProtocol() { assertProblem(.incompatibleProtocol, json([accepted(a), accepted(b)], protocol: "true")) }
    func testStringProtocol() { assertProblem(.incompatibleProtocol, json([accepted(a), accepted(b)], protocol: "\"2\"")) }
    func testMissingResults() { assertProblem(.malformed, response("{\"protocol\":2}")) }
    func testPartial() { assertProblem(.countMismatch, json([accepted(a)])) }
    func testExtra() { assertProblem(.countMismatch, json([accepted(a), accepted(b), accepted(b)])) }
    func testOutOfOrder() { assertProblem(.identityMismatch, json([accepted(b), accepted(a)])) }
    func testForeignPunch() { var r = accepted(b); r["punch_id"] = a.punchId!; assertProblem(.identityMismatch, json([accepted(a), r])) }
    func testDuplicates() { assertProblem(.duplicateResult, json([accepted(a), accepted(a)]), sent: [a, a]) }
    func testAcceptedWithoutPunch() { var r = accepted(b); r["punch_id"] = nil; assertProblem(.malformed, json([accepted(a), r])) }
    func testQuarantinedWithoutReview() { var r = quarantined(b); r["review_id"] = nil; assertProblem(.malformed, json([accepted(a), r])) }
    func testQuarantinedBlankReview() { var r = quarantined(b); r["review_id"] = "  "; assertProblem(.malformed, json([accepted(a), r])) }
    /// JSON 1 bridges to NSNumber like true; only a JSON boolean counts as an explicit confirmation.
    func testQuarantinedNumericStoredFlag() { var r = quarantined(b); r["stored_for_review"] = 1; assertProblem(.malformed, json([accepted(a), r])) }
    func testRejectedClaimingStorage() {
        assertProblem(.malformed, json([accepted(a), ["op_id": b.opId, "status": "REJECTED", "code": "X", "stored_for_review": true]]))
    }
    func testRejectedWithoutCode() { assertProblem(.malformed, json([accepted(a), ["op_id": b.opId, "status": "REJECTED"]])) }
    func testUnexpectedStatus() { assertProblem(.unexpectedStatus, json([accepted(a), ["op_id": b.opId, "status": "OK"]])) }
    func testTypedRejectedAndRetry() throws {
        XCTAssertEqual(try Acknowledgements.validate(json([
            ["op_id": a.opId, "status": "REJECTED", "code": "CAPTURE_SCOPE_FOREIGN", "stored_for_review": false],
            ["op_id": b.opId, "status": "RETRY", "code": "CONTENTION"]]), sent: [a, b]),
            [.rejected(opId: a.opId, code: "CAPTURE_SCOPE_FOREIGN"), .notYet(opId: b.opId, status: "RETRY")])
    }
}
