// R8 regression tests. STATUS: NOT RUN (no macOS/Xcode host; never compiled).
import XCTest
@testable import ClockClient

final class PayloadJSONTests: XCTestCase {
    private func op(_ employee: String = "e100", deviceTime: String = "2026-12-27T17:00:00.123+02:00", capture: [String: Any]? = nil) -> [String: Any] {
        var o: [String: Any] = ["op_id": "aaaaaaaa-0000-4000-8000-000000000001", "seq": Int64(42),
                                "payload": ["punch_id": "11111111-0000-4000-8000-000000000001", "employee_id": employee,
                                            "punch_type": "CLOCK_OUT", "device_time": deviceTime]]
        if let capture { o["capture"] = capture }
        return o
    }

    /// Invariant: the stored text is valid JSON that decodes back to the same op (no interpolation artefacts).
    func testRoundTripReconstructsTheOp() throws {
        let original = op(capture: ["tenant_id": "tenant-a", "location_id": "loc-a1", "device_id": "dev_1"])
        let back = try PayloadJSON.decode(try PayloadJSON.encode(original))
        XCTAssertEqual(back["op_id"] as? String, original["op_id"] as? String)
        XCTAssertEqual((back["seq"] as? NSNumber)?.int64Value, 42)
        XCTAssertEqual((back["capture"] as? [String: Any])?["location_id"] as? String, "loc-a1")
        XCTAssertEqual((back["payload"] as? [String: Any])?["punch_type"] as? String, "CLOCK_OUT")
    }

    /// Invariant: device timestamps are preserved byte-for-byte (offset and milliseconds), never re-formatted.
    func testTimestampIsPreservedExactly() throws {
        let text = try PayloadJSON.encode(op(deviceTime: "2026-12-27T23:59:59.999-05:30"))
        let payload = try PayloadJSON.decode(text)["payload"] as? [String: Any]
        XCTAssertEqual(payload?["device_time"] as? String, "2026-12-27T23:59:59.999-05:30")
    }

    /// Invariant: Unicode and special characters survive (quotes, backslash, newline, slash, emoji, CJK).
    func testUnicodeAndSpecialCharacters() throws {
        let tricky = "Zoë \"Q\" back\\slash\nnew/line 日本 🙂"
        let payload = try PayloadJSON.decode(try PayloadJSON.encode(op(tricky)))["payload"] as? [String: Any]
        XCTAssertEqual(payload?["employee_id"] as? String, tricky)
    }

    /// Invariant: deterministic: the same op always yields identical bytes, independent of insertion order.
    func testDeterministicOutput() throws {
        let a = try PayloadJSON.encode(["b": 1, "a": ["d": "x", "c": "y"]])
        let b = try PayloadJSON.encode(["a": ["c": "y", "d": "x"], "b": 1])
        XCTAssertEqual(a, b)
        XCTAssertEqual(a, #"{"a":{"c":"y","d":"x"},"b":1}"#)
    }

    /// Invariant: optional fields that are absent stay absent (a legacy op without capture has no "capture" key).
    func testAbsentOptionalFieldsStayAbsent() throws {
        XCTAssertNil(try PayloadJSON.decode(try PayloadJSON.encode(op()))["capture"])
    }

    /// Invariant: a value JSON cannot represent is a serialization error (the batch is kept), never a lossy string.
    func testUnrepresentableValueThrows() {
        XCTAssertThrowsError(try PayloadJSON.encode(["when": Date()]))
        XCTAssertThrowsError(try PayloadJSON.decode("[1,2]"))
    }
}
