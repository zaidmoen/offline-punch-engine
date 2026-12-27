// R8: deterministic, valid JSON for payloads preserved in `rejected_uploads`.
// UNVERIFIED: not compiled or executed here (no macOS/Xcode host). See Package.swift.
import Foundation

/// Replaces Swift string interpolation of dictionaries ("\(dict)"), which is neither JSON nor stable and cannot be
/// parsed back. Keys are sorted, so the same op always produces the same bytes; strings keep Unicode as-is; device
/// timestamps travel as the exact strings the device recorded, so nothing is re-formatted or rounded.
public enum PayloadJSON {
    public static func encode(_ value: [String: Any]) throws -> String {
        guard JSONSerialization.isValidJSONObject(value) else {
            throw ClockError.serialization("payload is not representable as JSON")
        }
        let data = try JSONSerialization.data(withJSONObject: value, options: [.sortedKeys, .withoutEscapingSlashes])
        guard let text = String(data: data, encoding: .utf8) else { throw ClockError.serialization("payload is not UTF-8") }
        return text
    }

    /// Reconstructs a preserved payload (support export, re-submission tooling).
    public static func decode(_ text: String) throws -> [String: Any] {
        guard let object = try JSONSerialization.jsonObject(with: Data(text.utf8)) as? [String: Any] else {
            throw ClockError.serialization("preserved payload is not a JSON object")
        }
        return object
    }
}
