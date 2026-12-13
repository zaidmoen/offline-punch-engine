// Option B (PowerSync) connector for iOS — NOT COMPILED OR EXECUTED in this POC.
// The PowerSync Swift SDK supports Apple platforms only (iOS 15+), and no macOS/Xcode host was
// available. The same contract WAS executed with the PowerSync Kotlin SDK on the JVM
// (poc/android/powersync-check), which is the evidence this file mirrors. Verify in Xcode with
// `.package(url: "https://github.com/powersync-ja/powersync-swift", from: "1.17.0")` before relying on it.
import Foundation
import PowerSync

/// Local `punches` rows are inserted with op_id/local_seq; uploads go to the punch write API (DynamoDB),
/// never to PostgreSQL. The CRUD transaction completes only when the API reports the row as projected,
/// because PowerSync's write checkpoint tracks the PostgreSQL LSN, not the DynamoDB commit.
final class PunchPowerSyncConnector: PowerSyncBackendConnectorProtocol {
    let powerSyncURL: String
    let apiURL: URL
    let auth: AuthManagerProtocol

    init(powerSyncURL: String, apiURL: URL, auth: AuthManagerProtocol) {
        self.powerSyncURL = powerSyncURL; self.apiURL = apiURL; self.auth = auth
    }

    func fetchCredentials() async throws -> PowerSyncCredentials? {
        PowerSyncCredentials(endpoint: powerSyncURL, token: try await auth.accessToken(forceRefresh: false))
    }

    func uploadData(database: PowerSyncDatabaseProtocol) async throws {
        guard let tx = try await database.getNextCrudTransaction() else { return }
        let ops: [[String: Any]] = try tx.crud.map { entry in
            guard entry.table == "punches", entry.op == .put, let d = entry.opData,
                  let opId = d["op_id"] ?? nil, let seq = (d["local_seq"] ?? nil).flatMap(Int64.init) else {
                throw URLError(.cannotParseResponse) // only immutable punch inserts are uploadable
            }
            return ["op_id": opId, "seq": seq, "type": "PUNCH",
                    "payload": ["punch_id": entry.id, "employee_id": d["employee_id"] ?? "",
                                "punch_type": d["punch_type"] ?? "", "device_time": d["device_time"] ?? ""]]
        }
        var req = URLRequest(url: apiURL.appendingPathComponent("v1/sync/push"))
        req.url = URL(string: req.url!.absoluteString + "?wait_projection_ms=5000")
        req.httpMethod = "POST"
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        req.setValue("Bearer \(try await auth.accessToken(forceRefresh: false))", forHTTPHeaderField: "Authorization")
        req.httpBody = try JSONSerialization.data(withJSONObject: ["ops": ops])
        let (data, response) = try await URLSession.shared.data(for: req)
        guard (response as? HTTPURLResponse)?.statusCode == 200,
              let results = (try JSONSerialization.jsonObject(with: data) as? [String: Any])?["results"] as? [[String: Any]]
        else { throw URLError(.badServerResponse) } // SDK retries the same transaction later
        for r in results {
            switch r["status"] as? String {
            case "APPLIED", "DUPLICATE":
                if (r["projected"] as? Bool) != true { throw URLError(.timedOut) } // projection pending
            case "REJECTED":
                _ = try await database.execute(sql: "INSERT INTO rejected_ops(id, op, code) VALUES(uuid(), ?, ?)",
                                               parameters: ["\(r)", r["code"] as? String ?? "REJECTED"])
            default:
                throw URLError(.cannotConnectToHost)
            }
        }
        try await tx.complete()
    }
}

protocol AuthManagerProtocol: Sendable {
    func accessToken(forceRefresh: Bool) async throws -> String
}
