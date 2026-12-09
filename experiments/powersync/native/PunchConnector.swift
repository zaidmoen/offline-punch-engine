import Foundation
import PowerSync

struct PunchReceipt: Decodable, Sendable {
    let id: String
    let status: String
}

enum PunchUploadError: Error {
    case invalidMutation, invalidResponse
}

struct PunchConnector: PowerSyncBackendConnectorProtocol {
    let syncEndpoint: String
    let token: @Sendable () async throws -> String
    let postCommand: @Sendable (String, [String: String], String) async throws -> PunchReceipt

    func fetchCredentials() async throws -> PowerSyncCredentials? {
        PowerSyncCredentials(endpoint: syncEndpoint, token: try await token())
    }

    func uploadData(database: any PowerSyncDatabaseProtocol) async throws {
        guard let tx = try await database.getNextCrudTransaction() else { return }
        guard tx.crud.count == 1, let entry = tx.crud.first,
              entry.table == "punch_commands", entry.op == .put,
              let fields = entry.opData else { throw PunchUploadError.invalidMutation }
        let allowed = Set(["record_id", "employee_id", "action", "wall_time", "expected_version", "seq"])
        var payload: [String: String] = [:]
        for (key, value) in fields where allowed.contains(key) {
            if let value = value { payload[key] = value }
        }
        // Transport converts expected_version/seq to JSON integers and rejects non-200 responses.
        let receipt = try await postCommand(entry.id, payload, try await token())
        guard receipt.id.lowercased() == entry.id.lowercased(),
              ["ACCEPTED", "CONFLICT", "REJECTED"].contains(receipt.status) else {
            throw PunchUploadError.invalidResponse
        }
        try await tx.complete()
    }
}
