// R15 regression tests: every transmitted credential passed the gate itself. Pure fakes. STATUS: NOT RUN.
import XCTest
@testable import ClockClient

final class GatedSenderTests: XCTestCase {
    final class Recorder: @unchecked Sendable { var gated: [Tokens] = []; var sent: [String] = [] }

    func token(_ tenant: String, _ location: String) -> Tokens {
        let payload = try! JSONSerialization.data(withJSONObject: ["tenant_id": tenant, "location_id": location, "sub": "dev_1", "exp": 4_102_444_800])
        let b64 = payload.base64EncodedString().replacingOccurrences(of: "+", with: "-").replacingOccurrences(of: "/", with: "_")
            .replacingOccurrences(of: "=", with: "")
        return Tokens(accessToken: "h.\(b64).s-\(tenant)-\(location)", refreshToken: "sid.\(tenant)")
    }

    /// Gate for a database that holds tenant-a data.
    func gate(_ r: Recorder) -> (Tokens) async throws -> Void {
        { t in
            r.gated.append(t)
            let tenant = t.scope?.tenantId ?? "?"
            if !SyncGate.allows(persistedTenant: "tenant-a", tokenTenant: tenant) {
                throw TenantTransitionIncomplete(persistedTenant: "tenant-a", tokenTenant: tenant)
            }
        }
    }

    func sender(_ r: Recorder, first: Tokens, refreshed: Tokens? = nil, failFirst: Int? = nil) -> GatedSender<String> {
        GatedSender(credentials: { force in force ? refreshed! : first }, gate: gate(r), transmit: { access in
            r.sent.append(access)
            if r.sent.count == 1, let status = failFirst { throw ClockError.http(status, "x") }
            return "ok"
        })
    }

    func testInitialUploadGatesAndSendsTheSameCredential() async throws {
        let r = Recorder(), a = token("tenant-a", "loc-a1")
        _ = try await sender(r, first: a).send()
        XCTAssertEqual(r.gated.map(\.accessToken), [a.accessToken]); XCTAssertEqual(r.sent, [a.accessToken])
    }

    func testForcedRefreshIntoAnotherTenantIsNeverTransmitted() async {
        let r = Recorder(), a = token("tenant-a", "loc-a1"), b = token("tenant-b", "loc-b1")
        do { _ = try await sender(r, first: a, refreshed: b, failFirst: 401).send(); XCTFail("must throw") }
        catch { XCTAssertTrue(error is TenantTransitionIncomplete) }
        XCTAssertEqual(r.sent, [a.accessToken])
        XCTAssertEqual(r.gated.map(\.accessToken), [a.accessToken, b.accessToken])
    }

    func testSameTenantLocationChangeAfter401IsSent() async throws {
        let r = Recorder(), a1 = token("tenant-a", "loc-a1"), a2 = token("tenant-a", "loc-a2")
        _ = try await sender(r, first: a1, refreshed: a2, failFirst: 401).send()
        XCTAssertEqual(r.sent, [a1.accessToken, a2.accessToken])
    }

    func testConcurrentReplacementAfterGatingIsNotSent() async throws {
        let r = Recorder(), a = token("tenant-a", "loc-a1"), b = token("tenant-b", "loc-b1")
        final class Store: @unchecked Sendable { var tokens: Tokens; init(_ t: Tokens) { tokens = t } }
        let store = Store(a), g = gate(r)
        _ = try await GatedSender(credentials: { _ in store.tokens },
                                  gate: { t in try await g(t); store.tokens = b },
                                  transmit: { access in r.sent.append(access); return "ok" }).send()
        XCTAssertEqual(r.sent, [a.accessToken])
    }

    func testNon401ErrorsDoNotRefresh() async {
        let r = Recorder(), a = token("tenant-a", "loc-a1")
        do { _ = try await sender(r, first: a, failFirst: 503).send(); XCTFail("must throw") } catch {}
        XCTAssertEqual(r.sent.count, 1); XCTAssertEqual(r.gated.count, 1)
    }
}
