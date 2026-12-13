// Apple-platform adapters. They compile only where the frameworks exist (iOS/macOS) and are therefore
// NOT exercised by the Linux container tests; see poc/ios/README.md for how to verify them in Xcode.
import Foundation

#if canImport(Security)
import Security

/// Tokens in the Keychain, available after first unlock (background sync after reboot works) and
/// never migrated to another device or backup (ThisDeviceOnly).
public final class KeychainTokenStore: TokenStore {
    private let service: String
    private let account = "device-tokens"

    public init(service: String = "com.example.punchsync") { self.service = service }

    private var query: [String: Any] {
        [kSecClass as String: kSecClassGenericPassword, kSecAttrService as String: service, kSecAttrAccount as String: account]
    }

    public func load() throws -> StoredTokens? {
        var q = query
        q[kSecReturnData as String] = true
        q[kSecMatchLimit as String] = kSecMatchLimitOne
        var out: CFTypeRef?
        let status = SecItemCopyMatching(q as CFDictionary, &out)
        if status == errSecItemNotFound { return nil }
        guard status == errSecSuccess, let data = out as? Data else { throw SyncError.transport("keychain read \(status)") }
        return try JSONDecoder().decode(StoredTokens.self, from: data)
    }

    public func save(_ tokens: StoredTokens) throws {
        let data = try JSONEncoder().encode(tokens)
        let attrs: [String: Any] = [kSecValueData as String: data,
                                    kSecAttrAccessible as String: kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly]
        var status = SecItemUpdate(query as CFDictionary, attrs as CFDictionary)
        if status == errSecItemNotFound { status = SecItemAdd(query.merging(attrs) { $1 } as CFDictionary, nil) }
        guard status == errSecSuccess else { throw SyncError.transport("keychain write \(status)") }
    }

    public func clear() throws { SecItemDelete(query as CFDictionary) }
}
#endif

#if canImport(Network)
import Network

/// Triggers a sync whenever a usable network path appears (connectivity regained).
public final class ConnectivityTrigger {
    private let monitor = NWPathMonitor()
    private let queue = DispatchQueue(label: "punch.connectivity")

    public init(onAvailable: @escaping @Sendable () -> Void) {
        monitor.pathUpdateHandler = { path in if path.status == .satisfied { onAvailable() } }
        monitor.start(queue: queue)
    }

    deinit { monitor.cancel() }
}
#endif

#if os(iOS) && canImport(BackgroundTasks)
import BackgroundTasks

/// Opportunistic background refresh. iOS decides when (if ever) it runs, so it is a safety net only:
/// foreground triggers (punch, app foreground, connectivity, manual "Sync now") are the primary path.
/// Requires `BGTaskSchedulerPermittedIdentifiers` and the `fetch` background mode in Info.plist.
public enum BackgroundSync {
    public static let identifier = "com.example.punchsync.refresh"

    /// Call from application(_:didFinishLaunchingWithOptions:) before launch completes.
    public static func register(engine: SyncEngine) {
        BGTaskScheduler.shared.register(forTaskWithIdentifier: identifier, using: nil) { task in
            schedule()
            let work = Task {
                let outcome = await engine.syncOnce()
                task.setTaskCompleted(success: outcome == .upToDate)
            }
            task.expirationHandler = { work.cancel() }
        }
    }

    public static func schedule() {
        let request = BGAppRefreshTaskRequest(identifier: identifier)
        request.earliestBeginDate = Date(timeIntervalSinceNow: 15 * 60)
        try? BGTaskScheduler.shared.submit(request)
    }
}
#endif
