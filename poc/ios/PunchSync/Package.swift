// swift-tools-version:5.10
// Native Swift sync engine. Builds and tests on Linux (Docker swift:6.0) and on Apple platforms.
// iOS-only adapters (Keychain, NWPathMonitor, BGTaskScheduler) compile only where those frameworks exist.
import PackageDescription

let package = Package(
    name: "PunchSync",
    platforms: [.iOS(.v15), .macOS(.v12)],
    products: [.library(name: "PunchSync", targets: ["PunchSync"])],
    targets: [
        .systemLibrary(name: "CSQLite", pkgConfig: "sqlite3", providers: [.apt(["libsqlite3-dev"])]),
        .target(
            name: "PunchSync",
            dependencies: [.target(name: "CSQLite", condition: .when(platforms: [.linux]))]
        ),
        .testTarget(name: "PunchSyncTests", dependencies: ["PunchSync"]),
    ]
)
