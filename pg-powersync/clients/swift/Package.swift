// swift-tools-version:5.9
// NOT COMPILED IN THIS EVALUATION: the PowerSync Swift SDK targets Apple platforms only and no macOS/Xcode host was
// available. The same contract is executed with the official Kotlin SDK (../kotlin, docs evidence). Build on macOS
// with `swift build` (or add the package to an iOS app target) before relying on it.
import PackageDescription

let package = Package(
    name: "ClockClient",
    platforms: [.iOS(.v15), .macOS(.v12)],
    products: [.library(name: "ClockClient", targets: ["ClockClient"])],
    dependencies: [.package(url: "https://github.com/powersync-ja/powersync-swift", from: "1.0.0")],
    targets: [
        .target(name: "ClockClient", dependencies: [.product(name: "PowerSync", package: "powersync-swift")]),
        // Pure unit tests (no stack, no SDK calls): payload serialization and the acknowledgement contract. NOT RUN.
        .testTarget(name: "ClockClientTests", dependencies: ["ClockClient"]),
    ]
)
