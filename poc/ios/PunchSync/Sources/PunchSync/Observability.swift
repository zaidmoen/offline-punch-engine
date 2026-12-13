import Foundation

/// Sync lifecycle events (observer pattern). Operational identifiers only; never tokens or employee data.
public enum SyncEvent: Equatable {
    case cycleStarted(traceId: String, trigger: String?)
    case opAcknowledged(traceId: String, opId: String, duplicate: Bool, localAgeMs: Int64)
    case opRejected(traceId: String, opId: String, code: String?)
    case opDeferred(traceId: String, opId: String, status: String)
    case pullCompleted(traceId: String, changes: Int, reconciled: Int, cursor: Int64)
    case cycleCompleted(traceId: String, durationMs: Int64)
    case retryScheduled(traceId: String, delayMs: Int64, reason: String)
    case authFailed(traceId: String, code: String?)
    case cancelled(traceId: String)
    case notificationReceived(rev: Int64)
    case syncSkipped(trigger: String, reason: String)
}

public protocol SyncObserver: AnyObject {
    func onEvent(_ event: SyncEvent)
}

public final class ClosureObserver: SyncObserver {
    private let body: (SyncEvent) -> Void
    public init(_ body: @escaping (SyncEvent) -> Void) { self.body = body }
    public func onEvent(_ event: SyncEvent) { body(event) }
}

/// W3C trace context: one trace per sync cycle.
public enum Trace {
    static func hex(_ bytes: Int) -> String {
        var g = SystemRandomNumberGenerator()
        return (0..<bytes).map { _ in String(format: "%02x", UInt8.random(in: 0...255, using: &g)) }.joined()
    }
    public static func newTraceId() -> String { hex(16) }
    public static func traceparent(_ traceId: String) -> String { "00-\(traceId)-\(hex(8))-01" }
}

/// In-process client metrics with bounded latency samples (p50/p95/p99 over the last `window`).
public final class SyncMetrics: SyncObserver {
    private let lock = NSLock()
    private var counters: [String: Int64] = [:]
    private var samples: [String: [Int64]] = [:]
    private let window: Int

    public init(window: Int = 1024) { self.window = window }

    public func onEvent(_ event: SyncEvent) {
        lock.lock(); defer { lock.unlock() }
        switch event {
        case .cycleStarted: inc("cycles_started")
        case let .cycleCompleted(_, ms): inc("cycles_succeeded"); sample("cycle_ms", ms)
        case let .opAcknowledged(_, _, dup, age): inc(dup ? "ops_duplicate" : "ops_applied"); sample("ack_latency_ms", age)
        case .opRejected: inc("ops_rejected")
        case .opDeferred: inc("ops_deferred")
        case let .pullCompleted(_, changes, _, _): inc("pull_pages"); counters["changes_pulled", default: 0] += Int64(changes)
        case .retryScheduled: inc("retries_scheduled")
        case .authFailed: inc("auth_failures")
        case .cancelled: inc("cycles_cancelled")
        case .notificationReceived: inc("notifications_received")
        case let .syncSkipped(_, reason): inc("skipped_" + reason)
        }
    }

    public func counter(_ name: String) -> Int64 { lock.lock(); defer { lock.unlock() }; return counters[name] ?? 0 }

    public func percentile(_ name: String, _ p: Double) -> Int64? {
        lock.lock(); defer { lock.unlock() }
        guard let values = samples[name]?.sorted(), !values.isEmpty else { return nil }
        return values[Int((p / 100 * Double(values.count - 1)).rounded())]
    }

    private func inc(_ name: String) { counters[name, default: 0] += 1 }
    private func sample(_ name: String, _ v: Int64) {
        samples[name, default: []].append(v)
        if samples[name]!.count > window { samples[name]!.removeFirst() }
    }
}
