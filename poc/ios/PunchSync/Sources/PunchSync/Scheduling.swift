import Foundation

// Scheduling: same model as the Kotlin engine (Strategy pattern + single-flight coordinator).

public protocol RetryPolicy { func delayMs(consecutiveFailures: Int) -> Int64 }

public struct FullJitterBackoff: RetryPolicy {
    public var baseMs: Int64 = 1_000
    public var capMs: Int64 = 120_000
    public init(baseMs: Int64 = 1_000, capMs: Int64 = 120_000) { self.baseMs = baseMs; self.capMs = capMs }
    public func delayMs(consecutiveFailures: Int) -> Int64 {
        var g = SystemRandomNumberGenerator()
        return backoffMs(attempt: consecutiveFailures, baseMs: baseMs, capMs: capMs, using: &g)
    }
}

/// Full-jitter exponential backoff, identical to the Kotlin engine.
public func backoffMs<G: RandomNumberGenerator>(attempt: Int, baseMs: Int64 = 1_000, capMs: Int64 = 120_000, using rng: inout G) -> Int64 {
    let ceiling = min(capMs, baseMs << Int64(min(attempt, 20)))
    return Int64.random(in: 0...ceiling, using: &rng)
}

/// Caps automatic attempts per sliding window; manual syncs are not counted.
public final class RetryBudget {
    private let maxAttempts: Int
    private let windowMs: Int64
    private var attempts: [Int64] = []
    public init(maxAttempts: Int, windowMs: Int64) { self.maxAttempts = maxAttempts; self.windowMs = windowMs }
    func tryAcquire(_ now: Int64) -> Bool {
        attempts.removeAll { $0 <= now - windowMs }
        guard attempts.count < maxAttempts else { return false }
        attempts.append(now)
        return true
    }
    func waitMs(_ now: Int64) -> Int64 { attempts.count < maxAttempts ? 0 : max(0, attempts[0] + windowMs - now) }
}

public enum SyncTrigger: Equatable {
    case punchRecorded, connectivityRegained, connectivityLost, appForegrounded, appBackgrounded, userActivity
    case batteryLow, batteryOk, notificationStreamUp, notificationStreamDown, manual, timer
    case serverNotification(rev: Int64)

    public var name: String {
        switch self {
        case .serverNotification: return "server_notification"
        default: return "\(self)".replacingOccurrences(of: "([a-z])([A-Z])", with: "$1_$2", options: .regularExpression).lowercased()
        }
    }
}

public struct DeviceConditions: Equatable {
    public var online = true, foreground = true, batteryLow = false, notificationsConnected = false
    public init(online: Bool = true, foreground: Bool = true, batteryLow: Bool = false, notificationsConnected: Bool = false) {
        self.online = online; self.foreground = foreground; self.batteryLow = batteryLow; self.notificationsConnected = notificationsConnected
    }
}

public struct SchedulerState {
    public let conditions: DeviceConditions
    public let pendingOps: Int
    public let cursor: Int64
    public let consecutiveFailures: Int
    public let nowMs: Int64
    public let lastUserActivityMs: Int64
}

/// Decides *when* to sync. Cannot change *what* a sync does (see the strategy contract test).
public protocol SchedulingStrategy {
    var name: String { get }
    func syncOn(_ trigger: SyncTrigger, _ state: SchedulerState) -> Bool
    func nextDelayMs(_ state: SchedulerState) -> Int64?
    /// Minimum spacing of notification-driven cycles (a burst of hints becomes one pull).
    var notificationDebounceMs: Int64 { get }
}

public extension SchedulingStrategy { var notificationDebounceMs: Int64 { 0 } }

public struct ManualStrategy: SchedulingStrategy {
    public init() {}
    public let name = "manual"
    public func syncOn(_ t: SyncTrigger, _ s: SchedulerState) -> Bool { t == .manual }
    public func nextDelayMs(_ s: SchedulerState) -> Int64? { nil }
}

public struct PollingStrategy: SchedulingStrategy {
    public let intervalMs: Int64
    public init(intervalMs: Int64 = 30_000) { self.intervalMs = intervalMs }
    public let name = "polling"
    public func syncOn(_ t: SyncTrigger, _ s: SchedulerState) -> Bool { t == .manual }
    public func nextDelayMs(_ s: SchedulerState) -> Int64? { intervalMs }
}

public struct EventDrivenStrategy: SchedulingStrategy {
    public var fallbackPollMs: Int64 = 300_000, disconnectedPollMs: Int64 = 60_000, notificationDebounceMs: Int64 = 2_000
    public init(fallbackPollMs: Int64 = 300_000, disconnectedPollMs: Int64 = 60_000, notificationDebounceMs: Int64 = 2_000) {
        self.fallbackPollMs = fallbackPollMs; self.disconnectedPollMs = disconnectedPollMs
        self.notificationDebounceMs = notificationDebounceMs
    }
    public let name = "event_driven"
    public func syncOn(_ t: SyncTrigger, _ s: SchedulerState) -> Bool {
        switch t {
        case let .serverNotification(rev): return rev > s.cursor
        case .manual, .punchRecorded, .connectivityRegained, .notificationStreamUp: return true
        default: return false
        }
    }
    public func nextDelayMs(_ s: SchedulerState) -> Int64? { s.conditions.notificationsConnected ? fallbackPollMs : disconnectedPollMs }
}

public struct AdaptiveConfig {
    public var pendingRetryMs: Int64 = 2_000, activePullMs: Int64 = 15_000, idlePullMs: Int64 = 60_000
    public var backgroundPullMs: Int64 = 900_000, notifiedFallbackMs: Int64 = 300_000
    public var activeWindowMs: Int64 = 120_000, batteryLowFactor: Int64 = 4, notificationDebounceMs: Int64 = 2_000
    public init() {}
}

public struct AdaptiveStrategy: SchedulingStrategy {
    public let config: AdaptiveConfig
    public init(config: AdaptiveConfig = AdaptiveConfig()) { self.config = config }
    public let name = "adaptive"
    public var notificationDebounceMs: Int64 { config.notificationDebounceMs }
    public func syncOn(_ t: SyncTrigger, _ s: SchedulerState) -> Bool {
        switch t {
        case let .serverNotification(rev): return rev > s.cursor
        case .manual, .punchRecorded, .connectivityRegained, .appForegrounded, .notificationStreamUp: return true
        default: return false
        }
    }
    public func nextDelayMs(_ s: SchedulerState) -> Int64? {
        if s.pendingOps > 0 { return config.pendingRetryMs }
        var d: Int64
        if !s.conditions.foreground { d = config.backgroundPullMs }
        else if s.nowMs - s.lastUserActivityMs < config.activeWindowMs { d = config.activePullMs }
        else { d = config.idlePullMs }
        if s.conditions.notificationsConnected { d = max(d, config.notifiedFallbackMs) }
        if s.conditions.batteryLow { d *= config.batteryLowFactor }
        return d
    }
}

public protocol Cancellable { func cancel() }

/// Clock + executor port. Production: `DispatchTaskScheduler`; tests: virtual time.
public protocol TaskScheduler: AnyObject {
    func nowMs() -> Int64
    func execute(_ task: @escaping () async -> Void)
    func schedule(afterMs: Int64, _ task: @escaping () -> Void) -> Cancellable
}

public final class DispatchTaskScheduler: TaskScheduler {
    private final class Item: Cancellable { let work: DispatchWorkItem; init(_ w: DispatchWorkItem) { work = w }; func cancel() { work.cancel() } }
    private let queue = DispatchQueue(label: "punch-sync")
    public init() {}
    public func nowMs() -> Int64 { Int64(Date().timeIntervalSince1970 * 1000) }
    public func execute(_ task: @escaping () async -> Void) { Task { await task() } }
    public func schedule(afterMs: Int64, _ task: @escaping () -> Void) -> Cancellable {
        let item = DispatchWorkItem(block: task)
        queue.asyncAfter(deadline: .now() + .milliseconds(Int(afterMs)), execute: item)
        return Item(item)
    }
}

/// Single-flight coordinator with the strategy-independent rules: offline, backoff, retry budget,
/// re-auth halt. Identical behaviour to the Kotlin SyncCoordinator.
public final class SyncCoordinator {
    public typealias Runner = (_ trigger: String) async -> SyncOutcome
    private let runner: Runner
    private let strategy: SchedulingStrategy
    private let scheduler: TaskScheduler
    private let status: () -> OutboxDiagnostics
    private let budget: RetryBudget?
    private let observer: SyncObserver?
    private let lock = NSLock()
    private var conditions: DeviceConditions
    private var failures = 0
    private var retryAtMs: Int64 = 0
    private var lastActivityMs: Int64
    private var running = false
    private var rerun: SyncTrigger?
    private var reauthRequired = false
    private var stopped = false
    private var timer: Cancellable?
    private var timerDueMs = Int64.max
    private var lastCycleStartMs = Int64.min / 2
    public private(set) var cyclesStarted = 0

    public init(runner: @escaping Runner, strategy: SchedulingStrategy, scheduler: TaskScheduler,
                status: @escaping () -> OutboxDiagnostics, budget: RetryBudget? = RetryBudget(maxAttempts: 30, windowMs: 600_000),
                observer: SyncObserver? = nil, initial: DeviceConditions = DeviceConditions()) {
        self.runner = runner; self.strategy = strategy; self.scheduler = scheduler; self.status = status
        self.budget = budget; self.observer = observer; self.conditions = initial; self.lastActivityMs = scheduler.nowMs()
    }

    public var isReauthRequired: Bool { lock.lock(); defer { lock.unlock() }; return reauthRequired }

    public func start() { lock.lock(); rescheduleLocked(); lock.unlock() }

    public func trigger(_ t: SyncTrigger) {
        lock.lock()
        if stopped { lock.unlock(); return }
        observe(t)
        let wants = t == .timer || strategy.syncOn(t, stateLocked())
        if !wants { rescheduleLocked(); lock.unlock(); return }
        // Debounce before the gate: a deferred hint must not consume retry budget.
        let debounceUntil = lastCycleStartMs + strategy.notificationDebounceMs
        if case .serverNotification = t, running || scheduler.nowMs() < debounceUntil {
            if !running { armLocked(debounceUntil - scheduler.nowMs()) } else if rerun == nil { rerun = t }
            lock.unlock(); return
        }
        if let skip = gateLocked(t) {
            observer?.onEvent(.syncSkipped(trigger: t.name, reason: skip))
            rescheduleLocked(); lock.unlock(); return
        }
        if running { rerun = (rerun == .manual) ? rerun : t; lock.unlock(); return }
        running = true
        lastCycleStartMs = scheduler.nowMs()
        cyclesStarted += 1
        cancelTimerLocked()
        lock.unlock()
        scheduler.execute { [self] in await runCycle(t) }
    }

    public func onReauthenticated() {
        lock.lock(); reauthRequired = false; failures = 0; retryAtMs = 0; lock.unlock()
        trigger(.manual)
    }

    public func stop() { lock.lock(); stopped = true; cancelTimerLocked(); lock.unlock() }

    private func runCycle(_ t: SyncTrigger) async {
        let outcome = await runner(t.name)
        lock.lock()
        running = false
        let now = scheduler.nowMs()
        switch outcome {
        case .upToDate: failures = 0; retryAtMs = 0
        case let .retryLater(delay, _): failures += 1; retryAtMs = now + delay
        case .reauthRequired: reauthRequired = true
        case .cancelled: break
        }
        let next = rerun
        rerun = nil
        if next == nil || stopped { rescheduleLocked() }
        let isStopped = stopped
        lock.unlock()
        if let next, !isStopped { trigger(next) }
    }

    private func observe(_ t: SyncTrigger) {
        switch t {
        case .connectivityRegained: retryAtMs = 0; conditions.online = true
        case .connectivityLost: conditions.online = false; conditions.notificationsConnected = false
        case .appForegrounded: lastActivityMs = scheduler.nowMs(); conditions.foreground = true
        case .appBackgrounded: conditions.foreground = false
        case .batteryLow: conditions.batteryLow = true
        case .batteryOk: conditions.batteryLow = false
        case .notificationStreamUp: conditions.notificationsConnected = true
        case .notificationStreamDown: conditions.notificationsConnected = false
        case .userActivity, .punchRecorded: lastActivityMs = scheduler.nowMs()
        case let .serverNotification(rev): observer?.onEvent(.notificationReceived(rev: rev))
        default: break
        }
    }

    private func gateLocked(_ t: SyncTrigger) -> String? {
        if t == .manual { return nil }
        let now = scheduler.nowMs()
        if reauthRequired { return "reauth_required" }
        if !conditions.online { return "offline" }
        if now < retryAtMs { return "backoff" }
        if let budget, !budget.tryAcquire(now) { return "budget_exhausted" }
        return nil
    }

    private func stateLocked() -> SchedulerState {
        let d = status()
        return SchedulerState(conditions: conditions, pendingOps: d.pending, cursor: d.cursor, consecutiveFailures: failures,
                              nowMs: scheduler.nowMs(), lastUserActivityMs: lastActivityMs)
    }

    private func rescheduleLocked() {
        if stopped || reauthRequired || !conditions.online || running { cancelTimerLocked(); return }
        let now = scheduler.nowMs()
        let state = stateLocked()
        let base: Int64?
        if retryAtMs > now { base = retryAtMs - now }
        else if failures > 0 && state.pendingOps > 0 { base = 0 }
        else { base = strategy.nextDelayMs(state) }
        guard let b = base else { cancelTimerLocked(); return }
        armLocked(max(b, budget?.waitMs(now) ?? 0))
    }

    private func armLocked(_ delay: Int64) {
        let due = scheduler.nowMs() + delay
        if timer != nil && timerDueMs <= due { return }  // never postpone an armed safety-net timer
        cancelTimerLocked()
        timerDueMs = due
        timer = scheduler.schedule(afterMs: delay) { [weak self] in
            guard let self else { return }
            self.lock.lock(); self.timer = nil; self.timerDueMs = Int64.max; self.lock.unlock()
            self.trigger(.timer)
        }
    }

    private func cancelTimerLocked() { timer?.cancel(); timer = nil; timerDueMs = Int64.max }
}
