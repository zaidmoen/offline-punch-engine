import Foundation
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif

/// Server-Sent Events client for GET /v1/sync/events (adapter). Same contract as the Kotlin
/// SseChangeListener: `hello` and `changed` become `.serverNotification(rev)`, connection state
/// becomes `.notificationStreamUp/Down`, the token travels only in the Authorization header, and
/// reconnects use full-jitter backoff. Built on delegate-based data tasks, which stream on both
/// Apple platforms and swift-corelibs-foundation (Linux), so it is testable in CI.
public final class SSEChangeListener: NSObject, URLSessionDataDelegate, @unchecked Sendable {
    private let baseURL: URL
    private let tokens: TokenProvider
    private let emit: (SyncTrigger) -> Void
    private let reconnect: RetryPolicy
    private let lock = NSLock()
    private var session: URLSession!
    private var running = false
    private var buffer = Data()
    private var event: String?
    private var data: String?
    private var status = 0
    private var end: StreamEnd = .retry
    private var finished: CheckedContinuation<Void, Never>?
    private var loopTask: Task<Void, Never>?
    public private(set) var connects = 0

    enum StreamEnd { case retry, refreshToken, stop }

    public init(baseURL: URL, tokens: TokenProvider, reconnect: RetryPolicy = FullJitterBackoff(baseMs: 1_000, capMs: 60_000),
                emit: @escaping (SyncTrigger) -> Void) {
        self.baseURL = baseURL; self.tokens = tokens; self.emit = emit; self.reconnect = reconnect
        super.init()
        let cfg = URLSessionConfiguration.ephemeral
        cfg.timeoutIntervalForRequest = 60  // several heartbeats: a silent dead connection is replaced
        session = URLSession(configuration: cfg, delegate: self, delegateQueue: nil)
    }

    public func start() {
        lock.lock(); defer { lock.unlock() }
        guard !running else { return }
        running = true
        loopTask = Task { await self.loop() }
    }

    public func stop() {
        lock.lock(); running = false; lock.unlock()
        loopTask?.cancel()
        session.getAllTasks { $0.forEach { $0.cancel() } }
    }

    private var isRunning: Bool { lock.lock(); defer { lock.unlock() }; return running }

    private func loop() async {
        var failures = 0
        var forceRefresh = false
        while isRunning && !Task.isCancelled {
            let result = await connectOnce(forceRefresh: forceRefresh)
            emit(.notificationStreamDown)
            forceRefresh = result == .refreshToken
            switch result {
            case .stop: lock.lock(); running = false; lock.unlock(); return
            case .refreshToken: failures = 0
            case .retry: failures += 1
            }
            let delay = failures == 0 ? 0 : reconnect.delayMs(consecutiveFailures: failures)
            try? await Task.sleep(nanoseconds: UInt64(delay) * 1_000_000)
        }
    }

    private func connectOnce(forceRefresh: Bool) async -> StreamEnd {
        guard let token = try? await tokens.accessToken(forceRefresh: forceRefresh) else { return .stop }
        var req = URLRequest(url: baseURL.appendingPathComponent("v1/sync/events"))
        req.setValue("text/event-stream", forHTTPHeaderField: "Accept")
        req.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        lock.lock(); buffer = Data(); event = nil; data = nil; status = 0; end = .retry; lock.unlock()
        await withCheckedContinuation { (c: CheckedContinuation<Void, Never>) in
            lock.lock(); finished = c; lock.unlock()
            session.dataTask(with: req).resume()
        }
        lock.lock(); defer { lock.unlock() }
        switch status {
        case 200: return end
        case 401: return forceRefresh ? .stop : .refreshToken
        case 403: return .stop
        default: return .retry
        }
    }

    // MARK: URLSessionDataDelegate

    public func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive response: URLResponse,
                           completionHandler: @escaping (URLSession.ResponseDisposition) -> Void) {
        let code = (response as? HTTPURLResponse)?.statusCode ?? 0
        lock.lock(); status = code; if code == 200 { connects += 1 }; lock.unlock()
        if code == 200 { emit(.notificationStreamUp); completionHandler(.allow) } else { completionHandler(.cancel) }
    }

    public func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive chunk: Data) {
        var triggers: [SyncTrigger] = []
        var stopWith: StreamEnd?
        lock.lock()
        buffer.append(chunk)
        while let nl = buffer.firstIndex(of: 0x0A) {
            let line = String(decoding: buffer[buffer.startIndex..<nl], as: UTF8.self).trimmingCharacters(in: CharacterSet(charactersIn: "\r"))
            buffer.removeSubrange(buffer.startIndex...nl)
            if line.hasPrefix("event: ") { event = String(line.dropFirst(7)) }
            else if line.hasPrefix("data: ") { data = String(line.dropFirst(6)) }
            else if line.isEmpty, let e = event {
                let payload = data.flatMap { try? JSONSerialization.jsonObject(with: Data($0.utf8)) as? [String: Any] }
                switch e {
                case "hello", "changed":
                    if let rev = (payload?["rev"] as? NSNumber)?.int64Value { triggers.append(.serverNotification(rev: rev)) }
                case "reauth": stopWith = (payload?["code"] as? String) == "token_expired" ? .refreshToken : .stop
                case "closed": stopWith = (payload?["code"] as? String) == "replaced" ? .stop : .retry
                default: break
                }
                event = nil; data = nil
            }
        }
        if let s = stopWith { end = s }
        lock.unlock()
        triggers.forEach(emit)
        if stopWith != nil { dataTask.cancel() }
    }

    public func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        lock.lock(); let c = finished; finished = nil; lock.unlock()
        c?.resume()
    }
}
