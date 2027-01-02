import CatbirdMLS
import Foundation
import os
import OSLog

/// Parsed one-use subscription ticket produced by `CatbirdMlsClient.prepareSubscriptionTicket()`.
@PublicInit
public struct MLSRealtimeSubscriptionTicket: Equatable, Sendable {
  public let wsURL: URL
  public let cursor: String?
  public let expiresAt: String?

  private struct RawTicketPayload: Decodable {
    let wsUrl: String?
    let endpoint: String?
    let ticket: String?
    let cursor: String?
    let expiresAt: String?
  }

  /// Parses the JSON string returned by `prepareSubscriptionTicket()` into a validated WebSocket URL.
  ///
  /// Accepts either a prebuilt `wsUrl` or an `endpoint` + `ticket` (+ optional `cursor`).
  /// Enforces `wss://` in production; permits `ws://` only for loopback hosts when `allowLoopbackPlaintext` is true.
  public static func parse(
    fromJSON jsonString: String,
    allowLoopbackPlaintext: Bool = false
  ) throws -> MLSRealtimeSubscriptionTicket {
    guard let data = jsonString.data(using: .utf8) else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Subscription ticket payload is not valid UTF-8")
    }
    let payload: RawTicketPayload
    do {
      payload = try JSONDecoder().decode(RawTicketPayload.self, from: data)
    } catch {
      throw CatbirdMLS.MlsError.InvalidInput(
        message: "Malformed subscription ticket JSON: \(error.localizedDescription)"
      )
    }

    let resolvedURL: URL
    if let rawWsURL = payload.wsUrl?.trimmingCharacters(in: .whitespacesAndNewlines),
       !rawWsURL.isEmpty
    {
      guard let parsed = URL(string: rawWsURL) else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid subscription wsUrl")
      }
      resolvedURL = parsed
    } else if let rawEndpoint = payload.endpoint?.trimmingCharacters(in: .whitespacesAndNewlines),
              !rawEndpoint.isEmpty,
              let rawTicket = payload.ticket?.trimmingCharacters(in: .whitespacesAndNewlines),
              !rawTicket.isEmpty
    {
      guard var components = URLComponents(string: rawEndpoint) else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid subscription endpoint URL")
      }
      var queryItems = components.queryItems ?? []
      if !queryItems.contains(where: { $0.name == "ticket" }) {
        queryItems.append(URLQueryItem(name: "ticket", value: rawTicket))
      }
      if let cursor = payload.cursor?.trimmingCharacters(in: .whitespacesAndNewlines),
         !cursor.isEmpty,
         !queryItems.contains(where: { $0.name == "cursor" })
      {
        queryItems.append(URLQueryItem(name: "cursor", value: cursor))
      }
      components.queryItems = queryItems
      guard let built = components.url else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Could not assemble subscription WebSocket URL")
      }
      resolvedURL = built
    } else {
      throw CatbirdMLS.MlsError.InvalidInput(
        message: "Subscription ticket JSON missing wsUrl or endpoint/ticket"
      )
    }

    try validateWebSocketURL(resolvedURL, allowLoopbackPlaintext: allowLoopbackPlaintext)
    let normalizedCursor = payload.cursor?.trimmingCharacters(in: .whitespacesAndNewlines)
    let normalizedExpiresAt = payload.expiresAt?.trimmingCharacters(in: .whitespacesAndNewlines)
    return MLSRealtimeSubscriptionTicket(
      wsURL: resolvedURL,
      cursor: normalizedCursor?.isEmpty == true ? nil : normalizedCursor,
      expiresAt: normalizedExpiresAt?.isEmpty == true ? nil : normalizedExpiresAt
    )
  }

  private static func validateWebSocketURL(_ url: URL, allowLoopbackPlaintext: Bool) throws {
    guard let scheme = url.scheme?.lowercased(),
          let host = url.host?.lowercased(),
          !host.isEmpty
    else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Subscription URL missing scheme or host")
    }
    if scheme == "wss" {
      return
    }
    if scheme == "ws", allowLoopbackPlaintext, isLoopbackHost(host) {
      return
    }
    throw CatbirdMLS.MlsError.InvalidInput(
      message: "Subscription URL scheme '\(scheme)' is not permitted"
    )
  }

  private static func isLoopbackHost(_ host: String) -> Bool {
    host == "127.0.0.1" || host == "localhost" || host == "::1" || host == "[::1]"
  }
}

/// Tracks consecutive realtime stream failures so a connection that opens and immediately fails
/// its first frame still backs off exponentially (`1s -> 2s -> 4s -> 8s -> 16s -> 30s`) instead
/// of resetting on socket open and looping every second.
public struct MLSRealtimeReconnectBackoff: Equatable, Sendable {
  public static let scheduleSeconds: [Int] = [1, 2, 4, 8, 16, 30]
  public static let rateLimitedSeconds: Int = 30
  public static let healthyConnectionThreshold: Duration = .seconds(10)

  public private(set) var consecutiveFailures: Int = 0

  public init() {}

  /// Resets the backoff counter once a frame is decoded and applied cleanly.
  public mutating func recordHealthyFrame() {
    consecutiveFailures = 0
  }

  /// Records a disconnect or frame failure and returns the next reconnect delay.
  /// If the stream remained open without error for at least `healthyConnectionThreshold`,
  /// the consecutive failure counter resets before calculating the next delay.
  public mutating func recordFailure(
    connectedFor elapsed: Duration? = nil,
    isRateLimited: Bool
  ) -> Duration {
    if let elapsed, elapsed >= Self.healthyConnectionThreshold {
      consecutiveFailures = 0
    }
    consecutiveFailures += 1
    return Self.delay(consecutiveFailures: consecutiveFailures, isRateLimited: isRateLimited)
  }

  /// Capped exponential reconnect delay. Rate-limited failures back off immediately to 30 seconds.
  public static func delay(consecutiveFailures: Int, isRateLimited: Bool) -> Duration {
    if isRateLimited {
      return .seconds(rateLimitedSeconds)
    }
    let idx = min(max(consecutiveFailures - 1, 0), scheduleSeconds.count - 1)
    return .seconds(scheduleSeconds[idx])
  }
}

/// Manages a single authenticated `blue.catbird.chat.subscribeEvents` WebSocket connection for one
/// `MLSClientCoordinator`.
///
/// Tickets are minted lazily via `prepareSubscriptionTicket()` (which reuses the Rust client's live
/// inventory session without minting extra `inventory_sessions` rows), and incoming binary DAG-CBOR or
/// JSON frames are forwarded off-main into `applyRealtimeEventFrame(frameBytes:)`.
@MainActor
public final class MLSRealtimeStreamController {
  private static let pingInterval: Duration = .seconds(25)

  private let logger = Logger(subsystem: "blue.catbird", category: "MLSRealtimeStream")
  private let prepareTicket: @Sendable () async throws -> String
  private let applyFrame: @Sendable (Data) async throws -> UInt32
  private let isHandleClosed: @MainActor () -> Bool
  private let onAppliedEvents: @MainActor (UInt32) -> Void
  private let onConnectionStateChanged: @MainActor (Bool) -> Void
  private let onFrameFailure: @MainActor (Error) -> Void
  private let allowLoopbackPlaintext: Bool
  /// The app-configured home DS hostnames, exempt from the pre-connect address check
  /// (`MLSAddressPolicyExemption`). Every other ticket host is resolved and checked.
  private let addressPolicyExemptHosts: Set<String>

  private var streamTask: Task<Void, Never>?
  private var activeWebSocketTask: URLSessionWebSocketTask?
  private var activeSession: URLSession?
  private var isConnected = false
  private var connectedSince: ContinuousClock.Instant?

  public init(
    allowLoopbackPlaintext: Bool = false,
    addressPolicyExemptHosts: Set<String> = [],
    prepareTicket: @escaping @Sendable () async throws -> String,
    applyFrame: @escaping @Sendable (Data) async throws -> UInt32,
    isHandleClosed: @escaping @MainActor () -> Bool,
    onAppliedEvents: @escaping @MainActor (UInt32) -> Void,
    onConnectionStateChanged: @escaping @MainActor (Bool) -> Void,
    onFrameFailure: @escaping @MainActor (Error) -> Void = { _ in }
  ) {
    self.allowLoopbackPlaintext = allowLoopbackPlaintext
    self.addressPolicyExemptHosts = addressPolicyExemptHosts
    self.prepareTicket = prepareTicket
    self.applyFrame = applyFrame
    self.isHandleClosed = isHandleClosed
    self.onAppliedEvents = onAppliedEvents
    self.onConnectionStateChanged = onConnectionStateChanged
    self.onFrameFailure = onFrameFailure
  }

  /// Capped exponential reconnect delay. Rate-limited failures back off immediately to 30 seconds.
  public static func reconnectDelay(consecutiveFailures: Int, isRateLimited: Bool) -> Duration {
    MLSRealtimeReconnectBackoff.delay(
      consecutiveFailures: consecutiveFailures,
      isRateLimited: isRateLimited
    )
  }

  nonisolated public static func isRateLimitedError(_ error: Error) -> Bool {
    if case CatbirdMLS.MlsFfiError.ChannelAuthRateLimited = error {
      return true
    }
    if case let CatbirdMLS.MlsFfiError.Transport(status, _, _) = error, status == 429 {
      return true
    }
    let description = String(describing: error)
    return description.localizedCaseInsensitiveContains("RateLimited")
      || description.localizedCaseInsensitiveContains("RateLimitExceeded")
      || description.localizedCaseInsensitiveContains("HTTP 429")
      || description.localizedCaseInsensitiveContains("status 429")
      || description.localizedCaseInsensitiveContains("status=Some(429)")
  }

  public nonisolated static func isContextClosedError(_ error: Error) -> Bool {
    if case CatbirdMLS.MlsError.ContextClosed = error {
      return true
    }
    if case CatbirdMLS.MlsError.ContextNotInitialized = error {
      return true
    }
    if case CatbirdMLS.MlsFfiError.ContextClosed = error {
      return true
    }
    return false
  }

  /// Runs a callback-based WebSocket ping once, safely absorbing duplicate completion callbacks
  /// from `URLSessionWebSocketTask.sendPing(pongReceiveHandler:)` (which can fire twice when
  /// the socket closes/cancels mid-ping) and task cancellation without double-resuming or
  /// leaking the `CheckedContinuation`.
  nonisolated internal static func awaitOneShotPing(
    send: @escaping @Sendable (@escaping @Sendable (Error?) -> Void) -> Void
  ) async -> Bool {
    struct State {
      var continuation: CheckedContinuation<Bool, Never>?
      var resolvedResult: Bool?
    }
    let state = OSAllocatedUnfairLock(initialState: State())

    let finish: @Sendable (Bool) -> Void = { failed in
      let pending: CheckedContinuation<Bool, Never>? = state.withLock { current in
        guard current.resolvedResult == nil else { return nil }
        current.resolvedResult = failed
        let cont = current.continuation
        current.continuation = nil
        return cont
      }
      pending?.resume(returning: failed)
    }

    return await withTaskCancellationHandler {
      await withCheckedContinuation { continuation in
        let alreadyResolved: Bool? = state.withLock { current in
          if let resolved = current.resolvedResult {
            return resolved
          }
          current.continuation = continuation
          return nil
        }
        if let alreadyResolved {
          continuation.resume(returning: alreadyResolved)
          return
        }
        send { error in
          finish(error != nil)
        }
      }
    } onCancel: {
      finish(true)
    }
  }

  public func start() {
    guard streamTask == nil, !isHandleClosed() else { return }
    streamTask = Task { @MainActor [weak self] in
      await self?.runLoop()
    }
  }

  public func stop() {
    streamTask?.cancel()
    streamTask = nil
    closeActiveSocket(code: .goingAway)
    activeSession?.invalidateAndCancel()
    activeSession = nil
    setConnected(false)
  }

  private func setConnected(_ connected: Bool) {
    guard isConnected != connected else { return }
    isConnected = connected
    connectedSince = connected ? ContinuousClock.now : nil
    onConnectionStateChanged(connected)
  }

  private func closeActiveSocket(code: URLSessionWebSocketTask.CloseCode) {
    if let ws = activeWebSocketTask {
      activeWebSocketTask = nil
      ws.cancel(with: code, reason: nil)
    }
  }

  private func ensureSession() -> URLSession {
    if let existing = activeSession {
      return existing
    }
    let config = URLSessionConfiguration.ephemeral
    config.timeoutIntervalForRequest = 30
    config.timeoutIntervalForResource = 0
    config.waitsForConnectivity = true
    let delegate = WeakWebSocketDelegate(
      exemptHosts: addressPolicyExemptHosts,
      onOpen: { [weak self] task in
        Task { @MainActor [weak self] in
          guard let self, self.activeWebSocketTask === task else { return }
          self.setConnected(true)
        }
      },
      onClose: { [weak self] task in
        Task { @MainActor [weak self] in
          guard let self, self.activeWebSocketTask === task else { return }
          self.setConnected(false)
        }
      }
    )
    let session = URLSession(configuration: config, delegate: delegate, delegateQueue: nil)
    activeSession = session
    return session
  }

  private func runLoop() async {
    var backoff = MLSRealtimeReconnectBackoff()
    defer {
      closeActiveSocket(code: .goingAway)
      setConnected(false)
      streamTask = nil
    }

    while !Task.isCancelled, !isHandleClosed() {
      var pingTask: Task<Void, Never>?
      defer { pingTask?.cancel() }
      do {
        let ticketJSON = try await prepareTicket()
        guard !Task.isCancelled, !isHandleClosed() else { break }

        let ticket = try MLSRealtimeSubscriptionTicket.parse(
          fromJSON: ticketJSON,
          allowLoopbackPlaintext: allowLoopbackPlaintext
        )

        try await MLSWebSocketAddressGuard.validateTicketURL(ticket.wsURL, exemptHosts: addressPolicyExemptHosts)

        // Native WebSocket upgrade MUST NOT set an Origin header (mls-ds rejects browser Origin on ticket auth).
        let request = URLRequest(url: ticket.wsURL)
        let session = ensureSession()
        let wsTask = session.webSocketTask(with: request)
        activeWebSocketTask = wsTask
        wsTask.resume()

        pingTask = Task { [weak wsTask] in
          while !Task.isCancelled {
            try? await Task.sleep(for: Self.pingInterval)
            guard !Task.isCancelled, let wsTask else { break }
            let pingFailed = await Self.awaitOneShotPing { completion in
              wsTask.sendPing(pongReceiveHandler: completion)
            }
            if Task.isCancelled {
              break
            }
            if pingFailed {
              wsTask.cancel(with: .abnormalClosure, reason: nil)
              break
            }
          }
        }

        while !Task.isCancelled, !isHandleClosed() {
          let message = try await wsTask.receive()
          setConnected(true)

          let frameBytes: Data
          switch message {
          case .data(let data):
            frameBytes = data
          case .string(let text):
            frameBytes = Data(text.utf8)
          @unknown default:
            continue
          }
          guard !frameBytes.isEmpty else { continue }

          try MLSWebSocketSessionDelegate.requireAdmitted(wsTask, in: session)
          // Only reset reconnect backoff after a frame decodes and applies without error.
          if try await processFrame(frameBytes) {
            backoff.recordHealthyFrame()
          }
        }

        let cleanOpenDuration = connectedSince.map { ContinuousClock.now - $0 }
        pingTask?.cancel()
        closeActiveSocket(code: .normalClosure)
        setConnected(false)
        if !Task.isCancelled, !isHandleClosed() {
          let delay = backoff.recordFailure(connectedFor: cleanOpenDuration, isRateLimited: false)
          try? await Task.sleep(for: delay)
        }
      } catch is CancellationError {
        pingTask?.cancel()
        closeActiveSocket(code: .goingAway)
        setConnected(false)
        break
      } catch {
        let openDuration = connectedSince.map { ContinuousClock.now - $0 }
        pingTask?.cancel()
        closeActiveSocket(code: .abnormalClosure)
        setConnected(false)

        if Task.isCancelled || isHandleClosed() || Self.isContextClosedError(error) {
          break
        }

        let rateLimited = Self.isRateLimitedError(error)
        let delay = backoff.recordFailure(
          connectedFor: openDuration,
          isRateLimited: rateLimited
        )
        logger.debug(
          "MLS realtime stream disconnected (attempt=\(backoff.consecutiveFailures, privacy: .public), rateLimited=\(rateLimited, privacy: .public), delay=\(delay, privacy: .public)): \(error.localizedDescription, privacy: .public)"
        )
        try? await Task.sleep(for: delay)
      }
    }
  }
}

// MARK: - Frame application

extension MLSRealtimeStreamController {
  /// Whether failing to apply one frame must also drop the socket. A conversation that cannot sync
  /// or a rate limit leaves the stream usable, and reconnecting would replay the same frame.
  nonisolated static func frameFailureEndsConnection(_ error: Error) -> Bool {
    if error is CancellationError || isContextClosedError(error) {
      return true
    }
    // Rust reports a server error frame as `InvalidState` / `Internal` with this prefix.
    if case CatbirdMLS.MlsError.InvalidState(let message) = error {
      return message.contains("SubscriptionStreamError:")
    }
    if case CatbirdMLS.MlsError.Internal(let message) = error {
      return message.contains("SubscriptionStreamError:")
    }
    if case CatbirdMLS.MlsFfiError.Internal(let message) = error {
      return message.contains("SubscriptionStreamError:")
    }
    return false
  }

  private static func errorCaseName(_ error: Error) -> String {
    let mirror = Mirror(reflecting: error)
    if mirror.displayStyle == .enum, let name = mirror.children.first?.label {
      return name
    }
    return String(describing: type(of: error))
  }

  /// Applies one frame. Returns `false` when it failed but the connection can stay open, and
  /// rethrows when the connection has to end.
  func processFrame(_ bytes: Data) async throws -> Bool {
    do {
      let applied = try await applyFrame(bytes)
      if applied > 0 {
        onAppliedEvents(applied)
      }
      return true
    } catch {
      if Task.isCancelled || isHandleClosed() || Self.frameFailureEndsConnection(error) {
        throw error
      }
      let name = Self.errorCaseName(error)
      logger.error("Realtime frame not applied, keeping the socket open: \(name, privacy: .public)")
      onFrameFailure(error)
      return false
    }
  }
}

private final class WeakWebSocketDelegate: MLSWebSocketSessionDelegate, @unchecked Sendable {
  private let onOpen: @Sendable (URLSessionWebSocketTask) -> Void
  private let onClose: @Sendable (URLSessionWebSocketTask) -> Void

  init(
    exemptHosts: Set<String>,
    onOpen: @escaping @Sendable (URLSessionWebSocketTask) -> Void,
    onClose: @escaping @Sendable (URLSessionWebSocketTask) -> Void
  ) {
    self.onOpen = onOpen
    self.onClose = onClose
    super.init(exemptHosts: exemptHosts)
  }

  override func urlSession(
    _ session: URLSession,
    webSocketTask: URLSessionWebSocketTask,
    didOpenWithProtocol protocol: String?
  ) {
    guard admitOpen(webSocketTask) else { return }
    onOpen(webSocketTask)
  }

  func urlSession(
    _ session: URLSession,
    webSocketTask: URLSessionWebSocketTask,
    didCloseWith closeCode: URLSessionWebSocketTask.CloseCode,
    reason: Data?
  ) {
    onClose(webSocketTask)
  }

}
