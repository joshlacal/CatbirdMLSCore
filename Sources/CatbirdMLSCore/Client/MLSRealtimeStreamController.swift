import CatbirdMLS
import Foundation
import OSLog

/// Parsed one-use subscription ticket produced by `CatbirdMlsClient.prepareSubscriptionTicket()`.
public struct MLSRealtimeSubscriptionTicket: Equatable, Sendable {
  public let wsURL: URL
  public let cursor: String?
  public let expiresAt: String?

  public init(wsURL: URL, cursor: String?, expiresAt: String?) {
    self.wsURL = wsURL
    self.cursor = cursor
    self.expiresAt = expiresAt
  }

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

/// Manages a single authenticated `blue.catbird.chat.subscribeEvents` WebSocket connection for one
/// `MLSClientCoordinator`.
///
/// Tickets are minted lazily via `prepareSubscriptionTicket()` (which reuses the Rust client's live
/// inventory session without minting extra `inventory_sessions` rows), and incoming binary DAG-CBOR or
/// JSON frames are forwarded off-main into `applyRealtimeEventFrame(frameBytes:)`.
@MainActor
public final class MLSRealtimeStreamController {
  private static let backoffSeconds: [Int] = [1, 2, 4, 8, 15, 30]
  private static let rateLimitedBackoffSeconds: Int = 30
  private static let pingInterval: Duration = .seconds(25)

  private let logger = Logger(subsystem: "blue.catbird", category: "MLSRealtimeStream")
  private let prepareTicket: @Sendable () async throws -> String
  private let applyFrame: @Sendable (Data) async throws -> UInt32
  private let isHandleClosed: @MainActor () -> Bool
  private let onAppliedEvents: @MainActor (UInt32) -> Void
  private let onConnectionStateChanged: @MainActor (Bool) -> Void
  private let allowLoopbackPlaintext: Bool

  private var streamTask: Task<Void, Never>?
  private var activeWebSocketTask: URLSessionWebSocketTask?
  private var activeSession: URLSession?
  private var isConnected = false

  public init(
    allowLoopbackPlaintext: Bool = false,
    prepareTicket: @escaping @Sendable () async throws -> String,
    applyFrame: @escaping @Sendable (Data) async throws -> UInt32,
    isHandleClosed: @escaping @MainActor () -> Bool,
    onAppliedEvents: @escaping @MainActor (UInt32) -> Void,
    onConnectionStateChanged: @escaping @MainActor (Bool) -> Void
  ) {
    self.allowLoopbackPlaintext = allowLoopbackPlaintext
    self.prepareTicket = prepareTicket
    self.applyFrame = applyFrame
    self.isHandleClosed = isHandleClosed
    self.onAppliedEvents = onAppliedEvents
    self.onConnectionStateChanged = onConnectionStateChanged
  }

  /// Capped exponential reconnect delay. Rate-limited failures back off immediately to 30 seconds.
  public static func reconnectDelay(consecutiveFailures: Int, isRateLimited: Bool) -> Duration {
    if isRateLimited {
      return .seconds(rateLimitedBackoffSeconds)
    }
    let idx = min(max(consecutiveFailures - 1, 0), backoffSeconds.count - 1)
    return .seconds(backoffSeconds[idx])
  }

  public static func isRateLimitedError(_ error: Error) -> Bool {
    String(describing: error).localizedCaseInsensitiveContains("RateLimited")
  }

  public static func isContextClosedError(_ error: Error) -> Bool {
    if case CatbirdMLS.MlsError.ContextClosed = error {
      return true
    }
    if case CatbirdMLS.MlsError.ContextNotInitialized = error {
      return true
    }
    return false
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
    var consecutiveFailures = 0
    defer {
      closeActiveSocket(code: .goingAway)
      setConnected(false)
      streamTask = nil
    }

    while !Task.isCancelled, !isHandleClosed() {
      var pingTask: Task<Void, Never>?
      do {
        let ticketJSON = try await prepareTicket()
        guard !Task.isCancelled, !isHandleClosed() else { break }

        let ticket = try MLSRealtimeSubscriptionTicket.parse(
          fromJSON: ticketJSON,
          allowLoopbackPlaintext: allowLoopbackPlaintext
        )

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
            let pingFailed = await withCheckedContinuation { continuation in
              wsTask.sendPing { error in
                continuation.resume(returning: error != nil)
              }
            }
            if pingFailed {
              wsTask.cancel(with: .abnormalClosure, reason: nil)
              break
            }
          }
        }

        while !Task.isCancelled, !isHandleClosed() {
          let message = try await wsTask.receive()
          consecutiveFailures = 0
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

          let applied = try await applyFrame(frameBytes)
          if applied > 0 {
            onAppliedEvents(applied)
          }
        }

        pingTask?.cancel()
        closeActiveSocket(code: .normalClosure)
        setConnected(false)
      } catch is CancellationError {
        pingTask?.cancel()
        closeActiveSocket(code: .goingAway)
        setConnected(false)
        break
      } catch {
        pingTask?.cancel()
        closeActiveSocket(code: .abnormalClosure)
        setConnected(false)

        if Task.isCancelled || isHandleClosed() || Self.isContextClosedError(error) {
          break
        }

        consecutiveFailures += 1
        let rateLimited = Self.isRateLimitedError(error)
        let delay = Self.reconnectDelay(
          consecutiveFailures: consecutiveFailures,
          isRateLimited: rateLimited
        )
        logger.debug(
          "MLS realtime stream disconnected (attempt=\(consecutiveFailures, privacy: .public), rateLimited=\(rateLimited, privacy: .public)): \(error.localizedDescription, privacy: .public)"
        )
        try? await Task.sleep(for: delay)
      }
    }
  }
}

private final class WeakWebSocketDelegate: NSObject, URLSessionWebSocketDelegate, @unchecked Sendable {
  private let onOpen: @Sendable (URLSessionWebSocketTask) -> Void
  private let onClose: @Sendable (URLSessionWebSocketTask) -> Void

  init(
    onOpen: @escaping @Sendable (URLSessionWebSocketTask) -> Void,
    onClose: @escaping @Sendable (URLSessionWebSocketTask) -> Void
  ) {
    self.onOpen = onOpen
    self.onClose = onClose
  }

  func urlSession(
    _ session: URLSession,
    webSocketTask: URLSessionWebSocketTask,
    didOpenWithProtocol protocol: String?
  ) {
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
