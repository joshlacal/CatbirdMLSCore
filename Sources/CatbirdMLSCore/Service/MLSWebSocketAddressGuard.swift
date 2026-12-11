import Foundation
#if DEBUG && canImport(Network) && canImport(Security)
  @_spi(Fixtures) import Petrel
#endif

/// Address checks for the realtime WebSocket connections.
///
/// Before connecting, the host must resolve to public addresses (this type). After the upgrade,
/// `MLSWebSocketSessionDelegate` judges the connected peer from the task metrics URLSession
/// reports before `didOpenWithProtocol`, and refuses redirects. A DNS answer that changes between
/// the check and the connect is caught by the peer check; only the upgrade request itself has
/// already been sent by then.
///
/// The app-configured home delivery service is exempt (see `MLSAddressPolicyExemption`). Any
/// other host, such as one named in a subscription ticket or learned from a record, is checked.
enum MLSWebSocketAddressGuard {
  /// The longest the pre-connect lookup may take before the connect fails with `.timedOut`.
  static let resolutionTimeout: TimeInterval = 10

  /// False when a debug fixture is active: it routes every connection through its pinned
  /// loopback proxy, so there is no real resolution to judge.
  static var isActive: Bool {
    #if DEBUG && canImport(Network) && canImport(Security)
      return DebugFixtureTransport.current == nil
    #else
      return true
    #endif
  }

  /// Throws unless `url` is on an exempt host or its host resolves only to public addresses.
  /// Blocks the calling thread for at most `timeout` seconds.
  static func validate(
    _ url: URL,
    exemptHosts: Set<String>,
    guards: MLSNetworkGuards = .system,
    timeout: TimeInterval = resolutionTimeout
  ) throws {
    guard let request = try checkedRequest(url, exemptHosts: exemptHosts) else {
      return
    }
    try guards.validateHost(of: request, within: timeout, timeoutError: URLError(.timedOut))
  }

  /// Async form of `validate(_:exemptHosts:guards:timeout:)`: never blocks a cooperative-pool
  /// thread and throws `CancellationError` as soon as the calling task is cancelled.
  static func validate(
    _ url: URL,
    exemptHosts: Set<String>,
    guards: MLSNetworkGuards = .system,
    timeout: TimeInterval = resolutionTimeout
  ) async throws {
    guard let request = try checkedRequest(url, exemptHosts: exemptHosts) else {
      return
    }
    try await guards.validateHost(of: request, within: timeout, timeoutError: URLError(.timedOut))
  }

  /// The check for a subscription ticket's WebSocket URL. A ticket names its own host. Plaintext
  /// `ws` is accepted only for loopback in tests (`MLSRealtimeSubscriptionTicket.parse`); a
  /// `wss` host other than the configured home DS must resolve to public addresses.
  static func validateTicketURL(_ url: URL, exemptHosts: Set<String>) async throws {
    guard url.scheme?.lowercased() == "wss", isActive else {
      return
    }
    try await validate(url, exemptHosts: exemptHosts)
  }

  /// The request whose host must be resolved, or nil when `url` is on an exempt host.
  private static func checkedRequest(_ url: URL, exemptHosts: Set<String>) throws -> URLRequest? {
    guard let host = url.host, !host.isEmpty else {
      throw MLSOutboundHTTPValidator.ValidationError.missingHost
    }
    if MLSAddressPolicyExemption.covers(url, hosts: exemptHosts) {
      return nil
    }
    return URLRequest(url: url)
  }
}

/// The delegate for a realtime WebSocket session.
///
/// It refuses every HTTP redirect, so a 3xx answer to the upgrade cannot move the socket to a
/// host that was never checked. It also judges the connected peer: URLSession reports the
/// upgrade's task metrics, with the remote address, before `didOpenWithProtocol`. A socket on a
/// non-exempt `wss` host that reached a private or reserved address is cancelled, and so is one
/// that opens before its peer was judged (fail closed). Subclasses that override
/// `didOpenWithProtocol` call `admitOpen(_:)` first.
class MLSWebSocketSessionDelegate: NSObject, URLSessionWebSocketDelegate, @unchecked Sendable {
  private let exemptHosts: Set<String>
  private let peerObserver: MLSPublicAddressPolicy.PeerObserver
  private let lock = NSLock()
  /// Checked sockets whose peer was found public, waiting for `didOpenWithProtocol`.
  private var verifiedTasks: Set<Int> = []
  /// Checked sockets admitted at open; only their frames may be used.
  private var admittedTasks: Set<Int> = []

  init(
    exemptHosts: Set<String>,
    peerObserver: @escaping MLSPublicAddressPolicy.PeerObserver = MLSPublicAddressPolicy.observations(from:)
  ) {
    self.exemptHosts = exemptHosts
    self.peerObserver = peerObserver
  }

  func urlSession(
    _: URLSession,
    task _: URLSessionTask,
    willPerformHTTPRedirection _: HTTPURLResponse,
    newRequest _: URLRequest,
    completionHandler: @escaping (URLRequest?) -> Void
  ) {
    completionHandler(nil)
  }

  func urlSession(_: URLSession, task: URLSessionTask, didFinishCollecting metrics: URLSessionTaskMetrics) {
    guard let socket = task as? URLSessionWebSocketTask else {
      return
    }
    recordPeers(peerObserver(metrics), for: socket)
  }

  func urlSession(_: URLSession, webSocketTask: URLSessionWebSocketTask, didOpenWithProtocol _: String?) {
    _ = admitOpen(webSocketTask)
  }

  /// Records the judged peers for `socket`, cancelling it when any of them is not public.
  func recordPeers(_ peers: [MLSPublicAddressPolicy.PeerObservation], for socket: URLSessionWebSocketTask) {
    guard checksPeer(socket) else {
      return
    }
    guard MLSPublicAddressPolicy.peersArePublic(peers) else {
      socket.cancel(with: .policyViolation, reason: nil)
      return
    }
    lock.withLock { _ = verifiedTasks.insert(socket.taskIdentifier) }
  }

  /// Whether `socket` may be used now that it is open. False, and the socket is cancelled, when
  /// its peer must be judged and was not found public.
  func admitOpen(_ socket: URLSessionWebSocketTask) -> Bool {
    guard checksPeer(socket) else {
      return true
    }
    let verified = lock.withLock {
      guard verifiedTasks.remove(socket.taskIdentifier) != nil else {
        return false
      }
      admittedTasks.insert(socket.taskIdentifier)
      return true
    }
    if !verified {
      socket.cancel(with: .policyViolation, reason: nil)
    }
    return verified
  }

  /// Whether frames from `socket` may be used: true for an unchecked socket, otherwise only
  /// after `admitOpen(_:)` admitted it.
  func isAdmitted(_ socket: URLSessionWebSocketTask) -> Bool {
    guard checksPeer(socket) else {
      return true
    }
    return lock.withLock { admittedTasks.contains(socket.taskIdentifier) }
  }

  /// Throws unless `session`'s delegate admitted `socket`. Readers call it before using a frame,
  /// so a frame queued before a refusal took effect is never used. Fails closed for a session
  /// with any other delegate.
  static func requireAdmitted(_ socket: URLSessionWebSocketTask, in session: URLSession) throws {
    guard let delegate = session.delegate as? MLSWebSocketSessionDelegate, delegate.isAdmitted(socket) else {
      throw MLSOutboundHTTPValidator.ValidationError.disallowedHost(socket.originalRequest?.url?.host ?? "")
    }
  }

  func urlSession(_: URLSession, task: URLSessionTask, didCompleteWithError _: Error?) {
    lock.withLock {
      verifiedTasks.remove(task.taskIdentifier)
      admittedTasks.remove(task.taskIdentifier)
    }
  }

  /// URLSession reports a `wss` task's URL as `https`; plaintext `ws` is loopback-only in tests.
  private func checksPeer(_ socket: URLSessionWebSocketTask) -> Bool {
    guard MLSWebSocketAddressGuard.isActive,
          let url = socket.originalRequest?.url,
          let scheme = url.scheme?.lowercased(),
          scheme == "wss" || scheme == "https"
    else {
      return false
    }
    return !MLSAddressPolicyExemption.covers(url, hosts: exemptHosts)
  }
}
