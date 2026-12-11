import Darwin
import Foundation

/// DNS and connected-peer checks for outbound requests from `CatbirdMLSCore`.
///
/// `MLSOutboundHTTPValidator` judges an endpoint by its text; this type judges what the name
/// actually resolves to before connecting, and which address the connection reached after.
/// The range table matches Catbird's `WebFetchURLPolicy`: the package cannot depend on the
/// app, so `MLSPublicAddressPolicyTests` and Catbird's `HardenedURLFetcherTests` carry
/// identical address vectors. Change both together.
enum MLSPublicAddressPolicy {
  /// Returns every address (4 or 16 network-order bytes) a host name resolves to.
  typealias Resolver = @Sendable (String) throws -> [[UInt8]]

  /// One network transaction's connected peer, as `URLSessionTaskMetrics` reports it.
  struct PeerObservation: Sendable, Equatable {
    let isProxyConnection: Bool
    let remoteAddress: String?
  }

  typealias PeerObserver = @Sendable (URLSessionTaskMetrics) -> [PeerObservation]

  // MARK: - Classification

  /// True for a public unicast address. IPv4 embedded in IPv4-mapped (`::ffff:0:0/96`),
  /// NAT64 (`64:ff9b::/96`) and 6to4 (`2002::/16`) addresses is judged as IPv4, because
  /// IPv6-only networks report connections to IPv4 hosts in those forms.
  static func isPublicAddress(_ bytes: [UInt8]) -> Bool {
    switch bytes.count {
    case 4:
      return isPublicIPv4(bytes)
    case 16:
      if bytes[0 ..< 10].allSatisfy({ $0 == 0 }), bytes[10] == 0xFF, bytes[11] == 0xFF {
        return isPublicIPv4(Array(bytes[12 ..< 16]))
      }
      let isNAT64 = bytes[0 ..< 4].elementsEqual([0x00, 0x64, 0xFF, 0x9B]) && bytes[4 ..< 12].allSatisfy { $0 == 0 }
      if isNAT64 {
        return isPublicIPv4(Array(bytes[12 ..< 16]))
      }
      if bytes[0] == 0x20, bytes[1] == 0x02 {
        return isPublicIPv4(Array(bytes[2 ..< 6]))
      }
      return MLSOutboundHTTPValidator.isPublicUnicastIPv6(bytes)
    default:
      return false
    }
  }

  /// Judges an address literal such as `URLSessionTaskTransactionMetrics.remoteAddress`
  /// reports it (optionally with a `%zone` suffix). Anything unparseable is not public.
  static func isPublicAddressString(_ address: String) -> Bool {
    guard let bytes = parseAddress(address) else { return false }
    return isPublicAddress(bytes)
  }

  static func parseAddress(_ address: String) -> [UInt8]? {
    var literal = address.split(separator: "%", maxSplits: 1).first.map(String.init) ?? address
    if literal.hasPrefix("["), literal.hasSuffix("]") {
      literal = String(literal.dropFirst().dropLast())
    }
    var addr6 = in6_addr()
    if literal.withCString({ inet_pton(AF_INET6, $0, &addr6) }) == 1 {
      return withUnsafeBytes(of: addr6) { Array($0) }
    }
    var addr4 = in_addr()
    if literal.withCString({ inet_pton(AF_INET, $0, &addr4) }) == 1 {
      return withUnsafeBytes(of: addr4) { Array($0) }
    }
    return nil
  }

  private static func isPublicIPv4(_ bytes: [UInt8]) -> Bool {
    guard bytes.count == 4 else { return false }
    let hostOrder = UInt32(bytes[0]) << 24 | UInt32(bytes[1]) << 16 | UInt32(bytes[2]) << 8 | UInt32(bytes[3])
    return MLSOutboundHTTPValidator.isPublicUnicastIPv4(hostOrder)
  }

  // MARK: - Pre-connect DNS

  /// Resolves `host` and throws unless every returned address is public. A literal address
  /// is judged directly. Resolution failure throws `URLError(.cannotFindHost)` so callers
  /// keep treating it as an ordinary network failure.
  static func validateResolvedHost(_ host: String, resolver: Resolver = systemResolve) throws {
    var name = host
    if name.hasPrefix("["), name.hasSuffix("]") {
      name = String(name.dropFirst().dropLast())
    }
    if let literal = parseAddress(name) {
      guard isPublicAddress(literal) else { throw MLSOutboundHTTPValidator.ValidationError.disallowedHost(host) }
      return
    }
    let addresses = try resolver(name)
    guard !addresses.isEmpty else { throw URLError(.cannotFindHost) }
    guard addresses.allSatisfy(isPublicAddress) else {
      throw MLSOutboundHTTPValidator.ValidationError.disallowedHost(host)
    }
  }

  /// Blocking `getaddrinfo` lookup. Callers run it off the main thread.
  @Sendable static func systemResolve(_ host: String) throws -> [[UInt8]] {
    var hints = addrinfo()
    hints.ai_family = AF_UNSPEC
    hints.ai_socktype = SOCK_STREAM
    var result: UnsafeMutablePointer<addrinfo>?
    guard getaddrinfo(host, nil, &hints, &result) == 0, let first = result else {
      throw URLError(.cannotFindHost)
    }
    defer { freeaddrinfo(first) }
    var addresses: [[UInt8]] = []
    var cursor: UnsafeMutablePointer<addrinfo>? = first
    while let entry = cursor {
      if let sockaddr = entry.pointee.ai_addr {
        switch Int32(sockaddr.pointee.sa_family) {
        case AF_INET:
          addresses.append(sockaddr.withMemoryRebound(to: sockaddr_in.self, capacity: 1) {
            withUnsafeBytes(of: $0.pointee.sin_addr) { Array($0) }
          })
        case AF_INET6:
          addresses.append(sockaddr.withMemoryRebound(to: sockaddr_in6.self, capacity: 1) {
            withUnsafeBytes(of: $0.pointee.sin6_addr) { Array($0) }
          })
        default:
          break
        }
      }
      cursor = entry.pointee.ai_next
    }
    return addresses
  }

  // MARK: - Connected peer

  @Sendable static func observations(from metrics: URLSessionTaskMetrics) -> [PeerObservation] {
    metrics.transactionMetrics
      .filter { $0.resourceFetchType == .networkLoad }
      .map { PeerObservation(isProxyConnection: $0.isProxyConnection, remoteAddress: $0.remoteAddress) }
  }

  /// True when at least one connection was made and every one reached a public address. A
  /// configured proxy resolves names itself, so its own address is not judged; the
  /// pre-connect DNS check already judged the origin name.
  static func peersArePublic(_ peers: [PeerObservation]) -> Bool {
    guard !peers.isEmpty else { return false }
    return peers.allSatisfy { peer in
      if peer.isProxyConnection {
        return true
      }
      guard let address = peer.remoteAddress else { return false }
      return isPublicAddressString(address)
    }
  }
}

/// Pre-connect DNS and connected-peer verification for an `MLSBoundedURLSession`.
struct MLSNetworkGuards: Sendable {
  var resolver: MLSPublicAddressPolicy.Resolver = MLSPublicAddressPolicy.systemResolve
  var peerObserver: MLSPublicAddressPolicy.PeerObserver = MLSPublicAddressPolicy.observations(from:)
  /// How long to wait for task metrics after completion before treating the peer as unknown.
  var metricsTimeout: TimeInterval = 2

  static let system = MLSNetworkGuards()

  /// Throws unless the request's host resolves only to public addresses.
  func validateHost(of request: URLRequest) throws {
    guard let host = request.url?.host, !host.isEmpty else {
      throw MLSOutboundHTTPValidator.ValidationError.missingHost
    }
    try MLSPublicAddressPolicy.validateResolvedHost(host, resolver: resolver)
  }

  /// `validateHost(of:)` with the blocking lookup on a background queue, waiting at most
  /// `timeout` seconds. On timeout throws `timeoutError`; the abandoned lookup finishes on its
  /// own and its answer is discarded.
  func validateHost(of request: URLRequest, within timeout: TimeInterval, timeoutError: Error) throws {
    let outcome = ResolutionOutcome()
    DispatchQueue.global(qos: .userInitiated).async {
      outcome.finish(Result { try self.validateHost(of: request) })
    }
    guard let result = outcome.wait(timeout: timeout) else { throw timeoutError }
    try result.get()
  }

  /// Async form of `validateHost(of:within:timeoutError:)`: never blocks a cooperative-pool
  /// thread, and throws `CancellationError` as soon as the calling task is cancelled.
  func validateHost(of request: URLRequest, within timeout: TimeInterval, timeoutError: Error) async throws {
    let outcome = ResolutionOutcome()
    try await withTaskCancellationHandler {
      try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
        outcome.onFinish { continuation.resume(with: $0) }
        DispatchQueue.global(qos: .userInitiated).async {
          outcome.finish(Result { try self.validateHost(of: request) })
        }
        DispatchQueue.global(qos: .userInitiated).asyncAfter(deadline: .now() + Self.boundedSeconds(timeout)) {
          outcome.finish(.failure(timeoutError))
        }
      }
    } onCancel: {
      outcome.finish(.failure(CancellationError()))
    }
  }

  /// `timeout` as a delay `DispatchTime` can hold: negative and NaN become 0, and anything
  /// longer than a day (including infinity) becomes a day.
  static func boundedSeconds(_ timeout: TimeInterval) -> TimeInterval {
    guard timeout.isFinite else {
      return timeout > 0 ? 86400 : 0
    }
    return min(max(0, timeout), 86400)
  }
}

/// First result wins: the lookup, the deadline, or cancellation.
private final class ResolutionOutcome: @unchecked Sendable {
  private let lock = NSLock()
  private let semaphore = DispatchSemaphore(value: 0)
  private var result: Result<Void, Error>?
  private var handler: (@Sendable (Result<Void, Error>) -> Void)?

  func finish(_ outcome: Result<Void, Error>) {
    lock.lock()
    guard result == nil else {
      lock.unlock()
      return
    }
    result = outcome
    let handler = self.handler
    self.handler = nil
    lock.unlock()
    semaphore.signal()
    handler?(outcome)
  }

  /// Runs `handler` once with the result, immediately if it is already known.
  func onFinish(_ handler: @escaping @Sendable (Result<Void, Error>) -> Void) {
    lock.lock()
    if let result {
      lock.unlock()
      handler(result)
      return
    }
    self.handler = handler
    lock.unlock()
  }

  /// nil when `timeout` elapses first; the outcome is then fixed so a late answer is dropped.
  func wait(timeout: TimeInterval) -> Result<Void, Error>? {
    let nanos = Int(MLSNetworkGuards.boundedSeconds(timeout) * 1_000_000_000)
    _ = semaphore.wait(timeout: .now() + .nanoseconds(nanos))
    lock.lock()
    defer { lock.unlock() }
    if let result {
      return result
    }
    result = .failure(CancellationError())
    return nil
  }
}
