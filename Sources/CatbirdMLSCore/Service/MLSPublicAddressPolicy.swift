import CatbirdNetGuard
import Foundation

/// DNS and connected-peer checks for outbound requests from `CatbirdMLSCore`.
///
/// Thin adapter over `CatbirdNetGuard`: preserves per-request uncached DNS resolution and
/// `MLSOutboundHTTPValidator.ValidationError` / `URLError` error contracts for MLS callers.
enum MLSPublicAddressPolicy {
  /// Returns every address (4 or 16 network-order bytes) a host name resolves to.
  typealias Resolver = @Sendable (String) throws -> [[UInt8]]

  /// One network transaction's connected peer, as `URLSessionTaskMetrics` reports it.
  typealias PeerObservation = NetGuardPeerObservation

  typealias PeerObserver = NetGuardPeerObserver

  // MARK: - Classification

  /// True for a public unicast address. IPv4 embedded in IPv4-mapped (`::ffff:0:0/96`),
  /// NAT64 (`64:ff9b::/96`) and 6to4 (`2002::/16`) addresses is judged as IPv4.
  static func isPublicAddress(_ bytes: [UInt8]) -> Bool {
    NetGuardAddressPolicy.isPublicAddress(bytes)
  }

  /// Judges an address literal such as `URLSessionTaskTransactionMetrics.remoteAddress`
  /// reports it (optionally with a `%zone` suffix). Anything unparseable is not public.
  static func isPublicAddressString(_ address: String) -> Bool {
    NetGuardAddressPolicy.isPublicAddressString(address)
  }

  static func parseAddress(_ address: String) -> [UInt8]? {
    NetGuardAddressPolicy.parseAddress(address)
  }

  // MARK: - Pre-connect DNS

  /// Resolves `host` without caching and throws unless every returned address is public.
  /// Literal addresses (including `inet_aton` octal/hex/shorthand IPv4 spellings) are judged
  /// before calling `resolver`. Resolution failure throws `URLError(.cannotFindHost)`.
  static func validateResolvedHost(_ host: String, resolver: Resolver = systemResolve) throws {
    do {
      try NetGuardDNSResolver.validateResolvedHostSync(host) { name in
        try resolver(name).map(resolvedAddress(from:))
      }
    } catch let error as NetGuardError {
      throw mapNetGuardError(error)
    }
  }

  /// Blocking `getaddrinfo` lookup. Callers run it off the main thread.
  @Sendable static func systemResolve(_ host: String) throws -> [[UInt8]] {
    do {
      return try NetGuardDNSResolver.systemResolveSync(host).map(\.bytes)
    } catch NetGuardError.unresolvableHost {
      throw URLError(.cannotFindHost)
    }
  }

  // MARK: - Connected peer

  @Sendable static func observations(from metrics: URLSessionTaskMetrics) -> [PeerObservation] {
    NetGuardPeerObservation.observations(from: metrics)
  }

  /// True when at least one connection was made and every one reached a public address.
  static func peersArePublic(_ peers: [PeerObservation]) -> Bool {
    NetGuardPeerObservation.allPublic(peers)
  }

  static func mapNetGuardError(_ error: NetGuardError) -> Error {
    switch error {
    case .missingHost:
      return MLSOutboundHTTPValidator.ValidationError.missingHost
    case let .blockedHost(host):
      return MLSOutboundHTTPValidator.ValidationError.disallowedHost(host)
    case .unresolvableHost:
      return URLError(.cannotFindHost)
    }
  }

  static func resolvedAddress(from bytes: [UInt8]) -> NetGuardResolvedAddress {
    switch bytes.count {
    case 4:
      return .v4(NetGuardIPv4Address(bytes: bytes))
    case 16:
      return .v6(NetGuardIPv6Address(bytes: bytes))
    default:
      return .v4(NetGuardIPv4Address(bytes: bytes))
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

  var netGuardGuards: NetGuardSessionGuards {
    let resolver = self.resolver
    return NetGuardSessionGuards(
      resolver: .sync { host in
        try resolver(host).map(MLSPublicAddressPolicy.resolvedAddress(from:))
      },
      peerObserver: peerObserver,
      metricsTimeout: metricsTimeout
    )
  }

  /// Throws unless the request's host resolves only to public addresses.
  func validateHost(of request: URLRequest) throws {
    guard let host = request.url?.host, !host.isEmpty else {
      throw MLSOutboundHTTPValidator.ValidationError.missingHost
    }
    try MLSPublicAddressPolicy.validateResolvedHost(host, resolver: resolver)
  }

  /// `validateHost(of:)` with the blocking lookup on a background queue, waiting at most
  /// `timeout` seconds. On timeout throws `timeoutError`.
  func validateHost(of request: URLRequest, within timeout: TimeInterval, timeoutError: Error) throws {
    try NetGuardDeadlineRace.runSync(timeout: timeout, timeoutError: timeoutError) {
      try self.validateHost(of: request)
    }
  }

  /// Async form of `validateHost(of:within:timeoutError:)`: never blocks a cooperative-pool
  /// thread, and throws `CancellationError` as soon as the calling task is cancelled.
  func validateHost(of request: URLRequest, within timeout: TimeInterval, timeoutError: Error) async throws {
    try await NetGuardDeadlineRace.runAsync(timeout: timeout, timeoutError: timeoutError) {
      try self.validateHost(of: request)
    }
  }

  /// `timeout` as a delay `DispatchTime` can hold: negative and NaN become 0, and anything
  /// longer than a day (including infinity) becomes a day.
  static func boundedSeconds(_ timeout: TimeInterval) -> TimeInterval {
    NetGuardDNSResolver.boundedSeconds(timeout)
  }
}
