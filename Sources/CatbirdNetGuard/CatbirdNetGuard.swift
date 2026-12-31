import Foundation
import PetrelNetGuard
#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif

// MARK: - Re-exported PetrelNetGuard Types

public typealias NetGuardIPv4Address = PetrelNetGuard.NetGuardIPv4Address
public typealias NetGuardIPv6Address = PetrelNetGuard.NetGuardIPv6Address
public typealias NetGuardIPv6Policy = PetrelNetGuard.NetGuardIPv6Policy
public typealias NetGuardResolvedAddress = PetrelNetGuard.NetGuardResolvedAddress
public typealias NetGuardAddressAllowlist = PetrelNetGuard.NetGuardAddressAllowlist
public typealias NetGuardLoopbackPolicy = PetrelNetGuard.NetGuardLoopbackPolicy
public typealias NetGuardFirstPartyExemption = PetrelNetGuard.NetGuardFirstPartyExemption
public typealias NetGuardSyncResolver = PetrelNetGuard.NetGuardSyncResolver
public typealias NetGuardAsyncResolver = PetrelNetGuard.NetGuardAsyncResolver
public typealias NetGuardError = PetrelNetGuard.NetGuardError
public typealias NetGuardDeadlineRace = PetrelNetGuard.NetGuardDeadlineRace
public typealias NetGuardDNSResolutionCache = PetrelNetGuard.NetGuardDNSResolutionCache
public typealias NetGuardOversizeBehavior = PetrelNetGuard.NetGuardOversizeBehavior
public typealias NetGuardRedirectPolicy = PetrelNetGuard.NetGuardRedirectPolicy
public typealias NetGuardHTTPRequestPolicy = PetrelNetGuard.NetGuardHTTPRequestPolicy
public typealias NetGuardHTTPResponse = PetrelNetGuard.NetGuardHTTPResponse
public typealias NetGuardHTTPFetchError = PetrelNetGuard.NetGuardHTTPFetchError

// MARK: - Per-Hop Peer Observation

/// One network transaction's connected peer, as `URLSessionTaskMetrics` reports it.
public struct NetGuardPeerObservation: Sendable, Equatable {
  public let isProxyConnection: Bool
  public let remoteAddress: String?
  public let requestURL: URL?

  public init(isProxyConnection: Bool, remoteAddress: String?, requestURL: URL? = nil) {
    self.isProxyConnection = isProxyConnection
    self.remoteAddress = remoteAddress
    self.requestURL = requestURL
  }

  var isPublicOrProxy: Bool {
    if isProxyConnection {
      return true
    }
    guard let address = remoteAddress, !address.isEmpty else {
      return false
    }
    return NetGuardAddressPolicy.isPublicAddressString(address)
  }

  @Sendable public static func observations(from metrics: URLSessionTaskMetrics) -> [NetGuardPeerObservation] {
    #if canImport(Darwin)
      metrics.transactionMetrics
        .filter { $0.resourceFetchType == .networkLoad }
        .map {
          NetGuardPeerObservation(
            isProxyConnection: $0.isProxyConnection,
            remoteAddress: $0.remoteAddress,
            requestURL: $0.request.url
          )
        }
    #else
      metrics.transactionMetrics
        .filter { $0.resourceFetchType == .networkLoad }
        .map {
          NetGuardPeerObservation(
            isProxyConnection: $0.isProxyConnection,
            remoteAddress: nil,
            requestURL: $0.request.url
          )
        }
    #endif
  }

  /// True when at least one connection was made and every one reached a public address.
  public static func allPublic(_ peers: [NetGuardPeerObservation]) -> Bool {
    guard !peers.isEmpty else {
      return false
    }
    return peers.allSatisfy(\.isPublicOrProxy)
  }
}

/// Extracts connected peer observations from `URLSessionTaskMetrics`.
public typealias NetGuardPeerObserver = @Sendable (URLSessionTaskMetrics) -> [NetGuardPeerObservation]

// MARK: - Client Transition Compatibility Shims

/// Thin compatibility shim forwarding `CatbirdNetGuard` address policy calls to
/// `PetrelNetGuard.NetGuardAddressPolicy` with `.allowEmbeddedIPv4Transitions` by default.
public enum NetGuardAddressPolicy {
  public static let blockedLocalHosts: Set<String> = PetrelNetGuard.NetGuardAddressPolicy.blockedLocalHosts
  public static let blockedLocalSuffixes: [String] = PetrelNetGuard.NetGuardAddressPolicy.blockedLocalSuffixes

  public static func parseAddress(_ address: String) -> [UInt8]? {
    PetrelNetGuard.NetGuardAddressPolicy.parseAddress(address)
  }

  public static func isPublicAddressString(
    _ address: String,
    ipv6Policy: NetGuardIPv6Policy = .allowEmbeddedIPv4Transitions
  ) -> Bool {
    PetrelNetGuard.NetGuardAddressPolicy.isPublicAddressString(address, ipv6Policy: ipv6Policy)
  }

  public static func isPublicAddress(
    _ address: NetGuardResolvedAddress,
    ipv6Policy: NetGuardIPv6Policy = .allowEmbeddedIPv4Transitions
  ) -> Bool {
    PetrelNetGuard.NetGuardAddressPolicy.isPublicAddress(address, ipv6Policy: ipv6Policy)
  }

  public static func isPublicAddress(
    _ bytes: [UInt8],
    ipv6Policy: NetGuardIPv6Policy = .allowEmbeddedIPv4Transitions
  ) -> Bool {
    PetrelNetGuard.NetGuardAddressPolicy.isPublicAddress(bytes, ipv6Policy: ipv6Policy)
  }

  public static func isPublicIPv4(_ hostOrder: UInt32) -> Bool {
    PetrelNetGuard.NetGuardAddressPolicy.isPublicIPv4(hostOrder)
  }

  public static func isPublicIPv4(_ bytes: [UInt8]) -> Bool {
    PetrelNetGuard.NetGuardAddressPolicy.isPublicIPv4(bytes)
  }

  public static func isPublicIPv6(
    _ bytes: [UInt8],
    policy: NetGuardIPv6Policy = .allowEmbeddedIPv4Transitions
  ) -> Bool {
    PetrelNetGuard.NetGuardAddressPolicy.isPublicIPv6(bytes, policy: policy)
  }

  public static func isBlockedHostName(
    _ rawHost: String,
    ipv6Policy: NetGuardIPv6Policy = .allowEmbeddedIPv4Transitions
  ) -> Bool {
    PetrelNetGuard.NetGuardAddressPolicy.isBlockedHostName(rawHost, ipv6Policy: ipv6Policy)
  }
}

/// Thin compatibility shim forwarding `CatbirdNetGuard` DNS resolution helpers to
/// `PetrelNetGuard.NetGuardDNSResolver`.
public enum NetGuardDNSResolver {
  @Sendable public static func systemResolveSync(_ host: String) throws -> [NetGuardResolvedAddress] {
    try PetrelNetGuard.NetGuardDNSResolver.systemResolveSync(host)
  }

  @Sendable public static func systemResolve(_ host: String) async throws -> [NetGuardResolvedAddress] {
    try await PetrelNetGuard.NetGuardDNSResolver.systemResolve(host)
  }

  public static func validateResolvedHostSync(
    _ host: String,
    ipv6Policy: NetGuardIPv6Policy = .allowEmbeddedIPv4Transitions,
    resolver: NetGuardSyncResolver = systemResolveSync
  ) throws {
    try PetrelNetGuard.NetGuardDNSResolver.validateResolvedHostSync(
      host,
      ipv6Policy: ipv6Policy,
      resolver: resolver
    )
  }

  public static func validateResolvedHost(
    _ host: String,
    ipv6Policy: NetGuardIPv6Policy = .allowEmbeddedIPv4Transitions,
    resolver: NetGuardAsyncResolver = systemResolve
  ) async throws {
    try await PetrelNetGuard.NetGuardDNSResolver.validateResolvedHost(
      host,
      ipv6Policy: ipv6Policy,
      resolver: resolver
    )
  }

  public static func boundedSeconds(_ timeout: TimeInterval) -> TimeInterval {
    PetrelNetGuard.NetGuardDNSResolver.boundedSeconds(timeout)
  }

  public static func remainingBudget(total: TimeInterval, elapsedNanoseconds: UInt64) -> TimeInterval {
    PetrelNetGuard.NetGuardDNSResolver.remainingBudget(total: total, elapsedNanoseconds: elapsedNanoseconds)
  }
}
