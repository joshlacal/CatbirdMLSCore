import Darwin
import Foundation

/// Parsed IPv4 address in network byte order (4 bytes).
public struct NetGuardIPv4Address: Equatable, Hashable, Sendable {
  public let bytes: [UInt8]

  /// Accepts every form `inet_aton` accepts (including shorthand, octal, and hex)
  /// because the system resolver interprets those forms as addresses too.
  public init?(_ string: String) {
    guard !string.isEmpty,
          string.allSatisfy({ $0.isHexDigit || $0 == "." || $0 == "x" || $0 == "X" })
    else {
      return nil
    }
    var address = in_addr()
    guard inet_aton(string, &address) != 0 else {
      return nil
    }
    let value = UInt32(bigEndian: address.s_addr)
    bytes = [UInt8(value >> 24), UInt8((value >> 16) & 0xFF), UInt8((value >> 8) & 0xFF), UInt8(value & 0xFF)]
  }

  public init(bytes: [UInt8]) {
    self.bytes = bytes
  }
}

/// Parsed IPv6 address in network byte order (16 bytes).
public struct NetGuardIPv6Address: Equatable, Hashable, Sendable {
  public let bytes: [UInt8]

  public init?(_ string: String) {
    guard string.contains(":") else {
      return nil
    }
    var address = in6_addr()
    guard string.withCString({ inet_pton(AF_INET6, $0, &address) }) == 1 else {
      return nil
    }
    bytes = withUnsafeBytes(of: address) { Array($0) }
  }

  public init(bytes: [UInt8]) {
    self.bytes = bytes
  }
}

/// A resolved IPv4 or IPv6 address returned by DNS or parsed from a literal.
public enum NetGuardResolvedAddress: Equatable, Hashable, Sendable {
  // swiftlint:disable:next identifier_name
  case v4(NetGuardIPv4Address)
  // swiftlint:disable:next identifier_name
  case v6(NetGuardIPv6Address)

  public var bytes: [UInt8] {
    switch self {
    case let .v4(address):
      address.bytes
    case let .v6(address):
      address.bytes
    }
  }

  public var isPublic: Bool {
    NetGuardAddressPolicy.isPublicAddress(self)
  }
}

/// Canonical SSRF public-address classifier and local hostname blocklist shared across
/// Catbird and CatbirdMLSCore.
public enum NetGuardAddressPolicy {
  public static let blockedLocalHosts: Set<String> = ["localhost", "local", "internal", "intranet", "lan", "home", "corp", "localdomain", "home.arpa"]
  public static let blockedLocalSuffixes: [String] = [".localhost", ".local", ".internal", ".intranet", ".lan", ".home", ".corp", ".home.arpa", ".localdomain"]

  /// Parses an IPv4 or IPv6 address literal (optionally bracketed or with a `%zone` suffix).
  /// IPv4 literals are parsed with `inet_aton` so octal, hexadecimal, and shorthand forms are
  /// recognized before DNS lookup.
  public static func parseAddress(_ address: String) -> [UInt8]? {
    var literal = address.split(separator: "%", maxSplits: 1).first.map(String.init) ?? address
    if literal.hasPrefix("["), literal.hasSuffix("]") {
      literal = String(literal.dropFirst().dropLast())
    }
    if let ipv6 = NetGuardIPv6Address(literal) {
      return ipv6.bytes
    }
    if let ipv4 = NetGuardIPv4Address(literal) {
      return ipv4.bytes
    }
    return nil
  }

  /// True when `address` parses as a public unicast IPv4 or IPv6 address literal.
  /// Anything unparseable is treated as non-public.
  public static func isPublicAddressString(_ address: String) -> Bool {
    guard let bytes = parseAddress(address) else {
      return false
    }
    return isPublicAddress(bytes)
  }

  /// True for a public unicast resolved address.
  public static func isPublicAddress(_ address: NetGuardResolvedAddress) -> Bool {
    switch address {
    case let .v4(ipv4):
      isPublicIPv4(ipv4.bytes)
    case let .v6(ipv6):
      isPublicIPv6(ipv6.bytes)
    }
  }

  /// True for a public unicast 4-byte IPv4 or 16-byte IPv6 address.
  public static func isPublicAddress(_ bytes: [UInt8]) -> Bool {
    switch bytes.count {
    case 4:
      isPublicIPv4(bytes)
    case 16:
      isPublicIPv6(bytes)
    default:
      false
    }
  }

  /// True for a public unicast IPv4 address in host byte order.
  public static func isPublicIPv4(_ hostOrder: UInt32) -> Bool {
    let bytes: [UInt8] = [UInt8((hostOrder >> 24) & 0xFF), UInt8((hostOrder >> 16) & 0xFF), UInt8((hostOrder >> 8) & 0xFF), UInt8(hostOrder & 0xFF)]
    return isPublicIPv4(bytes)
  }

  /// True for a public unicast IPv4 address (4 network-order bytes).
  public static func isPublicIPv4(_ bytes: [UInt8]) -> Bool {
    guard bytes.count == 4 else {
      return false
    }
    if isPrivateOrLoopbackIPv4(bytes) || isReservedOrDocumentationIPv4(bytes) {
      return false
    }
    return true
  }

  /// True for a public unicast IPv6 address (16 network-order bytes).
  /// Embedded IPv4 in IPv4-mapped (`::ffff:0:0/96`), NAT64 (`64:ff9b::/96`), and 6to4 (`2002::/16`)
  /// is classified using the IPv4 rules; IPv4-compatible (`::/96`) and SIIT (`::ffff:0:0:0/96`)
  /// prefixes are always blocked.
  public static func isPublicIPv6(_ bytes: [UInt8]) -> Bool {
    guard bytes.count == 16 else {
      return false
    }
    if let embedded = embeddedIPv4(in: bytes) {
      return isPublicIPv4(embedded)
    }
    if isBlockedSpecialIPv6(bytes) || isBlockedScopedIPv6(bytes) {
      return false
    }
    return true
  }

  /// True when `rawHost` names the device, a local/single-label host, or a non-public literal.
  public static func isBlockedHostName(_ rawHost: String) -> Bool {
    var host = rawHost.lowercased()
    if host.hasPrefix("["), host.hasSuffix("]") {
      host = String(host.dropFirst().dropLast())
    }
    while host.hasSuffix(".") {
      host.removeLast()
    }
    guard !host.isEmpty else {
      return true
    }

    if let ipv6 = NetGuardIPv6Address(host) {
      return !isPublicIPv6(ipv6.bytes)
    }
    if let ipv4 = NetGuardIPv4Address(host) {
      return !isPublicIPv4(ipv4.bytes)
    }
    if host.contains(":") || host.contains("%") {
      return true
    }

    // Single-label names resolve through local search domains, and an all-numeric
    // label is a decimal IPv4 address in disguise.
    guard host.contains(".") else {
      return true
    }
    return blockedLocalHosts.contains(host) || blockedLocalSuffixes.contains(where: { host.hasSuffix($0) })
  }

  // MARK: - IPv4 Helpers

  private static func isPrivateOrLoopbackIPv4(_ bytes: [UInt8]) -> Bool {
    let first = bytes[0]
    let second = bytes[1]
    if first == 0 || first == 10 || first == 127 || first >= 224 {
      return true
    }
    if first == 100, (64 ... 127).contains(second) {
      return true
    }
    if first == 169, second == 254 {
      return true
    }
    if first == 172, (16 ... 31).contains(second) {
      return true
    }
    return first == 192 && second == 168
  }

  private static func isReservedOrDocumentationIPv4(_ bytes: [UInt8]) -> Bool {
    let first = bytes[0]
    let second = bytes[1]
    let third = bytes[2]
    if first == 192, second == 0, third == 0 || third == 2 {
      return true
    }
    if first == 198, second == 18 || second == 19 {
      return true
    }
    if first == 198, second == 51, third == 100 {
      return true
    }
    return first == 203 && second == 0 && third == 113
  }

  // MARK: - IPv6 Helpers

  private static func embeddedIPv4(in bytes: [UInt8]) -> [UInt8]? {
    // IPv4-mapped (::ffff:0:0/96)
    if bytes[0 ..< 10].allSatisfy({ $0 == 0 }), bytes[10] == 0xFF, bytes[11] == 0xFF {
      return Array(bytes[12 ..< 16])
    }
    // NAT64 well-known prefix (64:ff9b::/96)
    if bytes[0] == 0x00, bytes[1] == 0x64, bytes[2] == 0xFF, bytes[3] == 0x9B, bytes[4 ..< 12].allSatisfy({ $0 == 0 }) {
      return Array(bytes[12 ..< 16])
    }
    // 6to4 (2002::/16) embeds IPv4 in bytes 2..<6
    if bytes[0] == 0x20, bytes[1] == 0x02 {
      return Array(bytes[2 ..< 6])
    }
    return nil
  }

  private static func isBlockedSpecialIPv6(_ bytes: [UInt8]) -> Bool {
    // Unspecified (::), loopback (::1), and IPv4-compatible (::/96)
    if bytes[0 ..< 12].allSatisfy({ $0 == 0 }) {
      return true
    }
    // SIIT IPv4-translated (::ffff:0:0:0/96)
    if bytes[0 ..< 8].allSatisfy({ $0 == 0 }), bytes[8] == 0xFF, bytes[9] == 0xFF, bytes[10] == 0, bytes[11] == 0 {
      return true
    }
    // Documentation (2001:db8::/32)
    return bytes[0] == 0x20 && bytes[1] == 0x01 && bytes[2] == 0x0D && bytes[3] == 0xB8
  }

  private static func isBlockedScopedIPv6(_ bytes: [UInt8]) -> Bool {
    // Unique local (fc00::/7)
    if (bytes[0] & 0xFE) == 0xFC {
      return true
    }
    // Link-local (fe80::/10) and deprecated site-local (fec0::/10)
    if bytes[0] == 0xFE, (bytes[1] & 0xC0) == 0x80 || (bytes[1] & 0xC0) == 0xC0 {
      return true
    }
    // Multicast (ff00::/8)
    return bytes[0] == 0xFF
  }
}

/// First-party host exemptions for app-configured `https`/`wss` DNS backends.
/// Never covers cleartext origins, IP literals, or `localhost`.
public enum NetGuardFirstPartyExemption {
  public static func hosts(forFirstPartyOrigin origin: URL?) -> Set<String> {
    guard let origin,
          origin.scheme?.lowercased() == "https",
          let host = origin.host?.lowercased(),
          isDNSName(host)
    else {
      return []
    }
    return [host]
  }

  public static func covers(_ url: URL?, hosts: Set<String>) -> Bool {
    guard let url,
          let scheme = url.scheme?.lowercased(),
          scheme == "https" || scheme == "wss"
    else {
      return false
    }
    return covers(host: url.host, hosts: hosts)
  }

  public static func covers(host: String?, hosts: Set<String>) -> Bool {
    guard !hosts.isEmpty,
          let host = host?.lowercased(),
          isDNSName(host)
    else {
      return false
    }
    return hosts.contains(host)
  }

  private static func isDNSName(_ host: String) -> Bool {
    guard !host.isEmpty,
          host != "localhost",
          !host.contains(":"),
          let lastLabel = host.split(separator: ".", omittingEmptySubsequences: false).last,
          let first = lastLabel.unicodeScalars.first
    else {
      return false
    }
    return ("a" ... "z").contains(first)
  }
}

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
    metrics.transactionMetrics
      .filter { $0.resourceFetchType == .networkLoad }
      .map {
        NetGuardPeerObservation(
          isProxyConnection: $0.isProxyConnection,
          remoteAddress: $0.remoteAddress,
          requestURL: $0.request.url
        )
      }
  }

  /// True when at least one connection was made and every one reached a public address.
  /// A configured proxy resolves names itself, so its own address is not judged; the
  /// pre-connect DNS check already judged the origin name.
  public static func allPublic(_ peers: [NetGuardPeerObservation]) -> Bool {
    guard !peers.isEmpty else {
      return false
    }
    return peers.allSatisfy(\.isPublicOrProxy)
  }
}

/// Extracts connected peer observations from `URLSessionTaskMetrics`.
public typealias NetGuardPeerObserver = @Sendable (URLSessionTaskMetrics) -> [NetGuardPeerObservation]
