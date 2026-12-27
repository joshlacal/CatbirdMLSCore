import Foundation

extension MLSQrRendezvousClient {
  /// Validates that `channelURL` is a permitted relay endpoint with a strict `/rendezvous/<id>`
  /// path (no traversal, query string, fragment, or userinfo credentials). When
  /// `allowedRelayOrigins` is non-nil, `channelURL` must also be same-origin with at least one
  /// entry. When `expectedChannelID` is non-nil, `<id>` must match it exactly.
  ///
  /// - Returns: The validated channel identifier `<id>`.
  @discardableResult
  public static func validateChannelURL(
    _ channelURL: URL,
    allowedRelayOrigins: [URL]? = nil,
    expectedChannelID: String? = nil,
    allowLoopbackForTesting: Bool = false
  ) throws -> String {
    let components = try validateRelayBaseURL(
      channelURL,
      allowLoopbackForTesting: allowLoopbackForTesting
    )

    if let allowedRelayOrigins {
      guard allowedRelayOrigins.contains(where: { MLSOutboundHTTPValidator.isSameOrigin(channelURL, $0) }) else {
        throw RelayError.invalidRelayURL(channelURL.absoluteString)
      }
    }

    let encodedPath = components.percentEncodedPath
    let prefix = "/rendezvous/"
    guard encodedPath.hasPrefix(prefix) else {
      throw RelayError.invalidRelayURL(channelURL.absoluteString)
    }
    let channelID = String(encodedPath.dropFirst(prefix.count))
    guard isValidChannelID(channelID) else {
      throw RelayError.invalidRelayURL(channelURL.absoluteString)
    }
    if let expectedChannelID, channelID != expectedChannelID {
      throw RelayError.invalidRelayURL(channelURL.absoluteString)
    }
    return channelID
  }

  /// Instance convenience wrapping `Self.validateChannelURL(_:allowedRelayOrigins:expectedChannelID:allowLoopbackForTesting:)`
  /// using this client's configured `allowedRelayOrigins` (unless overridden) and `allowLoopbackForTesting`.
  @discardableResult
  public func validateChannelURL(
    _ channelURL: URL,
    allowedRelayOrigins: [URL]? = nil,
    expectedChannelID: String? = nil
  ) throws -> String {
    try Self.validateChannelURL(
      channelURL,
      allowedRelayOrigins: allowedRelayOrigins ?? self.allowedRelayOrigins,
      expectedChannelID: expectedChannelID,
      allowLoopbackForTesting: allowLoopbackForTesting
    )
  }

  func validateRelayURL(_ url: URL) throws {
    _ = try Self.validateRelayBaseURL(url, allowLoopbackForTesting: allowLoopbackForTesting)
  }

  @discardableResult
  static func validateRelayBaseURL(
    _ url: URL,
    allowLoopbackForTesting: Bool
  ) throws -> URLComponents {
    guard let components = URLComponents(url: url, resolvingAgainstBaseURL: false),
          components.user == nil,
          components.password == nil,
          components.percentEncodedUser == nil,
          components.percentEncodedPassword == nil,
          components.query == nil,
          components.percentEncodedQuery == nil,
          components.fragment == nil,
          components.percentEncodedFragment == nil,
          let scheme = components.scheme?.lowercased(),
          let host = components.host?.lowercased(),
          !host.isEmpty
    else {
      throw RelayError.invalidRelayURL(url.absoluteString)
    }
    let isLoopback = host == "127.0.0.1" || host == "::1" || host == "localhost"
    if allowLoopbackForTesting, scheme == "http", isLoopback {
      return components
    }
    do {
      try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(url, preparsedComponents: components)
    } catch {
      throw RelayError.invalidRelayURL(url.absoluteString)
    }
    return components
  }

  static func isValidChannelID(_ channelID: String) -> Bool {
    guard !channelID.isEmpty, channelID.utf8.count <= 128 else {
      return false
    }
    return channelID.utf8.allSatisfy { byte in
      (0x41 ... 0x5A).contains(byte)
        || (0x61 ... 0x7A).contains(byte)
        || (0x30 ... 0x39).contains(byte)
        || byte == 0x2D
        || byte == 0x5F
    }
  }

  static func rendezvousCollectionURL(from base: URL) -> URL {
    guard var components = URLComponents(url: base, resolvingAgainstBaseURL: false) else {
      return base.appendingPathComponent("rendezvous")
    }
    var path = components.path
    while path.hasSuffix("/") {
      path.removeLast()
    }
    if !path.hasSuffix("/rendezvous") {
      path += "/rendezvous"
    }
    components.path = path
    components.query = nil
    components.fragment = nil
    return components.url ?? base.appendingPathComponent("rendezvous")
  }

  static func resolveChannelURL(_ raw: String, relativeTo base: URL) -> URL? {
    let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
    guard !trimmed.isEmpty else { return nil }
    if trimmed.hasPrefix("/") {
      if trimmed.hasPrefix("//") {
        guard let scheme = base.scheme else { return nil }
        return URL(string: "\(scheme):\(trimmed)")
      }
      guard var baseComponents = URLComponents(url: base, resolvingAgainstBaseURL: false) else {
        return nil
      }
      baseComponents.path = ""
      baseComponents.query = nil
      baseComponents.fragment = nil
      guard let originString = baseComponents.string else {
        return nil
      }
      return URL(string: originString + trimmed)
    }
    return URL(string: trimmed)
  }
}
