import Foundation

/// Untrusted stateless HTTP rendezvous relay client implementing Section 3 of
/// `docs/specs/partridge-stateless-qr-rendezvous.md`:
/// - `POST /rendezvous` (`seq = 1`, ≤ 16 KiB opaque bytes, 180 s TTL)
/// - `GET /rendezvous/:id` (supports `If-None-Match` → `304 Not Modified`)
/// - `PUT /rendezvous/:id` (supports `If-Match` monotonic state transitions `1 → 2 → 3`)
/// - `DELETE /rendezvous/:id` (immediate zeroizing cleanup)
///
/// Enforces public HTTPS SSRF validation (via `MLSOutboundHTTPValidator`), 0 redirects,
/// and strict 16 KiB payload limits (`MLSBoundedURLSession`). Never sends OAuth tokens,
/// cookies, DIDs, or handles to the relay.
public struct MLSQrRendezvousClient: Sendable {
  public static let maxFrameBytes = 16 * 1024
  public static let maxMetadataResponseBytes = 64 * 1024

  public struct CreatedChannel: Equatable, Sendable {
    public let id: String
    public let url: URL
    public let expiresIn: Int
    public let etag: String

    public init(id: String, url: URL, expiresIn: Int, etag: String) {
      self.id = id
      self.url = url
      self.expiresIn = expiresIn
      self.etag = etag
    }
  }

  public enum FetchOutcome: Equatable, Sendable {
    case notModified(etag: String?, expiresIn: Int?)
    case payload(data: Data, etag: String?, expiresIn: Int?)
    case notFound
  }

  public struct PutOutcome: Equatable, Sendable {
    public let etag: String
    public let expiresIn: Int

    public init(etag: String, expiresIn: Int) {
      self.etag = etag
      self.expiresIn = expiresIn
    }
  }

  public enum RelayError: Error, LocalizedError, Equatable, Sendable {
    case invalidRelayURL(String)
    case invalidFrameSize(Int)
    case httpStatus(Int)
    case preconditionFailed
    case conflict
    case rateLimited
    case capacityReached
    case malformedResponse

    public var errorDescription: String? {
      switch self {
      case let .invalidRelayURL(raw):
        "Invalid rendezvous relay URL: \(raw)"
      case let .invalidFrameSize(size):
        "Rendezvous payload size \(size) bytes is outside 1...\(MLSQrRendezvousClient.maxFrameBytes) bytes"
      case let .httpStatus(code):
        "Rendezvous relay returned HTTP \(code)"
      case .preconditionFailed:
        "Rendezvous channel state changed concurrently (HTTP 412)"
      case .conflict:
        "Rendezvous channel already completed (HTTP 409)"
      case .rateLimited:
        "Rendezvous relay rate limit reached (HTTP 429)"
      case .capacityReached:
        "Rendezvous relay is temporarily at capacity (HTTP 503)"
      case .malformedResponse:
        "Rendezvous relay returned a malformed response"
      }
    }
  }

  private let customSession: URLSession?
  private let allowLoopbackForTesting: Bool
  private let exemptHosts: Set<String>
  private let allowedRelayOrigins: [URL]?

  public init(
    session: URLSession? = nil,
    allowLoopbackForTesting: Bool = false,
    exemptHosts: Set<String> = [],
    allowedRelayOrigins: [URL]? = nil
  ) {
    self.customSession = session
    self.allowLoopbackForTesting = allowLoopbackForTesting
    self.exemptHosts = exemptHosts
    self.allowedRelayOrigins = allowedRelayOrigins
  }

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

  /// `POST <relayBaseURL>/rendezvous` with opaque Stage-1 offer bytes (`seq = 1`).
  public func createChannel(
    relayBaseURL: URL,
    offerBytes: Data
  ) async throws -> CreatedChannel {
    guard !offerBytes.isEmpty, offerBytes.count <= Self.maxFrameBytes else {
      throw RelayError.invalidFrameSize(offerBytes.count)
    }
    try validateRelayURL(relayBaseURL)
    if let allowedRelayOrigins {
      guard allowedRelayOrigins.contains(where: { MLSOutboundHTTPValidator.isSameOrigin(relayBaseURL, $0) }) else {
        throw RelayError.invalidRelayURL(relayBaseURL.absoluteString)
      }
    }

    let endpoint = Self.rendezvousCollectionURL(from: relayBaseURL)
    try validateRelayURL(endpoint)

    var request = URLRequest(url: endpoint)
    request.httpMethod = "POST"
    request.httpBody = offerBytes
    request.timeoutInterval = 15.0
    request.cachePolicy = .reloadIgnoringLocalCacheData
    request.setValue("application/octet-stream", forHTTPHeaderField: "Content-Type")
    request.setValue("application/json", forHTTPHeaderField: "Accept")

    let (data, http) = try await perform(request, maxBytes: Self.maxMetadataResponseBytes)
    try checkStatus(http.statusCode, expected: [200, 201])

    guard let parsed = try? JSONDecoder().decode(RendezvousCreateResponseJSON.self, from: data),
          !parsed.id.isEmpty,
          let resolvedURL = Self.resolveChannelURL(parsed.url, relativeTo: relayBaseURL)
    else {
      throw RelayError.malformedResponse
    }
    try Self.validateChannelURL(
      resolvedURL,
      allowedRelayOrigins: [relayBaseURL],
      expectedChannelID: parsed.id,
      allowLoopbackForTesting: allowLoopbackForTesting
    )
    return CreatedChannel(
      id: parsed.id,
      url: resolvedURL,
      expiresIn: parsed.expiresIn,
      etag: parsed.etag
    )
  }

  /// `GET <channelURL>` with optional `If-None-Match` (`"1"` / `"2"`) for efficient polling.
  public func fetchChannel(
    url channelURL: URL,
    ifNoneMatch: String? = nil
  ) async throws -> FetchOutcome {
    try await performFetchChannel(
      url: channelURL,
      ifNoneMatch: ifNoneMatch,
      allowedRelayOrigins: allowedRelayOrigins
    )
  }

  /// `GET <channelURL>` pinned to `allowedRelayOrigins`.
  public func fetchChannel(
    url channelURL: URL,
    ifNoneMatch: String? = nil,
    allowedRelayOrigins: [URL]
  ) async throws -> FetchOutcome {
    try await performFetchChannel(
      url: channelURL,
      ifNoneMatch: ifNoneMatch,
      allowedRelayOrigins: allowedRelayOrigins
    )
  }

  /// `PUT <channelURL>` advancing channel payload (`seq = 1 → 2` or `2 → 3`).
  public func putChannel(
    url channelURL: URL,
    payload: Data,
    ifMatch: String? = nil
  ) async throws -> PutOutcome {
    try await performPutChannel(
      url: channelURL,
      payload: payload,
      ifMatch: ifMatch,
      allowedRelayOrigins: allowedRelayOrigins
    )
  }

  /// `PUT <channelURL>` pinned to `allowedRelayOrigins`.
  public func putChannel(
    url channelURL: URL,
    payload: Data,
    ifMatch: String? = nil,
    allowedRelayOrigins: [URL]
  ) async throws -> PutOutcome {
    try await performPutChannel(
      url: channelURL,
      payload: payload,
      ifMatch: ifMatch,
      allowedRelayOrigins: allowedRelayOrigins
    )
  }

  /// Best-effort `DELETE <channelURL>` to destroy and zeroize the relay channel immediately.
  public func deleteChannel(url channelURL: URL) async {
    await performDeleteChannel(
      url: channelURL,
      allowedRelayOrigins: allowedRelayOrigins
    )
  }

  /// Best-effort `DELETE <channelURL>` pinned to `allowedRelayOrigins`.
  public func deleteChannel(
    url channelURL: URL,
    allowedRelayOrigins: [URL]
  ) async {
    await performDeleteChannel(
      url: channelURL,
      allowedRelayOrigins: allowedRelayOrigins
    )
  }
}

// MARK: - Private Helpers

private extension MLSQrRendezvousClient {
  func performFetchChannel(
    url channelURL: URL,
    ifNoneMatch: String?,
    allowedRelayOrigins: [URL]?
  ) async throws -> FetchOutcome {
    try Self.validateChannelURL(
      channelURL,
      allowedRelayOrigins: allowedRelayOrigins,
      allowLoopbackForTesting: allowLoopbackForTesting
    )

    var request = URLRequest(url: channelURL)
    request.httpMethod = "GET"
    request.timeoutInterval = 15.0
    request.cachePolicy = .reloadIgnoringLocalCacheData
    request.setValue("application/octet-stream", forHTTPHeaderField: "Accept")
    if let ifNoneMatch, !ifNoneMatch.isEmpty {
      request.setValue(ifNoneMatch, forHTTPHeaderField: "If-None-Match")
    }

    let (data, http) = try await perform(request, maxBytes: Self.maxFrameBytes)
    let etag = http.value(forHTTPHeaderField: "ETag")
    let expiresIn = http.value(forHTTPHeaderField: "X-Rendezvous-Expires-In").flatMap(Int.init)

    switch http.statusCode {
    case 200:
      guard !data.isEmpty, data.count <= Self.maxFrameBytes else {
        throw RelayError.invalidFrameSize(data.count)
      }
      return .payload(data: data, etag: etag, expiresIn: expiresIn)
    case 304:
      return .notModified(etag: etag, expiresIn: expiresIn)
    case 404:
      return .notFound
    default:
      try checkStatus(http.statusCode, expected: [200, 304, 404])
      throw RelayError.httpStatus(http.statusCode)
    }
  }

  func performPutChannel(
    url channelURL: URL,
    payload: Data,
    ifMatch: String?,
    allowedRelayOrigins: [URL]?
  ) async throws -> PutOutcome {
    guard !payload.isEmpty, payload.count <= Self.maxFrameBytes else {
      throw RelayError.invalidFrameSize(payload.count)
    }
    try Self.validateChannelURL(
      channelURL,
      allowedRelayOrigins: allowedRelayOrigins,
      allowLoopbackForTesting: allowLoopbackForTesting
    )

    var request = URLRequest(url: channelURL)
    request.httpMethod = "PUT"
    request.httpBody = payload
    request.timeoutInterval = 15.0
    request.cachePolicy = .reloadIgnoringLocalCacheData
    request.setValue("application/octet-stream", forHTTPHeaderField: "Content-Type")
    request.setValue("application/json", forHTTPHeaderField: "Accept")
    if let ifMatch, !ifMatch.isEmpty {
      request.setValue(ifMatch, forHTTPHeaderField: "If-Match")
    }

    let (data, http) = try await perform(request, maxBytes: Self.maxMetadataResponseBytes)
    try checkStatus(http.statusCode, expected: [200])

    if let parsed = try? JSONDecoder().decode(RendezvousPutResponseJSON.self, from: data) {
      return PutOutcome(etag: parsed.etag, expiresIn: parsed.expiresIn)
    }
    let fallbackEtag = http.value(forHTTPHeaderField: "ETag") ?? ""
    let fallbackExpires = http.value(forHTTPHeaderField: "X-Rendezvous-Expires-In").flatMap(Int.init) ?? 0
    guard !fallbackEtag.isEmpty else {
      throw RelayError.malformedResponse
    }
    return PutOutcome(etag: fallbackEtag, expiresIn: fallbackExpires)
  }

  func performDeleteChannel(
    url channelURL: URL,
    allowedRelayOrigins: [URL]?
  ) async {
    guard (try? Self.validateChannelURL(
      channelURL,
      allowedRelayOrigins: allowedRelayOrigins,
      allowLoopbackForTesting: allowLoopbackForTesting
    )) != nil else {
      return
    }
    var request = URLRequest(url: channelURL)
    request.httpMethod = "DELETE"
    request.timeoutInterval = 10.0
    request.cachePolicy = .reloadIgnoringLocalCacheData
    _ = try? await perform(request, maxBytes: Self.maxMetadataResponseBytes)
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

  func perform(_ request: URLRequest, maxBytes: Int) async throws -> (Data, HTTPURLResponse) {
    if let customSession {
      return try await MLSBoundedURLSession.fetchData(for: request, maxBytes: maxBytes, session: customSession)
    }
    return try await MLSBoundedURLSession.shared.data(
      for: request,
      maxBytes: maxBytes,
      exemptHosts: exemptHosts
    )
  }

  func checkStatus(_ status: Int, expected: Set<Int>) throws {
    if expected.contains(status) {
      return
    }
    switch status {
    case 409:
      throw RelayError.conflict
    case 412:
      throw RelayError.preconditionFailed
    case 429:
      throw RelayError.rateLimited
    case 503:
      throw RelayError.capacityReached
    default:
      throw RelayError.httpStatus(status)
    }
  }
}

private struct RendezvousCreateResponseJSON: Decodable {
  let id: String
  let url: String
  let expiresIn: Int
  let etag: String

  private enum CodingKeys: String, CodingKey {
    case id
    case url
    case expiresIn = "expires_in"
    case etag
  }
}

private struct RendezvousPutResponseJSON: Decodable {
  let etag: String
  let expiresIn: Int

  private enum CodingKeys: String, CodingKey {
    case etag
    case expiresIn = "expires_in"
  }
}
