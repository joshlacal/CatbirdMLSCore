import Foundation

/// Untrusted stateless HTTP rendezvous relay client implementing Section 3 of
/// `docs/specs/atproto-device-delegation-rendezvous-draft.md`:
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
      case .invalidRelayURL(let raw):
        return "Invalid rendezvous relay URL: \(raw)"
      case .invalidFrameSize(let size):
        return "Rendezvous payload size \(size) bytes is outside 1...\(MLSQrRendezvousClient.maxFrameBytes) bytes"
      case .httpStatus(let code):
        return "Rendezvous relay returned HTTP \(code)"
      case .preconditionFailed:
        return "Rendezvous channel state changed concurrently (HTTP 412)"
      case .conflict:
        return "Rendezvous channel already completed (HTTP 409)"
      case .rateLimited:
        return "Rendezvous relay rate limit reached (HTTP 429)"
      case .capacityReached:
        return "Rendezvous relay is temporarily at capacity (HTTP 503)"
      case .malformedResponse:
        return "Rendezvous relay returned a malformed response"
      }
    }
  }

  private struct CreateResponseJSON: Decodable {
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

  private struct PutResponseJSON: Decodable {
    let etag: String
    let expiresIn: Int

    private enum CodingKeys: String, CodingKey {
      case etag
      case expiresIn = "expires_in"
    }
  }

  private let customSession: URLSession?
  private let allowLoopbackForTesting: Bool
  private let exemptHosts: Set<String>

  public init(
    session: URLSession? = nil,
    allowLoopbackForTesting: Bool = false,
    exemptHosts: Set<String> = []
  ) {
    self.customSession = session
    self.allowLoopbackForTesting = allowLoopbackForTesting
    self.exemptHosts = exemptHosts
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

    guard let parsed = try? JSONDecoder().decode(CreateResponseJSON.self, from: data),
          !parsed.id.isEmpty,
          let resolvedURL = Self.resolveChannelURL(parsed.url, relativeTo: relayBaseURL)
    else {
      throw RelayError.malformedResponse
    }
    try validateRelayURL(resolvedURL)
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
    try validateRelayURL(channelURL)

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

  /// `PUT <channelURL>` advancing channel payload (`seq = 1 → 2` or `2 → 3`).
  public func putChannel(
    url channelURL: URL,
    payload: Data,
    ifMatch: String? = nil
  ) async throws -> PutOutcome {
    guard !payload.isEmpty, payload.count <= Self.maxFrameBytes else {
      throw RelayError.invalidFrameSize(payload.count)
    }
    try validateRelayURL(channelURL)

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

    if let parsed = try? JSONDecoder().decode(PutResponseJSON.self, from: data) {
      return PutOutcome(etag: parsed.etag, expiresIn: parsed.expiresIn)
    }
    let fallbackEtag = http.value(forHTTPHeaderField: "ETag") ?? ""
    let fallbackExpires = http.value(forHTTPHeaderField: "X-Rendezvous-Expires-In").flatMap(Int.init) ?? 0
    guard !fallbackEtag.isEmpty else {
      throw RelayError.malformedResponse
    }
    return PutOutcome(etag: fallbackEtag, expiresIn: fallbackExpires)
  }

  /// Best-effort `DELETE <channelURL>` to destroy and zeroize the relay channel immediately.
  public func deleteChannel(url channelURL: URL) async {
    guard (try? validateRelayURL(channelURL)) != nil else { return }
    var request = URLRequest(url: channelURL)
    request.httpMethod = "DELETE"
    request.timeoutInterval = 10.0
    request.cachePolicy = .reloadIgnoringLocalCacheData
    _ = try? await perform(request, maxBytes: Self.maxMetadataResponseBytes)
  }

  // MARK: - Private Helpers

  private func validateRelayURL(_ url: URL) throws {
    guard let components = URLComponents(url: url, resolvingAgainstBaseURL: false),
          components.user == nil,
          components.password == nil,
          components.query == nil,
          components.fragment == nil,
          let scheme = components.scheme?.lowercased(),
          let host = components.host?.lowercased(),
          !host.isEmpty
    else {
      throw RelayError.invalidRelayURL(url.absoluteString)
    }
    if allowLoopbackForTesting,
       scheme == "http",
       host == "127.0.0.1" || host == "::1" || host == "localhost"
    {
      return
    }
    do {
      try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(url, preparsedComponents: components)
    } catch {
      throw RelayError.invalidRelayURL(url.absoluteString)
    }
  }

  private static func rendezvousCollectionURL(from base: URL) -> URL {
    guard var components = URLComponents(url: base, resolvingAgainstBaseURL: false) else {
      return base.appendingPathComponent("rendezvous")
    }
    var path = components.path
    while path.hasSuffix("/") { path.removeLast() }
    if !path.hasSuffix("/rendezvous") {
      path += "/rendezvous"
    }
    components.path = path
    components.query = nil
    components.fragment = nil
    return components.url ?? base.appendingPathComponent("rendezvous")
  }

  private static func resolveChannelURL(_ raw: String, relativeTo base: URL) -> URL? {
    let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
    if trimmed.hasPrefix("/") {
      guard var components = URLComponents(url: base, resolvingAgainstBaseURL: false) else {
        return nil
      }
      components.path = trimmed
      components.query = nil
      components.fragment = nil
      return components.url
    }
    return URL(string: trimmed)
  }

  private func perform(_ request: URLRequest, maxBytes: Int) async throws -> (Data, HTTPURLResponse) {
    if let customSession {
      return try await MLSBoundedURLSession.fetchData(for: request, maxBytes: maxBytes, session: customSession)
    }
    return try await MLSBoundedURLSession.shared.data(
      for: request,
      maxBytes: maxBytes,
      exemptHosts: exemptHosts
    )
  }

  private func checkStatus(_ status: Int, expected: Set<Int>) throws {
    if expected.contains(status) { return }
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
