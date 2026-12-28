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
  let allowLoopbackForTesting: Bool
  private let exemptHosts: Set<String>
  let allowedRelayOrigins: [URL]?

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
