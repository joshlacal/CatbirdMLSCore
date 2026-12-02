import Foundation
#if DEBUG
@_spi(Fixtures) import Petrel
#else
import Petrel
#endif
import PetrelCatbird

extension MLSPublicPDSReader {
  static let directRequestReceiptAuthorityDID = "did:web:chat.catbird.blue"

  static var authorizationSession: URLSession {
    #if DEBUG && canImport(Network) && canImport(Security)
    if let fixture = DebugFixtureTransport.current {
      do { return try fixture.makeSession() }
      catch { preconditionFailure("Invalid debug fixture authorization session") }
    }
    #endif
    return defaultAuthorizationSession
  }

  private static var defaultAuthorizationSession: URLSession {
    MLSBoundedURLSession.shared.underlyingSession
  }

  /// Strict canonical URL normalization for production trust-path endpoint matching.
  /// Builds URLComponents for both URLs, normalizes default HTTPS port 443 to nil,
  /// and requires the full normalized URLs to be strictly equal (preserving scheme, host,
  /// path, query, user, password, and fragment).
  static func normalizeForTrustEvaluation(_ url: URL?) -> URL? {
    guard let url, var components = URLComponents(url: url, resolvingAgainstBaseURL: true) else {
      return nil
    }
    if components.scheme?.lowercased() == "https", components.port == 443 {
      components.port = nil
    }
    return components.url
  }

  static func isMatchingEndpoint(_ actual: URL?, expected: URL) -> Bool {
    guard let normActual = normalizeForTrustEvaluation(actual),
          let normExpected = normalizeForTrustEvaluation(expected) else {
      return false
    }
    return normActual == normExpected
  }

  /// Bypass Petrel's non-expiring DID-to-PDS cache for authorization. The
  /// native key-set cache is the only cache on this trust path.
  static func resolveCurrentPDS(did: String, session: URLSession = authorizationSession) async throws -> URL {
    try currentPDS(in: try await fetchValidatedDIDDocument(did: did, session: session), did: did)
  }

  /// A fresh fetch of `did`'s DID document, checked to be that DID's own
  /// document. Never cached here.
  static func fetchValidatedDIDDocument(
    did: String, session: URLSession = authorizationSession
  ) async throws -> DIDDocument {
    guard !did.contains("#"), (try? DID(didString: did)) != nil else { throw ReaderError.invalidResponse }
    let url = try SpaceHostResolver.didDocumentURL(for: did)
    let limits = NetworkResponseLimits(
      maximumWireBytes: 1_048_576, maximumDecodedBytes: 1_048_576)
    let document: DIDDocument
    #if DEBUG && canImport(Network) && canImport(Security)
    if let fixture = DebugFixtureTransport.current, fixture.permits(url) {
      var request = URLRequest(url: url, cachePolicy: .reloadIgnoringLocalCacheData)
      request.timeoutInterval = publicReadTimeoutSeconds
      request.setValue("application/json", forHTTPHeaderField: "Accept")
      let (data, response) = try await session.data(for: request)
      guard let http = response as? HTTPURLResponse, http.statusCode == 200,
            isMatchingEndpoint(http.url, expected: url), data.count <= 1_048_576 else {
        throw ReaderError.invalidResponse
      }
      document = try JSONDecoder().decode(DIDDocument.self, from: data)
    } else {
      document = try await SpaceHostResolver.fetchDIDDocument(for: did, limits: limits)
    }
    #else
    document = try await SpaceHostResolver.fetchDIDDocument(for: did, limits: limits)
    #endif
    guard document.id == did else { throw ReaderError.invalidResponse }
    return document
  }

  /// The single HTTPS `#atproto_pds` endpoint of `did`'s own DID document.
  static func currentPDS(in document: DIDDocument, did: String) throws -> URL {
    guard document.id == did else { throw ReaderError.invalidResponse }
    let services = document.service.filter {
      ($0.id == "#atproto_pds" || $0.id == "\(did)#atproto_pds") && $0.type == "AtprotoPersonalDataServer"
    }
    guard services.count == 1,
          let service = services.first,
          let endpoint = URL(string: service.serviceEndpoint),
          MLSOutboundHTTPValidator.isValidPublicHTTPSServiceEndpoint(endpoint)
    else { throw ReaderError.invalidEndpoint }
    return endpoint
  }

  /// Fetch only the coordinator DID selected by Rust, never a receipt-supplied URL.
  /// The fixed local authority retains its existing fixture route; other authorities
  /// use Petrel's public-address-validated and redirect-free DID resolver.
  static func fetchDirectRequestReceiptAuthorityDocument(
    authorityDid did: String,
    session: URLSession = authorizationSession
  ) async throws -> Data {
    guard did.hasPrefix("did:web:") else { throw ReaderError.invalidResponse }
    if did != directRequestReceiptAuthorityDID {
      let url = try SpaceHostResolver.didDocumentURL(for: did)
      guard MLSOutboundHTTPValidator.isValidPublicHTTPSServiceEndpoint(url)
      else { throw ReaderError.invalidEndpoint }
      let limits = NetworkResponseLimits(
        maximumWireBytes: 1_048_576, maximumDecodedBytes: 1_048_576)
      let document: DIDDocument
      #if DEBUG && canImport(Network) && canImport(Security)
      if let fixture = Petrel.DebugFixtureTransport.current {
        guard fixture.permits(url) else { throw ReaderError.invalidEndpoint }
        document = try await SpaceHostResolver.fetchDIDDocument(
          for: did, urlSession: session, limits: limits)
      } else {
        document = try await SpaceHostResolver.fetchDIDDocument(for: did, limits: limits)
      }
      #else
      document = try await SpaceHostResolver.fetchDIDDocument(for: did, limits: limits)
      #endif
      guard document.id == did else { throw ReaderError.invalidResponse }
      let data = try JSONEncoder().encode(document)
      guard data.count <= 1_048_576 else { throw ReaderError.invalidResponse }
      return data
    }
    #if DEBUG && canImport(Network) && canImport(Security)
    if let fixture = Petrel.DebugFixtureTransport.current {
      let fixtureURL = fixture.origin.appendingPathComponent(".well-known/did.json")
      var request = URLRequest(url: fixtureURL, cachePolicy: .reloadIgnoringLocalCacheData)
      request.setValue("application/json", forHTTPHeaderField: "Accept")
      request.setValue("chat.catbird.blue", forHTTPHeaderField: "Host")
      request.timeoutInterval = 10.0
      let (data, response) = try await session.data(for: request)
      guard let http = response as? HTTPURLResponse,
            http.statusCode == 200,
            data.count <= 1_048_576
      else { throw ReaderError.invalidResponse }
      let document = try JSONDecoder().decode(DIDDocument.self, from: data)
      guard document.id == did else { throw ReaderError.invalidResponse }
      return data
    }
    #endif
    let url = try SpaceHostResolver.didDocumentURL(for: did)
    var request = URLRequest(url: url, cachePolicy: .reloadIgnoringLocalCacheData)
    request.setValue("application/json", forHTTPHeaderField: "Accept")
    request.timeoutInterval = 10.0
    let (data, http): (Data, HTTPURLResponse)
    do {
      (data, http) = try await MLSBoundedURLSession.fetchData(
        for: request,
        maxBytes: MLSBoundedURLSession.pdsRecordMaxBytes,
        session: session
      )
    } catch is MLSBoundedURLSession.BoundedFetchError {
      throw ReaderError.invalidResponse
    }
    guard http.statusCode == 200,
          isMatchingEndpoint(http.url, expected: url),
          data.count <= 1_048_576
    else { throw ReaderError.invalidResponse }
    let document = try JSONDecoder().decode(DIDDocument.self, from: data)
    guard document.id == did else { throw ReaderError.invalidResponse }
    return data
  }

  struct AuthorizedDeviceRecord: Equatable {
    let uri: String
    let publicKey: Data
  }

  /// ADR-009: the account's resolved PDS supplies authorization, never the DS.
  /// Malformed or incomplete reads are errors; only a complete empty listing
  /// represents a successfully resolved account with no authorized keys.
  static func decodeAuthorizedDevicePage(_ data: Data, did: String) throws
    -> (records: [AuthorizedDeviceRecord], cursor: String?) {
    guard data.count <= 1_048_576,
          let envelope = try JSONSerialization.jsonObject(with: data) as? [String: Any],
          let rows = envelope["records"] as? [[String: Any]], rows.count <= 100 else {
      throw ReaderError.invalidResponse
    }
    var seen = Set<String>()
    let prefix = "at://\(did)/\(deviceCollection)/"
    let decoder = MLSPayloadJSONCodec.decoder()
    let records = try rows.map { row -> AuthorizedDeviceRecord in
      guard let uri = row["uri"] as? String, uri.hasPrefix(prefix),
            !uri.dropFirst(prefix.count).isEmpty,
            (try? RecordKey(keyString: String(uri.dropFirst(prefix.count)))) != nil,
            seen.insert(uri).inserted,
            let value = row["value"] as? [String: Any],
            value["$type"] as? String == deviceCollection,
            let algorithm = value["algorithm"] as? String,
            algorithm.lowercased() == "ed25519",
            let bytes = value["mlsSignaturePublicKey"] as? [String: Any],
            let encoded = bytes["$bytes"] as? String,
            let key = Data(base64Encoded: encoded + String(repeating: "=", count: (4 - encoded.utf8.count % 4) % 4)), key.count == 32 else {
        throw ReaderError.invalidResponse
      }
      // Generated decoding validates createdAt as an AT Protocol date.
      var normalizedValue = value
      normalizedValue["mlsSignaturePublicKey"] = ["$bytes": key.base64EncodedString()]
      _ = try decoder.decode(BlueCatbirdChatDevice.self,
        from: JSONSerialization.data(withJSONObject: normalizedValue))
      return AuthorizedDeviceRecord(uri: uri, publicKey: key)
    }
    let cursor: String?
    if let raw = envelope["cursor"], !(raw is NSNull) {
      guard let value = raw as? String, !value.isEmpty else { throw ReaderError.invalidResponse }
      cursor = value
    } else { cursor = nil }
    return (records, cursor)
  }

  static let maxAuthorizedDevicePages = 100

  static func fetchAuthorizedDeviceRecords(
    did: String,
    resolvePDS: @Sendable (String) async throws -> URL,
    session: URLSession = authorizationSession,
    limit: Int = 100,
    maxPages: Int = maxAuthorizedDevicePages,
    stopAfterFirstRecord: Bool = false
  ) async throws -> [AuthorizedDeviceRecord] {
    guard !did.contains("#"), (try? DID(didString: did)) != nil else {
      throw ReaderError.invalidResponse
    }
    let pds = try await resolvePDS(did)
    let pageLimit = max(1, min(limit, 100))
    let pageCap = max(1, maxPages)
    guard let baseURL = deviceRecordsListURL(pds: pds, did: did, limit: pageLimit),
          pds.user == nil, pds.password == nil else { throw ReaderError.invalidEndpoint }
    var records: [AuthorizedDeviceRecord] = []
    var seenURIs = Set<String>()
    var seenCursors = Set<String>()
    var cursor: String?
    for _ in 0..<pageCap {
      try Task.checkCancellation()
      var components = URLComponents(url: baseURL, resolvingAgainstBaseURL: false)!
      if let cursor { components.queryItems?.append(URLQueryItem(name: "cursor", value: cursor)) }
      var request = URLRequest(url: components.url!, cachePolicy: .reloadIgnoringLocalCacheData)
      request.timeoutInterval = publicReadTimeoutSeconds
      request.setValue("application/json", forHTTPHeaderField: "Accept")
      let (data, http): (Data, HTTPURLResponse)
      do {
        (data, http) = try await MLSBoundedURLSession.fetchData(
          for: request,
          maxBytes: MLSBoundedURLSession.pdsRecordMaxBytes,
          session: session
        )
      } catch is MLSBoundedURLSession.BoundedFetchError {
        throw ReaderError.invalidResponse
      }
      guard http.url?.scheme == baseURL.scheme, http.url?.host == baseURL.host,
            http.url?.port == baseURL.port else { throw ReaderError.invalidResponse }
      guard (200...299).contains(http.statusCode) else { throw ReaderError.httpStatus(http.statusCode) }
      let page = try decodeAuthorizedDevicePage(data, did: did)
      for record in page.records {
        guard seenURIs.insert(record.uri).inserted else { throw ReaderError.invalidResponse }
        records.append(record)
        if stopAfterFirstRecord { return records }
      }
      guard let next = page.cursor else { return records }
      guard seenCursors.insert(next).inserted else { throw ReaderError.invalidResponse }
      cursor = next
    }
    throw ReaderError.invalidResponse
  }

  static func fetchAuthorizedDeviceSignatureKeys(
    did: String, resolvePDS: @Sendable (String) async throws -> URL,
    session: URLSession = authorizationSession
  ) async throws -> [Data] {
    let records = try await fetchAuthorizedDeviceRecords(did: did, resolvePDS: resolvePDS, session: session)
    var seen = Set<Data>()
    return records.map(\.publicKey).filter { seen.insert($0).inserted }
  }

  /// Cooperative-pool-free synchronous fetch of `did`'s authorized chat device records (`Fault Line 4`, `ADR-009`).
  /// Uses `MLSBoundedURLSession.performSync` on a dedicated `OperationQueue` rather than `Task.detached`,
  /// enforcing redirect blocking, SSRF validation, byte limits, and a strict overall deadline.
  static func fetchAuthorizedDeviceRecordsSync(
    did: String,
    boundedSession: MLSBoundedURLSession = .shared,
    timeoutSeconds: TimeInterval = 1.5
  ) throws -> [AuthorizedDeviceRecord] {
    precondition(!Thread.isMainThread, "fetchAuthorizedDeviceRecordsSync must never block the main thread")
    guard !did.contains("#"), (try? DID(didString: did)) != nil else {
      throw ReaderError.invalidResponse
    }

    let started = ContinuousClock.now
    func remainingBudgetSeconds() throws -> TimeInterval {
      let elapsed = started.duration(to: ContinuousClock.now)
      let elapsedSeconds = Double(elapsed.components.seconds)
        + Double(elapsed.components.attoseconds) / 1_000_000_000_000_000_000.0
      let remaining = timeoutSeconds - elapsedSeconds
      if remaining <= 0.01 {
        throw MLSBoundedURLSession.BoundedFetchError.timedOut(seconds: timeoutSeconds)
      }
      return remaining
    }

    let docURL = try SpaceHostResolver.didDocumentURL(for: did)
    var fixturePermits = false
    #if DEBUG && canImport(Network) && canImport(Security)
    if let fixture = DebugFixtureTransport.current, fixture.permits(docURL) {
      fixturePermits = true
    }
    #endif
    if !fixturePermits {
      guard MLSOutboundHTTPValidator.isValidPublicHTTPSServiceEndpoint(docURL) else {
        throw ReaderError.invalidEndpoint
      }
    }

    var docRequest = URLRequest(url: docURL, cachePolicy: .reloadIgnoringLocalCacheData)
    docRequest.setValue("application/json", forHTTPHeaderField: "Accept")
    docRequest.timeoutInterval = try remainingBudgetSeconds()

    let (docData, docHTTP): (Data, HTTPURLResponse)
    do {
      (docData, docHTTP) = try boundedSession.performSync(
        for: docRequest,
        maxBytes: MLSBoundedURLSession.pdsRecordMaxBytes,
        timeoutSeconds: try remainingBudgetSeconds()
      )
    } catch let err as MLSBoundedURLSession.BoundedFetchError {
      if case .timedOut = err { throw err }
      throw ReaderError.invalidResponse
    }
    guard docHTTP.statusCode == 200,
          isMatchingEndpoint(docHTTP.url, expected: docURL),
          docData.count <= 1_048_576
    else {
      throw ReaderError.invalidResponse
    }
    let document = try JSONDecoder().decode(DIDDocument.self, from: docData)
    let pds = try currentPDS(in: document, did: did)

    guard let baseURL = deviceRecordsListURL(pds: pds, did: did, limit: 100),
          pds.user == nil, pds.password == nil
    else {
      throw ReaderError.invalidEndpoint
    }

    var records: [AuthorizedDeviceRecord] = []
    var seenURIs = Set<String>()
    var seenCursors = Set<String>()
    var cursor: String?
    for _ in 0..<100 {
      var components = URLComponents(url: baseURL, resolvingAgainstBaseURL: false)!
      if let cursor {
        components.queryItems?.append(URLQueryItem(name: "cursor", value: cursor))
      }
      var request = URLRequest(url: components.url!, cachePolicy: .reloadIgnoringLocalCacheData)
      request.setValue("application/json", forHTTPHeaderField: "Accept")
      let budget = try remainingBudgetSeconds()
      request.timeoutInterval = budget
      let (data, http): (Data, HTTPURLResponse)
      do {
        (data, http) = try boundedSession.performSync(
          for: request,
          maxBytes: MLSBoundedURLSession.pdsRecordMaxBytes,
          timeoutSeconds: budget
        )
      } catch let err as MLSBoundedURLSession.BoundedFetchError {
        if case .timedOut = err { throw err }
        throw ReaderError.invalidResponse
      }
      guard http.url?.scheme == baseURL.scheme,
            http.url?.host == baseURL.host,
            http.url?.port == baseURL.port
      else {
        throw ReaderError.invalidResponse
      }
      guard (200...299).contains(http.statusCode) else {
        throw ReaderError.httpStatus(http.statusCode)
      }
      let page = try decodeAuthorizedDevicePage(data, did: did)
      for record in page.records {
        guard seenURIs.insert(record.uri).inserted else {
          throw ReaderError.invalidResponse
        }
        records.append(record)
      }
      guard let next = page.cursor else { return records }
      guard seenCursors.insert(next).inserted else {
        throw ReaderError.invalidResponse
      }
      cursor = next
    }
    throw ReaderError.invalidResponse
  }
}
