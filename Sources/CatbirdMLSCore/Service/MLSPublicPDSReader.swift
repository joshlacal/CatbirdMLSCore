import Foundation
import OSLog
#if DEBUG
@_spi(Fixtures) import Petrel
#else
import Petrel
#endif
import PetrelCatbird

/// Reads PUBLIC `blue.catbird.chat.device` records directly from a DID's hosting PDS.
///
/// W6 root cause: foreign-repo reads (another member's device records) were issued through the
/// BFF (nest) via `com.atproto.repo.listRecords`. Nest's XRPC proxy only routes
/// `com.atproto.repo.*` to the *session user's* PDS, so a foreign `repo` resolves to a PDS that
/// does not host it → `400 InvalidRequest "Could not find repo"` → empty result → silent
/// TOFU/warn-only credential binding.
///
/// Device records are public, so the correct fix is to resolve the target's real PDS
/// (plc.directory / `.well-known/did.json`, independent of nest) and read its records
/// unauthenticated. `MLSDeviceRecord` (and its `Bytes`/`ATProtocolDate` fields) decode
/// from a `listRecords` `value` object with a vanilla `JSONDecoder`, so no decoder registry is
/// needed.
enum MLSPublicPDSReader {
  static let publicReadSession: URLSession = {
    #if DEBUG && canImport(Network) && canImport(Security)
    if let fixture = DebugFixtureTransport.current {
      do { return try fixture.makeSession() }
      catch { preconditionFailure("Invalid debug fixture public session") }
    }
    #endif
    return MLSBoundedURLSession.shared.underlyingSession
  }()
  static let deviceCollection = "blue.catbird.chat.device"
  static let declarationCollection = "blue.catbird.chat.declaration"
  static let publicReadTimeoutSeconds: TimeInterval = 10.0

  private static let logger = Logger(subsystem: "blue.catbird", category: "MLSPublicPDSReader")

  enum ReaderError: Error {
    case invalidEndpoint
    case invalidResponse
    case httpStatus(Int)
  }

  /// Build the unauthenticated `listRecords` URL for a DID's device records on its hosting PDS.
  /// Returns nil for a non-HTTPS or SSRF/private endpoint.
  static func deviceRecordsListURL(pds: URL, did: String, limit: Int = 50) -> URL? {
    guard MLSOutboundHTTPValidator.isValidPublicHTTPSServiceEndpoint(pds) else { return nil }
    guard var comps = URLComponents(url: pds, resolvingAgainstBaseURL: false) else { return nil }

    // Preserve any base path the PDS endpoint carries, then append the XRPC method.
    var basePath = comps.path
    if basePath.hasSuffix("/") { basePath.removeLast() }
    comps.path = basePath + "/xrpc/com.atproto.repo.listRecords"
    comps.queryItems = [
      URLQueryItem(name: "repo", value: did),
      URLQueryItem(name: "collection", value: deviceCollection),
      URLQueryItem(name: "limit", value: String(limit)),
    ]
    comps.fragment = nil
    return comps.url
  }

  /// Decode device signature public keys from a `com.atproto.repo.listRecords` JSON response.
  /// Lenient: records whose `value` is not a well-formed device record are skipped.
  static func decodeDeviceSignatureKeys(fromListRecordsJSON data: Data) -> [Data] {
    guard let envelope = try? MLSPayloadJSONCodec.decoder().decode(ListRecordsEnvelope.self, from: data) else {
      return []
    }
    return envelope.records.compactMap { $0.value?.mlsSignaturePublicKey.data }
  }

  /// Resolve the DID's hosting PDS and fetch its public device signature keys, unauthenticated.
  ///
  /// Throws on resolution / network / non-2xx failures so callers can preserve the
  /// fetch-failed (→ TOFU/warn-only) vs. published-none (→ empty `[]`) distinction. A 2xx
  /// response with no records returns an empty array.
  static func fetchDeviceSignatureKeys(
    did: String,
    resolvePDS: @Sendable (String) async throws -> URL,
    session: URLSession = publicReadSession
  ) async throws -> [Data] {
    let pds = try await resolvePDS(did)
    guard let url = deviceRecordsListURL(pds: pds, did: did) else {
      throw ReaderError.invalidEndpoint
    }

    var request = URLRequest(url: url, cachePolicy: .reloadIgnoringLocalCacheData)
    request.timeoutInterval = publicReadTimeoutSeconds
    request.httpMethod = "GET"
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
    guard (200...299).contains(http.statusCode) else {
      throw ReaderError.httpStatus(http.statusCode)
    }
    return decodeDeviceSignatureKeys(fromListRecordsJSON: data)
  }

  // MARK: - Declaration

  /// Build the unauthenticated `getRecord` URL for a DID's declaration record on its hosting PDS.
  static func declarationGetRecordURL(pds: URL, did: String) -> URL? {
    guard MLSOutboundHTTPValidator.isValidPublicHTTPSServiceEndpoint(pds) else { return nil }
    guard var comps = URLComponents(url: pds, resolvingAgainstBaseURL: false) else { return nil }

    var basePath = comps.path
    if basePath.hasSuffix("/") { basePath.removeLast() }
    comps.path = basePath + "/xrpc/com.atproto.repo.getRecord"
    comps.queryItems = [
      URLQueryItem(name: "repo", value: did),
      URLQueryItem(name: "collection", value: declarationCollection),
      URLQueryItem(name: "rkey", value: "self"),
    ]
    comps.fragment = nil
    return comps.url
  }

  /// Decode a declaration record from a `com.atproto.repo.getRecord` JSON response.
  static func decodeDeclaration(fromGetRecordJSON data: Data) throws -> BlueCatbirdChatDeclaration {
    struct GetRecordEnvelope: Decodable {
      let value: BlueCatbirdChatDeclaration
    }
    return try MLSPayloadJSONCodec.decoder().decode(GetRecordEnvelope.self, from: data).value
  }

  /// Resolve the DID's hosting PDS and fetch its public chat declaration, unauthenticated.
  /// Returns nil only for an explicit RecordNotFound response. Transport errors, other
  /// HTTP errors, and malformed successful responses remain failures, not opt-outs.
  static func fetchDeclaration(
    did: String,
    resolvePDS: @Sendable (String) async throws -> URL,
    session: URLSession = publicReadSession
  ) async throws -> BlueCatbirdChatDeclaration? {
    let pds = try await resolvePDS(did)
    guard let url = declarationGetRecordURL(pds: pds, did: did) else {
      throw ReaderError.invalidEndpoint
    }

    let limits = NetworkResponseLimits(maximumWireBytes: 1_048_576, maximumDecodedBytes: 1_048_576)
    let (data, http) = try await SpaceHostResolver.fetchBoundedPublicJSON(
      from: url, limits: limits, fixtureSession: session)
    if (200...299).contains(http.statusCode) {
      struct StrictGetRecordEnvelope: Decodable {
        struct TypeProbe: Decodable {
          let recordType: String?
          enum CodingKeys: String, CodingKey {
            case recordType = "$type"
          }
        }
        let uri: String?
        let typeProbe: TypeProbe
        let value: BlueCatbirdChatDeclaration
        enum CodingKeys: String, CodingKey {
          case uri
          case value
        }
        init(from decoder: Decoder) throws {
          let container = try decoder.container(keyedBy: CodingKeys.self)
          self.uri = try container.decodeIfPresent(String.self, forKey: .uri)
          self.typeProbe = try container.decode(TypeProbe.self, forKey: .value)
          self.value = try container.decode(BlueCatbirdChatDeclaration.self, forKey: .value)
        }
      }
      guard let decoded = try? MLSPayloadJSONCodec.decoder().decode(StrictGetRecordEnvelope.self, from: data),
            decoded.uri == "at://\(did)/\(declarationCollection)/self",
            decoded.typeProbe.recordType == declarationCollection,
            supportedDeclarationProtocolVersions.contains(decoded.value.protocolVersion),
            decoded.value.deliveryService.didString().hasPrefix("did:web:")
      else { throw ReaderError.invalidResponse }
      return decoded.value
    }
    return try declaration(from: data, statusCode: http.statusCode)
  }

  /// The declaration `protocolVersion` values this client reads. The lexicon lists "1" and
  /// "2", catbird-mls publishes "2", and mls-ds accepts both.
  static let supportedDeclarationProtocolVersions: Set<String> = ["1", "2"]

  static func declaration(from data: Data, statusCode: Int) throws -> BlueCatbirdChatDeclaration? {
    if (200...299).contains(statusCode) {
      let declaration = try decodeDeclaration(fromGetRecordJSON: data)
      guard supportedDeclarationProtocolVersions.contains(declaration.protocolVersion),
            declaration.deliveryService.didString().hasPrefix("did:web:")
      else { throw ReaderError.invalidResponse }
      return declaration
    }
    struct ErrorEnvelope: Decodable {
      let error: String
    }
    if [400, 404].contains(statusCode),
       let error = try? MLSPayloadJSONCodec.decoder().decode(ErrorEnvelope.self, from: data),
       error.error == "RecordNotFound" {
      return nil
    }
    throw ReaderError.httpStatus(statusCode)
  }

  // MARK: - JSON shapes

  private struct ListRecordsEnvelope: Decodable {
    let records: [RecordItem]
  }

  private struct RecordItem: Decodable {
    let value: BlueCatbirdChatDevice?

    enum CodingKeys: String, CodingKey { case value }

    init(from decoder: Decoder) throws {
      let container = try decoder.container(keyedBy: CodingKeys.self)
      // Lenient: a `value` that isn't a device record decodes to nil instead of throwing,
      // so one foreign/legacy record can't poison the whole batch.
      value = try? container.decode(BlueCatbirdChatDevice.self, forKey: .value)
    }
  }
}
