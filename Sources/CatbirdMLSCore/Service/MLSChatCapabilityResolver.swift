import Foundation
#if DEBUG
@_spi(Fixtures) import Petrel
#else
import Petrel
#endif

/// Why an account cannot take part in encrypted chat yet. Each case is a fact about the
/// account's own published state, read successfully.
public enum MLSChatIncapableReason: String, Error, Sendable, Equatable, CaseIterable {
  /// The DID document has no usable `#atproto_pds` service.
  case invalidDIDDocument
  /// The DID document has no `#atproto_kem` Multikey verification method.
  case missingKEMKey
  /// The `#atproto_kem` verification method carries no public key.
  case emptyKEMKey
  /// The repository has no `blue.catbird.chat.declaration` record.
  case missingDeclaration
  /// The declaration record exists but is not a supported declaration.
  case invalidDeclaration
  /// The complete device listing holds no `blue.catbird.chat.device` record.
  case noDevices
}

/// Why a capability lookup could not reach an answer. Never cached.
public enum MLSChatCapabilityLookupFailure: String, Sendable, Equatable, CaseIterable {
  /// A request failed or timed out.
  case network
  /// The device listing could not be read to its end.
  case incompleteDeviceListing
  /// A response could not be read.
  case invalidResponse
}

/// Whether an account can be in an encrypted (MLS) chat.
public enum MLSChatCapability: Sendable, Equatable {
  case capable
  case incapable(MLSChatIncapableReason)
  case unknown(MLSChatCapabilityLookupFailure)

  public var isCapable: Bool {
    if case .capable = self { return true }
    return false
  }
}

/// Parsed `blue.catbird.chat.declaration.allowIncoming` policy (`2a`).
public enum MLSChatAllowIncomingPolicy: String, Sendable, Equatable, CaseIterable, Codable {
  case all
  case following
  case none
}

/// Full cached capability and incoming-invite policy result for viewer-aware Smart Split (`2a`).
public struct MLSChatCapabilityInfo: Sendable, Equatable {
  public let capability: MLSChatCapability
  public let allowIncoming: MLSChatAllowIncomingPolicy?

  public init(capability: MLSChatCapability, allowIncoming: MLSChatAllowIncomingPolicy?) {
    self.capability = capability
    self.allowIncoming = allowIncoming
  }

  public var isCapable: Bool { capability.isCapable }
}

/// The state of an account's `blue.catbird.chat.declaration/self` record.
public enum MLSChatDeclarationState: Sendable, Equatable {
  case valid
  case missing
  case invalid
}

/// Detailed state of an account's `blue.catbird.chat.declaration/self` record including its parsed
/// `allowIncoming` policy.
public enum MLSChatDeclarationDetails: Sendable, Equatable {
  case valid(allowIncoming: MLSChatAllowIncomingPolicy)
  case missing
  case invalid
}

/// Reads the public records a capability decision is made from. Throwing means the read did
/// not complete; returning means the account's published state was read.
public protocol MLSChatCapabilitySource: Sendable {
  /// The account's own DID document, freshly fetched.
  func didDocument(for did: String) async throws -> DIDDocument
  /// The account's chat declaration, read from `pds`.
  func declarationState(for did: String, pds: URL) async throws -> MLSChatDeclarationState
  /// The account's chat declaration and parsed `allowIncoming` policy, read from `pds`.
  func declarationDetails(for did: String, pds: URL) async throws -> MLSChatDeclarationDetails
  /// The number of device records in the account's complete device listing on `pds`.
  /// Throws when the listing cannot be read to its end.
  func deviceRecordCount(for did: String, pds: URL) async throws -> Int
}

public extension MLSChatCapabilitySource {
  func declarationDetails(for did: String, pds: URL) async throws -> MLSChatDeclarationDetails {
    switch try await declarationState(for: did, pds: pds) {
    case .valid: return .valid(allowIncoming: .all)
    case .missing: return .missing
    case .invalid: return .invalid
    }
  }
}

/// The error a source throws when a device listing could not be read completely.
public struct MLSChatIncompleteDeviceListing: Error, Sendable, Equatable {
  public init() {}
}

/// Decides whether an account can be in an encrypted chat:
/// a valid DID document with a non-empty `#atproto_kem` Multikey verification method, a valid
/// `blue.catbird.chat.declaration`, and at least one `blue.catbird.chat.device` record in a
/// complete listing.
///
/// Answers are cached per DID for `ttl`; a lookup that fails is never cached, so the next
/// request reads again. An "incapable" answer is therefore at most `ttl` old.
public actor MLSChatCapabilityResolver {
  public static let defaultTTL: TimeInterval = 120
  public static let defaultUnknownTTL: TimeInterval = 20

  public static let shared = MLSChatCapabilityResolver(source: MLSPublicChatCapabilitySource())

  private struct Entry {
    let info: MLSChatCapabilityInfo
    let storedAt: Date
  }

  private struct InFlightLookup {
    let id: UUID
    let task: Task<MLSChatCapabilityInfo, Never>
  }

  private let source: any MLSChatCapabilitySource
  private let ttl: TimeInterval
  private let unknownTTL: TimeInterval
  private let now: @Sendable () -> Date
  private var cache: [String: Entry] = [:]
  private var inFlight: [String: InFlightLookup] = [:]

  public init(
    source: any MLSChatCapabilitySource,
    ttl: TimeInterval = MLSChatCapabilityResolver.defaultTTL,
    unknownTTL: TimeInterval = MLSChatCapabilityResolver.defaultUnknownTTL,
    now: @escaping @Sendable () -> Date = { Date() }
  ) {
    self.source = source
    self.ttl = ttl
    self.unknownTTL = unknownTTL
    self.now = now
  }

  /// The capability and parsed `allowIncoming` policy of `did`. `forceRefresh` reads again even if
  /// a fresh answer is cached.
  public func capabilityInfo(
    for did: String, forceRefresh: Bool = false
  ) async -> MLSChatCapabilityInfo {
    let key = did.trimmingCharacters(in: .whitespacesAndNewlines)
    if !forceRefresh {
      if let entry = cache[key] {
        let entryTTL: TimeInterval
        if case .unknown = entry.info.capability {
          entryTTL = unknownTTL
        } else {
          entryTTL = ttl
        }
        if now().timeIntervalSince(entry.storedAt) < entryTTL {
          return entry.info
        }
      }
      if let active = inFlight[key] {
        return await active.task.value
      }
    }

    let lookupID = UUID()
    let source = self.source
    let task = Task<MLSChatCapabilityInfo, Never> {
      await Self.performLookUp(did: key, source: source)
    }
    inFlight[key] = InFlightLookup(id: lookupID, task: task)

    let result = await task.value
    // An invalidation or a newer lookup owns the cache after replacing this operation.
    guard inFlight[key]?.id == lookupID else {
      return result
    }
    inFlight.removeValue(forKey: key)
    switch result.capability {
    case .capable, .incapable:
      cache[key] = Entry(info: result, storedAt: now())
    case .unknown:
      if unknownTTL > 0 {
        cache[key] = Entry(info: result, storedAt: now())
      } else {
        cache.removeValue(forKey: key)
      }
    }
    return result
  }

  /// Capabilities and parsed `allowIncoming` policies for several accounts, read a few at a time.
  public func capabilityInfos(
    for dids: [String], forceRefresh: Bool = false
  ) async -> [String: MLSChatCapabilityInfo] {
    var results: [String: MLSChatCapabilityInfo] = [:]
    let unique = Array(Set(dids))
    var index = 0
    while index < unique.count {
      let batch = unique[index..<min(index + 6, unique.count)]
      index += batch.count
      await withTaskGroup(of: (String, MLSChatCapabilityInfo).self) { group in
        for did in batch {
          group.addTask {
            (did, await self.capabilityInfo(for: did, forceRefresh: forceRefresh))
          }
        }
        for await (did, info) in group {
          results[did] = info
        }
      }
    }
    return results
  }

  /// The capability of `did`. `forceRefresh` reads again even if a fresh answer is cached.
  public func capability(for did: String, forceRefresh: Bool = false) async -> MLSChatCapability {
    await capabilityInfo(for: did, forceRefresh: forceRefresh).capability
  }

  /// Capabilities for several accounts, read a few at a time.
  public func capabilities(
    for dids: [String], forceRefresh: Bool = false
  ) async -> [String: MLSChatCapability] {
    let infos = await capabilityInfos(for: dids, forceRefresh: forceRefresh)
    return infos.mapValues(\.capability)
  }

  /// Drops the cached answer for `did`.
  public func invalidate(did: String) {
    let key = did.trimmingCharacters(in: .whitespacesAndNewlines)
    cache.removeValue(forKey: key)
    inFlight.removeValue(forKey: key)
  }

  /// Drops every cached answer, for example after an account switch.
  public func invalidateAll() {
    cache.removeAll()
    inFlight.removeAll()
  }

  private static func performLookUp(
    did: String,
    source: any MLSChatCapabilitySource
  ) async -> MLSChatCapabilityInfo {
    guard !did.isEmpty, !did.contains("#"), (try? DID(didString: did)) != nil else {
      return MLSChatCapabilityInfo(capability: .incapable(.invalidDIDDocument), allowIncoming: nil)
    }
    let document: DIDDocument
    do {
      document = try await source.didDocument(for: did)
    } catch {
      return MLSChatCapabilityInfo(capability: .unknown(failure(for: error)), allowIncoming: nil)
    }
    guard document.id == did,
          let pds = try? MLSPublicPDSReader.currentPDS(in: document, did: did)
    else {
      return MLSChatCapabilityInfo(capability: .incapable(.invalidDIDDocument), allowIncoming: nil)
    }
    if let reason = kemKeyFailure(in: document, did: did) {
      let declaration = try? await source.declarationDetails(for: did, pds: pds)
      if case .some(.valid(let policy)) = declaration {
        return MLSChatCapabilityInfo(capability: .incapable(reason), allowIncoming: policy)
      }
      return MLSChatCapabilityInfo(capability: .incapable(reason), allowIncoming: nil)
    }
    // Issue both independent read-only PDS queries in parallel while preserving exact
    // declaration-before-devices evaluation precedence.
    async let declTask = source.declarationDetails(for: did, pds: pds)
    async let devTask = source.deviceRecordCount(for: did, pds: pds)
    let allowIncoming: MLSChatAllowIncomingPolicy
    do {
      switch try await declTask {
      case .valid(let policy):
        allowIncoming = policy
      case .missing:
        return MLSChatCapabilityInfo(
          capability: .incapable(.missingDeclaration), allowIncoming: nil)
      case .invalid:
        return MLSChatCapabilityInfo(
          capability: .incapable(.invalidDeclaration), allowIncoming: nil)
      }
    } catch {
      return MLSChatCapabilityInfo(capability: .unknown(failure(for: error)), allowIncoming: nil)
    }
    do {
      let count = try await devTask
      return count > 0
        ? MLSChatCapabilityInfo(capability: .capable, allowIncoming: allowIncoming)
        : MLSChatCapabilityInfo(capability: .incapable(.noDevices), allowIncoming: allowIncoming)
    } catch is MLSChatIncompleteDeviceListing {
      return MLSChatCapabilityInfo(
        capability: .unknown(.incompleteDeviceListing), allowIncoming: allowIncoming)
    } catch {
      return MLSChatCapabilityInfo(
        capability: .unknown(failure(for: error)), allowIncoming: allowIncoming)
    }
  }

  /// Checks the parts of a DID document encrypted chat needs, returning its PDS endpoint.
  public static func evaluate(
    document: DIDDocument, did: String
  ) -> Result<URL, MLSChatIncapableReason> {
    guard document.id == did,
          let pds = try? MLSPublicPDSReader.currentPDS(in: document, did: did)
    else { return .failure(.invalidDIDDocument) }
    if let reason = kemKeyFailure(in: document, did: did) {
      return .failure(reason)
    }
    return .success(pds)
  }

  private static func kemKeyFailure(in document: DIDDocument, did: String) -> MLSChatIncapableReason? {
    let kem = document.verificationMethod.first {
      ($0.id == "#atproto_kem" || $0.id == "\(did)#atproto_kem")
        && $0.type == "Multikey"
        && $0.controller == did
    }
    guard let kem else { return .missingKEMKey }
    guard !kem.publicKeyMultibase.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else {
      return .emptyKEMKey
    }
    return nil
  }

  static func failure(for error: Error) -> MLSChatCapabilityLookupFailure {
    if error is MLSChatIncompleteDeviceListing { return .incompleteDeviceListing }
    if error is URLError || error is CancellationError { return .network }
    if let bounded = error as? MLSBoundedURLSession.BoundedFetchError {
      if case .timedOut = bounded { return .network }
      return .invalidResponse
    }
    if let reader = error as? MLSPublicPDSReader.ReaderError, case .httpStatus = reader {
      return .network
    }
    if error is SpaceHostResolutionError { return .network }
    return .invalidResponse
  }
}

/// Reads capability inputs from the account's own DID document and PDS, unauthenticated.
public struct MLSPublicChatCapabilitySource: MLSChatCapabilitySource {
  public init() {}

  public func didDocument(for did: String) async throws -> DIDDocument {
    try await MLSPublicPDSReader.fetchValidatedDIDDocument(did: did)
  }

  public func declarationState(for did: String, pds: URL) async throws -> MLSChatDeclarationState {
    switch try await declarationDetails(for: did, pds: pds) {
    case .valid: return .valid
    case .missing: return .missing
    case .invalid: return .invalid
    }
  }

  public func declarationDetails(
    for did: String, pds: URL
  ) async throws -> MLSChatDeclarationDetails {
    do {
      guard let declaration = try await MLSPublicPDSReader.fetchDeclaration(
        did: did, resolvePDS: { _ in pds })
      else {
        return .missing
      }
      guard let policy = MLSChatAllowIncomingPolicy(rawValue: declaration.allowIncoming) else {
        return .invalid
      }
      return .valid(allowIncoming: policy)
    } catch MLSPublicPDSReader.ReaderError.invalidResponse {
      return .invalid
    } catch is DecodingError {
      return .invalid
    }
  }

  public func deviceRecordCount(for did: String, pds: URL) async throws -> Int {
    do {
      return try await MLSPublicPDSReader.fetchAuthorizedDeviceRecords(
        did: did,
        resolvePDS: { _ in pds },
        limit: 1,
        maxPages: MLSPublicPDSReader.maxAuthorizedDevicePages,
        stopAfterFirstRecord: true
      ).count
    } catch MLSPublicPDSReader.ReaderError.invalidResponse {
      throw MLSChatIncompleteDeviceListing()
    }
  }
}
