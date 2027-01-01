import CatbirdMLS
import Foundation
#if DEBUG
@_spi(Fixtures) import Petrel
#else
import Petrel
#endif
import PetrelCatbird

/// Thin network transport implementing `PlatformTransport` and `PushFetchTransport` (`Spec §6.3`, `D1`, `Gate 7`, `A-3`, `A-5`, `I10`).
///
/// Preserves `Atproto-Space-Mac` and `Atproto-Space-Credential` headers verbatim across FFI,
/// blocks all `3xx` redirects, enforces SSRF/NSID checks, and never refreshes OAuth inside NSE (`I10`).
public final class PetrelPlatformTransport: PlatformTransport, PushFetchTransport, @unchecked Sendable {
  public static let maxHttpResponseBytes = 16 * 1024 * 1024
  public static let sendMessageNSID = "blue.catbird.chat.sendMessage"
  /// Maximum age (`38s`, strictly `< 40s`) for a single-use pre-warmed `sendMessage` service-auth
  /// token (`WP-4`). Leaves `>20s` clock-skew/transit margin inside a standard `60s` PDS `exp`.
  public static let maxPrewarmedServiceAuthAgeNanoseconds: UInt64 = 38_000_000_000

  private static let personalSpaceRouteTTLNanoseconds: UInt64 = 120_000_000_000
  private static let personalSpaceReadNSIDs: Set<String> = [
    "com.atproto.space.getRecord",
    "com.atproto.space.listRecords",
    "com.atproto.space.listRepoOps",
    "com.atproto.space.getRepo",
    "com.atproto.space.getLatestCommit",
    "com.atproto.space.getBlob",
    "com.atproto.space.getSpace",
    "com.atproto.space.listWriters",
  ]

  internal typealias ServiceAuthMinter = @Sendable (_ aud: String, _ lxm: String) async throws -> (accountDid: String, token: String)

  private struct PrewarmedServiceAuthSlot: Sendable {
    let token: String
    let accountDid: String
    let aud: String
    let mintedAtUptimeNs: UInt64
  }

  private struct CachedPersonalSpaceRoute: Sendable {
    let accountDid: String
    let sessionOrigin: URL
    let pds: URL
    let cachedAtUptimeNs: UInt64
  }

  private let atProtoClient: ATProtoClient?
  /// The account whose engine this transport serves. The app has one `ATProtoClient` that
  /// follows the active account, so after an account switch a request still in flight for
  /// the previous account would be signed with the new account's session. With a bound
  /// account, such a request is refused before any credential is minted.
  private let boundAccountDid: String?
  private let homeDsEndpoint: URL?
  /// The configured home DS hostname, exempt from the resolved-DNS and connected-peer checks
  /// (`MLSAddressPolicyExemption`). Built only from `homeDsEndpoint` as the app passes it.
  let firstPartyHosts: Set<String>
  private let homeDsDid: String
  private let ownPdsEndpoint: URL?
  private let boundedSession: MLSBoundedURLSession
  private let allowLoopbackForTesting: Bool
  private let httpOverride: (@Sendable (PlatformHttpRequest) throws -> PlatformHttpResponse)?
  private let serviceAuthMinter: ServiceAuthMinter?
  private let activeAccountDidProvider: (@Sendable () async throws -> String)?
  private let uptimeNanosecondsProvider: @Sendable () -> UInt64
  private let lock = NSLock()
  private var webSocketTask: URLSessionWebSocketTask?
  private var webSocketSession: URLSession?
  /// Single-use pre-warmed tokens, at most one per `lxm` NSID.
  private var prewarmedServiceAuth: [String: PrewarmedServiceAuthSlot] = [:]
  private var inFlightWarmTasks: [String: Task<Bool, Never>] = [:]
  private var prewarmGeneration: UInt64 = 0
  private var cachedPersonalSpaceRoute: CachedPersonalSpaceRoute?

  public init(
    atProtoClient: ATProtoClient? = nil,
    boundAccountDid: String? = nil,
    homeDsEndpoint: URL? = URL(string: "https://chat.catbird.blue"),
    homeDsDid: String = "did:web:chat.catbird.blue",
    ownPdsEndpoint: URL? = nil,
    actorDeviceId _: String? = nil,
    allowLoopbackForTesting: Bool = false,
    httpOverride: (@Sendable (PlatformHttpRequest) throws -> PlatformHttpResponse)? = nil
  ) {
    self.atProtoClient = atProtoClient
    self.boundAccountDid = boundAccountDid
    self.homeDsEndpoint = homeDsEndpoint
    self.firstPartyHosts = MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: homeDsEndpoint)
    self.homeDsDid = Self.stripDidFragment(homeDsDid)
    self.ownPdsEndpoint = ownPdsEndpoint
    self.boundedSession = .shared
    self.allowLoopbackForTesting = allowLoopbackForTesting
    self.httpOverride = httpOverride
    self.serviceAuthMinter = nil
    self.activeAccountDidProvider = nil
    self.uptimeNanosecondsProvider = { DispatchTime.now().uptimeNanoseconds }
  }

  init(
    atProtoClient: ATProtoClient? = nil,
    boundAccountDid: String? = nil,
    homeDsEndpoint: URL? = URL(string: "https://chat.catbird.blue"),
    homeDsDid: String = "did:web:chat.catbird.blue",
    ownPdsEndpoint: URL? = nil,
    actorDeviceId _: String? = nil,
    boundedSession: MLSBoundedURLSession,
    allowLoopbackForTesting: Bool = false,
    httpOverride: (@Sendable (PlatformHttpRequest) throws -> PlatformHttpResponse)? = nil,
    serviceAuthMinter: ServiceAuthMinter? = nil,
    activeAccountDidProvider: (@Sendable () async throws -> String)? = nil,
    uptimeNanosecondsProvider: @escaping @Sendable () -> UInt64 = { DispatchTime.now().uptimeNanoseconds }
  ) {
    self.atProtoClient = atProtoClient
    self.boundAccountDid = boundAccountDid
    self.homeDsEndpoint = homeDsEndpoint
    self.firstPartyHosts = MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: homeDsEndpoint)
    self.homeDsDid = Self.stripDidFragment(homeDsDid)
    self.ownPdsEndpoint = ownPdsEndpoint
    self.boundedSession = boundedSession
    self.allowLoopbackForTesting = allowLoopbackForTesting
    self.httpOverride = httpOverride
    self.serviceAuthMinter = serviceAuthMinter
    self.activeAccountDidProvider = activeAccountDidProvider
    self.uptimeNanosecondsProvider = uptimeNanosecondsProvider
  }

  public func executeHttp(request: PlatformHttpRequest) throws -> PlatformHttpResponse {
    do {
      return try executeHttpRaw(request: request)
    } catch {
      return Self.httpFailure(error)
    }
  }

  /// Refuses a request when the client's active account is not the one this transport was
  /// opened for. `bound == nil` (extensions, tests, token-override transports) checks nothing.
  static func requireBoundAccount(active: String, bound: String?) throws {
    guard let bound else { return }
    guard isSameCanonicalDid(active, bound) else {
      throw AuthError.noActiveAccount
    }
  }

  private static func isSameCanonicalDid(_ lhs: String, _ rhs: String) -> Bool {
    guard let canonicalLhs = try? MLSAppGroupStorage.canonicalizeAccountDid(lhs),
          let canonicalRhs = try? MLSAppGroupStorage.canonicalizeAccountDid(rhs)
    else {
      return false
    }
    return canonicalLhs == canonicalRhs
  }

  // A failed Swift callback cannot return a flat Rust error through UniFFI 0.28.
  // A synthetic failure response leaves the native operation unconfirmed and retryable when appropriate.
  static func httpFailure(_ error: Error) -> PlatformHttpResponse {
    let result: (UInt16, String, String)
    switch error {
    case is MLSOutboundHTTPValidator.ValidationError, CatbirdMLS.MlsError.InvalidInput,
         CatbirdMLS.MlsFfiError.InvalidInput,
         NetworkError.invalidURL, NetworkError.invalidRequest, NetworkError.badRequest:
      result = (400, "InvalidRequest", "The requested operation is not allowed.")
    case NetworkError.authenticationRequired, NetworkError.authenticationFailed, NetworkError.unauthorized,
         AuthError.noActiveAccount, AuthError.invalidCredentials, AuthError.authorizationFailed,
         NetworkError.expiredToken, NetworkError.oauthManagerNotSet, NetworkError.responseError(401),
         NetworkError.serverError(401, _):
      result = (401, "AuthenticationRequired", "This operation requires authentication.")
    case CatbirdMLS.MlsError.InsufficientPermissions, CatbirdMLS.MlsError.PendingDeviceAccess,
         CatbirdMLS.MlsFfiError.InsufficientPermissions, CatbirdMLS.MlsFfiError.PendingDeviceAccess,
         CatbirdMLS.MlsFfiError.ChannelAccessDenied, CatbirdMLS.MlsFfiError.PublicReadSpaceForbidden,
         NetworkError.securityViolation, NetworkError.responseError(403), NetworkError.serverError(403, _):
      result = (403, "Forbidden", "This account or device cannot perform the operation.")
    case CatbirdMLS.MlsFfiError.ChannelAuthRateLimited:
      result = (429, "RateLimitExceeded", "Channel authorization is temporarily rate-limited.")
    case MLSBoundedURLSession.BoundedFetchError.responseTooLarge, NetworkError.responseLimitExceeded:
      result = (413, "ResponseTooLarge", "The response exceeds the permitted size.")
    case let error as URLError where [.badURL, .unsupportedURL].contains(error.code):
      result = (400, "InvalidRequest", "The requested operation is not allowed.")
    case let error as URLError where error.code == .userAuthenticationRequired:
      result = (401, "AuthenticationRequired", "This operation requires authentication.")
    default:
      result = (503, "ServiceUnavailable", "No response was received. Retry to confirm the result.")
    }
    let body = Data("{\"error\":\"\(result.1)\",\"message\":\"\(result.2)\"}".utf8)
    return PlatformHttpResponse(status: result.0,
      headers: [PlatformHttpHeader(name: "content-type", value: "application/json")], body: body)
  }

  private struct ServiceAuthReplayContext: Sendable {
    let aud: String
    let nsid: String
  }

  private enum AuthenticatedExecutionPlan: Sendable {
    case performSync(URLRequest, replenishSendWarmup: Bool, replayContext: ServiceAuthReplayContext?)
    case performOverride(PlatformHttpRequest, replenishSendWarmup: Bool, replayContext: ServiceAuthReplayContext?)
    case completed(PlatformHttpResponse)
    case unhandled
  }

  /// True when `mls-ds` rejected a single-use `getServiceAuth` JWT as replayed (e.g. after a
  /// transparent HTTP/2 or HTTP/3 `URLSession` retry of an idempotent `GET`).
  static func isServiceAuthReplayResponse(status: Int, body: Data) -> Bool {
    guard status == 401, !body.isEmpty else { return false }
    if let obj = try? JSONSerialization.jsonObject(with: body) as? [String: Any],
       let error = obj["error"] as? String
    {
      return error == "ReplayDetected"
    }
    return false
  }

  /// Pre-warms a single-use (`<40s`, atomic `pop()`, zero reuse) `com.atproto.server.getServiceAuth`
  /// token for `blue.catbird.chat.sendMessage` in the background (`WP-4`).
  ///
  /// Safe to call repeatedly on room entry and composer focus: no-op when no `ATProtoClient` is
  /// attached, when a `<38s` token is already warm, or when a warm-up task is already in flight.
  public func warmSendServiceAuthIfNeeded() {
    _ = ensureServiceAuthWarmTask(nsid: Self.sendMessageNSID)
  }

  /// Awaits completion of a single-use (`<40s`) `sendMessage` service-auth pre-warm if needed.
  @discardableResult
  public func warmSendServiceAuthNow() async -> Bool {
    guard let task = ensureServiceAuthWarmTask(nsid: Self.sendMessageNSID) else {
      return hasFreshPrewarmedSendServiceAuth
    }
    return await task.value
  }

  /// Pre-warms one single-use token each for the read calls the first sync after a foreground
  /// transition makes (`getConversations`, `getEntries`), so that sync does not wait on a PDS
  /// `getServiceAuth` round trip. Same rules as the `sendMessage` slot: `<38s` age, atomic pop,
  /// `lxm`-scoped, never reused. Never runs inside an app extension (`I10`: the NSE must not
  /// mint or refresh credentials it does not need).
  public func warmForegroundReadServiceAuthIfNeeded() {
    guard !Self.isRunningInAppExtension else { return }
    for nsid in Self.foregroundWarmReadNSIDs {
      _ = ensureServiceAuthWarmTask(nsid: nsid)
    }
  }

  /// `lxm`s whose single-use token may be pre-warmed on foreground.
  static let foregroundWarmReadNSIDs: [String] = [
    "blue.catbird.chat.getConversations",
    "blue.catbird.chat.getEntries",
  ]

  private static let isRunningInAppExtension: Bool = Bundle.main.bundleURL.pathExtension == "appex"

  /// Evicts any pre-warmed service-auth token, cancels in-flight warm-up tasks, and clears
  /// cached Space PDS routing (called on background transition, sign-out, account switch, or close).
  public func invalidatePrewarmedServiceAuth() {
    lock.lock()
    prewarmGeneration &+= 1
    prewarmedServiceAuth.removeAll()
    cachedPersonalSpaceRoute = nil
    let tasks = Array(inFlightWarmTasks.values)
    inFlightWarmTasks.removeAll()
    lock.unlock()
    for task in tasks { task.cancel() }
  }

  internal var hasFreshPrewarmedSendServiceAuth: Bool {
    hasFreshPrewarmedServiceAuth(nsid: Self.sendMessageNSID)
  }

  internal func hasFreshPrewarmedServiceAuth(nsid: String) -> Bool {
    let nowNs = uptimeNanosecondsProvider()
    lock.lock()
    defer { lock.unlock() }
    guard let slot = prewarmedServiceAuth[nsid] else { return false }
    if nowNs >= slot.mintedAtUptimeNs,
       (nowNs - slot.mintedAtUptimeNs) < Self.maxPrewarmedServiceAuthAgeNanoseconds
    {
      return true
    }
    prewarmedServiceAuth[nsid] = nil
    return false
  }

  /// The in-flight warm-up for `nsid`, if any, so a request can await it instead of minting a
  /// second token for the same `lxm` while the first is still on its way.
  private func inFlightWarmTask(nsid: String) -> Task<Bool, Never>? {
    lock.withLock { inFlightWarmTasks[nsid] }
  }

  private func ensureServiceAuthWarmTask(nsid: String, ifGeneration expectedGeneration: UInt64? = nil) -> Task<Bool, Never>? {
    guard atProtoClient != nil || serviceAuthMinter != nil else { return nil }
    let nowNs = uptimeNanosecondsProvider()
    lock.lock()
    if let expectedGeneration, expectedGeneration != prewarmGeneration {
      lock.unlock()
      return nil
    }
    if let existing = prewarmedServiceAuth[nsid] {
      if nowNs >= existing.mintedAtUptimeNs,
         (nowNs - existing.mintedAtUptimeNs) < Self.maxPrewarmedServiceAuthAgeNanoseconds
      {
        lock.unlock()
        return nil
      }
      prewarmedServiceAuth[nsid] = nil
    }
    if let inFlight = inFlightWarmTasks[nsid] {
      lock.unlock()
      return inFlight
    }
    let capturedGeneration = prewarmGeneration
    let configuredAud = Self.serviceAuthAudience(forServiceDID: homeDsDid)
    let task = Task.detached(priority: .userInitiated) { [weak self] () -> Bool in
      guard let self, !Task.isCancelled else { return false }
      do {
        let minted = try await self.mintServiceAuthToken(aud: configuredAud, nsid: nsid)
        guard !Task.isCancelled else { return false }
        let receivedAtNs = self.uptimeNanosecondsProvider()
        return self.lock.withLock {
          if self.inFlightWarmTasks[nsid] != nil, self.prewarmGeneration == capturedGeneration {
            self.inFlightWarmTasks[nsid] = nil
            guard receivedAtNs >= nowNs,
                  receivedAtNs - nowNs < Self.maxPrewarmedServiceAuthAgeNanoseconds
            else { return false }
            if self.prewarmedServiceAuth[nsid] == nil {
              self.prewarmedServiceAuth[nsid] = PrewarmedServiceAuthSlot(
                token: minted.token,
                accountDid: minted.accountDid,
                aud: configuredAud,
                mintedAtUptimeNs: nowNs
              )
            }
            return true
          }
          return false
        }
      } catch {
        self.lock.withLock {
          if self.prewarmGeneration == capturedGeneration {
            self.inFlightWarmTasks[nsid] = nil
          }
        }
        return false
      }
    }
    inFlightWarmTasks[nsid] = task
    lock.unlock()
    return task
  }

  /// Atomically removes and validates the single pre-warmed service-auth token for `nsid`.
  /// Unconditionally clears the slot on first touch so a `jti` can NEVER be returned twice (`ENFORCE_JTI=true`).
  private func popPrewarmedServiceAuthToken(
    nsid: String,
    expectedAccountDid: String?,
    expectedAud: String
  ) -> String? {
    let nowNs = uptimeNanosecondsProvider()
    lock.lock()
    guard let slot = prewarmedServiceAuth.removeValue(forKey: nsid) else {
      lock.unlock()
      return nil
    }
    lock.unlock()

    guard !slot.token.isEmpty,
          slot.aud == expectedAud,
          expectedAccountDid == nil || slot.accountDid.caseInsensitiveCompare(expectedAccountDid!) == .orderedSame,
          nowNs >= slot.mintedAtUptimeNs,
          (nowNs - slot.mintedAtUptimeNs) < Self.maxPrewarmedServiceAuthAgeNanoseconds
    else {
      return nil
    }
    return slot.token
  }

  private func mintServiceAuthToken(aud: String, nsid: String) async throws -> (accountDid: String, token: String) {
    if let serviceAuthMinter {
      let minted = try await serviceAuthMinter(aud, nsid)
      do {
        try Self.requireBoundAccount(active: minted.accountDid, bound: boundAccountDid)
      } catch {
        invalidatePrewarmedServiceAuth()
        throw error
      }
      guard !minted.token.isEmpty else {
        throw NetworkError.authenticationRequired
      }
      return minted
    }
    guard let atProtoClient else {
      throw NetworkError.authenticationRequired
    }
    let activeDid = try await atProtoClient.getDid()
    do {
      try Self.requireBoundAccount(active: activeDid, bound: boundAccountDid)
    } catch {
      invalidatePrewarmedServiceAuth()
      throw error
    }
    let parsedNsid = try MLSOutboundHTTPValidator.cachedOrParsedNSID(nsid)
    let (code, authOut) = try await atProtoClient.com.atproto.server.getServiceAuth(
      input: .init(
        aud: aud,
        exp: nil,
        lxm: parsedNsid
      )
    )
    guard (200..<300).contains(code), let token = authOut?.token, !token.isEmpty else {
      if code == 403 { throw NetworkError.securityViolation }
      if (400..<500).contains(code) && code != 429 { throw NetworkError.authenticationRequired }
      if (200..<300).contains(code) { throw NetworkError.authenticationRequired }
      throw NetworkError.requestFailed
    }
    return (accountDid: activeDid, token: token)
  }

  private func resolveCachedPersonalSpaceRoute(
    client: ATProtoClient,
    did: String
  ) async throws -> (sessionOrigin: URL, pds: URL) {
    let nowNs = uptimeNanosecondsProvider()
    let (generation, cachedRoute) = lock.withLock { (prewarmGeneration, cachedPersonalSpaceRoute) }
    if let cached = cachedRoute,
       cached.accountDid.caseInsensitiveCompare(did) == .orderedSame,
       nowNs >= cached.cachedAtUptimeNs,
       (nowNs - cached.cachedAtUptimeNs) < Self.personalSpaceRouteTTLNanoseconds
    {
      return (cached.sessionOrigin, cached.pds)
    }

    let sessionOrigin = await client.networkService.baseURL
    let pds = try await client.resolveDIDToPDSURL(did: did)
    try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(pds)

    try lock.withLock {
      guard prewarmGeneration == generation else { throw AuthError.noActiveAccount }
      cachedPersonalSpaceRoute = CachedPersonalSpaceRoute(
        accountDid: did,
        sessionOrigin: sessionOrigin,
        pds: pds,
        cachedAtUptimeNs: uptimeNanosecondsProvider()
      )
    }
    return (sessionOrigin, pds)
  }

  func executeHttpRaw(request: PlatformHttpRequest) throws -> PlatformHttpResponse {
    precondition(!Thread.isMainThread, "PetrelPlatformTransport.executeHttp must never block the main thread")
    if let httpOverride, serviceAuthMinter == nil {
      return try httpOverride(request)
    }

    guard let url = URL(string: request.url),
          let parsedComponents = URLComponents(url: url, resolvingAgainstBaseURL: false)
    else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid request URL: \(request.url)")
    }
    let extractedNsid = Self.extractXrpcNsid(from: parsedComponents)
    let mailboxKeysDeletionRepo: String? = extractedNsid == MLSOutboundHTTPValidator.deleteRecordNSID
      ? try MLSOutboundHTTPValidator.mailboxKeysDeletionRepo(method: request.method, body: request.body)
      : nil
    try validateOutboundURLAndNSID(
      url,
      components: parsedComponents,
      extractedNsid: extractedNsid,
      method: request.method,
      permittingMailboxKeysDeletion: mailboxKeysDeletionRepo != nil
    )

    var urlRequest = URLRequest(url: url)
    urlRequest.httpMethod = request.method
    urlRequest.httpBody = request.body
    urlRequest.timeoutInterval = 20.0
    var hasAuthorizationHeader = false
    var disableLocalCache = extractedNsid == "com.atproto.space.getDelegationToken"
    for header in request.headers {
      if header.name.caseInsensitiveCompare("Authorization") == .orderedSame {
        hasAuthorizationHeader = true
      }
      if header.name.caseInsensitiveCompare("x-catbird-no-dedup") == .orderedSame {
        disableLocalCache = true
      }
      urlRequest.setValue(header.value, forHTTPHeaderField: header.name)
    }
    if disableLocalCache {
      // Single-use OD-1C delegation tokens (`jti` spent on first redemption) must never be
      // served from URLCache or coalesced across retries/concurrent callers.
      urlRequest.cachePolicy = .reloadIgnoringLocalCacheData
    }

    // Account-session XRPCs use Petrel's gateway. A personal Space read carries native
    // proof of possession for the writer DID and must go directly to that DID's PDS.
    if let client = atProtoClient, let authorization = urlRequest.value(forHTTPHeaderField: "Authorization"),
       authorization.hasPrefix("Atproto-Space-Credential ") {
      let immutable = urlRequest
      let boundAccountDid = self.boundAccountDid
      let direct = try Self.runAsyncAuthBridge(timeoutSeconds: 25) { () -> URLRequest in
        let did = try await client.getDid()
        do {
          try Self.requireBoundAccount(active: did, bound: boundAccountDid)
        } catch {
          self.invalidatePrewarmedServiceAuth()
          throw error
        }
        let route = try await self.resolveCachedPersonalSpaceRoute(client: client, did: did)
        var rewritten = immutable
        rewritten.url = try Self.personalSpaceReadURL(
          for: immutable,
          components: parsedComponents,
          extractedNsid: extractedNsid,
          accountDID: did,
          sessionOrigin: route.sessionOrigin,
          pds: route.pds
        )
        return rewritten
      }.get()
      let (data, http) = try self.boundedSession.performSync(
        for: direct,
        maxBytes: Self.maxHttpResponseBytes,
        timeoutSeconds: 25.0,
        exemptHosts: self.firstPartyHosts
      )
      return Self.makePlatformHttpResponse(data: data, http: http)
    }

    if !hasAuthorizationHeader, (self.atProtoClient != nil || self.serviceAuthMinter != nil) {
      let immutableRequest = urlRequest
      let rawRequest = request
      let dsNsid = Self.deliveryServiceMethod(for: url, extractedNsid: extractedNsid, home: self.homeDsEndpoint)
      let generation = lock.withLock { prewarmGeneration }
      let configuredAud = Self.serviceAuthAudience(forServiceDID: self.homeDsDid)
      let boundAccountDid = self.boundAccountDid
      let useHttpOverride = self.httpOverride != nil
      let plan = try Self.runAsyncAuthBridge(timeoutSeconds: 25.0) { () -> AuthenticatedExecutionPlan in
        if let nsid = dsNsid {
          let token: String
          let isSendMessage = (nsid == Self.sendMessageNSID)
          if isSendMessage {
            let activeDid: String?
            if let activeAccountDidProvider = self.activeAccountDidProvider {
              let resolved = try await activeAccountDidProvider()
              do {
                try Self.requireBoundAccount(active: resolved, bound: boundAccountDid)
              } catch {
                self.invalidatePrewarmedServiceAuth()
                throw error
              }
              activeDid = resolved
            } else if let atProtoClient = self.atProtoClient, self.serviceAuthMinter == nil {
              let resolved = try await atProtoClient.getDid()
              do {
                try Self.requireBoundAccount(active: resolved, bound: boundAccountDid)
              } catch {
                self.invalidatePrewarmedServiceAuth()
                throw error
              }
              activeDid = resolved
            } else {
              activeDid = boundAccountDid
            }
            if let popped = self.popPrewarmedServiceAuthToken(
              nsid: nsid,
              expectedAccountDid: activeDid,
              expectedAud: configuredAud
            ) {
              token = popped
            } else {
              token = try await self.mintServiceAuthToken(aud: configuredAud, nsid: nsid).token
            }
          } else if Self.foregroundWarmReadNSIDs.contains(nsid) {
            // A foreground warm-up already on its way is awaited rather than raced with a
            // second mint. The popped token still passes the bound-account check: the slot
            // records the account that minted it, compared against the bound account here.
            if let inFlight = self.inFlightWarmTask(nsid: nsid) {
              _ = await inFlight.value
            }
            if let popped = self.popPrewarmedServiceAuthToken(
              nsid: nsid,
              expectedAccountDid: boundAccountDid,
              expectedAud: configuredAud
            ) {
              token = popped
            } else {
              token = try await self.mintServiceAuthToken(aud: configuredAud, nsid: nsid).token
            }
          } else {
            token = try await self.mintServiceAuthToken(aud: configuredAud, nsid: nsid).token
          }

          let replayContext: ServiceAuthReplayContext? =
            rawRequest.method.uppercased() == "GET"
            ? ServiceAuthReplayContext(aud: configuredAud, nsid: nsid)
            : nil
          if useHttpOverride {
            var updatedHeaders = rawRequest.headers
            updatedHeaders.append(PlatformHttpHeader(name: "Authorization", value: "Bearer \(token)"))
            return .performOverride(
              PlatformHttpRequest(
                method: rawRequest.method,
                url: rawRequest.url,
                headers: updatedHeaders,
                body: rawRequest.body
              ),
              replenishSendWarmup: isSendMessage,
              replayContext: replayContext
            )
          }
          var authedRequest = immutableRequest
          authedRequest.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
          return .performSync(authedRequest, replenishSendWarmup: isSendMessage, replayContext: replayContext)
        }
        guard let atProtoClient = self.atProtoClient else {
          return .unhandled
        }
        if boundAccountDid != nil {
          do {
            try Self.requireBoundAccount(active: try await atProtoClient.getDid(), bound: boundAccountDid)
          } catch {
            self.invalidatePrewarmedServiceAuth()
            throw error
          }
        }
        let clientBaseURL = await atProtoClient.networkService.baseURL
        if Self.sameOrigin(url, clientBaseURL) {
          if let mailboxKeysDeletionRepo, try await atProtoClient.getDid() != mailboxKeysDeletionRepo {
            throw MLSOutboundHTTPValidator.ValidationError.disallowedNSID(MLSOutboundHTTPValidator.deleteRecordNSID)
          }
          let (data, http) = try await atProtoClient.networkService.performRequestReturningHTTPErrorResponses(
            immutableRequest,
            skipTokenRefresh: false
          )
          return .completed(Self.makePlatformHttpResponse(data: data, http: http))
        }
        return .unhandled
      }.get()

      switch plan {
      case let .performSync(authedRequest, replenishSendWarmup, replayContext):
        var (data, http) = try self.boundedSession.performSync(
          for: authedRequest,
          maxBytes: Self.maxHttpResponseBytes,
          timeoutSeconds: 25.0,
          exemptHosts: self.firstPartyHosts
        )
        if let replayContext, Self.isServiceAuthReplayResponse(status: http.statusCode, body: data) {
          let freshToken = try Self.runAsyncAuthBridge(timeoutSeconds: 25.0) {
            try await self.mintServiceAuthToken(aud: replayContext.aud, nsid: replayContext.nsid).token
          }.get()
          var retryRequest = authedRequest
          retryRequest.cachePolicy = .reloadIgnoringLocalCacheData
          retryRequest.setValue("Bearer \(freshToken)", forHTTPHeaderField: "Authorization")
          (data, http) = try self.boundedSession.performSync(
            for: retryRequest,
            maxBytes: Self.maxHttpResponseBytes,
            timeoutSeconds: 25.0,
            exemptHosts: self.firstPartyHosts
          )
        }
        if replenishSendWarmup, http.statusCode < 400 {
          _ = self.ensureServiceAuthWarmTask(nsid: Self.sendMessageNSID, ifGeneration: generation)
        }
        return Self.makePlatformHttpResponse(data: data, http: http)
      case let .performOverride(authedRawRequest, replenishSendWarmup, replayContext):
        guard let httpOverride = self.httpOverride else { break }
        var response = try httpOverride(authedRawRequest)
        if let replayContext, Self.isServiceAuthReplayResponse(status: Int(response.status), body: response.body) {
          let freshToken = try Self.runAsyncAuthBridge(timeoutSeconds: 25.0) {
            try await self.mintServiceAuthToken(aud: replayContext.aud, nsid: replayContext.nsid).token
          }.get()
          var retryHeaders = authedRawRequest.headers.filter { $0.name.caseInsensitiveCompare("Authorization") != .orderedSame }
          retryHeaders.append(PlatformHttpHeader(name: "Authorization", value: "Bearer \(freshToken)"))
          response = try httpOverride(
            PlatformHttpRequest(
              method: authedRawRequest.method,
              url: authedRawRequest.url,
              headers: retryHeaders,
              body: authedRawRequest.body
            )
          )
        }
        if replenishSendWarmup, response.status < 400 {
          _ = self.ensureServiceAuthWarmTask(nsid: Self.sendMessageNSID, ifGeneration: generation)
        }
        return response
      case let .completed(directResponse):
        return directResponse
      case .unhandled:
        break
      }
    }
    // A mailboxKeys deletion only runs against the signed-in account's own PDS session.
    if mailboxKeysDeletionRepo != nil {
      throw MLSOutboundHTTPValidator.ValidationError.disallowedNSID(MLSOutboundHTTPValidator.deleteRecordNSID)
    }

    if let httpOverride {
      return try httpOverride(request)
    }
    let (data, http) = try self.boundedSession.performSync(
      for: urlRequest,
      maxBytes: Self.maxHttpResponseBytes,
      timeoutSeconds: 25.0,
      exemptHosts: self.firstPartyHosts
    )
    return Self.makePlatformHttpResponse(data: data, http: http)
  }

  public func connectRealtimeStream(homeDsEndpoint: String, cursorSeq: Int64?) throws {
    try Self.mapCallbackError {
      guard let baseURL = URL(string: homeDsEndpoint) else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid homeDsEndpoint: \(homeDsEndpoint)")
      }
      if !self.allowLoopbackForTesting {
        try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(baseURL)
        // The configured home DS is exempt; a value Rust supplies that equals it by name is
        // the same server. Any other host is resolved and checked (MLSWebSocketAddressGuard).
        if MLSWebSocketAddressGuard.isActive {
          try MLSWebSocketAddressGuard.validate(baseURL, exemptHosts: self.firstPartyHosts)
        }
      }

      var components = URLComponents(url: baseURL, resolvingAgainstBaseURL: false)
      components?.scheme = (baseURL.scheme == "http" && self.allowLoopbackForTesting) ? "ws" : "wss"
      components?.path = "/xrpc/blue.catbird.chat.subscribeEvents"
      if let cursorSeq {
        components?.queryItems = [URLQueryItem(name: "cursor", value: String(cursorSeq))]
      }
      guard let wsURL = components?.url else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Failed to construct realtime WebSocket URL")
      }

      self.lock.lock()
      defer { self.lock.unlock() }
      self.webSocketTask?.cancel(with: .goingAway, reason: nil)
      self.webSocketSession?.invalidateAndCancel()

      let config = URLSessionConfiguration.ephemeral
      config.httpCookieStorage = nil
      config.urlCredentialStorage = nil
      let session: URLSession
      #if DEBUG && canImport(Network) && canImport(Security)
      if let fixture = DebugFixtureTransport.current {
        guard fixture.permits(baseURL) else { throw URLError(.unsupportedURL) }
        session = try fixture.makeSession()
      } else {
        session = URLSession(configuration: config, delegate: self.webSocketDelegate(), delegateQueue: nil)
      }
      #else
      session = URLSession(configuration: config, delegate: self.webSocketDelegate(), delegateQueue: nil)
      #endif
      let task = session.webSocketTask(with: wsURL)
      self.webSocketSession = session
      self.webSocketTask = task
      task.resume()
    }
  }

  private func webSocketDelegate() -> MLSWebSocketSessionDelegate {
    MLSWebSocketSessionDelegate(exemptHosts: self.firstPartyHosts)
  }

  public func disconnectRealtimeStream() throws {
    try Self.mapCallbackError {
      self.lock.lock()
      let task = self.webSocketTask
      let session = self.webSocketSession
      self.webSocketTask = nil
      self.webSocketSession = nil
      self.lock.unlock()

      task?.cancel(with: .normalClosure, reason: nil)
      session?.invalidateAndCancel()
    }
  }

  // MARK: - PushFetchTransport (Zero OAuth Refresh, I10 < 2s Budget)

  public func fetchMissingEntries(
    canonicalQuery: String,
    readHeaders: [PlatformHttpHeader],
    chatDpopToken: String
  ) throws -> PushFetchBundle {
    try Self.mapCallbackError {
      precondition(!Thread.isMainThread, "PetrelPlatformTransport.fetchMissingEntries must never block the main thread")
      let trimmedToken = chatDpopToken.trimmingCharacters(in: .whitespacesAndNewlines)
      guard !trimmedToken.isEmpty else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Missing cached chat-dpop token")
      }
      guard let base = self.homeDsEndpoint else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Missing home DS endpoint")
      }
      if !self.allowLoopbackForTesting {
        try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(base)
      }

      let endpoint = base.appendingPathComponent("xrpc/blue.catbird.chat.getEntries")
      guard !canonicalQuery.isEmpty,
            let url = URL(string: endpoint.absoluteString + "?" + canonicalQuery),
            let components = URLComponents(url: url, resolvingAgainstBaseURL: false),
            components.fragment == nil,
            components.percentEncodedQuery == canonicalQuery else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Malformed signed getEntries query")
      }
      let expected: Set<String> = ["catbird-chat-read", "catbird-chat-read-signature"]
      guard readHeaders.count == expected.count,
            Set(readHeaders.map { $0.name.lowercased() }) == expected,
            readHeaders.allSatisfy({ !$0.value.isEmpty }) else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Missing signed getEntries proof")
      }

      var req = URLRequest(url: url)
      for header in readHeaders {
        req.setValue(header.value, forHTTPHeaderField: header.name)
      }
      req.httpMethod = "GET"
      req.timeoutInterval = 1.5
      let authHeader: String
      if trimmedToken.lowercased().hasPrefix("bearer ") || trimmedToken.lowercased().hasPrefix("dpop ") {
        authHeader = trimmedToken
      } else {
        authHeader = "Bearer \(trimmedToken)"
      }
      req.setValue(authHeader, forHTTPHeaderField: "Authorization")

      do {
        let (data, http) = try self.boundedSession.performSync(
          for: req,
          maxBytes: MLSBoundedURLSession.labyrinthMaxBytes,
          timeoutSeconds: 1.6,
          exemptHosts: self.firstPartyHosts
        )
        guard (200..<300).contains(http.statusCode) else {
          throw CatbirdMLS.MlsError.Internal(message: "Push getEntries returned HTTP \(http.statusCode)")
        }
        return try Self.decodePushGetEntriesBundle(from: data)
      } catch let mlsErr as CatbirdMLS.MlsError {
        throw mlsErr
      } catch let err as MLSBoundedURLSession.BoundedFetchError {
        if case .timedOut = err {
          throw CatbirdMLS.MlsError.Internal(message: "Push catch-up timed out (I10 < 2s budget)")
        }
        throw CatbirdMLS.MlsError.Internal(message: err.localizedDescription)
      } catch {
        throw CatbirdMLS.MlsError.Internal(message: error.localizedDescription)
      }
    }
  }

  public func getAuthorizedDeviceKeys(
    did: String,
    chatDpopToken _: String?
  ) throws -> [AuthorizedPeerDeviceKey] {
    try Self.mapCallbackError {
      precondition(!Thread.isMainThread, "PetrelPlatformTransport.getAuthorizedDeviceKeys must never block the main thread")
      do {
        let records = try MLSPublicPDSReader.fetchAuthorizedDeviceRecordsSync(
          did: did,
          boundedSession: self.boundedSession,
          timeoutSeconds: 1.5
        )
        return records.map { record in
          let deviceId = record.uri.split(separator: "/").last.map(String.init) ?? record.uri
          return AuthorizedPeerDeviceKey(
            did: did,
            deviceId: deviceId,
            signaturePublicKey: record.publicKey
          )
        }
      } catch let err as MLSBoundedURLSession.BoundedFetchError {
        if case .timedOut = err {
          throw CatbirdMLS.MlsError.Internal(message: "Authorized device key fetch timed out")
        }
        throw CatbirdMLS.MlsError.Internal(message: err.localizedDescription)
      } catch {
        throw CatbirdMLS.MlsError.Internal(message: error.localizedDescription)
      }
    }
  }

  // MARK: - Canonical `blue.catbird.chat.getEntries` & Fixture Wire Decoding

  static func decodePushGetEntriesBundle(from data: Data) throws -> PushFetchBundle {
    guard let root = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any],
          let rawEntries = root["entries"] as? [[String: Any]]
    else {
      throw CatbirdMLS.MlsError.Internal(message: "Malformed getEntries JSON response")
    }

    var fetchedEntries: [FetchedPushEntry] = []
    fetchedEntries.reserveCapacity(rawEntries.count)
    var latestSnapshot: FetchedMetadataSnapshot? = decodeMetadataSnapshotObject(
      root["metadataSnapshot"] as? [String: Any]
    )

    for raw in rawEntries {
      let seq = parseInt64(raw["seq"]) ?? 0
      let rawType = raw["$type"] as? String
      let signedRequestDict: [String: Any]? = if let dict = raw["signedRequest"] as? [String: Any] {
        dict
      } else if let str = raw["signedRequest"] as? String,
                let parsed = (try? JSONSerialization.jsonObject(with: Data(str.utf8))) as? [String: Any]
      {
        parsed
      } else {
        nil
      }
      let signedBody = signedRequestDict?["body"] as? [String: Any]
      let signedRequestData: Data? = if let signedRequestDict {
        try? JSONSerialization.data(withJSONObject: signedRequestDict, options: [.sortedKeys])
      } else if let rawString = raw["signedRequest"] as? String,
                rawString.trimmingCharacters(in: .whitespacesAndNewlines).hasPrefix("{")
      {
        Data(rawString.utf8)
      } else {
        nil
      }
      let sequencerReceiptData: Data? = if let receiptDict = raw["sequencerReceipt"] as? [String: Any] {
        try? JSONSerialization.data(withJSONObject: receiptDict, options: [.sortedKeys])
      } else if let receiptString = raw["sequencerReceipt"] as? String,
                receiptString.trimmingCharacters(in: .whitespacesAndNewlines).hasPrefix("{")
      {
        Data(receiptString.utf8)
      } else {
        nil
      }

      let entryKind = resolveEntryKind(raw: raw, rawType: rawType)
      let priorEpoch = parseInt64((signedBody?["prior"] as? [String: Any])?["epoch"])
      let nextEpoch = parseInt64((signedBody?["next"] as? [String: Any])?["epoch"])
      let epoch = parseInt64(raw["epoch"])
        ?? parseInt64(signedBody?["epoch"])
        ?? priorEpoch
        ?? nextEpoch
        ?? 0

      let senderDid = (raw["senderDid"] as? String)
        ?? (raw["sender_did"] as? String)
        ?? (signedBody?["actorDid"] as? String)
        ?? ""

      let entryId = (raw["entryId"] as? String)
        ?? (raw["messageId"] as? String)
        ?? (raw["message_id"] as? String)
        ?? (signedBody?["messageId"] as? String)
        ?? "entry-\(seq)"

      let payloadPruned = (raw["payloadPruned"] as? Bool) == true
      let mlsBytes: Data
      if payloadPruned {
        mlsBytes = Data()
      } else {
        let appMsg = signedBody?["applicationMessage"] as? [String: Any]
        let commitObj = signedBody?["commit"] as? [String: Any]
        mlsBytes = decodeBytesField(appMsg?["bytes"])
          ?? decodeBytesField(commitObj?["bytes"])
          ?? decodeBytesField(signedBody?["ciphertext"])
          ?? decodeBytesField(raw["mlsBytes"])
          ?? decodeBytesField(raw["ciphertext"])
          ?? Data()
      }

      if let bodySnapshot = decodeMetadataSnapshotObject(signedBody?["metadataSnapshot"] as? [String: Any]) {
        latestSnapshot = bodySnapshot
      }

      fetchedEntries.append(
        FetchedPushEntry(
          entryId: entryId,
          seq: seq,
          epoch: epoch,
          entryKind: entryKind,
          senderDid: senderDid,
          mlsBytes: mlsBytes,
          signedRequest: signedRequestData,
          sequencerReceipt: sequencerReceiptData
        )
      )
    }

    return PushFetchBundle(
      entries: fetchedEntries,
      metadataSnapshot: latestSnapshot,
      authorizedDeviceKeys: []
    )
  }

  private static func resolveEntryKind(raw: [String: Any], rawType: String?) -> String {
    if let explicit = (raw["entryKind"] as? String) ?? (raw["entry_kind"] as? String), !explicit.isEmpty {
      return explicit
    }
    guard let rawType else { return "application" }
    let fragment = rawType.split(separator: "#").last.map(String.init) ?? rawType
    switch fragment {
    case "applicationEntry":
      return "application"
    case "commitEntry":
      return "commit"
    case "leafRecoveryFulfillmentEntry", "leaveCommitFulfillmentEntry":
      return String(fragment.dropLast("Entry".count))
    case "metadataEntry":
      return "metadata"
    default:
      if fragment.hasSuffix("Entry") {
        return String(fragment.dropLast("Entry".count))
      }
      return fragment
    }
  }

  private static func decodeMetadataSnapshotObject(_ obj: [String: Any]?) -> FetchedMetadataSnapshot? {
    guard let obj,
          let metadataVersion = parseInt64(obj["metadataVersion"]),
          let ciphertext = decodeBytesField(obj["ciphertext"])
    else {
      return nil
    }
    let epoch = parseInt64(obj["epoch"])
      ?? parseInt64((obj["coordinate"] as? [String: Any])?["epoch"])
      ?? 0
    let nonce = decodeBytesField(obj["nonce"]) ?? Data(repeating: 0, count: 12)
    return FetchedMetadataSnapshot(
      epoch: epoch,
      metadataVersion: metadataVersion,
      nonce: nonce,
      ciphertext: ciphertext
    )
  }

  private static func decodeBytesField(_ value: Any?) -> Data? {
    if let dict = value as? [String: Any], let b64 = dict["$bytes"] as? String {
      return decodeFlexibleBase64(b64)
    }
    if let b64 = value as? String {
      return decodeFlexibleBase64(b64)
    }
    return nil
  }

  private static func decodeFlexibleBase64(_ raw: String) -> Data? {
    let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
    guard !trimmed.isEmpty else { return nil }
    if let direct = Data(base64Encoded: trimmed) {
      return direct
    }
    return Data(base64urlEncoded: trimmed)
  }

  private static func parseInt64(_ value: Any?) -> Int64? {
    if let i64 = value as? Int64 { return i64 }
    if let i = value as? Int { return Int64(i) }
    if let num = value as? NSNumber { return num.int64Value }
    if let str = value as? String { return Int64(str) }
    return nil
  }

  static func stripDidFragment(_ did: String) -> String {
    let trimmed = did.trimmingCharacters(in: .whitespacesAndNewlines)
    return trimmed.split(separator: "#", maxSplits: 1).first.map(String.init) ?? trimmed
  }

  private static func sameOrigin(_ lhs: URL, _ rhs: URL) -> Bool {
    MLSOutboundHTTPValidator.isSameOrigin(lhs, rhs)
  }

  private static func mapCallbackError<T>(_ operation: () throws -> T) throws -> T {
    do {
      return try operation()
    } catch let mlsErr as CatbirdMLS.MlsError {
      throw mlsErr
    } catch let valErr as MLSOutboundHTTPValidator.ValidationError {
      throw CatbirdMLS.MlsError.InvalidInput(message: valErr.localizedDescription)
    } catch {
      throw CatbirdMLS.MlsError.Internal(message: error.localizedDescription)
    }
  }

  static func personalSpaceReadURL(for request: URLRequest, accountDID: String, sessionOrigin: URL, pds: URL) throws -> URL {
    guard let source = request.url,
          let components = URLComponents(url: source, resolvingAgainstBaseURL: false)
    else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Personal Space read does not match the signed-in account")
    }
    return try personalSpaceReadURL(
      for: request,
      components: components,
      extractedNsid: extractXrpcNsid(from: components),
      accountDID: accountDID,
      sessionOrigin: sessionOrigin,
      pds: pds
    )
  }

  private static func personalSpaceReadURL(
    for request: URLRequest,
    components: URLComponents,
    extractedNsid: String?,
    accountDID: String,
    sessionOrigin: URL,
    pds: URL
  ) throws -> URL {
    guard request.httpMethod == "GET",
          let source = request.url,
          sameOrigin(source, sessionOrigin),
          let nsid = extractedNsid,
          personalSpaceReadNSIDs.contains(nsid),
          request.value(forHTTPHeaderField: "Atproto-Space-Audience") == accountDID,
          let query = components.percentEncodedQuery
    else { throw CatbirdMLS.MlsError.InvalidInput(message: "Personal Space read does not match the signed-in account") }
    try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(pds)
    let destination = pds.appendingPathComponent("xrpc").appendingPathComponent(nsid)
    guard var target = URLComponents(url: destination, resolvingAgainstBaseURL: false), pds.query == nil else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid personal Space endpoint")
    }
    target.percentEncodedQuery = query
    guard let result = target.url else { throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid personal Space URL") }
    return result
  }

  static func deliveryServiceMethod(for url: URL, home: URL?) -> String? {
    deliveryServiceMethod(for: url, extractedNsid: extractXrpcNsid(url), home: home)
  }

  private static func deliveryServiceMethod(for url: URL, extractedNsid: String?, home: URL?) -> String? {
    guard let home, sameOrigin(url, home), let nsid = extractedNsid,
          nsid.hasPrefix("blue.catbird.chat.") || nsid.hasPrefix("blue.catbird.partridge.")
    else { return nil }
    return nsid
  }

  private static func extractXrpcNsid(_ url: URL) -> String? {
    guard let components = URLComponents(url: url, resolvingAgainstBaseURL: false) else {
      return nil
    }
    return extractXrpcNsid(from: components)
  }

  private static func extractXrpcNsid(from components: URLComponents) -> String? {
    guard components.path.hasPrefix("/xrpc/") else {
      return nil
    }
    let nsid = String(components.path.dropFirst("/xrpc/".count))
    return nsid.isEmpty ? nil : nsid
  }

  private static func makePlatformHttpResponse(data: Data, http: HTTPURLResponse) -> PlatformHttpResponse {
    var headers: [PlatformHttpHeader] = []
    for (rawKey, rawVal) in http.allHeaderFields {
      if let name = rawKey as? String, let value = rawVal as? String {
        headers.append(PlatformHttpHeader(name: name, value: value))
      }
    }
    return PlatformHttpResponse(
      status: UInt16(clamping: http.statusCode),
      headers: headers,
      body: data
    )
  }

  private static func runAsyncAuthBridge<T: Sendable>(
    timeoutSeconds: TimeInterval,
    _ operation: @escaping @Sendable () async throws -> T
  ) -> Result<T, Error> {
    let box = AsyncAuthBridgeBox<T>()
    let task = Task {
      // Result's async catching initializer needs Swift 6.2; the FFI
      // release runner builds with an older toolchain.
      let outcome: Result<T, Error>
      do {
        outcome = .success(try await operation())
      } catch {
        outcome = .failure(error)
      }
      box.complete(outcome)
    }
    let nanos = Int64(max(1.0, timeoutSeconds * 1_000_000_000.0))
    if box.sema.wait(timeout: .now() + .nanoseconds(Int(clamping: nanos))) == .timedOut {
      task.cancel()
      return .failure(CatbirdMLS.MlsError.Internal(message: "Authenticated HTTP bridge timed out"))
    }
    return box.readResult() ?? .failure(CatbirdMLS.MlsError.Internal(message: "Authenticated HTTP bridge missing result"))
  }

  private func validateOutboundURLAndNSID(
    _ url: URL,
    components: URLComponents,
    extractedNsid: String?,
    method: String,
    permittingMailboxKeysDeletion: Bool
  ) throws {
    if !allowLoopbackForTesting {
      try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(
        url,
        preparsedComponents: components
      )
    }
    if let rawQuery = components.percentEncodedQuery, !rawQuery.isEmpty {
      _ = try MLSOutboundHTTPValidator.parsePercentEncodedQueryItems(rawQuery)
    }
    if let nsid = extractedNsid {
      if (nsid == "com.atproto.sync.getBlocks" || nsid == "com.atproto.sync.getLatestCommit" || nsid == "com.atproto.sync.getRepo"),
         method != "GET" && method.uppercased() != "GET" {
        throw MLSOutboundHTTPValidator.ValidationError.disallowedNSID(nsid)
      }
      if !(permittingMailboxKeysDeletion && nsid == MLSOutboundHTTPValidator.deleteRecordNSID) {
        if MLSOutboundHTTPValidator.ownPDSOnlyExactNSIDs.contains(nsid) {
          // Fast path: check configured `ownPdsEndpoint` before bridging into `ATProtoClient` actor.
          let origins: [URL]
          if let ownPdsEndpoint, MLSOutboundHTTPValidator.isSameOrigin(url, ownPdsEndpoint) {
            origins = [ownPdsEndpoint]
          } else {
            origins = allowedOwnPDSOrigins()
          }
          try MLSOutboundHTTPValidator.validatePreparedRequestNSID(
            nsid,
            method: method,
            requestURL: url,
            ownPDSOrigins: origins
          )
        } else {
          try MLSOutboundHTTPValidator.validatePreparedRequestNSID(nsid)
        }
      }
    }
  }
}

extension PetrelPlatformTransport {
  public static let labyrinthDeleteAccountDataNSID = "blue.catbird.partridge.deleteAccountData"
  public static let labyrinthMintErasureCapabilityNSID = "blue.catbird.partridge.mintErasureCapability"
  public static let labyrinthRevokeErasureCapabilityNSID = "blue.catbird.partridge.revokeErasureCapability"
  public static let partridgeDeleteAccountDataNSID = labyrinthDeleteAccountDataNSID
  public static let partridgeMintErasureCapabilityNSID = labyrinthMintErasureCapabilityNSID
  public static let partridgeRevokeErasureCapabilityNSID = labyrinthRevokeErasureCapabilityNSID

  /// Mints a short-lived, single-use Labyrinth erasure capability while the account's OAuth
  /// session is still live, before `com.atproto.server.deleteAccount` invalidates PDS credentials.
  public func mintLabyrinthErasureCapability(forAccountDid accountDid: String) async throws -> LabyrinthErasureCapability {
    guard let homeEndpoint = homeDsEndpoint else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Missing Labyrinth delivery service endpoint")
    }
    if !allowLoopbackForTesting {
      try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(homeEndpoint)
    }

    let serviceAuthToken = try await resolveErasureServiceAuthToken(forAccountDid: accountDid)
    let issuedAt = Date()
    var components = URLComponents(url: homeEndpoint, resolvingAgainstBaseURL: false)
    components?.path = "/xrpc/\(Self.labyrinthMintErasureCapabilityNSID)"
    guard let mintURL = components?.url else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid Labyrinth erasure capability URL")
    }

    let bodyData = try JSONSerialization.data(withJSONObject: ["accountDid": accountDid])
    let (status, responseData) = try await performMintErasureRequest(
      url: mintURL,
      serviceAuthToken: serviceAuthToken,
      bodyData: bodyData
    )

    if (200..<300).contains(status),
       let json = try? JSONSerialization.jsonObject(with: responseData) as? [String: Any],
       let rawToken = json["capabilityToken"] as? String,
       !rawToken.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
      let expiresAt = Self.parseCapabilityExpiry(json["expiresAt"]) ?? issuedAt.addingTimeInterval(300)
      return LabyrinthErasureCapability(
        accountDid: accountDid,
        capabilityToken: rawToken,
        deliveryServiceEndpoint: homeEndpoint,
        deliveryServiceDid: homeDsDid,
        issuedAt: issuedAt,
        expiresAt: expiresAt,
        kind: .deliveryServiceCapability
      )
    }

    let errorCode = (try? JSONSerialization.jsonObject(with: responseData) as? [String: Any])?["error"] as? String
    if status == 404 || status == 501 || errorCode == "MethodNotImplemented" {
      return LabyrinthErasureCapability(
        accountDid: accountDid,
        capabilityToken: serviceAuthToken,
        deliveryServiceEndpoint: homeEndpoint,
        deliveryServiceDid: homeDsDid,
        issuedAt: issuedAt,
        expiresAt: issuedAt.addingTimeInterval(55),
        kind: .preAuthorizedServiceAuth
      )
    }

    throw CatbirdMLS.MlsError.Internal(
      message: "Failed to mint Labyrinth erasure capability (HTTP \(status))"
    )
  }

  private func resolveErasureServiceAuthToken(forAccountDid accountDid: String) async throws -> String {
    if atProtoClient != nil || serviceAuthMinter != nil {
      let minted = try await mintServiceAuthToken(
        aud: Self.serviceAuthAudience(forServiceDID: homeDsDid),
        nsid: Self.labyrinthDeleteAccountDataNSID
      )
      try Self.requireBoundAccount(active: minted.accountDid, bound: accountDid)
      return minted.token
    }
    if httpOverride != nil {
      return "test-erasure-capability"
    }
    throw NetworkError.authenticationRequired
  }

  private func performMintErasureRequest(
    url mintURL: URL,
    serviceAuthToken: String,
    bodyData: Data
  ) async throws -> (status: Int, body: Data) {
    if let httpOverride {
      let req = PlatformHttpRequest(
        method: "POST",
        url: mintURL.absoluteString,
        headers: [
          PlatformHttpHeader(name: "Authorization", value: "Bearer \(serviceAuthToken)"),
          PlatformHttpHeader(name: "Content-Type", value: "application/json"),
          PlatformHttpHeader(name: "Accept", value: "application/json"),
          PlatformHttpHeader(name: "Catbird-Require-Erasure-Completion", value: "1")
        ],
        body: bodyData
      )
      let response = try httpOverride(req)
      return (Int(response.status), response.body)
    }
    var req = URLRequest(url: mintURL)
    req.httpMethod = "POST"
    req.httpBody = bodyData
    req.timeoutInterval = 20.0
    req.setValue("Bearer \(serviceAuthToken)", forHTTPHeaderField: "Authorization")
    req.setValue("application/json", forHTTPHeaderField: "Content-Type")
    req.setValue("application/json", forHTTPHeaderField: "Accept")
    req.setValue("1", forHTTPHeaderField: "Catbird-Require-Erasure-Completion")
    let (data, http) = try await boundedSession.data(
      for: req,
      maxBytes: MLSBoundedURLSession.pdsRecordMaxBytes,
      exemptHosts: firstPartyHosts
    )
    return (http.statusCode, data)
  }

  /// Best-effort revocation of an unused delivery-service erasure capability when hosted
  /// account deletion fails or is cancelled before PDS deletion succeeds.
  public func revokeLabyrinthErasureCapability(_ capability: LabyrinthErasureCapability) async {
    guard capability.kind == .deliveryServiceCapability else { return }
    if !allowLoopbackForTesting {
      guard (try? MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(capability.deliveryServiceEndpoint)) != nil else {
        return
      }
    }
    var components = URLComponents(url: capability.deliveryServiceEndpoint, resolvingAgainstBaseURL: false)
    components?.path = "/xrpc/\(Self.labyrinthRevokeErasureCapabilityNSID)"
    guard let revokeURL = components?.url else { return }

    let bodyData = (try? JSONSerialization.data(withJSONObject: ["accountDid": capability.accountDid])) ?? Data("{}".utf8)
    if let httpOverride {
      let req = PlatformHttpRequest(
        method: "POST",
        url: revokeURL.absoluteString,
        headers: [
          PlatformHttpHeader(name: "Authorization", value: "Bearer \(capability.capabilityToken)"),
          PlatformHttpHeader(name: "Catbird-Erasure-Capability", value: capability.capabilityToken),
          PlatformHttpHeader(name: "Content-Type", value: "application/json")
        ],
        body: bodyData
      )
      _ = try? httpOverride(req)
      return
    }

    var req = URLRequest(url: revokeURL)
    req.httpMethod = "POST"
    req.httpBody = bodyData
    req.timeoutInterval = 10.0
    req.setValue("Bearer \(capability.capabilityToken)", forHTTPHeaderField: "Authorization")
    req.setValue(capability.capabilityToken, forHTTPHeaderField: "Catbird-Erasure-Capability")
    req.setValue("application/json", forHTTPHeaderField: "Content-Type")
    _ = try? await boundedSession.data(
      for: req,
      maxBytes: MLSBoundedURLSession.pdsRecordMaxBytes,
      exemptHosts: firstPartyHosts
    )
  }

  /// Redeems a pre-authorized erasure capability against the Labyrinth delivery service,
  /// requiring explicit confirmation from every participating delivery service.
  public func redeemLabyrinthErasureCapability(_ capability: LabyrinthErasureCapability) async throws {
    if let httpOverride {
      var components = URLComponents(url: capability.deliveryServiceEndpoint, resolvingAgainstBaseURL: false)
      components?.path = "/xrpc/\(Self.labyrinthDeleteAccountDataNSID)"
      guard let url = components?.url else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid Labyrinth erasure redemption URL")
      }
      var headers: [PlatformHttpHeader] = [
        PlatformHttpHeader(name: "Authorization", value: "Bearer \(capability.capabilityToken)"),
        PlatformHttpHeader(name: "Content-Type", value: "application/json"),
        PlatformHttpHeader(name: "Accept", value: "application/json"),
        PlatformHttpHeader(name: "Catbird-Require-Erasure-Completion", value: "1")
      ]
      if capability.kind == .deliveryServiceCapability {
        headers.append(PlatformHttpHeader(name: "Catbird-Erasure-Capability", value: capability.capabilityToken))
      }
      let bodyData = try JSONSerialization.data(withJSONObject: ["accountDid": capability.accountDid])
      let req = PlatformHttpRequest(
        method: "POST",
        url: url.absoluteString,
        headers: headers,
        body: bodyData
      )
      let response = try httpOverride(req)
      try Self.validateHostedErasureResponse(status: Int(response.status), body: response.body)
      return
    }

    try await Self.redeemLabyrinthErasureCapabilityStandalone(
      capability,
      allowLoopbackForTesting: allowLoopbackForTesting,
      exemptHosts: firstPartyHosts
    )
  }

  /// Redeems a persisted `LabyrinthErasureCapability` without requiring a live `ATProtoClient`
  /// or `MLSClientCoordinator`, used for post-deletion retries on subsequent app launches.
  public static func redeemLabyrinthErasureCapabilityStandalone(
    _ capability: LabyrinthErasureCapability,
    session: URLSession? = nil,
    allowLoopbackForTesting: Bool = false,
    exemptHosts: Set<String> = []
  ) async throws {
    if !allowLoopbackForTesting {
      try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(capability.deliveryServiceEndpoint)
    }
    var components = URLComponents(url: capability.deliveryServiceEndpoint, resolvingAgainstBaseURL: false)
    components?.path = "/xrpc/\(labyrinthDeleteAccountDataNSID)"
    guard let url = components?.url else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid Labyrinth erasure redemption URL")
    }

    var req = URLRequest(url: url, cachePolicy: .reloadIgnoringLocalCacheData, timeoutInterval: 20.0)
    req.httpMethod = "POST"
    req.httpBody = try JSONSerialization.data(withJSONObject: ["accountDid": capability.accountDid])
    req.setValue("Bearer \(capability.capabilityToken)", forHTTPHeaderField: "Authorization")
    req.setValue("application/json", forHTTPHeaderField: "Content-Type")
    req.setValue("application/json", forHTTPHeaderField: "Accept")
    req.setValue("1", forHTTPHeaderField: "Catbird-Require-Erasure-Completion")
    if capability.kind == .deliveryServiceCapability {
      req.setValue(capability.capabilityToken, forHTTPHeaderField: "Catbird-Erasure-Capability")
    }

    let status: Int
    let responseData: Data
    if let session {
      let (data, response) = try await session.data(for: req)
      guard let http = response as? HTTPURLResponse else {
        throw CatbirdMLS.MlsError.Internal(message: "Labyrinth erasure redemption returned non-HTTP response")
      }
      status = http.statusCode
      responseData = data
    } else {
      let (data, http) = try await MLSBoundedURLSession.shared.data(
        for: req,
        maxBytes: MLSBoundedURLSession.pdsRecordMaxBytes,
        exemptHosts: exemptHosts
      )
      status = http.statusCode
      responseData = data
    }

    try validateHostedErasureResponse(status: status, body: responseData)
  }

  static func validateHostedErasureResponse(status: Int, body: Data) throws {
    let json = (try? JSONSerialization.jsonObject(with: body) as? [String: Any]) ?? [:]
    let completion = json["erasureCompletion"] as? String
    let errorCode = json["error"] as? String

    if status == 200 {
      if completion == "confirmed" {
        return
      }
      throw CatbirdMLS.MlsError.InvalidState(message: "PeerErasureUnverified")
    }
    if status == 202 || errorCode == "PeerErasurePending" {
      throw CatbirdMLS.MlsError.InvalidState(message: "PeerErasurePending")
    }
    if status == 409 && errorCode == "PeerErasureUnverified" {
      throw CatbirdMLS.MlsError.InvalidState(message: "PeerErasureUnverified")
    }
    if status == 409 {
      throw CatbirdMLS.MlsError.InvalidState(message: "PeerErasurePending")
    }
    throw CatbirdMLS.MlsError.Internal(
      message: "Labyrinth erasure redemption failed (HTTP \(status))"
    )
  }

  private static func parseCapabilityExpiry(_ raw: Any?) -> Date? {
    if let seconds = raw as? TimeInterval {
      return Date(timeIntervalSince1970: seconds)
    }
    if let intSeconds = raw as? Int {
      return Date(timeIntervalSince1970: TimeInterval(intSeconds))
    }
    if let isoString = raw as? String {
      let formatter = ISO8601DateFormatter()
      formatter.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
      if let date = formatter.date(from: isoString) {
        return date
      }
      formatter.formatOptions = [.withInternetDateTime]
      return formatter.date(from: isoString)
    }
    return nil
  }

  /// Origins permitted for `ownPDSOnlyExactNSIDs` (`com.atproto.identity.resolveDid`):
  /// the signed-in account's `ownPdsEndpoint` (when configured explicitly) and/or the base URL
  /// the injected `ATProtoClient` is bound to. Empty without either, so own-PDS-only NSIDs fail closed.
  fileprivate func allowedOwnPDSOrigins() -> [URL] {
    var origins: [URL] = []
    if let ownPdsEndpoint {
      origins.append(ownPdsEndpoint)
    }
    if let clientOrigin = ownPDSOrigin() {
      origins.append(clientOrigin)
    }
    return origins
  }

  fileprivate func ownPDSOrigin() -> URL? {
    guard let atProtoClient else { return nil }
    let result = Self.runAsyncAuthBridge(timeoutSeconds: 5.0) { () -> URL in
      await atProtoClient.networkService.baseURL
    }
    return try? result.get()
  }
}

/// Centralized service-DID & endpoint routing for home `mls-ds` (`D1`, `D2`).
public enum MLSEnvironment: Sendable, Equatable {
  case production
  case custom(serviceDID: String)

  public var serviceDID: String {
    switch self {
    case .production:
      return "did:web:chat.catbird.blue#atproto_mls"
    case let .custom(did):
      return did
    }
  }

  /// Bare `did:web:...` without `#fragment` for `mls-ds` `BareDid::parse`; tokens use `serviceAuthAudience`.
  public var bareServiceDID: String {
    PetrelPlatformTransport.stripDidFragment(serviceDID)
  }

  public var endpointURL: URL {
    switch self {
    case .production:
      return URL(string: "https://chat.catbird.blue")!
    case let .custom(did):
      let bare = PetrelPlatformTransport.stripDidFragment(did)
      let parts = bare.split(separator: ":", maxSplits: 3)
      if parts.count >= 3, parts[0] == "did", parts[1] == "web" {
        let host = String(parts[2]).replacingOccurrences(of: "%3A", with: ":")
          .replacingOccurrences(of: "%3a", with: ":")
        if let url = URL(string: "https://\(host)") {
          return url
        }
      }
      return URL(string: "https://chat.catbird.blue")!
    }
  }
}

/// Direct XRPC client for home `mls-ds` (`D1`, `D2`).
/// Mints `com.atproto.server.getServiceAuth` for `environment.serviceAuthAudience` and sends requests
/// directly to `environment.endpointURL` (never proxying `blue.catbird.chat.*` through `nest`).
public final class MLSAPIClient: @unchecked Sendable {
  public let client: ATProtoClient
  public let environment: MLSEnvironment

  public init(client: ATProtoClient, environment: MLSEnvironment = .production) async {
    self.client = client
    self.environment = environment
  }

  /// The app-configured DS hostname (`environment.endpointURL`), exempt from the
  /// resolved-DNS and connected-peer checks.
  private var firstPartyHosts: Set<String> {
    MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: environment.endpointURL)
  }

  public func authenticatedUserDID() async -> String? {
    try? await client.getDid()
  }

  private func mintServiceAuthToken(lxm: String) async throws -> String {
    let (code, output) = try await client.com.atproto.server.getServiceAuth(
      input: .init(
        aud: environment.serviceAuthAudience,
        exp: nil,
        lxm: try NSID(nsidString: lxm)
      )
    )
    guard (200..<300).contains(code), let token = output?.token, !token.isEmpty else {
      throw CatbirdMLS.MlsError.Internal(message: "getServiceAuth(\(lxm)) failed with HTTP \(code)")
    }
    return token
  }

  @discardableResult
  public func registerPushGateway(
    rawJsonData: Data
  ) async throws -> BlueCatbirdChatRegisterPushGateway.Output? {
    let token = try await mintServiceAuthToken(lxm: "blue.catbird.chat.registerPushGateway")
    var components = URLComponents(url: environment.endpointURL, resolvingAgainstBaseURL: false)
    components?.path = "/xrpc/blue.catbird.chat.registerPushGateway"
    guard let url = components?.url else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid registerPushGateway URL")
    }
    var req = URLRequest(url: url)
    req.httpMethod = "POST"
    req.httpBody = rawJsonData
    req.timeoutInterval = 15.0
    req.setValue("application/json", forHTTPHeaderField: "Content-Type")
    req.setValue("application/json", forHTTPHeaderField: "Accept")
    req.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")

    let (data, http) = try await MLSBoundedURLSession.shared.data(
      for: req,
      maxBytes: MLSBoundedURLSession.pdsRecordMaxBytes,
      exemptHosts: firstPartyHosts
    )
    guard (200..<300).contains(http.statusCode) else {
      throw CatbirdMLS.MlsError.Internal(message: "registerPushGateway failed with HTTP \(http.statusCode)")
    }
    guard !data.isEmpty else { return nil }
    return try? JSONDecoder().decode(BlueCatbirdChatRegisterPushGateway.Output.self, from: data)
  }

  @discardableResult
  public func registerPushGateway(
    input: BlueCatbirdChatRegisterPushGateway.Input
  ) async throws -> BlueCatbirdChatRegisterPushGateway.Output? {
    let body = try JSONEncoder().encode(input)
    return try await registerPushGateway(rawJsonData: body)
  }

  public func getOwnDevices(
    actorDeviceId: String
  ) async throws -> BlueCatbirdChatGetOwnDevices.Output? {
    let token = try await mintServiceAuthToken(lxm: "blue.catbird.chat.getOwnDevices")
    var components = URLComponents(url: environment.endpointURL, resolvingAgainstBaseURL: false)
    components?.path = "/xrpc/blue.catbird.chat.getOwnDevices"
    components?.queryItems = [URLQueryItem(name: "actorDeviceId", value: actorDeviceId)]
    guard let url = components?.url else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid getOwnDevices URL")
    }
    var req = URLRequest(url: url)
    req.httpMethod = "GET"
    req.timeoutInterval = 15.0
    req.setValue("application/json", forHTTPHeaderField: "Accept")
    req.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")

    let (data, http) = try await MLSBoundedURLSession.shared.data(
      for: req,
      maxBytes: MLSBoundedURLSession.pdsRecordMaxBytes,
      exemptHosts: firstPartyHosts
    )
    guard (200..<300).contains(http.statusCode) else {
      throw CatbirdMLS.MlsError.Internal(message: "getOwnDevices failed with HTTP \(http.statusCode)")
    }
    return try JSONDecoder().decode(BlueCatbirdChatGetOwnDevices.Output.self, from: data)
  }
}

private final class AsyncAuthBridgeBox<T>: @unchecked Sendable {
  private let lock = NSLock()
  let sema = DispatchSemaphore(value: 0)
  private var result: Result<T, Error>?

  init() {}

  func complete(_ value: Result<T, Error>) {
    lock.withLock {
      result = value
    }
    sema.signal()
  }

  func readResult() -> Result<T, Error>? {
    lock.withLock { result }
  }
}
