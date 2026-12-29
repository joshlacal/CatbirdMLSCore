import CatbirdNetGuard
import Foundation
#if DEBUG
@_spi(Fixtures) import Petrel
#else
import Petrel
#endif

/// Shared SSRF, NSID, query-encoding, redirect-blocking, and streaming response size
/// defenses for outbound HTTP requests in `CatbirdMLSCore`.
enum MLSOutboundHTTPValidator {
  enum ValidationError: Error, LocalizedError, Equatable {
    case nonHTTPS
    case missingHost
    case credentialsNotAllowed
    case fragmentNotAllowed
    case disallowedPort(Int)
    case disallowedHost(String)
    case malformedEndpoint
    case disallowedNSID(String)
    case malformedQuery

    var errorDescription: String? {
      switch self {
      case .nonHTTPS:
        return "Service endpoint must use https"
      case .missingHost:
        return "Service endpoint is missing a host"
      case .credentialsNotAllowed:
        return "Service endpoint must not contain userinfo credentials"
      case .fragmentNotAllowed:
        return "Service endpoint must not contain a URL fragment"
      case .disallowedPort(let port):
        return "Service endpoint uses disallowed port \(port)"
      case .disallowedHost(let host):
        return "Service endpoint host '\(host)' is not a permitted public address"
      case .malformedEndpoint:
        return "Service endpoint URL is malformed"
      case .disallowedNSID(let nsid):
        return "Prepared request NSID '\(nsid)' is not permitted"
      case .malformedQuery:
        return "Query string contains invalid RFC 3986 characters"
      }
    }
  }

  static let allowedPreparedRequestNamespacePrefixes: [String] = [
    "blue.catbird.chat.",
    "blue.catbird.mlsChat.",
    "blue.catbird.mls.",
    "blue.catbird.partridge.",
    "blue.catbird.push.",
    "com.atproto.space.",
    "org.atgrp.",
  ]

  /// Exact `com.atproto.*` procedures/queries the native core sends: ATProto Space attachment
  /// blob staging (`atproto#5187`) and public `blue.catbird.partridge.mailboxKeys` CAS/discovery.
  /// Destructive or unrelated repo endpoints (`applyWrites`, etc.) remain blocked; `deleteRecord`
  /// passes only in the shape `mailboxKeysDeletionRepo(method:body:)` accepts.
  static let allowedPreparedRequestExactNSIDs: Set<String> = [
    "com.atproto.repo.uploadBlob",
    "com.atproto.repo.createRecord",
    "com.atproto.repo.putRecord",
    "com.atproto.repo.getRecord",
    "com.atproto.repo.listRecords",
    "com.atproto.sync.getRecord",
    "com.atproto.sync.getBlocks",
    "com.atproto.sync.getLatestCommit",
    "com.atproto.sync.getRepo",
  ]

  /// NSIDs permitted only as a `GET` to the signed-in account's OWN PDS origin
  /// (the origin the transport's `ATProtoClient` or configured `ownPdsEndpoint` is bound to).
  /// Circle owner/member DID resolution and native archive Space reads ask the user's PDS first
  /// (`com.atproto.identity.resolveDid`); the Rust layer falls back to plc.directory / did:web on
  /// its own path. The same NSID to any other host, or with any other method, is rejected so the
  /// prepared-request channel cannot be used to probe arbitrary hosts.
  static let ownPDSOnlyExactNSIDs: Set<String> = [
    "com.atproto.identity.resolveDid",
    "com.atproto.server.getServiceAuth",
  ]

  /// Validates a prepared request's NSID against its route. Own-PDS-only NSIDs
  /// pass only as a `GET` whose URL is same-origin with `ownPDSOrigin`; every
  /// other NSID goes through `validatePreparedRequestNSID(_:)` unchanged.
  static func validatePreparedRequestNSID(
    _ nsid: String,
    method: String,
    requestURL: URL,
    ownPDSOrigin: URL?
  ) throws {
    try validatePreparedRequestNSID(
      nsid,
      method: method,
      requestURL: requestURL,
      ownPDSOrigins: ownPDSOrigin.map { [$0] } ?? []
    )
  }

  static func validatePreparedRequestNSID(
    _ nsid: String,
    method: String,
    requestURL: URL,
    ownPDSOrigins: [URL]
  ) throws {
    guard ownPDSOnlyExactNSIDs.contains(nsid) else {
      try validatePreparedRequestNSID(nsid)
      return
    }
    guard method.uppercased() == "GET",
          ownPDSOrigins.contains(where: { isSameOrigin(requestURL, $0) })
    else {
      throw ValidationError.disallowedNSID(nsid)
    }
    try validatePreparedRequestNSID(nsid, permittingOwnPDSOnly: true)
  }

  /// Scheme, host and effective port equality (default ports filled in).
  static func isSameOrigin(_ lhs: URL, _ rhs: URL) -> Bool {
    guard let lScheme = lhs.scheme?.lowercased(),
          let rScheme = rhs.scheme?.lowercased(),
          lScheme == rScheme,
          let lHost = lhs.host?.lowercased(),
          let rHost = rhs.host?.lowercased(),
          lHost == rHost
    else {
      return false
    }
    let defaultPort: Int? = (lScheme == "https") ? 443 : (lScheme == "http" ? 80 : nil)
    return (lhs.port ?? defaultPort) == (rhs.port ?? defaultPort)
  }

  static let deleteRecordNSID = "com.atproto.repo.deleteRecord"

  /// The only permitted `com.atproto.repo.deleteRecord`: native Partridge account deletion
  /// (`delete_all_mailbox_keys`) removing one public `blue.catbird.partridge.mailboxKeys` record
  /// (`self` or a 12-digit per-epoch copy) under `swapRecord` CAS. Returns the target repo DID,
  /// which the caller must bind to the signed-in session before sending.
  static func mailboxKeysDeletionRepo(method: String, body: Data?) throws -> String {
    guard method == "POST",
          let body,
          let object = (try? JSONSerialization.jsonObject(with: body)) as? [String: Any],
          Set(object.keys) == ["repo", "collection", "rkey", "swapRecord"],
          object["collection"] as? String == "blue.catbird.partridge.mailboxKeys",
          let rkey = object["rkey"] as? String,
          rkey == "self" || (rkey.utf8.count == 12 && rkey.utf8.allSatisfy { $0 >= 0x30 && $0 <= 0x39 }),
          let swapRecord = object["swapRecord"] as? String, !swapRecord.isEmpty,
          let repo = object["repo"] as? String, repo.hasPrefix("did:")
    else {
      throw ValidationError.disallowedNSID(deleteRecordNSID)
    }
    return repo
  }

  private static let cacheLock = NSLock()
  /// Host names that passed the syntactic checks below. This never records a DNS answer:
  /// what a name resolves to is checked on every request by `MLSBoundedURLSession`'s
  /// `MLSNetworkGuards` (and before each realtime WebSocket connect).
  nonisolated(unsafe) private static var validatedPublicHosts: Set<String> = []
  nonisolated(unsafe) private static var validatedStandardNSIDs: [String: NSID] = [:]

  static func cachedOrParsedNSID(_ nsid: String) throws -> NSID {
    cacheLock.lock()
    if let cached = validatedStandardNSIDs[nsid] {
      cacheLock.unlock()
      return cached
    }
    cacheLock.unlock()
    let parsed = try NSID(nsidString: nsid)
    cacheLock.lock()
    if validatedStandardNSIDs.count >= 256 {
      validatedStandardNSIDs.removeAll(keepingCapacity: true)
    }
    validatedStandardNSIDs[nsid] = parsed
    cacheLock.unlock()
    return parsed
  }

  /// Validates a DID-derived `#catbird_labyrinth` or `#atproto_pds` service endpoint against SSRF,
  /// scheme downgrade, non-default ports, fragments, userinfo, and local/private IP ranges.
  static func validatePublicHTTPSServiceEndpoint(
    _ url: URL,
    preparsedComponents: URLComponents? = nil
  ) throws {
    #if DEBUG && canImport(Network) && canImport(Security)
    if let fixture = DebugFixtureTransport.current {
      guard fixture.permits(url) else { throw ValidationError.disallowedHost(url.host ?? "") }
      return
    }
    #endif

    let rawString = url.absoluteString
    if rawString.utf8.contains(UInt8(ascii: "#")) {
      throw ValidationError.fragmentNotAllowed
    }
    if rawString.utf8.contains(where: { $0 <= 0x20 || $0 >= 0x7F || $0 == UInt8(ascii: "\\") }) {
      throw ValidationError.malformedEndpoint
    }

    guard let components = preparsedComponents ?? URLComponents(url: url, resolvingAgainstBaseURL: false) else {
      throw ValidationError.malformedEndpoint
    }
    guard components.scheme?.lowercased() == "https" else {
      throw ValidationError.nonHTTPS
    }
    guard components.user == nil,
          components.password == nil,
          components.percentEncodedUser == nil,
          components.percentEncodedPassword == nil
    else {
      throw ValidationError.credentialsNotAllowed
    }
    guard components.fragment == nil, components.percentEncodedFragment == nil else {
      throw ValidationError.fragmentNotAllowed
    }
    if let port = components.port, port != 443 {
      throw ValidationError.disallowedPort(port)
    }

    let encodedPath = components.percentEncodedPath
    if encodedPath.utf8.contains(UInt8(ascii: "%")) {
      let lowerEncodedPath = encodedPath.lowercased()
      if lowerEncodedPath.contains("%2e")
        || lowerEncodedPath.contains("%2f")
        || lowerEncodedPath.contains("%5c")
        || lowerEncodedPath.contains("%00")
        || lowerEncodedPath.contains("%23")
      {
        throw ValidationError.malformedEndpoint
      }
    }
    if components.path.contains("/.") || components.path == "." || components.path == ".." {
      let pathSegments = components.path.split(separator: "/", omittingEmptySubsequences: true)
      if pathSegments.contains(where: { $0 == "." || $0 == ".." }) {
        throw ValidationError.malformedEndpoint
      }
    }

    guard let rawHost = components.host, !rawHost.isEmpty else {
      throw ValidationError.missingHost
    }

    cacheLock.lock()
    let alreadyValidatedHost = validatedPublicHosts.contains(rawHost)
    cacheLock.unlock()
    if alreadyValidatedHost {
      return
    }

    var host = rawHost.lowercased()
    if host.hasPrefix("[") && host.hasSuffix("]") {
      host = String(host.dropFirst().dropLast())
    }
    guard !host.isEmpty,
          !host.utf8.contains(UInt8(ascii: "%")),
          !host.utf8.contains(where: { $0 <= 0x20 || $0 >= 0x7F })
    else {
      throw ValidationError.disallowedHost(rawHost)
    }

    if let ipv6 = NetGuardIPv6Address(host) {
      guard NetGuardAddressPolicy.isPublicIPv6(ipv6.bytes) else {
        throw ValidationError.disallowedHost(rawHost)
      }
      return
    }
    if host.utf8.contains(UInt8(ascii: ":")) {
      throw ValidationError.disallowedHost(rawHost)
    }

    if host.hasPrefix(".") || host.contains("..") {
      throw ValidationError.disallowedHost(rawHost)
    }
    let normalizedHost = host.hasSuffix(".") ? String(host.dropLast()) : host
    guard !normalizedHost.isEmpty else {
      throw ValidationError.disallowedHost(rawHost)
    }

    if NetGuardAddressPolicy.blockedLocalHosts.contains(normalizedHost)
      || NetGuardAddressPolicy.blockedLocalSuffixes.contains(where: { normalizedHost.hasSuffix($0) }) {
      throw ValidationError.disallowedHost(rawHost)
    }

    if let ipv4 = NetGuardIPv4Address(normalizedHost) {
      let octets = normalizedHost.split(separator: ".", omittingEmptySubsequences: false)
      guard octets.count == 4,
            octets.allSatisfy({ !$0.isEmpty && ($0.count == 1 || !$0.hasPrefix("0")) })
      else {
        throw ValidationError.disallowedHost(rawHost)
      }
      guard NetGuardAddressPolicy.isPublicIPv4(ipv4.bytes) else {
        throw ValidationError.disallowedHost(rawHost)
      }
      return
    }

    let labels = normalizedHost.split(separator: ".", omittingEmptySubsequences: false)
    // Reject single-label hostnames that resolve through local search domains.
    guard labels.count >= 2 else {
      throw ValidationError.disallowedHost(rawHost)
    }
    if let tld = labels.last,
       tld.allSatisfy({ $0.isASCII && $0.isNumber }) || tld.hasPrefix("0x")
    {
      // Blocks shorthand/decimal/octal/hex IPv4 literals (e.g., 127.1, 2130706433, 0x7f000001).
      throw ValidationError.disallowedHost(rawHost)
    }

    for label in labels {
      guard !label.isEmpty,
            label.count <= 63,
            !label.hasPrefix("-"),
            !label.hasSuffix("-"),
            label.utf8.allSatisfy({
              ($0 >= 0x61 && $0 <= 0x7A) || ($0 >= 0x30 && $0 <= 0x39) || $0 == 0x2D
            })
      else {
        throw ValidationError.disallowedHost(rawHost)
      }
    }

    cacheLock.lock()
    if validatedPublicHosts.count >= 256 {
      validatedPublicHosts.removeAll(keepingCapacity: true)
    }
    validatedPublicHosts.insert(rawHost)
    cacheLock.unlock()
  }

  static func isValidPublicHTTPSServiceEndpoint(_ url: URL) -> Bool {
    (try? validatePublicHTTPSServiceEndpoint(url)) != nil
  }

  static func isPublicUnicastIPv4(_ hostOrderAddr: UInt32) -> Bool {
    NetGuardAddressPolicy.isPublicIPv4(hostOrderAddr)
  }

  static func isPublicUnicastIPv6(_ bytes: [UInt8]) -> Bool {
    NetGuardAddressPolicy.isPublicIPv6(bytes)
  }

  /// Validates strict ATProto NSID syntax AND restricts to Catbird MLS/Labyrinth namespaces.
  /// Own-PDS-only NSIDs are rejected here; they are admitted only through the
  /// route-aware overload, which checks method and origin first.
  static func validatePreparedRequestNSID(_ nsid: String) throws {
    try validatePreparedRequestNSID(nsid, permittingOwnPDSOnly: false)
  }

  private static func validatePreparedRequestNSID(_ nsid: String, permittingOwnPDSOnly: Bool) throws {
    if !permittingOwnPDSOnly {
      cacheLock.lock()
      let alreadyValidated = validatedStandardNSIDs[nsid] != nil
      cacheLock.unlock()
      if alreadyValidated {
        return
      }
    }

    guard !nsid.isEmpty,
          nsid.count <= 317,
          !nsid.contains(".."),
          !nsid.utf8.contains(where: {
            $0 <= 0x20 || $0 >= 0x7F
              || $0 == UInt8(ascii: "/")
              || $0 == UInt8(ascii: "\\")
              || $0 == UInt8(ascii: "%")
              || $0 == UInt8(ascii: "#")
              || $0 == UInt8(ascii: "?")
          }),
          allowedPreparedRequestNamespacePrefixes.contains(where: { nsid.hasPrefix($0) })
            || allowedPreparedRequestExactNSIDs.contains(nsid)
            || (permittingOwnPDSOnly && ownPDSOnlyExactNSIDs.contains(nsid))
    else {
      throw ValidationError.disallowedNSID(nsid)
    }

    let segments = nsid.split(separator: ".", omittingEmptySubsequences: false)
    let minSegments = nsid.hasPrefix("org.atgrp.") ? 3 : 4
    guard segments.count >= minSegments, let nameSegment = segments.last, !nameSegment.isEmpty else {
      throw ValidationError.disallowedNSID(nsid)
    }

    for authority in segments.dropLast() {
      guard !authority.isEmpty,
            authority.count <= 63,
            !authority.hasPrefix("-"),
            !authority.hasSuffix("-"),
            authority.utf8.allSatisfy({
              ($0 >= 0x41 && $0 <= 0x5A)
                || ($0 >= 0x61 && $0 <= 0x7A)
                || ($0 >= 0x30 && $0 <= 0x39)
                || $0 == 0x2D
            })
      else {
        throw ValidationError.disallowedNSID(nsid)
      }
    }

    guard let firstNameByte = nameSegment.utf8.first,
          (firstNameByte >= 0x41 && firstNameByte <= 0x5A)
            || (firstNameByte >= 0x61 && firstNameByte <= 0x7A),
          nameSegment.count <= 63,
          nameSegment.utf8.allSatisfy({
            ($0 >= 0x41 && $0 <= 0x5A)
              || ($0 >= 0x61 && $0 <= 0x7A)
              || ($0 >= 0x30 && $0 <= 0x39)
          }),
          let parsedNSID = try? NSID(nsidString: nsid)
    else {
      throw ValidationError.disallowedNSID(nsid)
    }

    if !permittingOwnPDSOnly {
      cacheLock.lock()
      if validatedStandardNSIDs.count >= 256 {
        validatedStandardNSIDs.removeAll(keepingCapacity: true)
      }
      validatedStandardNSIDs[nsid] = parsedNSID
      cacheLock.unlock()
    }
  }

  /// Safely parses an RFC 3986 percent-encoded query string into `[URLQueryItem]` without
  /// triggering Foundation's fatal trap on invalid characters (such as `#` or malformed `%`).
  static func parsePercentEncodedQueryItems(_ rawQuery: String) throws -> [URLQueryItem] {
    let bytes = Array(rawQuery.utf8)
    var index = 0
    while index < bytes.count {
      let byte = bytes[index]
      if byte == UInt8(ascii: "%") {
        guard index + 2 < bytes.count,
              isASCIIHexDigit(bytes[index + 1]),
              isASCIIHexDigit(bytes[index + 2])
        else {
          throw ValidationError.malformedQuery
        }
        index += 3
        continue
      }
      guard isRFC3986QueryByte(byte) else {
        throw ValidationError.malformedQuery
      }
      index += 1
    }

    var components = URLComponents()
    components.percentEncodedQuery = rawQuery
    return components.queryItems ?? []
  }

  private static func isASCIIHexDigit(_ byte: UInt8) -> Bool {
    (byte >= 0x30 && byte <= 0x39)
      || (byte >= 0x41 && byte <= 0x46)
      || (byte >= 0x61 && byte <= 0x66)
  }

  private static func isRFC3986QueryByte(_ byte: UInt8) -> Bool {
    // unreserved: ALPHA / DIGIT / "-" / "." / "_" / "~"
    if (byte >= 0x41 && byte <= 0x5A)
      || (byte >= 0x61 && byte <= 0x7A)
      || (byte >= 0x30 && byte <= 0x39)
      || byte == 0x2D || byte == 0x2E || byte == 0x5F || byte == 0x7E
    {
      return true
    }
    // sub-delims: "!" / "$" / "&" / "'" / "(" / ")" / "*" / "+" / "," / ";" / "="
    switch byte {
    case 0x21, 0x24, 0x26, 0x27, 0x28, 0x29, 0x2A, 0x2B, 0x2C, 0x3B, 0x3D:
      return true
    // pchar / query extras: ":" / "@" / "/" / "?"
    case 0x3A, 0x40, 0x2F, 0x3F:
      return true
    default:
      return false
    }
  }
}

/// Ephemeral `URLSession` wrapper that refuses all `3xx` redirects (preventing credential/DPoP
/// forwarding across redirects) and enforces a streaming `maxBytes` cap before buffering.
final class MLSBoundedURLSession: @unchecked Sendable {
  static let labyrinthMaxBytes = 5 * 1024 * 1024
  static let pdsRecordMaxBytes = 1 * 1024 * 1024

  enum BoundedFetchError: Error, LocalizedError, Equatable {
    case responseTooLarge(limit: Int)
    case nonHTTPResponse
    case timedOut(seconds: TimeInterval)

    var errorDescription: String? {
      switch self {
      case .responseTooLarge(let limit):
        return "HTTP response exceeded maximum size limit of \(limit) bytes"
      case .nonHTTPResponse:
        return "URL response was not an HTTPURLResponse"
      case .timedOut(let seconds):
        return "HTTP request timed out after \(seconds) seconds"
      }
    }
  }

  static let shared = MLSBoundedURLSession(networkGuards: .system)

  private let netGuardSession: NetGuardBoundedSession
  var underlyingSession: URLSession { netGuardSession.underlyingSession }
  /// Pre-connect DNS and connected-peer checks. `shared` always uses `.system`; sessions built
  /// for URLProtocol stubs pass their own guards or none, because a stub reaches no network.
  let networkGuards: MLSNetworkGuards?

  /// `shared` carries `.system` guards. Other sessions exist for URLProtocol test stubs and
  /// carry only the guards they are given.
  convenience init(protocolClasses: [AnyClass]? = nil, networkGuards: MLSNetworkGuards? = nil) {
    let configuration = URLSessionConfiguration.ephemeral
    configuration.networkServiceType = .responsiveData
    self.init(
      configuration: configuration,
      protocolClasses: protocolClasses,
      trustDelegate: nil,
      networkGuards: networkGuards
    )
  }

  private init(
    configuration: URLSessionConfiguration,
    protocolClasses: [AnyClass]? = nil,
    trustDelegate: (any URLSessionDelegate)?,
    networkGuards: MLSNetworkGuards?
  ) {
    self.networkGuards = networkGuards
    configuration.networkServiceType = .responsiveData
    self.netGuardSession = NetGuardBoundedSession(
      configuration: configuration,
      protocolClasses: protocolClasses,
      trustDelegate: trustDelegate,
      guards: networkGuards?.netGuardGuards
    )
  }

  #if DEBUG && canImport(Network) && canImport(Security)
  // Petrel installs exactly one immutable fixture per process. Its session supplies the
  // no-failover CONNECT configuration and pinned CA, while our delegate preserves streaming limits.
  private static let fixtureSessionLock = NSLock()
  nonisolated(unsafe) private static var fixtureSession: MLSBoundedURLSession?
  #endif

  private func session(for request: URLRequest) throws -> MLSBoundedURLSession {
    #if DEBUG && canImport(Network) && canImport(Security)
    if let fixture = DebugFixtureTransport.current {
      guard let url = request.url, fixture.permits(url) else { throw URLError(.unsupportedURL) }
      return try Self.fixtureSessionLock.withLock {
        if let session = Self.fixtureSession { return session }
        let pinned = try fixture.makeSession()
        defer { pinned.finishTasksAndInvalidate() }
        guard let trustDelegate = pinned.delegate else { throw URLError(.secureConnectionFailed) }
        // The fixture's pinned loopback CONNECT proxy is the only permitted route.
        let session = MLSBoundedURLSession(
          configuration: pinned.configuration,
          trustDelegate: trustDelegate,
          networkGuards: nil
        )
        Self.fixtureSession = session
        return session
      }
    }
    #endif
    return self
  }

  func invalidateAndCancel() {
    netGuardSession.invalidateAndCancel()
  }

  /// - Parameter exemptHosts: app-configured first-party hosts (see `MLSAddressPolicyExemption`).
  ///   An `https` request to one of them skips the resolved-DNS and connected-peer checks.
  func data(
    for request: URLRequest,
    maxBytes: Int,
    exemptHosts: Set<String> = []
  ) async throws -> (Data, HTTPURLResponse) {
    precondition(maxBytes > 0, "maxBytes must be positive")
    let session = try session(for: request)
    let policy = NetGuardHTTPRequestPolicy(
      maximumBytes: maxBytes,
      oversizeBehavior: .fail,
      redirectPolicy: .stopAndReturnResponse,
      exemptHosts: exemptHosts
    )
    do {
      let result = try await session.netGuardSession.perform(request, policy: policy)
      return (result.data, result.response)
    } catch {
      throw Self.mapError(error, syncTimeout: nil)
    }
  }

  /// Synchronously executes a bounded, redirect-free HTTP request directly via `URLSession`'s
  /// dedicated `OperationQueue` (`delegateQueue`), without spawning any `Task` or `Task.detached`
  /// onto Swift's bounded cooperative thread pool (`Fault Line 4`).
  func performSync(
    for request: URLRequest,
    maxBytes: Int,
    timeoutSeconds: TimeInterval,
    exemptHosts: Set<String> = []
  ) throws -> (Data, HTTPURLResponse) {
    precondition(!Thread.isMainThread, "MLSBoundedURLSession.performSync must never block the main thread")
    precondition(maxBytes > 0, "maxBytes must be positive")
    precondition(timeoutSeconds > 0, "timeoutSeconds must be positive")

    let session = try session(for: request)
    let policy = NetGuardHTTPRequestPolicy(
      maximumBytes: maxBytes,
      oversizeBehavior: .fail,
      redirectPolicy: .stopAndReturnResponse,
      exemptHosts: exemptHosts
    )
    do {
      let result = try session.netGuardSession.performSync(
        request,
        policy: policy,
        timeoutSeconds: timeoutSeconds
      )
      return (result.data, result.response)
    } catch {
      throw Self.mapError(error, syncTimeout: timeoutSeconds)
    }
  }

  /// Performs a bounded, redirect-free fetch using `MLSBoundedURLSession.shared` by default,
  /// while supporting caller-injected custom `URLSession` instances (such as test fixtures)
  /// with task-level redirect blocking and byte-limit enforcement.
  static func fetchData(
    for request: URLRequest,
    maxBytes: Int,
    session: URLSession
  ) async throws -> (Data, HTTPURLResponse) {
    if session === shared.underlyingSession {
      return try await shared.data(for: request, maxBytes: maxBytes)
    }
    let (data, response) = try await session.data(
      for: request,
      delegate: NoRedirectTaskDelegate.shared
    )
    guard let http = response as? HTTPURLResponse else {
      throw BoundedFetchError.nonHTTPResponse
    }
    guard data.count <= maxBytes else {
      throw BoundedFetchError.responseTooLarge(limit: maxBytes)
    }
    return (data, http)
  }

  private static func mapError(_ error: Error, syncTimeout: TimeInterval?) -> Error {
    if let netGuardError = error as? NetGuardError {
      return MLSPublicAddressPolicy.mapNetGuardError(netGuardError)
    }
    guard let fetchError = error as? NetGuardHTTPFetchError else {
      return error
    }
    if let validationError = mapValidationError(fetchError) {
      return validationError
    }
    return mapTransportError(fetchError, syncTimeout: syncTimeout)
  }

  private static func mapValidationError(_ fetchError: NetGuardHTTPFetchError) -> Error? {
    switch fetchError {
    case .blockedHost(let host):
      return MLSOutboundHTTPValidator.ValidationError.disallowedHost(host)
    case .missingHost:
      return MLSOutboundHTTPValidator.ValidationError.missingHost
    case .unresolvableHost:
      return URLError(.cannotFindHost)
    case .invalidURL:
      return MLSOutboundHTTPValidator.ValidationError.malformedEndpoint
    default:
      return nil
    }
  }

  private static func mapTransportError(_ fetchError: NetGuardHTTPFetchError, syncTimeout: TimeInterval?) -> Error {
    switch fetchError {
    case .tooLarge(let limit):
      return BoundedFetchError.responseTooLarge(limit: limit)
    case .nonHTTPResponse:
      return BoundedFetchError.nonHTTPResponse
    case .timedOut:
      return syncTimeout.map { BoundedFetchError.timedOut(seconds: $0) } ?? URLError(.timedOut)
    case .underlying(let inner):
      return inner
    default:
      return fetchError
    }
  }

  private final class NoRedirectTaskDelegate: NSObject, URLSessionTaskDelegate, @unchecked Sendable {
    static let shared = NoRedirectTaskDelegate()

    func urlSession(
      _ session: URLSession,
      task: URLSessionTask,
      willPerformHTTPRedirection response: HTTPURLResponse,
      newRequest request: URLRequest,
      completionHandler: @escaping (URLRequest?) -> Void
    ) {
      completionHandler(nil)
    }
  }
}
