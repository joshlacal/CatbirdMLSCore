import CatbirdMLS
@testable import CatbirdMLSCore
import Foundation
import Testing

private enum DNSTestVectors {
  static func ipv4HostOrder(_ octets: (UInt8, UInt8, UInt8, UInt8)) -> UInt32 {
    (UInt32(octets.0) << 24) | (UInt32(octets.1) << 16) | (UInt32(octets.2) << 8) | UInt32(octets.3)
  }

  static let publicIPv4: MLSOutboundHTTPValidator.ResolvedAddress = .ipv4(ipv4HostOrder((93, 184, 216, 34)))
  static let privateIPv4: MLSOutboundHTTPValidator.ResolvedAddress = .ipv4(ipv4HostOrder((10, 0, 0, 7)))
  static let loopbackIPv4: MLSOutboundHTTPValidator.ResolvedAddress = .ipv4(ipv4HostOrder((127, 0, 0, 1)))
  static let publicIPv6: MLSOutboundHTTPValidator.ResolvedAddress = .ipv6([
    0x26, 0x06, 0x47, 0x00, 0x47, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x11, 0x11
  ])
  static let privateIPv6: MLSOutboundHTTPValidator.ResolvedAddress = .ipv6([
    0xFD, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05
  ])
}

@Suite("MLS Outbound HTTP Validator DNS Checks")
struct MLSOutboundHTTPValidatorDNSTests {
  @Test func rejectsSingleLabelHostsAndBlockedLocalSuffixes() throws {
    let blockedEndpoints = [
      "https://metadata", "https://intranet", "https://pds.intranet", "https://service.lan",
      "https://router.home", "https://api.corp", "https://box.local", "https://svc.internal",
      "https://host.localhost", "https://nas.home.arpa", "https://dev.localdomain"
    ]
    for rawEndpoint in blockedEndpoints {
      let url = try #require(URL(string: rawEndpoint))
      #expect(throws: MLSOutboundHTTPValidator.ValidationError.self) {
        try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(url)
      }
    }
    let allowedURL = try #require(URL(string: "https://chat.catbird.blue"))
    try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(allowedURL)
  }

  @Test func validatesPublicUnicastAddressStringsWithZoneSuffixes() {
    #expect(MLSOutboundHTTPValidator.isPublicUnicastAddressString("93.184.216.34"))
    #expect(MLSOutboundHTTPValidator.isPublicUnicastAddressString("1.1.1.1"))
    #expect(MLSOutboundHTTPValidator.isPublicUnicastAddressString("2606:4700:4700::1111"))

    let blocked = [
      "127.0.0.1", "10.0.0.1", "169.254.169.254", "192.168.1.1",
      "::1", "fc00::1", "fe80::1%en0", "::ffff:127.0.0.1", "not-an-ip", ""
    ]
    for address in blocked {
      #expect(!MLSOutboundHTTPValidator.isPublicUnicastAddressString(address))
    }
  }

  @Test func connectedPeerAllPublicHandlesProxiesAndMissingAddresses() {
    #expect(!MLSBoundedURLSession.ConnectedPeer.allPublic([]))
    #expect(MLSBoundedURLSession.ConnectedPeer.allPublic([
      .init(isProxyConnection: false, remoteAddress: "93.184.216.34")
    ]))
    #expect(!MLSBoundedURLSession.ConnectedPeer.allPublic([
      .init(isProxyConnection: false, remoteAddress: nil)
    ]))
    #expect(!MLSBoundedURLSession.ConnectedPeer.allPublic([
      .init(isProxyConnection: false, remoteAddress: "93.184.216.34"),
      .init(isProxyConnection: false, remoteAddress: "169.254.169.254")
    ]))
    #expect(MLSBoundedURLSession.ConnectedPeer.allPublic([
      .init(isProxyConnection: true, remoteAddress: "10.0.0.1")
    ]))
  }

  @Test func asyncValidateResolvedAddressesRejectsPrivateMixedAndEmptyAnswers() async throws {
    let url = try #require(URL(string: "https://pds.example.com/xrpc/com.atproto.repo.listRecords"))

    try await MLSOutboundHTTPValidator.validateResolvedAddresses(
      of: url, timeoutSeconds: 1.0, resolver: { _ in [DNSTestVectors.publicIPv4, DNSTestVectors.publicIPv6] }
    )
    await #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) {
      try await MLSOutboundHTTPValidator.validateResolvedAddresses(
        of: url, timeoutSeconds: 1.0, resolver: { _ in [DNSTestVectors.privateIPv4] }
      )
    }
    await #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) {
      try await MLSOutboundHTTPValidator.validateResolvedAddresses(
        of: url, timeoutSeconds: 1.0, resolver: { _ in [DNSTestVectors.publicIPv4, DNSTestVectors.privateIPv6] }
      )
    }
    await #expect(throws: MLSOutboundHTTPValidator.ValidationError.unresolvableHost("pds.example.com")) {
      try await MLSOutboundHTTPValidator.validateResolvedAddresses(
        of: url, timeoutSeconds: 1.0, resolver: { _ in [] }
      )
    }
  }

  @Test func asyncAndSyncValidateResolvedAddressesEnforceTimeoutDeadline() async throws {
    let url = try #require(URL(string: "https://pds.example.com/xrpc/com.atproto.repo.listRecords"))
    let asyncGate = DispatchSemaphore(value: 0)
    await #expect(throws: MLSBoundedURLSession.BoundedFetchError.timedOut(seconds: 0.1)) {
      try await MLSOutboundHTTPValidator.validateResolvedAddresses(
        of: url,
        timeoutSeconds: 0.1,
        resolver: { _ in
          await withCheckedContinuation { continuation in
            DispatchQueue.global(qos: .userInitiated).async {
              _ = asyncGate.wait(timeout: .now() + 2.0)
              continuation.resume(returning: [DNSTestVectors.publicIPv4])
            }
          }
        }
      )
    }
    asyncGate.signal()

    let syncGate = DispatchSemaphore(value: 0)
    #expect(throws: MLSBoundedURLSession.BoundedFetchError.timedOut(seconds: 0.1)) {
      try MLSOutboundHTTPValidator.validateResolvedAddressesSync(
        of: url,
        timeoutSeconds: 0.1,
        resolver: { _ in
          _ = syncGate.wait(timeout: .now() + 2.0)
          return [DNSTestVectors.publicIPv4]
        }
      )
    }
    syncGate.signal()
  }

  @Test func syncValidateResolvedAddressesRejectsPrivateMixedAndEmptyAnswers() throws {
    let url = try #require(URL(string: "https://pds.example.com/xrpc/com.atproto.repo.listRecords"))

    try MLSOutboundHTTPValidator.validateResolvedAddressesSync(
      of: url, timeoutSeconds: 1.0, resolver: { _ in [DNSTestVectors.publicIPv4] }
    )
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) {
      try MLSOutboundHTTPValidator.validateResolvedAddressesSync(
        of: url, timeoutSeconds: 1.0, resolver: { _ in [DNSTestVectors.loopbackIPv4] }
      )
    }
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) {
      try MLSOutboundHTTPValidator.validateResolvedAddressesSync(
        of: url, timeoutSeconds: 1.0, resolver: { _ in [DNSTestVectors.publicIPv4, DNSTestVectors.privateIPv4] }
      )
    }
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.unresolvableHost("pds.example.com")) {
      try MLSOutboundHTTPValidator.validateResolvedAddressesSync(
        of: url, timeoutSeconds: 1.0, resolver: { _ in [] }
      )
    }
  }
}

@Suite("MLS Bounded URL Session DNS and Peer IP Checks", .serialized)
struct MLSBoundedURLSessionSecurityTests {
  @Test func blocksPrivateAndMixedDNSBeforeConnecting() async throws {
    DNSStubURLProtocol.reset()
    let request = URLRequest(url: try #require(URL(string: "https://private.example.com/data")))

    let privateSession = MLSBoundedURLSession(
      protocolClasses: [DNSStubURLProtocol.self],
      resolver: { _ in [DNSTestVectors.privateIPv4] },
      peerObserver: { _ in [.init(isProxyConnection: false, remoteAddress: "93.184.216.34")] }
    )
    defer { privateSession.invalidateAndCancel() }
    await #expect(throws: MLSBoundedURLSession.BoundedFetchError.disallowedPeerAddress) {
      _ = try await privateSession.data(for: request, maxBytes: 1024)
    }
    #expect(DNSStubURLProtocol.requestCount() == 0)

    let mixedSession = MLSBoundedURLSession(
      protocolClasses: [DNSStubURLProtocol.self],
      resolver: { _ in [DNSTestVectors.publicIPv4, DNSTestVectors.privateIPv6] },
      peerObserver: { _ in [.init(isProxyConnection: false, remoteAddress: "93.184.216.34")] }
    )
    defer { mixedSession.invalidateAndCancel() }
    await #expect(throws: MLSBoundedURLSession.BoundedFetchError.disallowedPeerAddress) {
      _ = try await mixedSession.data(for: request, maxBytes: 1024)
    }
    #expect(DNSStubURLProtocol.requestCount() == 0)
  }

  @Test func blocksDNSRebindingAndMissingPeerMetrics() async throws {
    DNSStubURLProtocol.reset()
    let request = URLRequest(url: try #require(URL(string: "https://rebind.example.com/data")))

    let rebindSession = MLSBoundedURLSession(
      protocolClasses: [DNSStubURLProtocol.self],
      resolver: { _ in [DNSTestVectors.publicIPv4] },
      peerObserver: { _ in [.init(isProxyConnection: false, remoteAddress: "127.0.0.1")] },
      metricsTimeoutSeconds: 0.2
    )
    defer { rebindSession.invalidateAndCancel() }
    await #expect(throws: MLSBoundedURLSession.BoundedFetchError.disallowedPeerAddress) {
      _ = try await rebindSession.data(for: request, maxBytes: 1024)
    }

    let missingMetricsSession = MLSBoundedURLSession(
      protocolClasses: [DNSStubURLProtocol.self],
      resolver: { _ in [DNSTestVectors.publicIPv4] },
      peerObserver: { _ in [] },
      metricsTimeoutSeconds: 0.2
    )
    defer { missingMetricsSession.invalidateAndCancel() }
    await #expect(throws: MLSBoundedURLSession.BoundedFetchError.disallowedPeerAddress) {
      _ = try await missingMetricsSession.data(for: request, maxBytes: 1024)
    }
  }

  @Test func allowsProxyConnectionsAndPreservesURLProtocolTestSessions() async throws {
    DNSStubURLProtocol.reset()
    let request = URLRequest(url: try #require(URL(string: "https://proxy.example.com/data")))

    let proxySession = MLSBoundedURLSession(
      protocolClasses: [DNSStubURLProtocol.self],
      resolver: { _ in [DNSTestVectors.publicIPv4] },
      peerObserver: { _ in [.init(isProxyConnection: true, remoteAddress: "10.0.0.2")] },
      metricsTimeoutSeconds: 0.2
    )
    defer { proxySession.invalidateAndCancel() }
    let (proxyData, proxyHTTP) = try await proxySession.data(for: request, maxBytes: 1024)
    #expect(proxyHTTP.statusCode == 200)
    #expect(proxyData == Data("ok".utf8))

    let protocolOnlySession = MLSBoundedURLSession(protocolClasses: [DNSStubURLProtocol.self])
    defer { protocolOnlySession.invalidateAndCancel() }
    let (stubData, stubHTTP) = try await protocolOnlySession.data(for: request, maxBytes: 1024)
    #expect(stubHTTP.statusCode == 200)
    #expect(stubData == Data("ok".utf8))
  }

  @Test func performSyncEnforcesDNSTimeoutAndPeerMetricsOffMainThread() async throws {
    DNSStubURLProtocol.reset()
    let request = URLRequest(url: try #require(URL(string: "https://sync.example.com/data")))
    let gate = DispatchSemaphore(value: 0)
    let stalledSession = MLSBoundedURLSession(
      protocolClasses: [DNSStubURLProtocol.self],
      resolver: { _ in
        _ = gate.wait(timeout: .now() + 2.0)
        return [DNSTestVectors.publicIPv4]
      },
      peerObserver: { _ in [.init(isProxyConnection: false, remoteAddress: "93.184.216.34")] }
    )
    defer {
      gate.signal()
      stalledSession.invalidateAndCancel()
    }
    try await Task.detached {
      #expect(throws: MLSBoundedURLSession.BoundedFetchError.timedOut(seconds: 0.1)) {
        _ = try stalledSession.performSync(for: request, maxBytes: 1024, timeoutSeconds: 0.1)
      }
    }.value
    #expect(DNSStubURLProtocol.requestCount() == 0)

    let rebindSyncSession = MLSBoundedURLSession(
      protocolClasses: [DNSStubURLProtocol.self],
      resolver: { _ in [DNSTestVectors.publicIPv4] },
      peerObserver: { _ in [.init(isProxyConnection: false, remoteAddress: "192.168.1.5")] },
      metricsTimeoutSeconds: 0.2
    )
    defer { rebindSyncSession.invalidateAndCancel() }
    try await Task.detached {
      #expect(throws: MLSBoundedURLSession.BoundedFetchError.disallowedPeerAddress) {
        _ = try rebindSyncSession.performSync(for: request, maxBytes: 1024, timeoutSeconds: 1.0)
      }
    }.value
  }

  @Test func remainingBudgetDeductsElapsedNanosecondsWithoutGoingNegative() {
    #expect(MLSBoundedURLSession.remainingBudget(total: 2.0, elapsedNanoseconds: 500_000_000) == 1.5)
    #expect(MLSBoundedURLSession.remainingBudget(total: 1.0, elapsedNanoseconds: 1_500_000_000) == 0.0)
  }

  @Test func fetchDataPreservesURLProtocolSessionsAndEnforcesInjectedChecks() async throws {
    DNSStubURLProtocol.reset()
    let config = URLSessionConfiguration.ephemeral
    config.protocolClasses = [DNSStubURLProtocol.self]
    let customSession = URLSession(configuration: config)
    defer { customSession.invalidateAndCancel() }

    let request = URLRequest(url: try #require(URL(string: "https://pds.example.com/records")))
    let (data, http) = try await MLSBoundedURLSession.fetchData(for: request, maxBytes: 1024, session: customSession)
    #expect(http.statusCode == 200)
    #expect(data == Data("ok".utf8))

    await #expect(throws: MLSBoundedURLSession.BoundedFetchError.disallowedPeerAddress) {
      _ = try await MLSBoundedURLSession.fetchData(
        for: request, maxBytes: 1024, session: customSession, resolver: { _ in [DNSTestVectors.privateIPv4] }
      )
    }
    await #expect(throws: MLSBoundedURLSession.BoundedFetchError.disallowedPeerAddress) {
      _ = try await MLSBoundedURLSession.fetchData(
        for: request,
        maxBytes: 1024,
        session: customSession,
        resolver: { _ in [DNSTestVectors.publicIPv4] },
        peerObserver: { _ in [.init(isProxyConnection: false, remoteAddress: "127.0.0.1")] }
      )
    }
  }

  @Test func realtimeStreamRejectsPrivateDNSAndHTTPFailureMapsNewErrors() throws {
    let privateSession = MLSBoundedURLSession(
      protocolClasses: [DNSStubURLProtocol.self],
      resolver: { _ in [DNSTestVectors.privateIPv4] }
    )
    defer { privateSession.invalidateAndCancel() }

    let transport = PetrelPlatformTransport(
      homeDsEndpoint: URL(string: "https://chat.catbird.blue"),
      boundedSession: privateSession,
      allowLoopbackForTesting: false
    )
    #expect(throws: CatbirdMLS.MlsError.self) {
      try transport.connectRealtimeStream(homeDsEndpoint: "https://chat.catbird.blue", cursorSeq: nil)
    }
    #expect(PetrelPlatformTransport.httpFailure(MLSBoundedURLSession.BoundedFetchError.disallowedPeerAddress).status == 400)
    #expect(PetrelPlatformTransport.httpFailure(MLSOutboundHTTPValidator.ValidationError.unresolvableHost("missing.example.com")).status == 503)
    #expect(PetrelPlatformTransport.httpFailure(MLSBoundedURLSession.BoundedFetchError.unresolvableHost).status == 503)
  }
}

private final class DNSStubURLProtocol: URLProtocol, @unchecked Sendable {
  private static let lock = NSLock()
  nonisolated(unsafe) private static var requests = 0

  static func reset() { lock.withLock { requests = 0 } }
  static func requestCount() -> Int { lock.withLock { requests } }

  override class func canInit(with request: URLRequest) -> Bool { true }
  override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }

  override func startLoading() {
    Self.lock.withLock { Self.requests += 1 }
    guard let url = request.url,
          let response = HTTPURLResponse(
            url: url, statusCode: 200, httpVersion: "HTTP/1.1", headerFields: ["Content-Type": "text/plain"]
          ) else {
      client?.urlProtocol(self, didFailWithError: URLError(.badURL))
      return
    }
    client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
    client?.urlProtocol(self, didLoad: Data("ok".utf8))
    client?.urlProtocolDidFinishLoading(self)
  }

  override func stopLoading() {}
}
