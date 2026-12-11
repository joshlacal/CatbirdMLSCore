@testable import CatbirdMLSCore
import Foundation
import Testing

@Suite("MLS address policy exemption")
struct MLSAddressPolicyExemptionTests {
  @Test func onlyAnHTTPSDNSNameOriginIsExempt() {
    #expect(MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: URL(string: "https://Chat.Catbird.Blue")) == ["chat.catbird.blue"])
    #expect(MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: URL(string: "http://chat.catbird.blue")).isEmpty)
    #expect(MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: URL(string: "https://198.18.0.1")).isEmpty)
    #expect(MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: URL(string: "https://[::1]")).isEmpty)
    #expect(MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: URL(string: "https://localhost")).isEmpty)
    #expect(MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: URL(string: "https://2130706433")).isEmpty)
    #expect(MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: nil).isEmpty)
  }

  @Test func coversOnlyHTTPSAndWSSOnAListedName() {
    let hosts: Set = ["chat.catbird.blue"]
    #expect(MLSAddressPolicyExemption.covers(URL(string: "https://CHAT.catbird.blue/xrpc/x"), hosts: hosts))
    #expect(MLSAddressPolicyExemption.covers(URL(string: "wss://chat.catbird.blue/sub"), hosts: hosts))
    #expect(!MLSAddressPolicyExemption.covers(URL(string: "http://chat.catbird.blue/"), hosts: hosts))
    #expect(!MLSAddressPolicyExemption.covers(URL(string: "ws://chat.catbird.blue/"), hosts: hosts))
    #expect(!MLSAddressPolicyExemption.covers(URL(string: "https://pds.example.com/"), hosts: hosts))
    #expect(!MLSAddressPolicyExemption.covers(URL(string: "https://evil.chat.catbird.blue/"), hosts: hosts))
    // A forged set naming an address or localhost still covers nothing.
    #expect(!MLSAddressPolicyExemption.covers(URL(string: "https://198.18.0.1/"), hosts: ["198.18.0.1"]))
    #expect(!MLSAddressPolicyExemption.covers(URL(string: "https://localhost/"), hosts: ["localhost"]))
    #expect(!MLSAddressPolicyExemption.covers(URL(string: "https://[::1]/"), hosts: ["::1"]))
  }

  @Test func realtimeStreamHostCheckExemptsOnlyTheConfiguredHost() throws {
    let guards = MLSNetworkGuards(resolver: { _ in [[198, 18, 0, 1]] })
    let configured = MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: URL(string: "https://chat.catbird.blue"))
    let home = try #require(URL(string: "wss://chat.catbird.blue/xrpc/blue.catbird.chat.subscribeEvents"))
    let other = try #require(URL(string: "wss://ds.example.com/xrpc/blue.catbird.chat.subscribeEvents"))
    try MLSWebSocketAddressGuard.validate(home, exemptHosts: configured, guards: guards)
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("ds.example.com")) {
      try MLSWebSocketAddressGuard.validate(other, exemptHosts: configured, guards: guards)
    }
    // Positive control: with no exemption, the configured host itself is rejected.
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("chat.catbird.blue")) {
      try MLSWebSocketAddressGuard.validate(home, exemptHosts: [], guards: guards)
    }
  }

  @Test func realtimeTicketHostCheckRunsAsync() async throws {
    let guards = MLSNetworkGuards(resolver: { _ in [[10, 0, 0, 7]] })
    let configured: Set = ["chat.catbird.blue"]
    let home = try #require(URL(string: "wss://chat.catbird.blue/xrpc/blue.catbird.chat.subscribeEvents?ticket=t"))
    let other = try #require(URL(string: "wss://ds.example.com/xrpc/blue.catbird.chat.subscribeEvents?ticket=t"))
    try await MLSWebSocketAddressGuard.validate(home, exemptHosts: configured, guards: guards)
    await #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("ds.example.com")) {
      try await MLSWebSocketAddressGuard.validate(other, exemptHosts: configured, guards: guards)
    }
  }

  @Test func realtimeHostCheckIsBoundedByItsTimeout() async throws {
    let guards = MLSNetworkGuards(resolver: { _ in
      Thread.sleep(forTimeInterval: 2)
      return [[93, 184, 216, 34]]
    })
    let url = try #require(URL(string: "wss://slow.example.com/"))
    let started = Date()
    #expect(throws: URLError.self) {
      try MLSWebSocketAddressGuard.validate(url, exemptHosts: [], guards: guards, timeout: 0.2)
    }
    await #expect(throws: URLError.self) {
      try await MLSWebSocketAddressGuard.validate(url, exemptHosts: [], guards: guards, timeout: 0.2)
    }
    #expect(Date().timeIntervalSince(started) < 1.5)
  }

  @Test func webSocketSessionsRefuseRedirects() throws {
    let session = URLSession(configuration: .ephemeral)
    defer { session.invalidateAndCancel() }
    let url = try #require(URL(string: "https://chat.catbird.blue/"))
    let task = session.dataTask(with: url)
    let response = try #require(HTTPURLResponse(url: url, statusCode: 302, httpVersion: nil, headerFields: nil))
    var followed: URLRequest? = URLRequest(url: url)
    try MLSWebSocketSessionDelegate(exemptHosts: []).urlSession(
      session,
      task: task,
      willPerformHTTPRedirection: response,
      newRequest: URLRequest(url: #require(URL(string: "https://10.0.0.1/"))),
      completionHandler: { followed = $0 }
    )
    #expect(followed == nil)
  }

  @Test func webSocketPeerMustBePublicBeforeOpen() throws {
    let session = URLSession(configuration: .ephemeral)
    defer { session.invalidateAndCancel() }
    let delegate = MLSWebSocketSessionDelegate(exemptHosts: ["chat.catbird.blue"])
    let other = try #require(URL(string: "wss://ds.example.com/xrpc/blue.catbird.chat.subscribeEvents"))
    let home = try #require(URL(string: "wss://chat.catbird.blue/xrpc/blue.catbird.chat.subscribeEvents"))
    let publicPeer = [MLSPublicAddressPolicy.PeerObservation(isProxyConnection: false, remoteAddress: "93.184.216.34")]
    let privatePeer = [MLSPublicAddressPolicy.PeerObservation(isProxyConnection: false, remoteAddress: "10.0.0.7")]

    let good = session.webSocketTask(with: other)
    #expect(!delegate.isAdmitted(good))
    delegate.recordPeers(publicPeer, for: good)
    #expect(!delegate.isAdmitted(good))
    #expect(delegate.admitOpen(good))
    #expect(delegate.isAdmitted(good))

    let bad = session.webSocketTask(with: other)
    delegate.recordPeers(privatePeer, for: bad)
    #expect(!delegate.admitOpen(bad))
    #expect(!delegate.isAdmitted(bad))

    // Fail closed: a socket that opens with no judged peer is refused.
    let unjudged = session.webSocketTask(with: other)
    #expect(!delegate.admitOpen(unjudged))

    // The configured home DS is exempt, even when its peer looks private.
    let exempt = session.webSocketTask(with: home)
    delegate.recordPeers(privatePeer, for: exempt)
    #expect(delegate.admitOpen(exempt))
    #expect(delegate.isAdmitted(exempt))
    // A session whose delegate is not the checking delegate never yields frames.
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.self) {
      try MLSWebSocketSessionDelegate.requireAdmitted(exempt, in: session)
    }
  }

  @Test(arguments: [(-1.0, 0.0), (0.5, 0.5), (Double.nan, 0.0), (Double.infinity, 86400.0), (1e300, 86400.0)])
  func resolutionTimeoutsAreBounded(_ input: Double, _ expected: Double) {
    #expect(MLSNetworkGuards.boundedSeconds(input) == expected)
  }
}

@Suite("MLS bounded session first-party exemption", .serialized)
struct MLSBoundedSessionExemptionTests {
  private static let configured = MLSAddressPolicyExemption.hosts(forFirstPartyOrigin: URL(string: "https://chat.catbird.blue"))

  private static func session(
    resolved: [UInt8] = [198, 18, 0, 1],
    peer: String = "198.18.0.1",
    resolverDelay: TimeInterval = 0
  ) -> MLSBoundedURLSession {
    MLSBoundedURLSession(
      protocolClasses: [ExemptionStubURLProtocol.self],
      networkGuards: MLSNetworkGuards(
        resolver: { _ in
          if resolverDelay > 0 {
            Thread.sleep(forTimeInterval: resolverDelay)
          }
          return [resolved]
        },
        peerObserver: { _ in [.init(isProxyConnection: false, remoteAddress: peer)] },
        metricsTimeout: 0.5
      )
    )
  }

  private static func request(_ link: String, timeout: TimeInterval = 10) -> URLRequest {
    var request = URLRequest(url: URL(string: link)!)
    request.timeoutInterval = timeout
    return request
  }

  private static func performSync(
    _ session: MLSBoundedURLSession,
    _ request: URLRequest,
    timeout: TimeInterval = 5,
    exemptHosts: Set<String>
  ) async -> Result<(Data, HTTPURLResponse), Error> {
    await withCheckedContinuation { continuation in
      DispatchQueue.global().async {
        continuation.resume(returning: Result {
          try session.performSync(for: request, maxBytes: 1024, timeoutSeconds: timeout, exemptHosts: exemptHosts)
        })
      }
    }
  }

  // MARK: Fake-IP DNS (every name answers 198.18.0.1, peer is 198.18.0.1, no proxy flag)

  @Test func configuredHostPassesUnderFakeIPDNSAsync() async throws {
    ExemptionStubURLProtocol.reset()
    let (data, http) = try await Self.session().data(
      for: Self.request("https://chat.catbird.blue/xrpc/blue.catbird.chat.getOwnDevices"),
      maxBytes: 1024,
      exemptHosts: Self.configured
    )
    #expect(http.statusCode == 200)
    #expect(data == ExemptionStubURLProtocol.body)
    #expect(ExemptionStubURLProtocol.requestCount == 1)
  }

  @Test func configuredHostPassesUnderFakeIPDNSSync() async throws {
    ExemptionStubURLProtocol.reset()
    let outcome = await Self.performSync(
      Self.session(), Self.request("https://chat.catbird.blue/xrpc/blue.catbird.chat.getEntries"),
      exemptHosts: Self.configured
    )
    #expect(try outcome.get().1.statusCode == 200)
    #expect(ExemptionStubURLProtocol.requestCount == 1)
  }

  @Test func otherHostIsRejectedUnderFakeIPDNS() async {
    ExemptionStubURLProtocol.reset()
    await #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) {
      _ = try await Self.session().data(
        for: Self.request("https://pds.example.com/xrpc/com.atproto.repo.getRecord"),
        maxBytes: 1024,
        exemptHosts: Self.configured
      )
    }
    let outcome = await Self.performSync(
      Self.session(), Self.request("https://pds.example.com/xrpc/com.atproto.repo.getRecord"),
      exemptHosts: Self.configured
    )
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) { try outcome.get() }
    #expect(ExemptionStubURLProtocol.requestCount == 0)
  }

  @Test func configuredHostWithoutExemptionIsRejected() async {
    // Positive control: the fake-IP answer alone is what the exemption overrides.
    ExemptionStubURLProtocol.reset()
    await #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("chat.catbird.blue")) {
      _ = try await Self.session().data(
        for: Self.request("https://chat.catbird.blue/xrpc/x"), maxBytes: 1024, exemptHosts: []
      )
    }
    #expect(ExemptionStubURLProtocol.requestCount == 0)
  }

  @Test(arguments: [("https://198.18.0.1/xrpc/x", "198.18.0.1", Set(["198.18.0.1"])), ("http://chat.catbird.blue/xrpc/x", "chat.catbird.blue", Set(["chat.catbird.blue"])), ("https://localhost/xrpc/x", "localhost", Set(["localhost"]))])
  func exemptSetNeverCoversLiteralsCleartextOrLocalhost(_ link: String, _ host: String, _ exempt: Set<String>) async {
    ExemptionStubURLProtocol.reset()
    await #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost(host)) {
      _ = try await Self.session().data(for: Self.request(link), maxBytes: 1024, exemptHosts: exempt)
    }
    #expect(ExemptionStubURLProtocol.requestCount == 0)
  }

  // MARK: Connected peer (DNS answers public, peer is private)

  @Test func privatePeerPassesOnlyForTheConfiguredHost() async throws {
    let session = Self.session(resolved: [93, 184, 216, 34], peer: "10.0.0.7")
    let (_, http) = try await session.data(
      for: Self.request("https://chat.catbird.blue/xrpc/x"), maxBytes: 1024, exemptHosts: Self.configured
    )
    #expect(http.statusCode == 200)
    await #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) {
      _ = try await session.data(
        for: Self.request("https://pds.example.com/xrpc/x"), maxBytes: 1024, exemptHosts: Self.configured
      )
    }
    let sync = await Self.performSync(session, Self.request("https://pds.example.com/xrpc/x"), exemptHosts: Self.configured)
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) { try sync.get() }
    // Positive control: the configured host is peer-checked when the exemption is absent.
    await #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("chat.catbird.blue")) {
      _ = try await session.data(for: Self.request("https://chat.catbird.blue/xrpc/x"), maxBytes: 1024, exemptHosts: [])
    }
  }

  // MARK: Resolution inside the timeout budget

  @Test func slowResolutionCountsAgainstTheSyncBudget() async {
    ExemptionStubURLProtocol.reset()
    let session = Self.session(resolved: [93, 184, 216, 34], peer: "93.184.216.34", resolverDelay: 3)
    let started = Date()
    let outcome = await Self.performSync(
      session, Self.request("https://pds.example.com/xrpc/x"), timeout: 0.3, exemptHosts: []
    )
    let elapsed = Date().timeIntervalSince(started)
    #expect(throws: MLSBoundedURLSession.BoundedFetchError.timedOut(seconds: 0.3)) { try outcome.get() }
    #expect(elapsed < 1.5)
    #expect(ExemptionStubURLProtocol.requestCount == 0)
  }

  @Test func fastResolutionWithinTheSyncBudgetSucceeds() async throws {
    // Positive control for the timeout test: same budget, prompt resolver.
    let session = Self.session(resolved: [93, 184, 216, 34], peer: "93.184.216.34", resolverDelay: 0.05)
    let outcome = await Self.performSync(
      session, Self.request("https://pds.example.com/xrpc/x"), timeout: 1.6, exemptHosts: []
    )
    #expect(try outcome.get().1.statusCode == 200)
  }

  @Test func slowResolutionCountsAgainstTheAsyncRequestTimeout() async {
    ExemptionStubURLProtocol.reset()
    let session = Self.session(resolved: [93, 184, 216, 34], peer: "93.184.216.34", resolverDelay: 3)
    let started = Date()
    await #expect(throws: URLError(.timedOut)) {
      _ = try await session.data(
        for: Self.request("https://pds.example.com/xrpc/x", timeout: 0.3), maxBytes: 1024
      )
    }
    #expect(Date().timeIntervalSince(started) < 1.5)
    #expect(ExemptionStubURLProtocol.requestCount == 0)
  }

  @Test func cancellationEndsAPendingResolution() async {
    ExemptionStubURLProtocol.reset()
    let session = Self.session(resolved: [93, 184, 216, 34], peer: "93.184.216.34", resolverDelay: 3)
    let started = Date()
    let task = Task {
      try await session.data(for: Self.request("https://pds.example.com/xrpc/x", timeout: 10), maxBytes: 1024)
    }
    try? await Task.sleep(for: .milliseconds(100))
    task.cancel()
    await #expect(throws: CancellationError.self) { _ = try await task.value }
    #expect(Date().timeIntervalSince(started) < 1.5)
    #expect(ExemptionStubURLProtocol.requestCount == 0)
  }
}

private final class ExemptionStubURLProtocol: URLProtocol, @unchecked Sendable {
  static let body = Data(#"{"ok":true}"#.utf8)
  private static let lock = NSLock()
  private nonisolated(unsafe) static var count = 0
  static var requestCount: Int {
    lock.withLock { count }
  }

  static func reset() {
    lock.withLock { count = 0 }
  }

  override static func canInit(with _: URLRequest) -> Bool {
    true
  }

  override static func canonicalRequest(for request: URLRequest) -> URLRequest {
    request
  }

  override func startLoading() {
    Self.lock.withLock { Self.count += 1 }
    let response = HTTPURLResponse(
      url: request.url!, statusCode: 200, httpVersion: "HTTP/1.1",
      headerFields: ["Content-Type": "application/json"]
    )!
    client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
    client?.urlProtocol(self, didLoad: Self.body)
    client?.urlProtocolDidFinishLoading(self)
  }

  override func stopLoading() {}
}
