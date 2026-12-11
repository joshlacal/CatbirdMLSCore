@testable import CatbirdMLSCore
import Foundation
import Testing

/// Identical vectors live in Catbird `CatbirdTests/HardenedURLFetcherTests.swift`
/// (`PublicAddressVectors`). The app and this package keep separate range tables; these lists
/// keep them in sync. Change both files together. Each list stays on one line because SwiftFormat
/// wants a trailing comma on a wrapped literal and SwiftLint forbids one.
private enum PublicAddressVectors {
  static let blockedIPv4: [String] = ["0.0.0.0", "10.1.2.3", "100.64.0.1", "100.127.255.254", "127.0.0.1", "169.254.169.254", "172.16.0.1", "172.31.255.255", "192.0.0.1", "192.0.2.1", "192.168.1.1", "198.18.0.1", "198.51.100.7", "203.0.113.9", "224.0.0.1", "255.255.255.255"]
  static let blockedIPv6: [String] = ["::", "::1", "::7f00:1", "::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254", "::ffff:0:10.0.0.1", "64:ff9b::a00:1", "64:ff9b::a9fe:a9fe", "2002:c0a8:101::1", "fc00::1", "fd12:3456::1", "fe80::1", "fec0::1", "ff02::1", "2001:db8::1"]
  static let blocked = blockedIPv4 + blockedIPv6
  static let allowed: [String] = ["8.8.8.8", "1.1.1.1", "93.184.216.34", "100.128.0.1", "172.32.0.1", "2606:4700:4700::1111", "2001:4860:4860::8888", "64:ff9b::808:808", "::ffff:8.8.8.8", "2002:808:808::1"]
}

@Suite("MLS public address policy")
struct MLSPublicAddressPolicyTests {
  @Test(arguments: PublicAddressVectors.blocked)
  func nonPublicAddressesAreBlocked(_ address: String) {
    #expect(!MLSPublicAddressPolicy.isPublicAddressString(address))
  }

  @Test(arguments: PublicAddressVectors.allowed)
  func publicAddressesAreAllowed(_ address: String) {
    #expect(MLSPublicAddressPolicy.isPublicAddressString(address))
  }

  @Test func zoneSuffixAndGarbageAreNotPublic() {
    #expect(!MLSPublicAddressPolicy.isPublicAddressString("fe80::1%en0"))
    #expect(!MLSPublicAddressPolicy.isPublicAddressString("pds.example.com"))
    #expect(!MLSPublicAddressPolicy.isPublicAddressString(""))
  }

  @Test(arguments: ["https://[2002:c0a8:101::1]/", "https://[2001:db8::1]/", "https://192.0.2.1/", "https://203.0.113.9/"])
  func literalEndpointsInNewlyDeniedRangesAreRejected(_ link: String) throws {
    #expect(try !MLSOutboundHTTPValidator.isValidPublicHTTPSServiceEndpoint(#require(URL(string: link))))
  }

  @Test(arguments: ["https://metadata/", "https://intranet/", "https://pds.intranet/", "https://service.lan/", "https://router.home/", "https://api.corp/"])
  func singleLabelAndLocalSuffixEndpointsAreRejected(_ link: String) throws {
    #expect(try !MLSOutboundHTTPValidator.isValidPublicHTTPSServiceEndpoint(#require(URL(string: link))))
  }

  @Test func hostResolvingToAnyPrivateAddressIsRejected() {
    let rebinding: MLSPublicAddressPolicy.Resolver = { _ in [[93, 184, 216, 34], [169, 254, 169, 254]] }
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) {
      try MLSPublicAddressPolicy.validateResolvedHost("pds.example.com", resolver: rebinding)
    }
    let ula: MLSPublicAddressPolicy.Resolver = { _ in [[0xFD] + Array(repeating: 0, count: 14) + [1]] }
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) {
      try MLSPublicAddressPolicy.validateResolvedHost("pds.example.com", resolver: ula)
    }
    let empty: MLSPublicAddressPolicy.Resolver = { _ in [] }
    #expect(throws: URLError.self) {
      try MLSPublicAddressPolicy.validateResolvedHost("pds.example.com", resolver: empty)
    }
    try? MLSPublicAddressPolicy.validateResolvedHost("pds.example.com", resolver: { _ in [[8, 8, 8, 8]] })
  }

  @Test func everyLookupAsksTheResolverAgain() throws {
    // No trust decision is cached: a name that later rebinds to a private address is caught.
    let answers = AnswerSequence([[[8, 8, 8, 8]], [[127, 0, 0, 1]]])
    try MLSPublicAddressPolicy.validateResolvedHost("rebind.example.com", resolver: { _ in answers.next() })
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.self) {
      try MLSPublicAddressPolicy.validateResolvedHost("rebind.example.com", resolver: { _ in answers.next() })
    }
  }

  @Test func peerVerdict() {
    typealias Peer = MLSPublicAddressPolicy.PeerObservation
    #expect(!MLSPublicAddressPolicy.peersArePublic([]))
    #expect(MLSPublicAddressPolicy.peersArePublic([Peer(isProxyConnection: false, remoteAddress: "8.8.8.8")]))
    #expect(!MLSPublicAddressPolicy.peersArePublic([Peer(isProxyConnection: false, remoteAddress: nil)]))
    #expect(!MLSPublicAddressPolicy.peersArePublic([Peer(isProxyConnection: false, remoteAddress: "10.0.0.1")]))
    #expect(MLSPublicAddressPolicy.peersArePublic([Peer(isProxyConnection: true, remoteAddress: "10.0.0.1")]))
  }
}

@Suite("MLS bounded session network guards", .serialized)
struct MLSBoundedSessionNetworkGuardTests {
  private static func session(peer: String, resolved: [UInt8] = [93, 184, 216, 34]) -> MLSBoundedURLSession {
    MLSBoundedURLSession(
      protocolClasses: [GuardStubURLProtocol.self],
      networkGuards: MLSNetworkGuards(
        resolver: { _ in [resolved] },
        peerObserver: { _ in [.init(isProxyConnection: false, remoteAddress: peer)] },
        metricsTimeout: 0.5
      )
    )
  }

  private static let request = URLRequest(url: URL(string: "https://pds.example.com/xrpc/com.atproto.repo.getRecord")!)

  @Test func publicPeerDeliversTheBody() async throws {
    let (data, http) = try await Self.session(peer: "93.184.216.34").data(for: Self.request, maxBytes: 1024)
    #expect(http.statusCode == 200)
    #expect(data == GuardStubURLProtocol.body)
  }

  @Test func asyncFetchFailsWhenConnectedPeerIsPrivate() async {
    await #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) {
      _ = try await Self.session(peer: "169.254.169.254").data(for: Self.request, maxBytes: 1024)
    }
  }

  @Test func syncFetchFailsWhenConnectedPeerIsPrivate() async throws {
    let session = Self.session(peer: "fd00::7")
    let outcome: Result<Void, Error> = await withCheckedContinuation { continuation in
      DispatchQueue.global().async {
        continuation.resume(returning: Result {
          _ = try session.performSync(for: Self.request, maxBytes: 1024, timeoutSeconds: 5)
        })
      }
    }
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) { try outcome.get() }
  }

  @Test func hostResolvingPrivateIsRejectedBeforeConnecting() async {
    GuardStubURLProtocol.resetCount()
    await #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedHost("pds.example.com")) {
      _ = try await Self.session(peer: "93.184.216.34", resolved: [10, 0, 0, 9]).data(for: Self.request, maxBytes: 1024)
    }
    #expect(GuardStubURLProtocol.requestCount == 0)
  }
}

private final class AnswerSequence: @unchecked Sendable {
  private let lock = NSLock()
  private var answers: [[[UInt8]]]
  init(_ answers: [[[UInt8]]]) {
    self.answers = answers
  }

  func next() -> [[UInt8]] {
    lock.withLock { answers.isEmpty ? [] : answers.removeFirst() }
  }
}

private final class GuardStubURLProtocol: URLProtocol, @unchecked Sendable {
  static let body = Data(#"{"ok":true}"#.utf8)
  private static let lock = NSLock()
  private nonisolated(unsafe) static var count = 0
  static var requestCount: Int {
    lock.withLock { count }
  }

  static func resetCount() {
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
