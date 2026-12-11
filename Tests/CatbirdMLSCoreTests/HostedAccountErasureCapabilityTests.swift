import CatbirdMLS
@testable import CatbirdMLSCore
import Foundation
import XCTest

final class HostedAccountErasureCapabilityTests: XCTestCase {
  private final class MockErasureURLProtocol: URLProtocol {
    nonisolated(unsafe) static var handler: ((URLRequest) throws -> (Int, Data))?

    override class func canInit(with request: URLRequest) -> Bool { true }
    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }

    override func startLoading() {
      guard let handler = Self.handler else {
        client?.urlProtocol(self, didFailWithError: URLError(.badServerResponse))
        return
      }
      do {
        let (status, data) = try handler(request)
        let response = HTTPURLResponse(
          url: request.url ?? URL(string: "https://chat.catbird.blue")!,
          statusCode: status,
          httpVersion: "HTTP/1.1",
          headerFields: ["Content-Type": "application/json"]
        )!
        client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
        client?.urlProtocol(self, didLoad: data)
        client?.urlProtocolDidFinishLoading(self)
      } catch {
        client?.urlProtocol(self, didFailWithError: error)
      }
    }

    override func stopLoading() {}
  }

  override func tearDown() {
    MockErasureURLProtocol.handler = nil
    super.tearDown()
  }

  func testCapabilityRedactsAuthorizationTokenInDescriptions() {
    let secret = "super-secret-erasure-capability-jwt"
    let capability = MLSHostedAccountErasureCapability(
      accountDid: "did:plc:capabilitytest01",
      homeDsEndpoint: URL(string: "https://chat.catbird.blue")!,
      homeDsDid: "did:web:chat.catbird.blue",
      authorizationToken: secret,
      issuedAt: Date(timeIntervalSince1970: 1_700_000_000),
      expiresAt: Date(timeIntervalSince1970: 1_700_000_300)
    )

    XCTAssertFalse(capability.description.contains(secret))
    XCTAssertFalse(capability.debugDescription.contains(secret))
    XCTAssertTrue(capability.description.contains("<redacted>"))
  }

  func testStandaloneRedemptionConfirms200AndRejectsPendingOrUnverified() async throws {
    let config = URLSessionConfiguration.ephemeral
    config.protocolClasses = [MockErasureURLProtocol.self]
    let session = URLSession(configuration: config)
    defer { session.invalidateAndCancel() }

    let capability = MLSHostedAccountErasureCapability(
      accountDid: "did:plc:capabilitytest02",
      homeDsEndpoint: URL(string: "https://chat.catbird.blue")!,
      homeDsDid: "did:web:chat.catbird.blue",
      authorizationToken: "staged-capability-jwt",
      issuedAt: Date(),
      expiresAt: Date().addingTimeInterval(300)
    )

    var capturedAuth: String?
    var capturedCompletionHeader: String?
    MockErasureURLProtocol.handler = { request in
      capturedAuth = request.value(forHTTPHeaderField: "Authorization")
      capturedCompletionHeader = request.value(forHTTPHeaderField: "Catbird-Require-Erasure-Completion")
      return (200, Data(#"{"erasureCompletion":"confirmed"}"#.utf8))
    }

    try await MLSClientCoordinator.redeemPendingHostedAccountErasureCapability(
      capability,
      session: session
    )
    XCTAssertEqual(capturedAuth, "Bearer staged-capability-jwt")
    XCTAssertEqual(capturedCompletionHeader, "1")

    for (status, body, expectedSubstring) in [
      (202, #"{"erasureCompletion":"confirmed"}"#, "PeerErasurePending"),
      (409, #"{"error":"PeerErasurePending"}"#, "PeerErasurePending"),
      (409, #"{"error":"PeerErasureUnverified"}"#, "PeerErasureUnverified"),
      (200, #"{"erasureCompletion":"unknown"}"#, "PeerErasureUnverified"),
    ] {
      MockErasureURLProtocol.handler = { _ in (status, Data(body.utf8)) }
      do {
        try await MLSClientCoordinator.redeemPendingHostedAccountErasureCapability(
          capability,
          session: session
        )
        XCTFail("Expected redemption to fail for status \(status)")
      } catch CatbirdMLS.MlsError.InvalidState(let message) {
        XCTAssertTrue(message.contains(expectedSubstring))
      }
    }
  }
}
