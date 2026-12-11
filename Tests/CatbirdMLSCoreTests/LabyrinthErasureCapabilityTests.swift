import CatbirdMLS
@testable import CatbirdMLSCore
import Foundation
import os
import XCTest

final class LabyrinthErasureCapabilityTests: XCTestCase {
  func testDescriptionRedactsCapabilityToken() throws {
    let endpoint = try XCTUnwrap(URL(string: "https://chat.catbird.blue"))
    let capability = LabyrinthErasureCapability(
      accountDid: "did:plc:alice123",
      capabilityToken: "super-secret-capability-token",
      deliveryServiceEndpoint: endpoint,
      deliveryServiceDid: "did:web:chat.catbird.blue",
      expiresAt: Date().addingTimeInterval(120),
      kind: .deliveryServiceCapability
    )
    XCTAssertFalse(capability.description.contains("super-secret-capability-token"))
    XCTAssertFalse(capability.debugDescription.contains("super-secret-capability-token"))
  }

  func testMintRedeemAndRevokeDeliveryServiceCapability() async throws {
    let observed = OSAllocatedUnfairLock(initialState: (paths: [String](), sawCapabilityHeader: false))

    let transport = PetrelPlatformTransport(
      boundAccountDid: "did:plc:alice123",
      homeDsEndpoint: URL(string: "https://chat.catbird.blue"),
      homeDsDid: "did:web:chat.catbird.blue",
      httpOverride: { request in
        guard let url = URL(string: request.url) else {
          return PlatformHttpResponse(status: 400, headers: [], body: Data())
        }
        observed.withLock { $0.paths.append(url.path) }
        switch url.path {
        case "/xrpc/blue.catbird.labyrinth.mintErasureCapability":
          return PlatformHttpResponse(
            status: 200,
            headers: [],
            body: Data(#"{"capabilityToken":"cap-token-xyz","expiresAt":4102444800}"#.utf8)
          )
        case "/xrpc/blue.catbird.labyrinth.deleteAccountData":
          let hasHeader = request.headers.contains {
            $0.name.lowercased() == "catbird-erasure-capability" && $0.value == "cap-token-xyz"
          }
          observed.withLock { $0.sawCapabilityHeader = hasHeader }
          return PlatformHttpResponse(
            status: 200,
            headers: [],
            body: Data(#"{"erasureCompletion":"confirmed"}"#.utf8)
          )
        case "/xrpc/blue.catbird.labyrinth.revokeErasureCapability":
          return PlatformHttpResponse(status: 200, headers: [], body: Data())
        default:
          return PlatformHttpResponse(status: 404, headers: [], body: Data())
        }
      }
    )

    let capability = try await transport.mintLabyrinthErasureCapability(forAccountDid: "did:plc:alice123")
    XCTAssertEqual(capability.kind, .deliveryServiceCapability)
    XCTAssertEqual(capability.capabilityToken, "cap-token-xyz")
    XCTAssertFalse(capability.isExpired)

    try await transport.redeemLabyrinthErasureCapability(capability)
    XCTAssertTrue(observed.withLock { $0.sawCapabilityHeader })

    await transport.revokeLabyrinthErasureCapability(capability)
    let expectedPaths = ["/xrpc/blue.catbird.labyrinth.mintErasureCapability", "/xrpc/blue.catbird.labyrinth.deleteAccountData", "/xrpc/blue.catbird.labyrinth.revokeErasureCapability"]
    XCTAssertEqual(observed.withLock { $0.paths }, expectedPaths)
  }

  func testMintFallsBackToPreAuthorizedServiceAuthWhenEndpointNotImplemented() async throws {
    let transport = PetrelPlatformTransport(
      boundAccountDid: "did:plc:alice123",
      homeDsEndpoint: URL(string: "https://chat.catbird.blue"),
      homeDsDid: "did:web:chat.catbird.blue",
      httpOverride: { _ in
        PlatformHttpResponse(status: 404, headers: [], body: Data(#"{"error":"MethodNotImplemented"}"#.utf8))
      }
    )

    let capability = try await transport.mintLabyrinthErasureCapability(forAccountDid: "did:plc:alice123")
    XCTAssertEqual(capability.kind, .preAuthorizedServiceAuth)
    XCTAssertFalse(capability.capabilityToken.isEmpty)
  }

  func testValidateHostedErasureResponseRequiresConfirmedCompletion() {
    XCTAssertNoThrow(
      try PetrelPlatformTransport.validateHostedErasureResponse(
        status: 200,
        body: Data(#"{"erasureCompletion":"confirmed"}"#.utf8)
      )
    )
    XCTAssertThrowsError(
      try PetrelPlatformTransport.validateHostedErasureResponse(
        status: 202,
        body: Data(#"{"erasureCompletion":"confirmed"}"#.utf8)
      )
    )
    XCTAssertThrowsError(
      try PetrelPlatformTransport.validateHostedErasureResponse(
        status: 200,
        body: Data("{}".utf8)
      )
    )
    XCTAssertThrowsError(
      try PetrelPlatformTransport.validateHostedErasureResponse(
        status: 409,
        body: Data(#"{"error":"PeerErasurePending"}"#.utf8)
      )
    )
  }
}
