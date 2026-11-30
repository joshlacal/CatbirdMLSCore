import Foundation
import Petrel
import Testing
@testable import CatbirdMLSCore

/// A transport opened for one account must not send that account's requests under another
/// account's session after the app switches accounts.
@Suite("Petrel Platform Transport Bound Account Tests")
struct PetrelPlatformTransportBoundAccountTests {
  @Test("The bound account may send")
  func boundAccountPasses() throws {
    try PetrelPlatformTransport.requireBoundAccount(active: "did:plc:alice", bound: "did:plc:alice")
  }

  @Test("DID comparison ignores case")
  func comparisonIgnoresCase() throws {
    try PetrelPlatformTransport.requireBoundAccount(active: "did:web:Example.com", bound: "did:web:example.com")
  }

  @Test("Another active account is refused as unauthenticated")
  func otherAccountIsRefused() {
    #expect(throws: AuthError.self) {
      try PetrelPlatformTransport.requireBoundAccount(active: "did:plc:bob", bound: "did:plc:alice")
    }
    do {
      try PetrelPlatformTransport.requireBoundAccount(active: "did:plc:bob", bound: "did:plc:alice")
    } catch {
      // The engine sees a retryable 401, never a response from the wrong account.
      #expect(PetrelPlatformTransport.httpFailure(error).status == 401)
    }
  }

  @Test("A slow mint counts toward the warm token's maximum lifetime")
  func slowMintIsDiscarded() async {
    let lock = NSLock()
    nonisolated(unsafe) var now: UInt64 = 1
    let transport = PetrelPlatformTransport(
      boundAccountDid: "did:plc:alice", boundedSession: .shared,
      serviceAuthMinter: { _, _ in
        lock.withLock { now += PetrelPlatformTransport.maxPrewarmedServiceAuthAgeNanoseconds }
        return ("did:plc:alice", "test-token")
      },
      uptimeNanosecondsProvider: { lock.withLock { now } }
    )
    #expect(await transport.warmSendServiceAuthNow() == false)
    #expect(transport.hasFreshPrewarmedSendServiceAuth == false)
  }

  @Test("An unbound transport checks nothing")
  func unboundTransportPasses() throws {
    try PetrelPlatformTransport.requireBoundAccount(active: "did:plc:bob", bound: nil)
  }
}
