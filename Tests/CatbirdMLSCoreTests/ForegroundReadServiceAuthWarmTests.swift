@testable import CatbirdMLSCore
import CatbirdMLS
import CatbirdMLSTestSupport
import Foundation
import XCTest

/// Foreground pre-warm of single-use service-auth tokens for the first sync's read calls
/// (chat latency v1, lane E2).
final class ForegroundReadServiceAuthWarmTests: XCTestCase {
  private let homeUrl = URL(string: "https://chat.catbird.blue")!
  private let homeDid = "did:web:chat.catbird.blue"
  private let aliceDid = "did:plc:aliceforegroundwarmaaaaa"
  private let getEntriesNSID = "blue.catbird.chat.getEntries"
  private let getConversationsNSID = "blue.catbird.chat.getConversations"

  private final class State: @unchecked Sendable {
    let lock = NSLock()
    var mintsByLxm: [String: Int] = [:]
    var mintedAudiences: [String] = []
    var observedTokens: [String] = []
    var seen = Set<String>()
    var replays = 0
    var mintDelayNs: UInt64 = 5_000_000
  }

  private func makeTransport(_ state: State, session: MLSBoundedURLSession) -> PetrelPlatformTransport {
    PetrelPlatformTransport(
      boundAccountDid: aliceDid,
      homeDsEndpoint: homeUrl,
      homeDsDid: homeDid,
      boundedSession: session,
      httpOverride: { req in
        let auth = req.headers.first { $0.name.caseInsensitiveCompare("Authorization") == .orderedSame }?.value ?? ""
        state.lock.withLock {
          state.observedTokens.append(auth)
          if !state.seen.insert(auth).inserted { state.replays += 1 }
        }
        return PlatformHttpResponse(status: 200, headers: [], body: Data("{}".utf8))
      },
      serviceAuthMinter: { [aliceDid] aud, lxm in
        let delay = state.lock.withLock { state.mintDelayNs }
        try await Task.sleep(nanoseconds: delay)
        let n = state.lock.withLock { () -> Int in
          state.mintsByLxm[lxm, default: 0] += 1
          state.mintedAudiences.append(aud)
          return state.mintsByLxm.values.reduce(0, +)
        }
        return (accountDid: aliceDid, token: "tok-\(n)-\(lxm)-\(aud)")
      },
      activeAccountDidProvider: { [aliceDid] in aliceDid }
    )
  }

  private static func fetch(_ transport: PetrelPlatformTransport, _ nsid: String) async throws -> PlatformHttpResponse {
    try await callFromForeignThread {
      try transport.executeHttp(
        request: PlatformHttpRequest(
          method: "GET",
          url: "https://chat.catbird.blue/xrpc/\(nsid)?conversationId=abc",
          headers: [],
          body: nil
        )
      )
    }
  }

  private func waitUntil(_ condition: () -> Bool) async {
    for _ in 0..<200 where !condition() {
      try? await Task.sleep(nanoseconds: 5_000_000)
    }
  }

  func testForegroundWarmMintsOneTokenPerReadLxmAndEachIsUsedOnce() async throws {
    let session = MLSBoundedURLSession(protocolClasses: [NativeArchiveMockURLProtocol.self])
    defer { session.invalidateAndCancel() }
    let state = State()
    let transport = makeTransport(state, session: session)

    transport.warmForegroundReadServiceAuthIfNeeded()
    transport.warmForegroundReadServiceAuthIfNeeded() // coalesces
    await waitUntil {
      transport.hasFreshPrewarmedServiceAuth(nsid: getEntriesNSID)
        && transport.hasFreshPrewarmedServiceAuth(nsid: getConversationsNSID)
    }
    XCTAssertEqual(state.lock.withLock { state.mintsByLxm }, [getEntriesNSID: 1, getConversationsNSID: 1])
    XCTAssertFalse(transport.hasFreshPrewarmedSendServiceAuth, "read warm must not fill the sendMessage slot")

    // First getEntries consumes the warm token without minting.
    let entries = try await Self.fetch(transport, getEntriesNSID)
    XCTAssertEqual(entries.status, 200)
    XCTAssertEqual(state.lock.withLock { state.mintsByLxm[getEntriesNSID] }, 1)
    XCTAssertFalse(transport.hasFreshPrewarmedServiceAuth(nsid: getEntriesNSID))
    XCTAssertTrue(transport.hasFreshPrewarmedServiceAuth(nsid: getConversationsNSID))
    XCTAssertTrue(state.lock.withLock { state.observedTokens.last ?? "" }.contains(getEntriesNSID))

    // Second getEntries mints a fresh token: the warm one is single-use.
    let entriesAgain = try await Self.fetch(transport, getEntriesNSID)
    XCTAssertEqual(entriesAgain.status, 200)
    XCTAssertEqual(state.lock.withLock { state.mintsByLxm[getEntriesNSID] }, 2)

    // Concurrent read calls never share a token.
    try await withThrowingTaskGroup(of: UInt16.self) { group in
      let nsid = getConversationsNSID
      for _ in 0..<8 {
        group.addTask { try await Self.fetch(transport, nsid).status }
      }
      for try await status in group { XCTAssertEqual(status, 200) }
    }
    XCTAssertEqual(state.lock.withLock { state.replays }, 0, "single-use jti must never repeat")
    XCTAssertEqual(state.lock.withLock { state.mintsByLxm[getConversationsNSID] }, 8, "1 warm + 7 fresh mints")
  }

  func testReadRequestAwaitsInFlightWarmInsteadOfMintingAgain() async throws {
    let session = MLSBoundedURLSession(protocolClasses: [NativeArchiveMockURLProtocol.self])
    defer { session.invalidateAndCancel() }
    let state = State()
    state.mintDelayNs = 150_000_000
    let transport = makeTransport(state, session: session)

    transport.warmForegroundReadServiceAuthIfNeeded()
    let conversations = try await Self.fetch(transport, getConversationsNSID)
    XCTAssertEqual(conversations.status, 200)
    XCTAssertEqual(state.lock.withLock { state.mintsByLxm[getConversationsNSID] }, 1)
    XCTAssertEqual(state.lock.withLock { state.replays }, 0)
  }

  func testInvalidateEvictsReadSlots() async throws {
    let session = MLSBoundedURLSession(protocolClasses: [NativeArchiveMockURLProtocol.self])
    defer { session.invalidateAndCancel() }
    let state = State()
    let transport = makeTransport(state, session: session)

    transport.warmForegroundReadServiceAuthIfNeeded()
    await waitUntil { transport.hasFreshPrewarmedServiceAuth(nsid: getEntriesNSID) }
    transport.invalidatePrewarmedServiceAuth()
    XCTAssertFalse(transport.hasFreshPrewarmedServiceAuth(nsid: getEntriesNSID))
    XCTAssertFalse(transport.hasFreshPrewarmedServiceAuth(nsid: getConversationsNSID))
  }

  /// The narrow sign-in permission is `rpc:*?aud=did:web:chat.catbird.blue%23atproto_mls`, and
  /// account servers compare the audience as a whole string. A plain DID is refused.
  func testEveryMintNamesTheDeliveryServiceEntryInTheAudience() async throws {
    let session = MLSBoundedURLSession(protocolClasses: [NativeArchiveMockURLProtocol.self])
    defer { session.invalidateAndCancel() }
    let state = State()
    let transport = makeTransport(state, session: session)

    transport.warmForegroundReadServiceAuthIfNeeded()
    await waitUntil {
      transport.hasFreshPrewarmedServiceAuth(nsid: getEntriesNSID)
        && transport.hasFreshPrewarmedServiceAuth(nsid: getConversationsNSID)
    }
    _ = try await Self.fetch(transport, getEntriesNSID)
    _ = try await Self.fetch(transport, "blue.catbird.chat.sendMessage")
    _ = try await Self.fetch(transport, "blue.catbird.chat.getOwnDevices")
    // The stub answers without a capability, so this throws after the mint under test.
    _ = try? await transport.mintLabyrinthErasureCapability(forAccountDid: aliceDid)

    let audiences = state.lock.withLock { state.mintedAudiences }
    let minted = state.lock.withLock { Set(state.mintsByLxm.keys) }
    XCTAssertTrue(minted.contains(PetrelPlatformTransport.labyrinthDeleteAccountDataNSID))
    XCTAssertGreaterThanOrEqual(audiences.count, 5)
    XCTAssertEqual(Set(audiences), ["did:web:chat.catbird.blue#atproto_mls"])
    // The warm getEntries token was spent, so the slot and the request agree on the audience.
    XCTAssertEqual(state.lock.withLock { state.mintsByLxm[getEntriesNSID] }, 1)
  }

  func testServiceAuthAudienceIsTheSameForBothSpellingsOfTheServiceDID() {
    XCTAssertEqual(MLSEnvironment.production.serviceAuthAudience, "did:web:chat.catbird.blue#atproto_mls")
    for did in ["did:web:ds.example.com", "did:web:ds.example.com#atproto_mls"] {
      let environment = MLSEnvironment.custom(serviceDID: did)
      XCTAssertEqual(environment.serviceAuthAudience, "did:web:ds.example.com#atproto_mls")
      XCTAssertEqual(environment.bareServiceDID, "did:web:ds.example.com")
    }
  }
}
