import CatbirdMLS
@testable import CatbirdMLSCore
import Foundation
import Testing

private let owner = "did:plc:circlecryptotest0000000"
private let spaceURI = "at:space/\(owner)/blue.catbird.circle.encrypted/c1"

private let picture = CircleStoryPictureKey(
  cid: "bafkreistory", key: Data(repeating: 0xAB, count: 32), iv: Data(repeating: 0xCD, count: 12),
  sha256: "00", mimeType: "image/jpeg", alt: "private words", width: 1080, height: 1920
)

private func sealedStory(authorDID: String) -> SealedCircleStory {
  SealedCircleStory(
    sealedJSON: "{}", circleID: "c1", spaceURI: spaceURI,
    storyURI: "at://\(owner)/blue.catbird.circle.story/3k", authorDID: authorDID,
    createdAt: "2026-12-24T12:00:00.000Z", expiresAt: "2026-12-25T12:00:00.000Z"
  )
}

@Suite("CircleStoryCrypto")
struct CircleStoryCryptoTests {
  @Test func sealRequestSignsMillisecondTimesAndServerNow() {
    let created = Date(timeIntervalSince1970: 1_798_113_600.5)
    let request = CircleStoryDraft(
      circleID: "c1", spaceURI: spaceURI, storyURI: "at://x", createdAt: created,
      expiresAt: created.addingTimeInterval(86400), picture: picture,
      serverMemberDIDs: ["did:plc:member"], serverHighestKeyVersion: 3, now: created
    ).ffi
    #expect(request.createdAt == CircleCryptoFormat.createdAt(created))
    #expect(request.createdAt.hasSuffix(".500Z"))
    #expect(request.nowMs == 1_798_113_600_500)
    #expect(request.serverMemberDids == ["did:plc:member"])
    #expect(request.serverHighestKeyVersion == 3)
    #expect(CircleStoryPictureKey(request.picture) == picture)
  }

  @Test func openRequestPassesRecordStringsVerbatim() {
    let story = sealedStory(authorDID: owner)
    let request = story.ffi(serviceHalf: Data(repeating: 1, count: 32), now: Date(timeIntervalSince1970: 1))
    #expect(request.sealedJson == story.sealedJSON)
    #expect(request.createdAt == story.createdAt)
    #expect(request.expiresAt == story.expiresAt)
    #expect(request.authorDid == owner)
    #expect(request.nowMs == 1000)
  }

  @Test func descriptionsHideSecrets() {
    let outcome = CircleStorySealOutcome(
      sealedJSON: "{}", serviceHalf: Data(repeating: 0xEF, count: 32), serviceHalfCommitment: Data(),
      authorEpochHead: Data(), createdAt: "", expiresAt: "", recipients: [], unapproved: [],
      missing: [], excluded: [], unreachable: []
    )
    for text in [String(describing: picture), String(reflecting: picture)] {
      #expect(text.contains("<redacted>"))
      #expect(!text.contains("private words"))
    }
    #expect(String(reflecting: outcome).contains("serviceHalf: <redacted>"))
  }

  @Test func openRefusesAnAuthorWhoDoesNotOwnTheSpace() async throws {
    let (client, root) = try makeUnenrolledClient()
    defer { trash(root) }
    let crypto = FFICircleCrypto(client: client)
    do {
      _ = try await crypto.openStory(
        sealedStory(authorDID: "did:plc:someoneelse"), serviceHalf: Data(count: 32), now: Date()
      )
      Issue.record("expected the open to be refused")
    } catch let error as CircleCryptoError {
      guard case .untrusted = error else {
        Issue.record("expected untrusted, got \(error)")
        return
      }
    }
  }
}
