import CatbirdMLSCore
import Foundation
import Testing

@Suite("@PublicInit runtime & public API compatibility")
struct PublicInitMacroRuntimeTests {

  // MARK: - Public API Compatibility of Adopted Models (non-@testable import)

  @Test("MLSMessagePayload embeds and payload structs preserve public init signatures and Codable")
  func messagePayloadModelsPublicInit() throws {
    let link = MLSLinkEmbed(url: "https://example.com")
    #expect(link.url == "https://example.com")
    #expect(link.title == nil)
    #expect(link.description == nil)
    #expect(link.thumbnailURL == nil)
    #expect(link.domain == nil)

    let linkFull = MLSLinkEmbed(
      url: "https://example.com",
      title: "Title",
      description: "Desc",
      thumbnailURL: "https://example.com/thumb.jpg",
      domain: "example.com"
    )
    #expect(linkFull.domain == "example.com")

    let gif = MLSGIFEmbed(tenorURL: "https://tenor.com/1", mp4URL: "https://tenor.com/1.mp4")
    #expect(gif.width == nil)
    #expect(gif.height == nil)

    let postImage = MLSPostImage(thumb: URL(string: "https://example.com/t.jpg")!)
    #expect(postImage.fullsize == nil)
    #expect(postImage.alt == nil)

    let post = MLSPostEmbed(
      uri: "at://did:plc:abc/app.bsky.feed.post/1",
      authorDid: "did:plc:abc"
    )
    #expect(post.cid == nil)
    #expect(post.needsFetch == true)

    let postWithCid = MLSPostEmbed(
      uri: "at://did:plc:abc/app.bsky.feed.post/1",
      cid: "bafy123",
      authorDid: "did:plc:abc",
      authorHandle: "alice.bsky.social",
      authorDisplayName: "Alice",
      authorAvatar: URL(string: "https://example.com/a.jpg"),
      text: "hello",
      createdAt: Date(timeIntervalSince1970: 1_700_000_000),
      likeCount: 1,
      replyCount: 2,
      repostCount: 3,
      images: [postImage]
    )
    #expect(postWithCid.needsFetch == false)

    let imageEmbed = MLSImageEmbed(
      blobId: "blob-1",
      key: Data([1, 2, 3]),
      iv: Data([4, 5, 6]),
      sha256: "abc",
      contentType: "image/jpeg",
      size: 100,
      width: 640,
      height: 480
    )
    #expect(imageEmbed.altText == nil)
    #expect(imageEmbed.blurhash == nil)

    let audioEmbed = MLSAudioEmbed(
      blobId: "blob-2",
      key: Data([1]),
      iv: Data([2]),
      sha256: "def",
      contentType: "audio/ogg",
      size: 512,
      durationMs: 2500,
      waveform: [0.1, 0.5, 0.9]
    )
    #expect(audioEmbed.transcript == nil)

    let reaction = MLSReactionPayload(messageId: "m1", emoji: "🔥", action: .add)
    let edit = MLSEditPayload(targetMessageId: "m1", newText: "updated")
    let receipt = MLSReadReceiptPayload(messageId: "m1")
    let ack = MLSDeliveryAckPayload(messageId: "m1")
    let recovery = MLSMessageRecoveryRequestPayload(messageId: "m1", epoch: 3, sequenceNumber: 7)
    let roster = MLSAdminRosterPayload(version: 2, admins: ["did:plc:alice"])
    let adminAction = MLSAdminActionPayload(action: .promote, targetDid: "did:plc:bob")
    let payload = MLSMessagePayload(messageType: .text, text: "hello", embed: .link(linkFull))

    #expect(reaction.action == .add)
    #expect(edit.newText == "updated")
    #expect(receipt.messageId == "m1")
    #expect(ack.messageId == "m1")
    #expect(recovery.sequenceNumber == 7)
    #expect(roster.hash == nil)
    #expect(adminAction.reason == nil)
    #expect(payload.version == 1)
    #expect(payload.recoveredMessageId == nil)

    // Verify Codable round-trip is unaffected by @PublicInitDefault on `let` properties
    let encoded = try payload.encodeToJSON()
    let decoded = try MLSMessagePayload.decodeFromJSON(encoded)
    #expect(decoded.version == 1)
    #expect(decoded.text == "hello")
    #expect(decoded.embed == .link(linkFull))

    let uiReaction = MLSMessageReaction(
      messageId: "m1",
      reaction: "👍",
      senderDID: "did:plc:alice",
      reactedAt: Date(timeIntervalSince1970: 1_700_000_000)
    )
    #expect(uiReaction.reaction == "👍")
  }

  @Test("MLSPresentationTypes structs preserve defaults, labels, and Codable round-trip")
  func presentationTypesPublicInit() throws {
    let convo = MLSConversationModel(
      conversationID: "c1",
      currentUserDID: "did:plc:alice",
      groupID: Data([0x01, 0x02])
    )
    #expect(convo.epoch == 0)
    #expect(convo.generation == 0)
    #expect(convo.sequencerDID == "")
    #expect(convo.spaceURI == nil)
    #expect(convo.joinMethod == .unknown)
    #expect(convo.joinEpoch == 0)
    #expect(convo.isActive == true)
    #expect(convo.needsRejoin == false)
    #expect(convo.requestState == .none)

    let encoder = JSONEncoder()
    let decoder = JSONDecoder()
    let convoRoundTrip = try decoder.decode(MLSConversationModel.self, from: encoder.encode(convo))
    #expect(convoRoundTrip == convo)

    let member = MLSMemberModel(
      memberID: "m1",
      conversationID: "c1",
      currentUserDID: "did:plc:alice",
      did: "did:plc:bob"
    )
    #expect(member.leafIndex == 0)
    #expect(member.isActive == true)
    #expect(member.role == .member)
    #expect(member.handle == nil)

    let event = MLSMembershipEventModel(
      conversationID: "c1",
      currentUserDID: "did:plc:alice",
      memberDID: "did:plc:bob",
      eventType: .joined,
      epoch: 4
    )
    #expect(!event.id.isEmpty)
    #expect(event.actorDID == nil)
    #expect(event.metadata == nil)

    let msg = MLSMessageModel(
      messageID: "msg-1",
      conversationID: "c1",
      currentUserDID: "did:plc:alice",
      senderID: "did:plc:bob",
      plaintextJSON: Data("{}".utf8),
      epoch: 1,
      sequenceNumber: 2,
      timestamp: Date(timeIntervalSince1970: 1_700_000_000),
      isOwn: false
    )
    #expect(msg.senderDeviceID == "")

    let diagnostic = MLSDiagnosticRecord(event: .sendFailed, code: "timeout")
    #expect(diagnostic.conversationIDPrefix == nil)
    #expect(diagnostic.detail.isEmpty)

    let policy = MLSEpochKeyRetentionPolicy(retentionPeriod: 3600)
    #expect(policy.cleanupInterval == 24 * 60 * 60)
    #expect(policy.deleteCiphertextOnExpiry == false)
  }

  @Test("Service, crypto, and client data structs preserve exact public init signatures")
  func serviceAndClientModelsPublicInit() {
    let chatPolicy = MLSChatPolicy()
    #expect(chatPolicy.allowFollowersBypass == nil)
    #expect(chatPolicy.whoCanMessageMe == nil)

    let opened = OpenedCircleKey(circleKey: Data([0xAA]), circleID: "circle-1", keyVersion: 2)
    #expect(opened.keyVersion == 2)

    let wrapOutcome = CircleKeyWrapOutcome(
      recordJSON: "{}",
      rkey: "r1",
      excluded: [(did: "did:plc:bob", reason: "no_devices")]
    )
    #expect(wrapOutcome.excluded.count == 1)

    let capInfo = MLSChatCapabilityInfo(capability: .capable, allowIncoming: .all)
    #expect(capInfo.isCapable)

    let wakeHeader = PushWakeEnvelope.Header(
      wakeKind: "message",
      conversationId: "c1",
      generation: 1,
      seq: 2,
      epoch: 3,
      fetchRequired: false
    )
    #expect(wakeHeader.epoch == 3)

    let ticket = MLSRealtimeSubscriptionTicket(
      wsURL: URL(string: "wss://example.com/ws")!,
      cursor: nil,
      expiresAt: nil
    )
    #expect(ticket.wsURL.scheme == "wss")

    let flush = MLSBackupFlushOutcome(failure: nil, date: Date(timeIntervalSince1970: 0))
    #expect(flush.failure == nil)

    let restoreReport = RestoreAllHistoryReport(
      restoredConversations: 2,
      restoredMessages: 10,
      failedConversations: [:],
      incompleteSequencerDids: []
    )
    #expect(restoreReport.restoredMessages == 10)

    let replenish = MLSKeyPackageReplenishmentResult(
      availableBefore: 5,
      uploadedCount: 15,
      availableAfter: 20,
      skippedByCooldown: false
    )
    #expect(replenish.availableAfter == 20)
  }

  // MARK: - Direct Macro Usage in Swift 6 Downstream Module

  @PublicInit
  struct DownstreamClosureContainer: Sendable {
    let label: String
    let constant = 42
    var count: Int = 7 {
      didSet { _ = oldValue }
    }
    @PublicInitIgnore
    var ignoredState: String = "untouched"
    let compute: @Sendable (Int) -> Int
    let optionalHandler: (@Sendable () -> Void)?
  }

  @PublicInit
  final class DownstreamClass {
    let id: String
    @PublicInitDefault(99)
    let score: Int
    var onUpdate: @MainActor (Int) -> Void
  }

  @Test("@PublicInit works in Swift 6 downstream structs and classes with closures and observers")
  func downstreamSwift6Usage() {
    let container = DownstreamClosureContainer(
      label: "test",
      compute: { $0 * 2 },
      optionalHandler: nil
    )
    #expect(container.label == "test")
    #expect(container.constant == 42)
    #expect(container.count == 7)
    #expect(container.ignoredState == "untouched")
    #expect(container.compute(21) == 42)

    let instance = DownstreamClass(id: "cls-1", onUpdate: { _ in })
    #expect(instance.id == "cls-1")
    #expect(instance.score == 99)
  }
}
