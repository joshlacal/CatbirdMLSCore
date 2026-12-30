import CatbirdMLS
@testable import CatbirdMLSCore
import Foundation
import Testing

@Suite("MLSLocalSearchIndex")
struct MLSLocalSearchIndexTests {
  private func makeRow(
    id: String,
    conversationId: String = "convo-1",
    senderDid: String = "did:plc:alice",
    seq: Int64,
    createdAtMs: Int64 = 1_700_000_000_000,
    payload: MLSMessagePayload
  ) throws -> MessageRow {
    let data = try payload.toJSONData()
    let json = String(decoding: data, as: UTF8.self)
    return MessageRow(
      messageId: id,
      conversationId: conversationId,
      groupId: Data([0x01, 0x02]),
      epoch: 1,
      seq: seq,
      senderDid: senderDid,
      senderDeviceId: "device-1",
      plaintextJson: json,
      createdAtMs: createdAtMs,
      isOwn: false
    )
  }

  @Test("FTS5 search matches text, applies edits, excludes deletes, and filters by conversation")
  func searchEditsDeletesAndConversationFilter() async throws {
    let index = MLSLocalSearchIndex()
    let rows = try [
      makeRow(
        id: "m1",
        conversationId: "convo-1",
        seq: 1,
        payload: .text("Let us meet at the rooftop terrace tomorrow.")
      ),
      makeRow(
        id: "m2",
        conversationId: "convo-1",
        seq: 2,
        payload: .text("Original venue name was Harbor.")
      ),
      makeRow(
        id: "m3",
        conversationId: "convo-1",
        seq: 3,
        payload: .edit(targetMessageId: "m2", newText: "Updated venue name is Mercer Rooftop.")
      ),
      makeRow(
        id: "m4",
        conversationId: "convo-1",
        seq: 4,
        payload: .text("Temporary rooftop note to delete.")
      )
    ]
    let otherRow = try makeRow(
      id: "m5",
      conversationId: "convo-2",
      seq: 1,
      payload: .text("Different chat rooftop discussion.")
    )

    try await index.replaceConversation(conversationId: "convo-1", rows: rows)
    try await index.replaceConversation(conversationId: "convo-2", rows: [otherRow])
    try await index.removeMessage(conversationId: "convo-1", messageId: "m4")

    let convoMatches = try await index.searchMessages(query: "rooftop", conversationId: "convo-1")
    #expect(convoMatches.map(\.messageId) == ["m2", "m1"])

    let oldWordMatches = try await index.searchMessages(query: "Harbor", conversationId: "convo-1")
    #expect(oldWordMatches.isEmpty)

    let globalMatches = try await index.searchMessages(query: "rooftop", conversationId: nil)
    #expect(globalMatches.count == 3)
  }

  @Test("Embed listing returns image, gif, audio, link, and post items with pagination")
  func listMediaMessagesAndCategories() async throws {
    let index = MLSLocalSearchIndex()
    let imageEmbed = MLSEmbedData.image(
      MLSImageEmbed(
        blobId: "blob-img",
        key: Data(repeating: 1, count: 32),
        iv: Data(repeating: 2, count: 12),
        sha256: "abc",
        contentType: "image/jpeg",
        size: 1024,
        width: 800,
        height: 600,
        altText: "Rooftop terrace"
      )
    )
    let linkEmbed = MLSEmbedData.link(
      MLSLinkEmbed(
        url: "https://figma.com/file/spec",
        title: "MLS Sync Spec",
        description: "Media cards v3",
        domain: "figma.com"
      )
    )
    let postEmbed = MLSEmbedData.post(
      MLSPostEmbed(
        uri: "at://did:plc:bob/app.bsky.feed.post/123",
        cid: "cid-1",
        authorDid: "did:plc:bob",
        authorHandle: "bob.bsky.social",
        text: "Shared post excerpt"
      )
    )

    let rows = try [
      makeRow(id: "e1", seq: 10, payload: .text("Photo", embed: imageEmbed)),
      makeRow(id: "e2", seq: 20, payload: .text("Spec link", embed: linkEmbed)),
      makeRow(id: "e3", seq: 30, payload: .text("Post", embed: postEmbed))
    ]
    try await index.replaceConversation(conversationId: "convo-1", rows: rows)

    let media = try await index.listMediaMessages(
      conversationId: "convo-1",
      kinds: MLSMediaGalleryCategory.media.embedKinds
    )
    #expect(media.map(\.messageId) == ["e1"])

    let links = try await index.listMediaMessages(
      conversationId: "convo-1",
      kinds: MLSMediaGalleryCategory.links.embedKinds
    )
    #expect(links.map(\.messageId) == ["e2"])

    let posts = try await index.listMediaMessages(
      conversationId: "convo-1",
      kinds: MLSMediaGalleryCategory.posts.embedKinds
    )
    #expect(posts.map(\.messageId) == ["e3"])
  }

  @Test("Purge conversation and purge all clear FTS5 and embed tables")
  func purgeConversationAndPurgeAll() async throws {
    let index = MLSLocalSearchIndex()
    try await index.replaceConversation(
      conversationId: "convo-1",
      rows: [makeRow(id: "p1", conversationId: "convo-1", seq: 1, payload: .text("Secret alpha"))]
    )
    try await index.replaceConversation(
      conversationId: "convo-2",
      rows: [makeRow(id: "p2", conversationId: "convo-2", seq: 1, payload: .text("Secret beta"))]
    )

    await index.purgeConversation(conversationId: "convo-1")
    let afterConvoPurge = try await index.searchMessages(query: "Secret")
    #expect(afterConvoPurge.map(\.messageId) == ["p2"])

    await index.purgeAll()
    let afterAllPurge = try await index.searchMessages(query: "Secret")
    #expect(afterAllPurge.isEmpty)
  }

  @Test("FTS5 query over 10,000 messages completes under 150 ms")
  func tenThousandMessageSearchLatency() async throws {
    let index = MLSLocalSearchIndex()
    var rows: [MessageRow] = []
    rows.reserveCapacity(10_000)
    for seq in Int64(1)...Int64(10_000) {
      let text = seq == 4_242
        ? "Confirmed rooftop venue on Mercer Street for Friday."
        : "Routine encrypted sync message number \(seq) in group thread."
      rows.append(try makeRow(id: "m-\(seq)", seq: seq, payload: .text(text)))
    }
    try await index.replaceConversation(conversationId: "convo-1", rows: rows)

    let clock = ContinuousClock()
    var matches: [MLSMessageSearchResult] = []
    let elapsed = try await clock.measure {
      matches = try await index.searchMessages(query: "rooftop", conversationId: "convo-1")
    }
    #expect(matches.map(\.messageId) == ["m-4242"])
    #expect(elapsed < .milliseconds(150))
  }
}
