import CatbirdMLS
@testable import CatbirdMLSCore
import Foundation
import Testing

private final class SearchTestStubTransport: PlatformTransport, @unchecked Sendable {
  func executeHttp(request _: PlatformHttpRequest) throws -> PlatformHttpResponse {
    PlatformHttpResponse(status: 200, headers: [], body: Data("{}".utf8))
  }

  func connectRealtimeStream(homeDsEndpoint _: String, cursorSeq _: Int64?) throws {}
  func disconnectRealtimeStream() throws {}
}

@Suite("MLSLocalSearchSync")
struct MLSLocalSearchSyncTests {
  private func makeRow(
    id: String,
    conversationId: String,
    seq: Int64,
    payload: MLSMessagePayload
  ) throws -> MessageRow {
    let data = try payload.encodeToJSON()
    let json = try #require(String(bytes: data, encoding: .utf8))
    return MessageRow(
      messageId: id,
      conversationId: conversationId,
      groupId: Data([0x01, 0x02]),
      epoch: 1,
      seq: seq,
      senderDid: "did:plc:alice",
      senderDeviceId: "device-1",
      plaintextJson: json,
      createdAtMs: 1_700_000_000_000,
      isOwn: false
    )
  }

  private func makeCoordinator(accountDid: String) async throws -> (MLSClientCoordinator, URL) {
    let tempRoot = FileManager.default.temporaryDirectory
      .appendingPathComponent("CatbirdMLSSearch-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: tempRoot, withIntermediateDirectories: true)
    let keystore = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.searchtest.\(UUID().uuidString)",
      backend: RecordingKeychainBackend()
    )
    let config = CatbirdMlsClientConfig(
      storageRoot: tempRoot.path,
      accountDid: accountDid,
      deviceId: UUID().uuidString.lowercased(),
      homeDsDid: "did:web:chat.catbird.blue",
      homeDsEndpoint: "https://chat.catbird.blue",
      pdsEndpoint: "https://pds.catbird.blue"
    )
    let coordinator = try await MainActor.run {
      try MLSClientCoordinator(
        config: config,
        keystore: keystore,
        transport: SearchTestStubTransport()
      )
    }
    return (coordinator, tempRoot)
  }

  @Test("Fresh index single-conversation replace does not mark global coverage current")
  func singleConversationReplaceDoesNotMarkGlobalCurrent() async throws {
    let index = MLSLocalSearchIndex()
    try await index.replaceConversation(conversationId: "A", rows: [], changeRevision: 1)

    #expect(await index.needsSync(conversationId: "A", changeRevision: 1) == false)
    #expect(await index.needsSync(conversationId: nil, changeRevision: 1) == true)
    #expect(await index.needsSync(conversationId: "B", changeRevision: 1) == true)
  }

  @Test("Refreshing one conversation at a newer revision leaves other conversations stale")
  func perConversationRevisionTrackingIsIndependent() async throws {
    let index = MLSLocalSearchIndex()
    let rowA1 = try makeRow(id: "a1", conversationId: "A", seq: 1, payload: .text("Alpha one"))
    let rowB1 = try makeRow(id: "b1", conversationId: "B", seq: 1, payload: .text("Beta one"))
    let rowA2 = try makeRow(id: "a2", conversationId: "A", seq: 2, payload: .text("Alpha two"))

    try await index.replaceConversation(conversationId: "A", rows: [rowA1], changeRevision: 1)
    try await index.replaceConversation(conversationId: "B", rows: [rowB1], changeRevision: 1)
    await index.markGlobalSyncCompleted(changeRevision: 1)

    #expect(await index.needsSync(conversationId: "A", changeRevision: 1) == false)
    #expect(await index.needsSync(conversationId: "B", changeRevision: 1) == false)
    #expect(await index.needsSync(conversationId: nil, changeRevision: 1) == false)

    #expect(await index.needsSync(conversationId: "B", changeRevision: 2) == true)
    try await index.replaceConversation(conversationId: "A", rows: [rowA1, rowA2], changeRevision: 2)

    #expect(await index.needsSync(conversationId: "A", changeRevision: 2) == false)
    #expect(await index.needsSync(conversationId: "B", changeRevision: 2) == true)
    #expect(await index.needsSync(conversationId: nil, changeRevision: 2) == true)
  }

  @Test("Cancellation mid-pass leaves global coverage and remaining conversations unsynced")
  func globalSyncCancellationMidPassDoesNotRecordGlobalCoverage() async throws {
    let index = MLSLocalSearchIndex()
    let rowA = try makeRow(id: "a1", conversationId: "A", seq: 1, payload: .text("Alpha msg"))
    let rowB = try makeRow(id: "b1", conversationId: "B", seq: 1, payload: .text("Beta msg"))
    let staleRow = try makeRow(id: "s1", conversationId: "stale", seq: 1, payload: .text("Stale msg"))

    try await index.replaceConversation(conversationId: "stale", rows: [staleRow], changeRevision: 1)

    let cancelledTask = Task {
      try await index.synchronizeGlobal(
        conversationIds: ["A", "B"],
        changeRevision: 2
      ) { conversationId in
        if conversationId == "A" {
          return [rowA]
        }
        withUnsafeCurrentTask { $0?.cancel() }
        try Task.checkCancellation()
        return [rowB]
      }
    }

    do {
      try await cancelledTask.value
      Issue.record("Expected global synchronization to throw CancellationError")
    } catch is CancellationError {
      // Expected mid-pass cancellation.
    }

    #expect(await index.needsSync(conversationId: "A", changeRevision: 2) == false)
    #expect(await index.needsSync(conversationId: "B", changeRevision: 2) == true)
    #expect(await index.needsSync(conversationId: nil, changeRevision: 2) == true)

    try await index.synchronizeGlobal(
      conversationIds: ["A", "B"],
      changeRevision: 2
    ) { conversationId in
      conversationId == "A" ? [rowA] : [rowB]
    }

    #expect(await index.needsSync(conversationId: "A", changeRevision: 2) == false)
    #expect(await index.needsSync(conversationId: "B", changeRevision: 2) == false)
    #expect(await index.needsSync(conversationId: nil, changeRevision: 2) == false)

    let staleMatches = try await index.searchMessages(query: "Stale")
    #expect(staleMatches.isEmpty)
  }

  @Test("Global hydration pages through all conversations before pruning")
  func collectAllConversationIdsPaginatesBeyondFirstPage() async throws {
    let allRows = (0 ..< 5).map { offset in
      ConversationRow(
        conversationId: "convo-\(offset)",
        groupId: Data([UInt8(offset)]),
        generation: 1,
        epoch: 1,
        lastSeq: 1,
        sequencerDid: "did:plc:seq",
        spaceUri: nil,
        title: nil,
        unreadCount: 0,
        updatedAtMs: Int64(5000 - offset * 100)
      )
    }

    var fetchedCursors: [Int64?] = []
    let collected = try await MLSClientCoordinator.collectAllConversationIds(pageSize: 2) { beforeUpdatedMs, limit in
      fetchedCursors.append(beforeUpdatedMs)
      let filtered = allRows.filter { row in
        guard let beforeUpdatedMs else { return true }
        return row.updatedAtMs < beforeUpdatedMs
      }
      return Array(filtered.prefix(Int(limit)))
    }

    #expect(collected == ["convo-0", "convo-1", "convo-2", "convo-3", "convo-4"])
    #expect(fetchedCursors == [nil, 4900, 4700])
  }

  @Test("Coordinator close and signOutAndWipe clear the account search index")
  @MainActor
  func coordinatorCloseAndSignOutPurgeAccountSearchIndex() async throws {
    let (closeCoordinator, closeRoot) = try await makeCoordinator(accountDid: "did:web:search-close.example")
    defer { try? FileManager.default.removeItem(at: closeRoot) }

    let closeRow = try makeRow(id: "c1", conversationId: "convo-close", seq: 1, payload: .text("Secret close token"))
    await closeCoordinator.indexMessageForSearch(closeRow)
    let closeHash = closeCoordinator.accountDidHash
    let closeIndex = MLSLocalSearchIndexRegistry.shared.index(for: closeHash)
    #expect(MLSLocalSearchIndexRegistry.shared.hasIndex(for: closeHash) == true)
    #expect(try await closeIndex.searchMessages(query: "Secret").count == 1)

    await closeCoordinator.close()
    #expect(MLSLocalSearchIndexRegistry.shared.hasIndex(for: closeHash) == false)
    #expect(try await closeIndex.searchMessages(query: "Secret").isEmpty)

    let (signOutCoordinator, signOutRoot) = try await makeCoordinator(accountDid: "did:web:search-signout.example")
    defer { try? FileManager.default.removeItem(at: signOutRoot) }

    let signOutRow = try makeRow(
      id: "s1",
      conversationId: "convo-signout",
      seq: 1,
      payload: .text("Secret signout token")
    )
    await signOutCoordinator.indexMessageForSearch(signOutRow)
    let signOutHash = signOutCoordinator.accountDidHash
    let signOutIndex = MLSLocalSearchIndexRegistry.shared.index(for: signOutHash)
    #expect(MLSLocalSearchIndexRegistry.shared.hasIndex(for: signOutHash) == true)
    #expect(try await signOutIndex.searchMessages(query: "Secret").count == 1)

    try await signOutCoordinator.signOutAndWipe()
    #expect(MLSLocalSearchIndexRegistry.shared.hasIndex(for: signOutHash) == false)
    #expect(try await signOutIndex.searchMessages(query: "Secret").isEmpty)
  }
}
