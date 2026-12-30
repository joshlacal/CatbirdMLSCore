import CatbirdMLS
import Foundation

/// Per-account in-memory FTS5 search index registry keyed by `accountDidHash`.
@MainActor
final class MLSLocalSearchIndexRegistry {
  static let shared = MLSLocalSearchIndexRegistry()

  private var indicesByAccountHash: [String: MLSLocalSearchIndex] = [:]

  func index(for accountDidHash: String) -> MLSLocalSearchIndex {
    if let existing = indicesByAccountHash[accountDidHash] {
      return existing
    }
    let created = MLSLocalSearchIndex()
    indicesByAccountHash[accountDidHash] = created
    return created
  }

  func hasIndex(for accountDidHash: String) -> Bool {
    indicesByAccountHash[accountDidHash] != nil
  }

  func purge(accountDidHash: String) async {
    guard let existing = indicesByAccountHash.removeValue(forKey: accountDidHash) else { return }
    await existing.purgeAll()
  }
}

public extension MLSClientCoordinator {
  private static let conversationHydrationPageSize: UInt32 = 200
  private static let searchHydrationPageSize: UInt32 = 500
  private static let maxHydrationPagesPerConversation = 40

  private var localSearchIndex: MLSLocalSearchIndex {
    MLSLocalSearchIndexRegistry.shared.index(for: accountDidHash)
  }

  /// Searches decrypted MLS message history off the main thread using the local SQLite FTS5 index.
  /// Pass `conversationId` to scope to a single chat, or `nil` for unified inbox search.
  func searchMessages(
    query: String,
    conversationId: String? = nil,
    limit: Int = 50
  ) async throws -> [MLSMessageSearchResult] {
    guard !isHandleClosed else {
      await purgeLocalSearchIndex()
      return []
    }
    let trimmed = query.trimmingCharacters(in: .whitespacesAndNewlines)
    guard !trimmed.isEmpty, limit > 0 else { return [] }

    try await synchronizeSearchIndexIfNeeded(conversationId: conversationId)
    return try await localSearchIndex.searchMessages(
      query: trimmed,
      conversationId: conversationId,
      limit: limit
    )
  }

  /// Lists indexed media, link, and shared Bluesky post attachments for a conversation off the main thread.
  func listMediaMessages(
    conversationId: String,
    kinds: [MLSEmbedFilterKind] = MLSEmbedFilterKind.allCases,
    limit: Int = 100,
    beforeSeq: Int64? = nil
  ) async throws -> [MLSMediaMessageItem] {
    guard !isHandleClosed else {
      await purgeLocalSearchIndex()
      return []
    }
    guard !kinds.isEmpty, limit > 0 else { return [] }

    try await synchronizeSearchIndexIfNeeded(conversationId: conversationId)
    return try await localSearchIndex.listMediaMessages(
      conversationId: conversationId,
      kinds: kinds,
      limit: limit,
      beforeSeq: beforeSeq
    )
  }

  /// Atomically indexes a newly decrypted or sent message into the local FTS5 index.
  func indexMessageForSearch(_ row: MessageRow) async {
    guard !isHandleClosed else { return }
    try? await localSearchIndex.indexMessage(row)
  }

  /// Atomically removes a deleted or unsent message from the local FTS5 and embed index.
  func removeMessageFromSearchIndex(conversationId: String, messageId: String) async {
    try? await localSearchIndex.removeMessage(conversationId: conversationId, messageId: messageId)
  }

  /// Purges all indexed FTS5 and embed rows for a conversation when the user leaves or closes it.
  func purgeConversationFromSearchIndex(conversationId: String) async {
    await localSearchIndex.purgeConversation(conversationId: conversationId)
  }

  /// Purges the entire in-memory FTS5 index for this account (e.g. on sign-out or close).
  func purgeLocalSearchIndex() async {
    await MLSLocalSearchIndexRegistry.shared.purge(accountDidHash: accountDidHash)
  }

  // MARK: - Private Hydration

  private func synchronizeSearchIndexIfNeeded(conversationId: String?) async throws {
    let revision = changeRevision
    let needsSync = await localSearchIndex.needsSync(
      conversationId: conversationId,
      changeRevision: revision
    )
    guard needsSync else { return }

    if let conversationId {
      let rows = try await loadAllLocalRows(for: conversationId)
      try Task.checkCancellation()
      try await localSearchIndex.replaceConversation(
        conversationId: conversationId,
        rows: rows,
        changeRevision: revision
      )
      return
    }

    let conversationIds = try await loadAllConversationIds()
    try await localSearchIndex.synchronizeGlobal(
      conversationIds: conversationIds,
      changeRevision: revision
    ) { id in
      try await self.loadAllLocalRows(for: id)
    }
  }

  /// Pages through all conversations using `beforeUpdatedMs` until the full account list is collected.
  nonisolated static func collectAllConversationIds(
    pageSize: UInt32 = conversationHydrationPageSize,
    fetchPage: (_ beforeUpdatedMs: Int64?, _ limit: UInt32) async throws -> [ConversationRow]
  ) async throws -> [String] {
    var orderedIds: [String] = []
    var seenIds: Set<String> = []
    var cursor: Int64?

    while true {
      try Task.checkCancellation()
      let page = try await fetchPage(cursor, pageSize)
      if page.isEmpty {
        break
      }
      for conversation in page where seenIds.insert(conversation.conversationId).inserted {
        orderedIds.append(conversation.conversationId)
      }
      guard page.count >= Int(pageSize), let oldestUpdatedAtMs = page.map(\.updatedAtMs).min() else {
        break
      }
      if let previousCursor = cursor, oldestUpdatedAtMs >= previousCursor {
        break
      }
      cursor = oldestUpdatedAtMs
    }

    return orderedIds
  }

  private func loadAllConversationIds() async throws -> [String] {
    try await Self.collectAllConversationIds(pageSize: Self.conversationHydrationPageSize) { beforeUpdatedMs, limit in
      try await self.listConversations(beforeUpdatedMs: beforeUpdatedMs, limit: limit)
    }
  }

  private func loadAllLocalRows(for conversationId: String) async throws -> [MessageRow] {
    var collected: [MessageRow] = []
    var cursor: Int64?
    for _ in 0 ..< Self.maxHydrationPagesPerConversation {
      let page = try await listMessages(
        conversationId: conversationId,
        beforeSeq: cursor,
        limit: Self.searchHydrationPageSize
      )
      if page.isEmpty {
        break
      }
      collected.append(contentsOf: page)
      guard page.count >= Int(Self.searchHydrationPageSize), let minSeq = page.map(\.seq).min(), minSeq > 0 else { break }
      cursor = minSeq
    }
    return collected
  }
}
