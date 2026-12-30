import CatbirdMLS
import Foundation

/// Per-account in-memory FTS5 search index registry keyed by `accountDidHash`.
@MainActor
private final class MLSLocalSearchIndexRegistry {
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

  func purge(accountDidHash: String) async {
    guard let existing = indicesByAccountHash.removeValue(forKey: accountDidHash) else { return }
    await existing.purgeAll()
  }
}

extension MLSClientCoordinator {
  private static let searchHydrationPageSize: UInt32 = 500
  private static let maxHydrationPagesPerConversation = 40

  private var localSearchIndex: MLSLocalSearchIndex {
    MLSLocalSearchIndexRegistry.shared.index(for: accountDidHash)
  }

  /// Searches decrypted MLS message history off the main thread using the local SQLite FTS5 index.
  /// Pass `conversationId` to scope to a single chat, or `nil` for unified inbox search.
  public func searchMessages(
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
  public func listMediaMessages(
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
  public func indexMessageForSearch(_ row: MessageRow) async {
    guard !isHandleClosed else { return }
    try? await localSearchIndex.indexMessage(row)
  }

  /// Atomically removes a deleted or unsent message from the local FTS5 and embed index.
  public func removeMessageFromSearchIndex(conversationId: String, messageId: String) async {
    try? await localSearchIndex.removeMessage(conversationId: conversationId, messageId: messageId)
  }

  /// Purges all indexed FTS5 and embed rows for a conversation when the user leaves or closes it.
  public func purgeConversationFromSearchIndex(conversationId: String) async {
    await localSearchIndex.purgeConversation(conversationId: conversationId)
  }

  /// Purges the entire in-memory FTS5 index for this account (e.g. on sign-out or close).
  public func purgeLocalSearchIndex() async {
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
      try await localSearchIndex.replaceConversation(
        conversationId: conversationId,
        rows: rows,
        changeRevision: revision
      )
      return
    }

    let conversations = try await listConversations(limit: 200)
    let activeIds = Set(conversations.map(\.conversationId))
    await localSearchIndex.retainOnlyConversations(activeIds)
    for conversation in conversations {
      if Task.isCancelled { return }
      let rows = try await loadAllLocalRows(for: conversation.conversationId)
      try await localSearchIndex.replaceConversation(
        conversationId: conversation.conversationId,
        rows: rows,
        changeRevision: revision
      )
    }
  }

  private func loadAllLocalRows(for conversationId: String) async throws -> [MessageRow] {
    var collected: [MessageRow] = []
    var cursor: Int64?
    for _ in 0..<Self.maxHydrationPagesPerConversation {
      let page = try await listMessages(
        conversationId: conversationId,
        beforeSeq: cursor,
        limit: Self.searchHydrationPageSize
      )
      if page.isEmpty { break }
      collected.append(contentsOf: page)
      guard page.count >= Int(Self.searchHydrationPageSize) else { break }
      guard let minSeq = page.map(\.seq).min(), minSeq > 0 else { break }
      cursor = minSeq
    }
    return collected
  }
}
