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

/// Result of paginating through conversations with a timestamp-only cursor.
struct MLSConversationIdCollection: Equatable, Sendable {
  let conversationIds: [String]
  let hasCompleteCoverage: Bool
}

private enum ConversationPaginationStep {
  case advance(cursor: Int64?, limit: UInt32, completeCoverage: Bool)
  case stop(completeCoverage: Bool)
}

public extension MLSClientCoordinator {
  private static let conversationHydrationPageSize: UInt32 = 200
  internal nonisolated static let nativeConversationPageCap: UInt32 = 500
  private static let searchHydrationPageSize: UInt32 = 500
  private static let maxHydrationPagesPerConversation = 40

  private var localSearchIndex: MLSLocalSearchIndex {
    MLSLocalSearchIndexRegistry.shared.index(for: accountDidHash)
  }

  /// Searches decrypted MLS message history off the main thread using the local SQLite FTS5 index.
  /// Pass `conversationId` to scope to a single chat, or `nil` for unified inbox search.
  /// At most the newest 20,000 messages of each conversation are indexed.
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
    guard !isHandleClosed else {
      await purgeLocalSearchIndex()
      return []
    }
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
    guard !isHandleClosed else {
      await purgeLocalSearchIndex()
      return []
    }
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

  internal func synchronizeSearchIndexIfNeeded(
    conversationId: String?,
    loadConversationIds: (() async throws -> MLSConversationIdCollection)? = nil,
    loadRows: ((String) async throws -> [MessageRow])? = nil
  ) async throws {
    guard !isHandleClosed else {
      await purgeLocalSearchIndex()
      return
    }
    let revision = changeRevision
    let needsSync = await localSearchIndex.needsSync(
      conversationId: conversationId,
      changeRevision: revision
    )
    guard needsSync else { return }

    let rowLoader = loadRows ?? { [self] id in
      try await self.loadAllLocalRows(for: id)
    }

    if let conversationId {
      let rows = try await rowLoader(conversationId)
      try Task.checkCancellation()
      guard !isHandleClosed else {
        await purgeLocalSearchIndex()
        return
      }
      try await localSearchIndex.replaceConversation(
        conversationId: conversationId,
        rows: rows,
        changeRevision: revision
      )
      return
    }

    let collection: MLSConversationIdCollection = if let loadConversationIds {
      try await loadConversationIds()
    } else {
      try await loadAllConversationIds()
    }
    try Task.checkCancellation()
    guard !isHandleClosed else {
      await purgeLocalSearchIndex()
      return
    }
    try await localSearchIndex.synchronizeGlobal(
      conversationIds: collection.conversationIds,
      changeRevision: revision,
      hasCompleteCoverage: collection.hasCompleteCoverage,
      shouldAbort: { await MainActor.run { self.isHandleClosed } },
      loadRows: rowLoader
    )
    if isHandleClosed {
      await purgeLocalSearchIndex()
    }
  }

  /// Pages through all conversations using `beforeUpdatedMs` until the full account list is collected.
  ///
  /// Because the native SQLite query filters with strict `updated_at_ms < beforeUpdatedMs` and caps
  /// each page at 500 rows, this collector steps inclusively via `oldestUpdatedAtMs + 1`, deduplicates
  /// overlapping rows, escalates the page limit up to `nativeConversationPageCap` for timestamp ties,
  /// and reports `hasCompleteCoverage = false` whenever a tie group saturates the native cap.
  internal nonisolated static func collectAllConversationIds(
    pageSize: UInt32,
    fetchPage: (_ beforeUpdatedMs: Int64?, _ limit: UInt32) async throws -> [ConversationRow]
  ) async throws -> MLSConversationIdCollection {
    let nativeCap = nativeConversationPageCap
    let baseLimit = min(max(pageSize, 1), nativeCap)
    var orderedIds: [String] = []
    var seenIds: Set<String> = []
    var cursor: Int64?
    var currentLimit = baseLimit
    var hasCompleteCoverage = true

    while true {
      try Task.checkCancellation()
      let page = try await fetchPage(cursor, currentLimit)
      if page.isEmpty {
        break
      }
      for conversation in page where seenIds.insert(conversation.conversationId).inserted {
        orderedIds.append(conversation.conversationId)
      }
      let step = nextConversationPaginationStep(
        page: page,
        cursor: cursor,
        currentLimit: currentLimit,
        baseLimit: baseLimit,
        nativeCap: nativeCap
      )
      switch step {
      case let .advance(nextCursor, nextLimit, completeCoverage):
        hasCompleteCoverage = hasCompleteCoverage && completeCoverage
        cursor = nextCursor
        currentLimit = nextLimit
      case let .stop(completeCoverage):
        hasCompleteCoverage = hasCompleteCoverage && completeCoverage
        return MLSConversationIdCollection(
          conversationIds: orderedIds,
          hasCompleteCoverage: hasCompleteCoverage
        )
      }
    }

    return MLSConversationIdCollection(
      conversationIds: orderedIds,
      hasCompleteCoverage: hasCompleteCoverage
    )
  }

  private nonisolated static func nextConversationPaginationStep(
    page: [ConversationRow],
    cursor: Int64?,
    currentLimit: UInt32,
    baseLimit: UInt32,
    nativeCap: UInt32
  ) -> ConversationPaginationStep {
    guard page.count >= Int(currentLimit),
          let oldest = page.map(\.updatedAtMs).min(),
          let newest = page.map(\.updatedAtMs).max()
    else {
      return .stop(completeCoverage: true)
    }

    let (inclusiveCursor, overflow) = oldest.addingReportingOverflow(1)
    if newest > oldest, !overflow {
      if let previousCursor = cursor, inclusiveCursor >= previousCursor {
        return .stop(completeCoverage: false)
      }
      return .advance(cursor: inclusiveCursor, limit: baseLimit, completeCoverage: true)
    }

    if currentLimit < nativeCap {
      let escalatedCursor: Int64? = overflow ? cursor : inclusiveCursor
      return .advance(cursor: escalatedCursor, limit: nativeCap, completeCoverage: true)
    }

    if let previousCursor = cursor, oldest >= previousCursor {
      return .stop(completeCoverage: false)
    }
    return .advance(cursor: oldest, limit: baseLimit, completeCoverage: false)
  }

  private func loadAllConversationIds() async throws -> MLSConversationIdCollection {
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
