import CatbirdMLS
import Foundation
import SQLite3

/// Errors raised by the local in-memory SQLite FTS5 & embed metadata search index.
public enum MLSLocalSearchIndexError: Error, LocalizedError, Equatable, Sendable {
  case openFailed(Int32)
  case schemaFailed(String)
  case statementFailed(String)

  public var errorDescription: String? {
    switch self {
    case let .openFailed(code):
      "Unable to open local MLS search index (SQLite code \(code))."
    case let .schemaFailed(message):
      "Unable to initialize local MLS search schema: \(message)"
    case let .statementFailed(message):
      "Local MLS search query failed: \(message)"
    }
  }
}

/// Thread-safe, off-main-thread local SQLite FTS5 and embed metadata index for decrypted MLS messages.
///
/// The index is strictly held in an in-memory SQLite database (`:memory:`) so no decrypted plaintext
/// or FTS5 token data is ever persisted to unencrypted disk outside the Rust-owned SQLCipher store.
/// All mutations run inside atomic SQLite transactions (`BEGIN IMMEDIATE ... COMMIT`).
public final class MLSLocalSearchIndex: @unchecked Sendable {
  static let sqliteTransient = unsafeBitCast(-1, to: sqlite3_destructor_type.self)

  private let queue = DispatchQueue(
    label: "blue.catbird.mls.localSearchIndex",
    qos: .userInitiated
  )
  var databaseHandle: OpaquePointer?
  var conversationWatermarks: [String: Int64] = [:]
  var conversationSyncedRevisions: [String: UInt64] = [:]
  var globalSyncedRevision: UInt64?

  public init() {}

  deinit {
    if let handle = databaseHandle {
      sqlite3_close(handle)
    }
  }

  /// Replaces or inserts a batch of decrypted `MessageRow` records for a conversation atomically.
  /// Handles `.text` messages, `.edit` updates, and structured embed extraction in sequence order.
  public func replaceConversation(
    conversationId: String,
    rows: [MessageRow],
    changeRevision: UInt64 = 0
  ) async throws {
    try await performOffMain {
      let handle = try self.ensureOpenHandle()
      let orderedRows = rows.sorted { $0.seq < $1.seq }
      try self.withTransaction(handle) {
        try self.deleteConversationRows(handle, conversationId: conversationId)
        for row in orderedRows {
          try self.applyRow(handle, row: row)
        }
      }
      self.conversationWatermarks[conversationId] = orderedRows.last?.seq ?? 0
      self.conversationSyncedRevisions[conversationId] = changeRevision
    }
  }

  /// Hydrates all provided conversations at `changeRevision`. When `hasCompleteCoverage` is `true`,
  /// prunes stale conversations and records global sync coverage only after the entire pass completes
  /// without cancellation. When `hasCompleteCoverage` is `false`, skips pruning and leaves global
  /// coverage incomplete so uncollected conversations are never dropped.
  public func synchronizeGlobal(
    conversationIds: [String],
    changeRevision: UInt64,
    hasCompleteCoverage: Bool = true,
    shouldAbort: (@Sendable () async -> Bool)? = nil,
    loadRows: (String) async throws -> [MessageRow]
  ) async throws {
    for conversationId in conversationIds {
      try Task.checkCancellation()
      if let shouldAbort, await shouldAbort() {
        return
      }
      guard await needsSync(conversationId: conversationId, changeRevision: changeRevision) else {
        continue
      }
      let rows = try await loadRows(conversationId)
      try Task.checkCancellation()
      if let shouldAbort, await shouldAbort() {
        return
      }
      try await replaceConversation(
        conversationId: conversationId,
        rows: rows,
        changeRevision: changeRevision
      )
    }
    try Task.checkCancellation()
    if let shouldAbort, await shouldAbort() {
      return
    }
    guard hasCompleteCoverage else { return }
    await retainOnlyConversations(Set(conversationIds))
    await markGlobalSyncCompleted(changeRevision: changeRevision)
  }

  /// Records that a complete, uncancelled global hydration pass finished for `changeRevision`.
  public func markGlobalSyncCompleted(changeRevision: UInt64) async {
    await performOffMainNoThrow {
      self.globalSyncedRevision = changeRevision
    }
  }

  /// Atomically indexes a single decrypted `MessageRow` (text message or edit).
  public func indexMessage(_ row: MessageRow) async throws {
    try await performOffMain {
      let handle = try self.ensureOpenHandle()
      try self.withTransaction(handle) {
        try self.applyRow(handle, row: row)
      }
      let current = self.conversationWatermarks[row.conversationId] ?? 0
      self.conversationWatermarks[row.conversationId] = max(current, row.seq)
    }
  }

  /// Atomically removes a deleted or unsent message from both the FTS5 and embed tables.
  public func removeMessage(conversationId: String, messageId: String) async throws {
    try await performOffMain {
      guard let handle = self.databaseHandle else { return }
      try self.withTransaction(handle) {
        try self.deleteSingleMessage(handle, conversationId: conversationId, messageId: messageId)
      }
    }
  }

  /// Purges all indexed messages and embeds for a conversation (e.g. after leaving or closing).
  public func purgeConversation(conversationId: String) async {
    await performOffMainNoThrow {
      if let handle = self.databaseHandle {
        try? self.withTransaction(handle) {
          try self.deleteConversationRows(handle, conversationId: conversationId)
        }
      }
      self.conversationWatermarks.removeValue(forKey: conversationId)
      self.conversationSyncedRevisions.removeValue(forKey: conversationId)
      self.globalSyncedRevision = nil
    }
  }

  /// Purges any previously indexed conversations that are no longer active.
  public func retainOnlyConversations(_ activeIds: Set<String>) async {
    await performOffMainNoThrow {
      let trackedIds = Set(self.conversationWatermarks.keys).union(self.conversationSyncedRevisions.keys)
      let staleIds = trackedIds.subtracting(activeIds)
      guard !staleIds.isEmpty else { return }
      if let handle = self.databaseHandle {
        try? self.withTransaction(handle) {
          for staleId in staleIds {
            try self.deleteConversationRows(handle, conversationId: staleId)
          }
        }
      }
      for staleId in staleIds {
        self.conversationWatermarks.removeValue(forKey: staleId)
        self.conversationSyncedRevisions.removeValue(forKey: staleId)
      }
    }
  }

  /// Completely destroys all in-memory FTS5 and embed state (e.g. on sign-out or device retirement).
  public func purgeAll() async {
    await performOffMainNoThrow {
      if let handle = self.databaseHandle {
        sqlite3_close(handle)
        self.databaseHandle = nil
      }
      self.conversationWatermarks.removeAll()
      self.conversationSyncedRevisions.removeAll()
      self.globalSyncedRevision = nil
    }
  }

  /// Returns whether a conversation (or the full account when `conversationId` is `nil`)
  /// needs hydration for the given coordinator `changeRevision`.
  public func needsSync(conversationId: String?, changeRevision: UInt64) async -> Bool {
    await performOffMainNoThrow {
      if let conversationId {
        return self.conversationSyncedRevisions[conversationId] != changeRevision
      }
      return self.globalSyncedRevision != changeRevision
    }
  }

  /// Runs an FTS5 search off the main thread, optionally filtered to a single `conversationId`.
  public func searchMessages(
    query: String,
    conversationId: String? = nil,
    limit: Int = 50
  ) async throws -> [MLSMessageSearchResult] {
    let trimmed = query.trimmingCharacters(in: .whitespacesAndNewlines)
    guard !trimmed.isEmpty, limit > 0, let ftsQuery = Self.buildFTSMatchQuery(from: trimmed) else { return [] }

    return try await performOffMain {
      guard let handle = self.databaseHandle else { return [] }
      return try self.executeSearch(
        handle,
        ftsQuery: ftsQuery,
        rawQuery: trimmed,
        conversationId: conversationId,
        limit: limit
      )
    }
  }

  /// Lists indexed media, link, and shared Bluesky post embeds for a conversation, newest first.
  public func listMediaMessages(
    conversationId: String,
    kinds: [MLSEmbedFilterKind] = MLSEmbedFilterKind.allCases,
    limit: Int = 100,
    beforeSeq: Int64? = nil
  ) async throws -> [MLSMediaMessageItem] {
    guard !kinds.isEmpty, limit > 0 else { return [] }
    return try await performOffMain {
      guard let handle = self.databaseHandle else { return [] }
      return try self.executeListMedia(
        handle,
        conversationId: conversationId,
        kinds: kinds,
        limit: limit,
        beforeSeq: beforeSeq
      )
    }
  }

  // MARK: - FTS5 Query & Snippet Helpers

  /// Converts a user search phrase into a safe SQLite FTS5 `MATCH` expression with prefix matching.
  public static func buildFTSMatchQuery(from rawQuery: String) -> String? {
    let tokens = rawQuery
      .components(separatedBy: CharacterSet.alphanumerics.inverted)
      .filter { !$0.isEmpty }
    guard !tokens.isEmpty else { return nil }
    return tokens
      .map { token in
        let escaped = token.replacingOccurrences(of: "\"", with: "\"\"")
        return "\"\(escaped)\"*"
      }
      .joined(separator: " AND ")
  }

  static func makeSnippet(body: String, query: String, maxLength: Int = 140) -> String {
    let collapsed = body
      .replacingOccurrences(of: "\n", with: " ")
      .trimmingCharacters(in: .whitespacesAndNewlines)
    guard collapsed.count > maxLength else { return collapsed }

    if let range = collapsed.range(of: query, options: [.caseInsensitive, .diacriticInsensitive]) {
      let halfWindow = maxLength / 2
      let start = collapsed.index(
        range.lowerBound,
        offsetBy: -halfWindow,
        limitedBy: collapsed.startIndex
      ) ?? collapsed.startIndex
      let end = collapsed.index(
        start,
        offsetBy: maxLength,
        limitedBy: collapsed.endIndex
      ) ?? collapsed.endIndex
      let prefix = start > collapsed.startIndex ? "…" : ""
      let suffix = end < collapsed.endIndex ? "…" : ""
      return "\(prefix)\(collapsed[start ..< end])\(suffix)"
    }
    let end = collapsed.index(collapsed.startIndex, offsetBy: maxLength)
    return "\(collapsed[..<end])…"
  }

  func performOffMain<T: Sendable>(
    _ work: @escaping () throws -> T
  ) async throws -> T {
    try await withCheckedThrowingContinuation { continuation in
      self.queue.async {
        do {
          try continuation.resume(returning: work())
        } catch {
          continuation.resume(throwing: error)
        }
      }
    }
  }

  func performOffMainNoThrow<T: Sendable>(
    _ work: @escaping () -> T
  ) async -> T {
    await withCheckedContinuation { continuation in
      self.queue.async {
        continuation.resume(returning: work())
      }
    }
  }
}
