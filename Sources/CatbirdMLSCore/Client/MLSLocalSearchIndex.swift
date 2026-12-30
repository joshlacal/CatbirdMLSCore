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
  var lastSyncedChangeRevision: UInt64 = 0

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
      self.lastSyncedChangeRevision = max(self.lastSyncedChangeRevision, changeRevision)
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
      guard let handle = self.databaseHandle else { return }
      try? self.withTransaction(handle) {
        try self.deleteConversationRows(handle, conversationId: conversationId)
      }
      self.conversationWatermarks.removeValue(forKey: conversationId)
    }
  }

  /// Purges any previously indexed conversations that are no longer active.
  public func retainOnlyConversations(_ activeIds: Set<String>) async {
    await performOffMainNoThrow {
      guard let handle = self.databaseHandle else { return }
      let staleIds = Set(self.conversationWatermarks.keys).subtracting(activeIds)
      guard !staleIds.isEmpty else { return }
      try? self.withTransaction(handle) {
        for staleId in staleIds {
          try self.deleteConversationRows(handle, conversationId: staleId)
          self.conversationWatermarks.removeValue(forKey: staleId)
        }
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
      self.lastSyncedChangeRevision = 0
    }
  }

  /// Returns whether a conversation needs hydration for the given coordinator `changeRevision`.
  public func needsSync(conversationId: String?, changeRevision: UInt64) async -> Bool {
    await performOffMainNoThrow {
      guard self.databaseHandle != nil else { return true }
      if let conversationId {
        if self.conversationWatermarks[conversationId] == nil {
          return true
        }
      } else if self.conversationWatermarks.isEmpty {
        return true
      }
      return self.lastSyncedChangeRevision != changeRevision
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
