import CatbirdMLS
import Foundation
import SQLite3

extension MLSLocalSearchIndex {
  func executeSearch(
    _ handle: OpaquePointer,
    ftsQuery: String,
    rawQuery: String,
    conversationId: String?,
    limit: Int
  ) throws -> [MLSMessageSearchResult] {
    let sql: String
    if conversationId != nil {
      sql = """
      SELECT f.message_id, f.conversation_id, f.sender_did, f.seq, f.created_at_ms, f.body,
        (SELECT group_concat(e.embed_kind, ',') FROM mls_message_embeds e
         WHERE e.message_id = f.message_id AND e.conversation_id = f.conversation_id)
      FROM mls_messages_fts f
      WHERE f.body MATCH ? AND f.conversation_id = ?
      ORDER BY f.seq DESC
      LIMIT ?;
      """
    } else {
      sql = """
      SELECT f.message_id, f.conversation_id, f.sender_did, f.seq, f.created_at_ms, f.body,
        (SELECT group_concat(e.embed_kind, ',') FROM mls_message_embeds e
         WHERE e.message_id = f.message_id AND e.conversation_id = f.conversation_id)
      FROM mls_messages_fts f
      WHERE f.body MATCH ?
      ORDER BY f.created_at_ms DESC, f.seq DESC
      LIMIT ?;
      """
    }

    var stmt: OpaquePointer?
    guard sqlite3_prepare_v2(handle, sql, -1, &stmt, nil) == SQLITE_OK, let stmt else {
      throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
    }
    defer { sqlite3_finalize(stmt) }

    bindText(stmt, index: 1, value: ftsQuery)
    if let conversationId {
      bindText(stmt, index: 2, value: conversationId)
      sqlite3_bind_int64(stmt, 3, Int64(limit))
    } else {
      sqlite3_bind_int64(stmt, 2, Int64(limit))
    }

    var results: [MLSMessageSearchResult] = []
    while sqlite3_step(stmt) == SQLITE_ROW {
      let messageId = columnText(stmt, index: 0) ?? ""
      let convoId = columnText(stmt, index: 1) ?? ""
      let senderDid = columnText(stmt, index: 2) ?? ""
      let seq = sqlite3_column_int64(stmt, 3)
      let createdAtMs = sqlite3_column_int64(stmt, 4)
      let body = columnText(stmt, index: 5) ?? ""
      let kindsRaw = columnText(stmt, index: 6) ?? ""
      let kinds = kindsRaw
        .split(separator: ",")
        .compactMap { MLSEmbedFilterKind(rawValue: String($0)) }
      let snippet = Self.makeSnippet(body: body, query: rawQuery)
      results.append(
        MLSMessageSearchResult(
          messageId: messageId,
          conversationId: convoId,
          senderDid: senderDid,
          seq: seq,
          createdAtMs: createdAtMs,
          body: body,
          snippet: snippet,
          matchedEmbedKinds: kinds
        )
      )
    }
    return results
  }

  func executeListMedia(
    _ handle: OpaquePointer,
    conversationId: String,
    kinds: [MLSEmbedFilterKind],
    limit: Int,
    beforeSeq: Int64?
  ) throws -> [MLSMediaMessageItem] {
    let placeholders = Array(repeating: "?", count: kinds.count).joined(separator: ", ")
    let beforeClause = beforeSeq == nil ? "" : "AND seq < ?"
    let sql = """
    SELECT message_id, conversation_id, sender_did, seq, created_at_ms,
           embed_kind, title, subtitle, url, payload_json
    FROM mls_message_embeds
    WHERE conversation_id = ? AND embed_kind IN (\(placeholders)) \(beforeClause)
    ORDER BY seq DESC
    LIMIT ?;
    """

    var stmt: OpaquePointer?
    guard sqlite3_prepare_v2(handle, sql, -1, &stmt, nil) == SQLITE_OK, let stmt else {
      throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
    }
    defer { sqlite3_finalize(stmt) }

    var paramIndex: Int32 = 1
    bindText(stmt, index: paramIndex, value: conversationId)
    paramIndex += 1
    for kind in kinds {
      bindText(stmt, index: paramIndex, value: kind.rawValue)
      paramIndex += 1
    }
    if let beforeSeq {
      sqlite3_bind_int64(stmt, paramIndex, beforeSeq)
      paramIndex += 1
    }
    sqlite3_bind_int64(stmt, paramIndex, Int64(limit))

    var items: [MLSMediaMessageItem] = []
    while sqlite3_step(stmt) == SQLITE_ROW {
      guard let kindRaw = columnText(stmt, index: 5),
            let kind = MLSEmbedFilterKind(rawValue: kindRaw),
            let jsonString = columnText(stmt, index: 9),
            let jsonData = jsonString.data(using: .utf8),
            let embed = try? MLSEmbedData.fromJSONData(jsonData)
      else {
        continue
      }
      items.append(
        MLSMediaMessageItem(
          messageId: columnText(stmt, index: 0) ?? "",
          conversationId: columnText(stmt, index: 1) ?? "",
          senderDid: columnText(stmt, index: 2) ?? "",
          seq: sqlite3_column_int64(stmt, 3),
          createdAtMs: sqlite3_column_int64(stmt, 4),
          embedKind: kind,
          title: columnText(stmt, index: 6),
          subtitle: columnText(stmt, index: 7),
          url: columnText(stmt, index: 8),
          embed: embed
        )
      )
    }
    return items
  }

  func bindText(_ stmt: OpaquePointer, index: Int32, value: String) {
    sqlite3_bind_text(stmt, index, value, -1, Self.sqliteTransient)
  }

  func bindOptionalText(_ stmt: OpaquePointer, index: Int32, value: String?) {
    if let value {
      bindText(stmt, index: index, value: value)
    } else {
      sqlite3_bind_null(stmt, index)
    }
  }

  func columnText(_ stmt: OpaquePointer, index: Int32) -> String? {
    guard let pointer = sqlite3_column_text(stmt, index) else { return nil }
    return String(cString: pointer)
  }

  func lastError(_ handle: OpaquePointer) -> String {
    if let pointer = sqlite3_errmsg(handle) {
      return String(cString: pointer)
    }
    return "Unknown SQLite error"
  }
}
