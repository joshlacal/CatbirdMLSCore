import CatbirdMLS
import Foundation
import SQLite3

struct MLSFTSRowInput {
  let messageId: String
  let conversationId: String
  let senderDid: String
  let seq: Int64
  let createdAtMs: Int64
  let body: String
}

struct MLSEmbedRowInput {
  let row: MessageRow
  let kind: MLSEmbedFilterKind
  let title: String?
  let subtitle: String?
  let url: String?
  let embed: MLSEmbedData
}

struct MLSEmbedMetadata {
  let title: String?
  let subtitle: String?
  let url: String?
}

extension MLSLocalSearchIndex {
  func executeSearch(
    _ handle: OpaquePointer,
    ftsQuery: String,
    rawQuery: String,
    conversationId: String?,
    limit: Int
  ) throws -> [MLSMessageSearchResult] {
    let sql = searchSQL(scopedToConversation: conversationId != nil)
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
      results.append(decodeSearchResult(stmt, rawQuery: rawQuery))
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
      if let item = decodeMediaItem(stmt) {
        items.append(item)
      }
    }
    return items
  }

  private func searchSQL(scopedToConversation: Bool) -> String {
    if scopedToConversation {
      """
      SELECT f.message_id, f.conversation_id, f.sender_did, f.seq, f.created_at_ms, f.body,
        (SELECT group_concat(e.embed_kind, ',') FROM mls_message_embeds e
         WHERE e.message_id = f.message_id AND e.conversation_id = f.conversation_id)
      FROM mls_messages_fts f
      WHERE f.body MATCH ? AND f.conversation_id = ?
      ORDER BY f.seq DESC
      LIMIT ?;
      """
    } else {
      """
      SELECT f.message_id, f.conversation_id, f.sender_did, f.seq, f.created_at_ms, f.body,
        (SELECT group_concat(e.embed_kind, ',') FROM mls_message_embeds e
         WHERE e.message_id = f.message_id AND e.conversation_id = f.conversation_id)
      FROM mls_messages_fts f
      WHERE f.body MATCH ?
      ORDER BY f.created_at_ms DESC, f.seq DESC
      LIMIT ?;
      """
    }
  }

  private func decodeSearchResult(
    _ stmt: OpaquePointer,
    rawQuery: String
  ) -> MLSMessageSearchResult {
    let body = columnText(stmt, index: 5) ?? ""
    let kindsRaw = columnText(stmt, index: 6) ?? ""
    let kinds = kindsRaw
      .split(separator: ",")
      .compactMap { MLSEmbedFilterKind(rawValue: String($0)) }
    return MLSMessageSearchResult(
      messageId: columnText(stmt, index: 0) ?? "",
      conversationId: columnText(stmt, index: 1) ?? "",
      senderDid: columnText(stmt, index: 2) ?? "",
      seq: sqlite3_column_int64(stmt, 3),
      createdAtMs: sqlite3_column_int64(stmt, 4),
      body: body,
      snippet: Self.makeSnippet(body: body, query: rawQuery),
      matchedEmbedKinds: kinds
    )
  }

  private func decodeMediaItem(_ stmt: OpaquePointer) -> MLSMediaMessageItem? {
    guard let kindRaw = columnText(stmt, index: 5),
          let kind = MLSEmbedFilterKind(rawValue: kindRaw),
          let jsonString = columnText(stmt, index: 9),
          let jsonData = jsonString.data(using: .utf8),
          let embed = try? MLSEmbedData.fromJSONData(jsonData)
    else {
      return nil
    }
    return MLSMediaMessageItem(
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

  func embedMetadata(for embed: MLSEmbedData) -> MLSEmbedMetadata {
    switch embed {
    case let .link(link):
      MLSEmbedMetadata(
        title: link.title ?? link.domain,
        subtitle: link.domain ?? link.description,
        url: link.url
      )
    case let .gif(gif):
      MLSEmbedMetadata(title: gif.title, subtitle: nil, url: gif.mp4URL)
    case let .post(post):
      MLSEmbedMetadata(
        title: post.authorHandle ?? post.authorDisplayName,
        subtitle: post.text,
        url: post.uri
      )
    case let .image(image):
      MLSEmbedMetadata(title: image.altText, subtitle: image.contentType, url: nil)
    case let .audio(audio):
      MLSEmbedMetadata(title: audio.transcript, subtitle: "\(audio.durationMs)", url: nil)
    case .groupInvitation, .unknown:
      MLSEmbedMetadata(title: nil, subtitle: nil, url: nil)
    }
  }

  static func firstWebURL(in text: String) -> URL? {
    guard text.contains("http://") || text.contains("https://"),
          let detector = try? NSDataDetector(types: NSTextCheckingResult.CheckingType.link.rawValue)
    else {
      return nil
    }
    let range = NSRange(text.startIndex ..< text.endIndex, in: text)
    for match in detector.matches(in: text, options: [], range: range) {
      guard let url = match.url,
            let scheme = url.scheme?.lowercased(),
            scheme == "http" || scheme == "https",
            url.host?.isEmpty == false
      else {
        continue
      }
      return url
    }
    return nil
  }
}
