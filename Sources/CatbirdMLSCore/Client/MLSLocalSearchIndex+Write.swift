import CatbirdMLS
import Foundation
import SQLite3

extension MLSLocalSearchIndex {
  func ensureOpenHandle() throws -> OpaquePointer {
    if let existing = databaseHandle {
      return existing
    }
    var handle: OpaquePointer?
    let flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX
    let status = sqlite3_open_v2(":memory:", &handle, flags, nil)
    guard status == SQLITE_OK, let opened = handle else {
      if let handle {
        sqlite3_close(handle)
      }
      throw MLSLocalSearchIndexError.openFailed(status)
    }
    do {
      try createSchema(opened)
    } catch {
      sqlite3_close(opened)
      throw error
    }
    databaseHandle = opened
    return opened
  }

  func createSchema(_ handle: OpaquePointer) throws {
    let ddl = """
    CREATE VIRTUAL TABLE IF NOT EXISTS mls_messages_fts USING fts5(
      message_id UNINDEXED,
      conversation_id UNINDEXED,
      sender_did UNINDEXED,
      seq UNINDEXED,
      created_at_ms UNINDEXED,
      body,
      tokenize='unicode61 remove_diacritics 2'
    );
    CREATE TABLE IF NOT EXISTS mls_message_embeds (
      message_id TEXT NOT NULL,
      conversation_id TEXT NOT NULL,
      sender_did TEXT NOT NULL,
      seq INTEGER NOT NULL,
      created_at_ms INTEGER NOT NULL,
      embed_kind TEXT NOT NULL,
      title TEXT,
      subtitle TEXT,
      url TEXT,
      payload_json TEXT NOT NULL,
      PRIMARY KEY (conversation_id, message_id, embed_kind)
    );
    CREATE INDEX IF NOT EXISTS idx_mls_embeds_convo_kind_seq
      ON mls_message_embeds (conversation_id, embed_kind, seq DESC);
    """
    var errorPointer: UnsafeMutablePointer<CChar>?
    let resultCode = sqlite3_exec(handle, ddl, nil, nil, &errorPointer)
    if resultCode != SQLITE_OK {
      let message = errorPointer.map { String(cString: $0) } ?? "SQLite error \(resultCode)"
      sqlite3_free(errorPointer)
      throw MLSLocalSearchIndexError.schemaFailed(message)
    }
  }

  func withTransaction(_ handle: OpaquePointer, _ body: () throws -> Void) throws {
    try execSimple(handle, sql: "BEGIN IMMEDIATE;")
    do {
      try body()
      try execSimple(handle, sql: "COMMIT;")
    } catch {
      _ = try? execSimple(handle, sql: "ROLLBACK;")
      throw error
    }
  }

  func execSimple(_ handle: OpaquePointer, sql: String) throws {
    var errorPointer: UnsafeMutablePointer<CChar>?
    let resultCode = sqlite3_exec(handle, sql, nil, nil, &errorPointer)
    if resultCode != SQLITE_OK {
      let message = errorPointer.map { String(cString: $0) } ?? "SQLite error \(resultCode)"
      sqlite3_free(errorPointer)
      throw MLSLocalSearchIndexError.statementFailed(message)
    }
  }

  func applyRow(_ handle: OpaquePointer, row: MessageRow) throws {
    guard let data = row.plaintextJson.data(using: .utf8),
          let payload = try? MLSMessagePayload.decodeFromJSON(data)
    else {
      return
    }

    switch payload.messageType {
    case .text:
      let body = buildSearchableBody(for: payload)
      try deleteFTSRow(handle, conversationId: row.conversationId, messageId: row.messageId)
      if !body.isEmpty {
        try insertFTSRow(
          handle,
          input: MLSFTSRowInput(
            messageId: row.messageId,
            conversationId: row.conversationId,
            senderDid: row.senderDid,
            seq: row.seq,
            createdAtMs: row.createdAtMs,
            body: body
          )
        )
      }
      try indexEmbeds(handle, row: row, payload: payload)

    case .edit:
      guard let edit = payload.edit else { return }
      try applyEdit(
        handle,
        conversationId: row.conversationId,
        targetMessageId: edit.targetMessageId,
        editorSenderDid: row.senderDid,
        newText: edit.newText
      )

    case .reaction, .readReceipt, .typing, .adminRoster, .adminAction, .system,
         .deliveryAck, .recoveryRequest, .unknown:
      return
    }
  }

  func deleteSingleMessage(
    _ handle: OpaquePointer,
    conversationId: String,
    messageId: String
  ) throws {
    try deleteFTSRow(handle, conversationId: conversationId, messageId: messageId)
    let sql = "DELETE FROM mls_message_embeds WHERE conversation_id = ? AND message_id = ?;"
    var stmt: OpaquePointer?
    guard sqlite3_prepare_v2(handle, sql, -1, &stmt, nil) == SQLITE_OK, let stmt else {
      throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
    }
    defer { sqlite3_finalize(stmt) }
    bindText(stmt, index: 1, value: conversationId)
    bindText(stmt, index: 2, value: messageId)
    guard sqlite3_step(stmt) == SQLITE_DONE else {
      throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
    }
  }

  func deleteConversationRows(_ handle: OpaquePointer, conversationId: String) throws {
    for table in ["mls_messages_fts", "mls_message_embeds"] {
      let sql = "DELETE FROM \(table) WHERE conversation_id = ?;"
      var stmt: OpaquePointer?
      guard sqlite3_prepare_v2(handle, sql, -1, &stmt, nil) == SQLITE_OK, let stmt else {
        throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
      }
      defer { sqlite3_finalize(stmt) }
      bindText(stmt, index: 1, value: conversationId)
      guard sqlite3_step(stmt) == SQLITE_DONE else {
        throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
      }
    }
  }

  private func buildSearchableBody(for payload: MLSMessagePayload) -> String {
    var parts: [String] = []
    if let text = payload.text?.trimmingCharacters(in: .whitespacesAndNewlines), !text.isEmpty {
      parts.append(text)
    }
    if let embed = payload.embed {
      parts.append(contentsOf: searchableEmbedText(embed))
    }
    return parts.joined(separator: " ")
  }

  private func searchableEmbedText(_ embed: MLSEmbedData) -> [String] {
    switch embed {
    case let .link(link):
      [link.title, link.description, link.domain, link.url].compactMap(\.self)
    case let .gif(gif):
      [gif.title].compactMap(\.self)
    case let .post(post):
      [post.authorHandle, post.authorDisplayName, post.text].compactMap(\.self)
    case let .image(image):
      [image.altText].compactMap(\.self)
    case let .audio(audio):
      [audio.transcript].compactMap(\.self)
    case .groupInvitation, .unknown:
      []
    }
  }

  private func applyEdit(
    _ handle: OpaquePointer,
    conversationId: String,
    targetMessageId: String,
    editorSenderDid: String,
    newText: String
  ) throws {
    let selectSQL = """
    SELECT sender_did, seq, created_at_ms
    FROM mls_messages_fts
    WHERE conversation_id = ? AND message_id = ?
    LIMIT 1;
    """
    var stmt: OpaquePointer?
    guard sqlite3_prepare_v2(handle, selectSQL, -1, &stmt, nil) == SQLITE_OK, let stmt else {
      throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
    }
    defer { sqlite3_finalize(stmt) }
    bindText(stmt, index: 1, value: conversationId)
    bindText(stmt, index: 2, value: targetMessageId)

    guard sqlite3_step(stmt) == SQLITE_ROW else { return }
    let senderDid = columnText(stmt, index: 0) ?? ""
    let editorRootDid = MLSCredentialBinding.credentialRootDID(editorSenderDid)
    let targetRootDid = MLSCredentialBinding.credentialRootDID(senderDid)
    guard !editorRootDid.isEmpty, editorRootDid == targetRootDid else { return }
    let seq = sqlite3_column_int64(stmt, 1)
    let createdAtMs = sqlite3_column_int64(stmt, 2)

    try deleteFTSRow(handle, conversationId: conversationId, messageId: targetMessageId)
    let trimmed = newText.trimmingCharacters(in: .whitespacesAndNewlines)
    if !trimmed.isEmpty {
      try insertFTSRow(
        handle,
        input: MLSFTSRowInput(
          messageId: targetMessageId,
          conversationId: conversationId,
          senderDid: senderDid,
          seq: seq,
          createdAtMs: createdAtMs,
          body: trimmed
        )
      )
    }
  }

  private func indexEmbeds(
    _ handle: OpaquePointer,
    row: MessageRow,
    payload: MLSMessagePayload
  ) throws {
    if let embed = payload.embed, let kind = MLSEmbedFilterKind(embed: embed) {
      let metadata = embedMetadata(for: embed)
      try upsertEmbedRow(
        handle,
        input: MLSEmbedRowInput(
          row: row,
          kind: kind,
          title: metadata.title,
          subtitle: metadata.subtitle,
          url: metadata.url,
          embed: embed
        )
      )
      return
    }

    if let text = payload.text, let firstURL = Self.firstWebURL(in: text) {
      let syntheticLink = MLSLinkEmbed(
        url: firstURL.absoluteString,
        title: firstURL.host ?? firstURL.absoluteString,
        description: nil,
        thumbnailURL: nil,
        domain: firstURL.host
      )
      try upsertEmbedRow(
        handle,
        input: MLSEmbedRowInput(
          row: row,
          kind: .link,
          title: syntheticLink.title,
          subtitle: syntheticLink.domain,
          url: syntheticLink.url,
          embed: .link(syntheticLink)
        )
      )
    }
  }

  private func insertFTSRow(_ handle: OpaquePointer, input: MLSFTSRowInput) throws {
    let sql = """
    INSERT INTO mls_messages_fts (
      message_id, conversation_id, sender_did, seq, created_at_ms, body
    ) VALUES (?, ?, ?, ?, ?, ?);
    """
    var stmt: OpaquePointer?
    guard sqlite3_prepare_v2(handle, sql, -1, &stmt, nil) == SQLITE_OK, let stmt else {
      throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
    }
    defer { sqlite3_finalize(stmt) }
    bindText(stmt, index: 1, value: input.messageId)
    bindText(stmt, index: 2, value: input.conversationId)
    bindText(stmt, index: 3, value: input.senderDid)
    sqlite3_bind_int64(stmt, 4, input.seq)
    sqlite3_bind_int64(stmt, 5, input.createdAtMs)
    bindText(stmt, index: 6, value: input.body)
    guard sqlite3_step(stmt) == SQLITE_DONE else {
      throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
    }
  }

  private func upsertEmbedRow(_ handle: OpaquePointer, input: MLSEmbedRowInput) throws {
    guard let jsonData = try? input.embed.toJSONData(),
          let payloadJson = String(data: jsonData, encoding: .utf8)
    else {
      return
    }
    let sql = """
    INSERT OR REPLACE INTO mls_message_embeds (
      message_id, conversation_id, sender_did, seq, created_at_ms,
      embed_kind, title, subtitle, url, payload_json
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
    """
    var stmt: OpaquePointer?
    guard sqlite3_prepare_v2(handle, sql, -1, &stmt, nil) == SQLITE_OK, let stmt else {
      throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
    }
    defer { sqlite3_finalize(stmt) }
    bindText(stmt, index: 1, value: input.row.messageId)
    bindText(stmt, index: 2, value: input.row.conversationId)
    bindText(stmt, index: 3, value: input.row.senderDid)
    sqlite3_bind_int64(stmt, 4, input.row.seq)
    sqlite3_bind_int64(stmt, 5, input.row.createdAtMs)
    bindText(stmt, index: 6, value: input.kind.rawValue)
    bindOptionalText(stmt, index: 7, value: input.title)
    bindOptionalText(stmt, index: 8, value: input.subtitle)
    bindOptionalText(stmt, index: 9, value: input.url)
    bindText(stmt, index: 10, value: payloadJson)
    guard sqlite3_step(stmt) == SQLITE_DONE else {
      throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
    }
  }

  private func deleteFTSRow(
    _ handle: OpaquePointer,
    conversationId: String,
    messageId: String
  ) throws {
    let sql = "DELETE FROM mls_messages_fts WHERE conversation_id = ? AND message_id = ?;"
    var stmt: OpaquePointer?
    guard sqlite3_prepare_v2(handle, sql, -1, &stmt, nil) == SQLITE_OK, let stmt else {
      throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
    }
    defer { sqlite3_finalize(stmt) }
    bindText(stmt, index: 1, value: conversationId)
    bindText(stmt, index: 2, value: messageId)
    guard sqlite3_step(stmt) == SQLITE_DONE else {
      throw MLSLocalSearchIndexError.statementFailed(lastError(handle))
    }
  }
}
