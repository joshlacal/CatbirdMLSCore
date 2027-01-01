import Foundation

/// Workspace channel rosters, notification modes and Partridge v2 channel archives.
public extension MLSClientCoordinator {
  // MARK: - Wave 2 Scalable Channels (Paginated Roster, D-1 Progress, Notification Modes & Dormant Leaves)

  /// Returns `true` when `error` is a `409 SnapshotChanged` roster pagination conflict requiring
  /// the caller to restart pagination from `cursor = nil` and `rosterVersion = nil`.
  nonisolated static func isSnapshotChangedError(_ error: Error) -> Bool {
    switch error {
    case let CatbirdMLS.MlsFfiError.Internal(message):
      message == "SnapshotChanged" || message.contains("SnapshotChanged")
    case let CatbirdMLS.MlsFfiError.Transport(status, _, message):
      status == 409 && message.contains("SnapshotChanged")
    case let CatbirdMLS.MlsError.InvalidState(message):
      message == "SnapshotChanged" || message.contains("SnapshotChanged")
    default:
      String(describing: error).contains("SnapshotChanged")
    }
  }

  func getConversationRosterPage(
    conversationId: String,
    cursor: String? = nil,
    limit: UInt32? = nil,
    rosterVersion: Int64? = nil
  ) async throws -> PaginatedRosterPage {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.getConversationRosterPage(
        conversationId: conversationId,
        cursor: cursor,
        limit: limit,
        rosterVersion: rosterVersion
      )
    }
  }

  func fetchCompleteConversationRoster(
    conversationId: String
  ) async throws -> PaginatedRosterPage {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.fetchCompleteConversationRoster(conversationId: conversationId)
    }
  }

  func getChannelVerificationProgress(
    conversationId: String
  ) async throws -> ChannelVerificationProgress {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.getChannelVerificationProgress(conversationId: conversationId)
    }
  }

  func advanceChannelD1VerificationBacklog(
    conversationId: String,
    maxDids: UInt32? = nil
  ) async throws -> ChannelVerificationProgress {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.advanceChannelD1VerificationBacklog(
        conversationId: conversationId,
        maxDids: maxDids
      )
    }
  }

  func listChannelD1QuarantinedEntries(
    conversationId: String
  ) async throws -> [ChannelD1QuarantineRecord] {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.listChannelD1QuarantinedEntries(conversationId: conversationId)
    }
  }

  func getChannelNotificationMode(
    conversationId: String
  ) async throws -> ChannelNotificationMode {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.getChannelNotificationMode(conversationId: conversationId)
    }
  }

  func setChannelNotificationMode(
    conversationId: String,
    mode: ChannelNotificationMode
  ) async throws -> ChannelNotificationMode {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.setChannelNotificationMode(conversationId: conversationId, mode: mode)
    }
  }

  func fetchChannelNotificationMode(
    conversationId: String
  ) async throws -> ChannelNotificationMode {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.fetchChannelNotificationMode(conversationId: conversationId)
    }
  }

  func listDormantChannelLeaves(
    conversationId: String
  ) async throws -> [ChannelRosterLeaf] {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.listDormantChannelLeaves(conversationId: conversationId)
    }
  }

  func cleanupDormantChannelLeaves(
    conversationId: String,
    maxRemovals: UInt32 = 64
  ) async throws -> UInt32 {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.cleanupDormantChannelLeaves(
        conversationId: conversationId,
        maxRemovals: maxRemovals
      )
    }
  }

  func autoRotateChannelInviteLinksIfNeeded(
    conversationId: String
  ) async throws -> [InviteLinkInfo] {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.autoRotateChannelInviteLinksIfNeeded(conversationId: conversationId)
    }
  }

  func committerFulfillmentDelayMs(
    conversationId: String
  ) async throws -> UInt64 {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.committerFulfillmentDelayMs(conversationId: conversationId)
    }
  }

  // MARK: - Wave 3 Partridge v2 O(1) Channel Archives & Scrollback

  nonisolated static func verifyPartridgeV2GoldenVectors(
    vectorsJson: String
  ) throws -> PartridgeV2GoldenVectorReport {
    try CatbirdMLS.verifyPartridgeV2GoldenVectors(vectorsJson: vectorsJson)
  }

  func getChannelEraState(
    conversationId: String
  ) async throws -> ChannelEraStateDto {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.getChannelEraState(conversationId: conversationId)
    }
  }

  func setChannelHistoryVisibility(
    conversationId: String,
    visibility: ChannelHistoryVisibilityDto
  ) async throws -> ChannelEraStateDto {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.setChannelHistoryVisibility(
        conversationId: conversationId,
        visibility: visibility
      )
    }
  }

  func getChannelHistoryVisibility(
    conversationId: String
  ) async throws -> ChannelHistoryVisibilityDto {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.getChannelHistoryVisibility(conversationId: conversationId)
    }
  }

  func setChannelArchiveIndexerConfig(
    conversationId: String,
    archiveIndexerDid: String?,
    archiveIndexerEndpoint: String? = nil
  ) async throws {
    let mlsClient = client
    try await runOffMain {
      try mlsClient.setChannelArchiveIndexerConfig(
        conversationId: conversationId,
        archiveIndexerDid: archiveIndexerDid,
        archiveIndexerEndpoint: archiveIndexerEndpoint
      )
    }
  }

  func getChannelArchiveIndexerConfig(
    conversationId: String
  ) async throws -> ChannelArchiveIndexerConfig {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.getChannelArchiveIndexerConfig(conversationId: conversationId)
    }
  }

  func requestChannelEraRoll(
    conversationId: String
  ) async throws -> ChannelEraStateDto {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.requestChannelEraRoll(conversationId: conversationId)
    }
  }

  func getChannelArchiveToken(
    conversationId: String,
    generation: UInt64,
    archiveIndexerDid: String? = nil
  ) async throws -> CachedChannelArchiveToken {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.getChannelArchiveToken(
        conversationId: conversationId,
        generation: generation,
        archiveIndexerDid: archiveIndexerDid
      )
    }
  }

  func flushChannelArchiveV2(
    conversationId: String
  ) async throws -> ChannelArchiveFlushReport {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.flushChannelArchiveV2(conversationId: conversationId)
    }
  }

  func flushChannelKeyringToMailbox(
    conversationId: String,
    force: Bool = false
  ) async throws -> UInt32 {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.flushChannelKeyringToMailbox(conversationId: conversationId, force: force)
    }
  }

  func restoreChannelKeyringFromMailbox(
    conversationId: String
  ) async throws -> UInt32 {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.restoreChannelKeyringFromMailbox(conversationId: conversationId)
    }
  }

  func fetchChannelScrollbackPage(
    conversationId: String,
    beforeSeq: UInt64? = nil,
    afterSeq: UInt64? = nil,
    eraId: UInt64? = nil,
    limit: UInt32? = nil
  ) async throws -> ChannelScrollbackPage {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.fetchChannelScrollbackPage(
        conversationId: conversationId,
        beforeSeq: beforeSeq,
        afterSeq: afterSeq,
        eraId: eraId,
        limit: limit
      )
    }
  }
}

public extension ChannelHistoryVisibilityDto {
  /// Maps a `ChannelRecordDto` (`historyPolicy` + optional `rollingDays`) into its
  /// three-mode Partridge v2 `ChannelHistoryVisibilityDto`.
  static func from(historyPolicy: ChannelHistoryPolicy, rollingDays: UInt32?) -> ChannelHistoryVisibilityDto {
    switch historyPolicy {
    case .fromJoin:
      return .fromJoin
    case .shared:
      if let days = rollingDays, days > 0 {
        return .rollingDays(rollingDays: days)
      }
      return .shared
    }
  }

  /// Underlying `ChannelHistoryPolicy` value for `CreateChannelInput` / `WorkspaceBinding`.
  var channelHistoryPolicy: ChannelHistoryPolicy {
    switch self {
    case .shared, .rollingDays:
      .shared
    case .fromJoin:
      .fromJoin
    }
  }

  /// Optional positive rolling window in days (non-nil only for `.rollingDays`).
  var rollingDaysCount: UInt32? {
    switch self {
    case let .rollingDays(days):
      max(1, days)
    case .shared, .fromJoin:
      nil
    }
  }
}

public extension ChannelNotificationMode {
  /// Member count above which channels default to `.mentions` instead of `.all` (`Spec §6.5`, `OQ-7`).
  static let defaultMentionsMemberThreshold: UInt32 = 50

  /// Default per-channel notification mode matching Rust `ChannelNotificationMode::default_for_channel_member_count`.
  static func defaultForChannelMemberCount(_ memberCount: UInt32) -> ChannelNotificationMode {
    memberCount > defaultMentionsMemberThreshold ? .mentions : .all
  }

  /// Whether background application push wakes are delivered under `7A` (only `.all`).
  var allowsBackgroundApplicationWake: Bool {
    self == .all
  }
}
