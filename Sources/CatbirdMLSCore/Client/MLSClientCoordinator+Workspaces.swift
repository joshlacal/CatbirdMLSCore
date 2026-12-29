import Foundation

/// Phase 1 Atmosphere Groups Workspaces & MLS Channels wrappers over `CatbirdMlsClient`
/// and `WorkspaceClient` (`Spec §5`, `§9.2`, Task W1-3).
public extension MLSClientCoordinator {
  // MARK: - Pure Top-Level Helpers

  nonisolated static func resolveMlsActorIdentity(
    session: SessionIdentityContext
  ) throws -> MlsSessionRouting {
    try CatbirdMLS.resolveMlsActorIdentity(session: session)
  }

  nonisolated static func requirePersonalMlsIdentity(
    session: SessionIdentityContext
  ) throws -> String {
    try CatbirdMLS.requirePersonalMlsIdentity(session: session)
  }

  nonisolated static func validateWorkspaceBinding(
    _ binding: WorkspaceBinding
  ) throws {
    try CatbirdMLS.validateWorkspaceBinding(binding: binding)
  }

  // MARK: - Group-Session Non-Enrollment Guard (`Spec §9.2`)

  var approvingMemberDid: String? {
    client.approvingMemberDid()
  }

  var isGroupSession: Bool {
    client.isGroupSession()
  }

  func setSessionMemberDid(_ approvingMemberDid: String?) async throws {
    let c = client
    try await runOffMain {
      try c.setSessionMemberDid(approvingMemberDid: approvingMemberDid)
    }
  }

  func sessionMlsRouting() async throws -> MlsSessionRouting {
    let c = client
    return try await runOffMain {
      try c.sessionMlsRouting()
    }
  }

  // MARK: - Workspace Client Handle

  func workspaceClient() -> WorkspaceClient {
    client.workspaceClient()
  }

  // MARK: - Channel Conversations, Local Blocks & Host Hints

  func createChannelConversation(
    conversationId: String,
    sequencerDid: String,
    memberDids: [String],
    title: String?,
    description: String?,
    workspaceBinding: WorkspaceBinding
  ) async throws -> ConversationRow {
    let c = client
    return try await runOffMain {
      try c.createChannelConversation(
        conversationId: conversationId,
        sequencerDid: sequencerDid,
        memberDids: memberDids,
        title: title,
        description: description,
        workspaceBinding: workspaceBinding
      )
    }
  }

  func updateChannelWorkspaceBinding(
    conversationId: String,
    binding: WorkspaceBinding
  ) async throws -> GroupMetadataRow {
    let c = client
    return try await runOffMain {
      try c.updateChannelWorkspaceBinding(
        conversationId: conversationId,
        binding: binding
      )
    }
  }

  func setLocalBlockedDids(_ blockedDids: [String]) async throws {
    let c = client
    try await runOffMain {
      try c.setLocalBlockedDids(blockedDids: blockedDids)
    }
  }

  func listLocalBlockedDids() async throws -> [String] {
    let c = client
    return try await runOffMain {
      try c.listLocalBlockedDids()
    }
  }

  func isSenderLocallyBlockedInChannel(
    conversationId: String,
    senderDid: String
  ) async throws -> Bool {
    let c = client
    return try await runOffMain {
      try c.isSenderLocallyBlockedInChannel(
        conversationId: conversationId,
        senderDid: senderDid
      )
    }
  }

  func listChannelMessagesWithBlockFlags(
    conversationId: String,
    beforeSeq: Int64? = nil,
    limit: UInt32 = 50
  ) async throws -> [ChannelMessageRow] {
    let c = client
    return try await runOffMain {
      try c.listChannelMessagesWithBlockFlags(
        conversationId: conversationId,
        beforeSeq: beforeSeq,
        limit: limit
      )
    }
  }

  func listPostPolicyRejections(
    conversationId: String
  ) async throws -> [PostPolicyRejectionRecord] {
    let c = client
    return try await runOffMain {
      try c.listPostPolicyRejections(conversationId: conversationId)
    }
  }

  func cacheWorkspaceHostHint(
    groupDid: String,
    hostOrigin: String,
    hostDid: String
  ) async throws {
    let c = client
    try await runOffMain {
      try c.cacheWorkspaceHostHint(
        groupDid: groupDid,
        hostOrigin: hostOrigin,
        hostDid: hostDid
      )
    }
  }

  // MARK: - WorkspaceClient Async Operations

  func createWorkspace(_ input: CreateWorkspaceInput) async throws -> WorkspaceSummary {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.createWorkspace(input: input)
    }
  }

  func enableChannelsForGroup(_ input: EnableChannelsInput) async throws -> WorkspaceSummary {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.enableChannelsForGroup(input: input)
    }
  }

  func initializeWorkspaceSpaces(
    _ input: InitializeWorkspaceSpacesInput
  ) async throws -> InitializedWorkspaceSpaces {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.initializeWorkspaceSpaces(input: input)
    }
  }

  func discoverJoinedGroupsPartitioned() async throws -> WorkspaceDiscoveryResult {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.discoverJoinedGroupsPartitioned()
    }
  }

  func listWorkspaces() async throws -> [WorkspaceSummary] {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.listWorkspaces()
    }
  }

  func listJoinedGroupsWithoutChannels() async throws -> [JoinedGroupWithoutChannels] {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.listJoinedGroupsWithoutChannels()
    }
  }

  func createCategory(
    groupDid: String,
    hostOrigin: String,
    hostDid: String,
    name: String,
    order: Int64,
    collapsedByDefault: Bool = false
  ) async throws -> CategoryRecordDto {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.createCategory(
        groupDid: groupDid,
        hostOrigin: hostOrigin,
        hostDid: hostDid,
        name: name,
        order: order,
        collapsedByDefault: collapsedByDefault
      )
    }
  }

  func createChannel(_ input: CreateChannelInput) async throws -> ChannelRecordDto {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.createChannel(input: input)
    }
  }

  func joinChannel(_ input: JoinChannelInput) async throws -> RedeemInviteLinkResult {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.joinChannel(input: input)
    }
  }

  func updateChannelCategory(_ input: UpdateChannelCategoryInput) async throws -> ChannelRecordDto {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.updateChannelCategory(input: input)
    }
  }

  func fetchWorkspaceSnapshot(
    hostOrigin: String,
    hostDid: String,
    groupDid: String,
    extraChannelSpaceUris: [String] = []
  ) async throws -> WorkspaceSnapshotDto {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.fetchWorkspaceSnapshot(
        hostOrigin: hostOrigin,
        hostDid: hostDid,
        groupDid: groupDid,
        extraChannelSpaceUris: extraChannelSpaceUris
      )
    }
  }

  func inspectWorkspaceChannelDrift(
    groupDid: String,
    hostOrigin: String,
    hostDid: String,
    channelSpaceUri: String,
    channelRkey: String,
    conversationId: String
  ) async throws -> WorkspaceDriftReport {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.inspectWorkspaceChannelDrift(
        groupDid: groupDid,
        hostOrigin: hostOrigin,
        hostDid: hostDid,
        channelSpaceUri: channelSpaceUri,
        channelRkey: channelRkey,
        conversationId: conversationId
      )
    }
  }

  func reconcileWorkspaceChannel(
    groupDid: String,
    hostOrigin: String,
    hostDid: String,
    channelSpaceUri: String,
    channelRkey: String,
    conversationId: String
  ) async throws -> ChannelReconciliationOutcome {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.reconcileWorkspaceChannel(
        groupDid: groupDid,
        hostOrigin: hostOrigin,
        hostDid: hostDid,
        channelSpaceUri: channelSpaceUri,
        channelRkey: channelRkey,
        conversationId: conversationId
      )
    }
  }

  func reconcileWorkspaceEjection(
    groupDid: String,
    hostOrigin: String,
    hostDid: String,
    ejectedDid: String,
    ejectedPriorRoles: [String]? = nil
  ) async throws -> [ChannelReconciliationOutcome] {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.reconcileWorkspaceEjection(
        groupDid: groupDid,
        hostOrigin: hostOrigin,
        hostDid: hostDid,
        ejectedDid: ejectedDid,
        ejectedPriorRoles: ejectedPriorRoles
      )
    }
  }

  // MARK: - Wave 2 Scalable Channels (Paginated Roster, D-1 Progress, Notification Modes & Dormant Leaves)

  /// Returns `true` when `error` is a `409 SnapshotChanged` roster pagination conflict requiring
  /// the caller to restart pagination from `cursor = nil` and `rosterVersion = nil`.
  nonisolated static func isSnapshotChangedError(_ error: Error) -> Bool {
    switch error {
    case CatbirdMLS.MlsFfiError.Internal(let message):
      return message == "SnapshotChanged" || message.contains("SnapshotChanged")
    case CatbirdMLS.MlsFfiError.Transport(let status, _, let message):
      return status == 409 && message.contains("SnapshotChanged")
    case CatbirdMLS.MlsError.InvalidState(let message):
      return message == "SnapshotChanged" || message.contains("SnapshotChanged")
    default:
      return String(describing: error).contains("SnapshotChanged")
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

  // MARK: - Wave 4 OD-1C Delegation Tokens, Outages & Multi-Process Coordination

  nonisolated static func delegationTokenAudience(groupDid: String) throws -> String {
    try CatbirdMLS.delegationTokenAudience(groupDid: groupDid)
  }

  nonisolated static func channelSpaceGroupDid(channelSpaceUri: String) throws -> String {
    try CatbirdMLS.channelSpaceGroupDid(channelSpaceUri: channelSpaceUri)
  }

  nonisolated static func isLegacyPdsSpacesUnsupported(status: UInt16, body: Data) -> Bool {
    CatbirdMLS.isLegacyPdsSpacesUnsupported(status: status, body: body)
  }

  nonisolated static func computeChannelAuthOutageState(
    lease: ChannelDelegationLeaseRecord?,
    nowMs: Int64
  ) -> ChannelAuthOutageState {
    CatbirdMLS.computeChannelAuthOutageState(lease: lease, nowMs: nowMs)
  }

  nonisolated static func evaluateDelegationRefreshSlot(
    existing: ChannelDelegationLeaseRecord?,
    holderId: String,
    nowMs: Int64,
    slotTtlMs: Int64
  ) -> DelegationRefreshSlotAcquisition {
    CatbirdMLS.evaluateDelegationRefreshSlot(
      existing: existing,
      holderId: holderId,
      nowMs: nowMs,
      slotTtlMs: slotTtlMs
    )
  }

  nonisolated static func classifyChannelDelegationError(_ error: Error) -> ChannelDelegationErrorKind? {
    switch error {
    case CatbirdMLS.MlsFfiError.SpacesUnsupportedByPds:
      return .spacesUnsupportedByPds
    case CatbirdMLS.MlsFfiError.ChannelAuthorizationRequired:
      return .channelAuthorizationRequired
    case CatbirdMLS.MlsFfiError.DelegationTokenRejected:
      return .delegationTokenRejected
    case CatbirdMLS.MlsFfiError.ChannelAccessDenied:
      return .channelAccessDenied
    case CatbirdMLS.MlsFfiError.PublicReadSpaceForbidden:
      return .publicReadSpaceForbidden
    case CatbirdMLS.MlsFfiError.ChannelAuthRateLimited(_, let retryAfterSeconds, _):
      return .rateLimitExceeded(retryAfterSeconds: retryAfterSeconds)
    default:
      let description = String(describing: error)
      if description.contains("SpacesUnsupportedByPds") {
        return .spacesUnsupportedByPds
      }
      if description.contains("PublicReadSpaceForbidden") {
        return .publicReadSpaceForbidden
      }
      if description.contains("ChannelAccessDenied") {
        return .channelAccessDenied
      }
      if description.contains("DelegationTokenRejected") {
        return .delegationTokenRejected
      }
      if description.contains("ChannelAuthorizationRequired") {
        return .channelAuthorizationRequired
      }
      if description.contains("ChannelAuthRateLimited") {
        return .rateLimitExceeded(retryAfterSeconds: 60)
      }
      return nil
    }
  }

  func setOd1cEnforcementEnabled(_ enabled: Bool) async throws {
    let mlsClient = client
    try await runOffMain {
      try mlsClient.setOd1cEnforcementEnabled(enabled: enabled)
    }
  }

  func isOd1cEnforcementEnabled() async throws -> Bool {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.isOd1cEnforcementEnabled()
    }
  }

  func setChannelOd1cEnabled(conversationId: String, enabled: Bool) async throws {
    let mlsClient = client
    try await runOffMain {
      try mlsClient.setChannelOd1cEnabled(conversationId: conversationId, enabled: enabled)
    }
  }

  func isChannelOd1cEnabled(conversationId: String) async throws -> Bool {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.isChannelOd1cEnabled(conversationId: conversationId)
    }
  }

  func setWorkspaceBinding(
    conversationId: String,
    binding: WorkspaceBinding
  ) async throws -> SetWorkspaceBindingResult {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.setWorkspaceBinding(conversationId: conversationId, binding: binding)
    }
  }

  func joinChannelWithDelegation(
    _ input: JoinChannelOd1cInput
  ) async throws -> RedeemInviteLinkResult {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.joinChannelWithDelegation(input: input)
    }
  }

  func mintChannelDelegationToken(
    channelSpaceUri: String,
    groupDid: String
  ) async throws -> String {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.mintChannelDelegationToken(
        channelSpaceUri: channelSpaceUri,
        groupDid: groupDid
      )
    }
  }

  func tryAcquireDelegationRefreshSlot(
    channelSpaceUri: String,
    groupDid: String,
    holderId: String,
    slotTtlMs: Int64? = nil
  ) async throws -> DelegationRefreshSlotAcquisition {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.tryAcquireDelegationRefreshSlot(
        channelSpaceUri: channelSpaceUri,
        groupDid: groupDid,
        holderId: holderId,
        slotTtlMs: slotTtlMs
      )
    }
  }

  func releaseDelegationRefreshSlot(
    channelSpaceUri: String,
    holderId: String
  ) async throws {
    let mlsClient = client
    try await runOffMain {
      try mlsClient.releaseDelegationRefreshSlot(
        channelSpaceUri: channelSpaceUri,
        holderId: holderId
      )
    }
  }

  func recordDelegationLease(
    channelSpaceUri: String,
    groupDid: String,
    leaseTtlMs: Int64? = nil
  ) async throws -> ChannelDelegationLeaseRecord {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.recordDelegationLease(
        channelSpaceUri: channelSpaceUri,
        groupDid: groupDid,
        leaseTtlMs: leaseTtlMs
      )
    }
  }

  func getChannelDelegationLease(
    channelSpaceUri: String
  ) async throws -> ChannelDelegationLeaseRecord? {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.getChannelDelegationLease(channelSpaceUri: channelSpaceUri)
    }
  }

  func getSpaceAuthOutageState(
    channelSpaceUri: String
  ) async throws -> ChannelAuthOutageState {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.getSpaceAuthOutageState(channelSpaceUri: channelSpaceUri)
    }
  }

  func getChannelAuthOutageState(
    conversationId: String
  ) async throws -> ChannelAuthOutageState {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.getChannelAuthOutageState(conversationId: conversationId)
    }
  }

  func listActiveChannelAuthOutages() async throws -> [ChannelAuthOutageState] {
    let mlsClient = client
    return try await runOffMain {
      try mlsClient.listActiveChannelAuthOutages()
    }
  }

  // MARK: - Wave 4 WorkspaceClient Async Helpers

  func setWorkspaceOd1cEnforcement(_ enabled: Bool) async throws {
    let ws = client.workspaceClient()
    try await runOffMain {
      ws.setOd1cEnforcement(enabled: enabled)
    }
  }

  func isWorkspaceOd1cEnforcementEnabled() async throws -> Bool {
    let ws = client.workspaceClient()
    return try await runOffMain {
      ws.isOd1cEnforcementEnabled()
    }
  }

  func stripChannelInviteSecret(
    groupDid: String,
    hostOrigin: String,
    hostDid: String,
    channelSpaceUri: String,
    channelRkey: String
  ) async throws -> ChannelRecordDto {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.stripChannelInviteSecret(
        groupDid: groupDid,
        hostOrigin: hostOrigin,
        hostDid: hostDid,
        channelSpaceUri: channelSpaceUri,
        channelRkey: channelRkey
      )
    }
  }

  func setChannelWorkspaceBinding(
    conversationId: String,
    binding: WorkspaceBinding
  ) async throws -> SetWorkspaceBindingResult {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.setChannelWorkspaceBinding(conversationId: conversationId, binding: binding)
    }
  }

  func joinChannelOd1c(
    _ input: JoinChannelOd1cInput
  ) async throws -> RedeemInviteLinkResult {
    let ws = client.workspaceClient()
    return try await runOffMain {
      try ws.joinChannelOd1c(input: input)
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
      return .shared
    case .fromJoin:
      return .fromJoin
    }
  }

  /// Optional positive rolling window in days (non-nil only for `.rollingDays`).
  var rollingDaysCount: UInt32? {
    switch self {
    case .rollingDays(let days):
      return max(1, days)
    case .shared, .fromJoin:
      return nil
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
