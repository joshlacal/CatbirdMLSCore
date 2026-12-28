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
}
