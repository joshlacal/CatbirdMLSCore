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
    let engine = client
    try await runOffMain {
      try engine.setSessionMemberDid(approvingMemberDid: approvingMemberDid)
    }
  }

  func sessionMlsRouting() async throws -> MlsSessionRouting {
    let engine = client
    return try await runOffMain {
      try engine.sessionMlsRouting()
    }
  }

  // MARK: - Workspace Client Handle

  func workspaceClient() -> WorkspaceClient {
    client.workspaceClient()
  }

  // MARK: - Channel Conversations, Local Blocks & Host Hints

  // swiftlint:disable:next function_parameter_count
  func createChannelConversation(
    conversationId: String,
    sequencerDid: String,
    memberDids: [String],
    title: String?,
    description: String?,
    workspaceBinding: WorkspaceBinding
  ) async throws -> ConversationRow {
    let engine = client
    return try await runOffMain {
      try engine.createChannelConversation(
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
    let engine = client
    return try await runOffMain {
      try engine.updateChannelWorkspaceBinding(
        conversationId: conversationId,
        binding: binding
      )
    }
  }

  func setLocalBlockedDids(_ blockedDids: [String]) async throws {
    let engine = client
    try await runOffMain {
      try engine.setLocalBlockedDids(blockedDids: blockedDids)
    }
  }

  func listLocalBlockedDids() async throws -> [String] {
    let engine = client
    return try await runOffMain {
      try engine.listLocalBlockedDids()
    }
  }

  func isSenderLocallyBlockedInChannel(
    conversationId: String,
    senderDid: String
  ) async throws -> Bool {
    let engine = client
    return try await runOffMain {
      try engine.isSenderLocallyBlockedInChannel(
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
    let engine = client
    return try await runOffMain {
      try engine.listChannelMessagesWithBlockFlags(
        conversationId: conversationId,
        beforeSeq: beforeSeq,
        limit: limit
      )
    }
  }

  func listPostPolicyRejections(
    conversationId: String
  ) async throws -> [PostPolicyRejectionRecord] {
    let engine = client
    return try await runOffMain {
      try engine.listPostPolicyRejections(conversationId: conversationId)
    }
  }

  func cacheWorkspaceHostHint(
    groupDid: String,
    hostOrigin: String,
    hostDid: String
  ) async throws {
    let engine = client
    try await runOffMain {
      try engine.cacheWorkspaceHostHint(
        groupDid: groupDid,
        hostOrigin: hostOrigin,
        hostDid: hostDid
      )
    }
  }

  // MARK: - WorkspaceClient Async Operations

  func createWorkspace(_ input: CreateWorkspaceInput) async throws -> WorkspaceSummary {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.createWorkspace(input: input)
    }
  }

  func enableChannelsForGroup(_ input: EnableChannelsInput) async throws -> WorkspaceSummary {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.enableChannelsForGroup(input: input)
    }
  }

  func initializeWorkspaceSpaces(
    _ input: InitializeWorkspaceSpacesInput
  ) async throws -> InitializedWorkspaceSpaces {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.initializeWorkspaceSpaces(input: input)
    }
  }

  func discoverJoinedGroupsPartitioned() async throws -> WorkspaceDiscoveryResult {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.discoverJoinedGroupsPartitioned()
    }
  }

  func listWorkspaces() async throws -> [WorkspaceSummary] {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.listWorkspaces()
    }
  }

  func listJoinedGroupsWithoutChannels() async throws -> [JoinedGroupWithoutChannels] {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.listJoinedGroupsWithoutChannels()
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
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.createCategory(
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
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.createChannel(input: input)
    }
  }

  func joinChannel(_ input: JoinChannelInput) async throws -> RedeemInviteLinkResult {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.joinChannel(input: input)
    }
  }

  func updateChannelCategory(_ input: UpdateChannelCategoryInput) async throws -> ChannelRecordDto {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.updateChannelCategory(input: input)
    }
  }

  func fetchWorkspaceSnapshot(
    hostOrigin: String,
    hostDid: String,
    groupDid: String,
    extraChannelSpaceUris: [String] = []
  ) async throws -> WorkspaceSnapshotDto {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.fetchWorkspaceSnapshot(
        hostOrigin: hostOrigin,
        hostDid: hostDid,
        groupDid: groupDid,
        extraChannelSpaceUris: extraChannelSpaceUris
      )
    }
  }

  // swiftlint:disable:next function_parameter_count
  func inspectWorkspaceChannelDrift(
    groupDid: String,
    hostOrigin: String,
    hostDid: String,
    channelSpaceUri: String,
    channelRkey: String,
    conversationId: String
  ) async throws -> WorkspaceDriftReport {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.inspectWorkspaceChannelDrift(
        groupDid: groupDid,
        hostOrigin: hostOrigin,
        hostDid: hostDid,
        channelSpaceUri: channelSpaceUri,
        channelRkey: channelRkey,
        conversationId: conversationId
      )
    }
  }

  // swiftlint:disable:next function_parameter_count
  func reconcileWorkspaceChannel(
    groupDid: String,
    hostOrigin: String,
    hostDid: String,
    channelSpaceUri: String,
    channelRkey: String,
    conversationId: String
  ) async throws -> ChannelReconciliationOutcome {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.reconcileWorkspaceChannel(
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
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.reconcileWorkspaceEjection(
        groupDid: groupDid,
        hostOrigin: hostOrigin,
        hostDid: hostDid,
        ejectedDid: ejectedDid,
        ejectedPriorRoles: ejectedPriorRoles
      )
    }
  }
}
