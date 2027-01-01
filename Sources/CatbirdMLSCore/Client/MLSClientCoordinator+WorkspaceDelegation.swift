import Foundation

/// OD-1C channel delegation tokens, outages and multi-process coordination.
public extension MLSClientCoordinator {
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
    case let CatbirdMLS.MlsFfiError.ChannelAuthRateLimited(_, retryAfterSeconds, _):
      return .rateLimitExceeded(retryAfterSeconds: retryAfterSeconds)
    default:
      let description = String(describing: error)
      return channelDelegationErrorNames.first { description.contains($0.name) }?.kind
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
    let workspaces = client.workspaceClient()
    try await runOffMain {
      workspaces.setOd1cEnforcement(enabled: enabled)
    }
  }

  func isWorkspaceOd1cEnforcementEnabled() async throws -> Bool {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      workspaces.isOd1cEnforcementEnabled()
    }
  }

  func stripChannelInviteSecret(
    groupDid: String,
    hostOrigin: String,
    hostDid: String,
    channelSpaceUri: String,
    channelRkey: String
  ) async throws -> ChannelRecordDto {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.stripChannelInviteSecret(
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
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.setChannelWorkspaceBinding(conversationId: conversationId, binding: binding)
    }
  }

  func joinChannelOd1c(
    _ input: JoinChannelOd1cInput
  ) async throws -> RedeemInviteLinkResult {
    let workspaces = client.workspaceClient()
    return try await runOffMain {
      try workspaces.joinChannelOd1c(input: input)
    }
  }
}

/// Engine error names, for failures that reach the app only as text. The first match wins.
private let channelDelegationErrorNames: [(name: String, kind: ChannelDelegationErrorKind)] = {
  var names: [(name: String, kind: ChannelDelegationErrorKind)] = []
  names.append(("SpacesUnsupportedByPds", .spacesUnsupportedByPds))
  names.append(("PublicReadSpaceForbidden", .publicReadSpaceForbidden))
  names.append(("ChannelAccessDenied", .channelAccessDenied))
  names.append(("DelegationTokenRejected", .delegationTokenRejected))
  names.append(("ChannelAuthorizationRequired", .channelAuthorizationRequired))
  names.append(("ChannelAuthRateLimited", .rateLimitExceeded(retryAfterSeconds: 60)))
  return names
}()
