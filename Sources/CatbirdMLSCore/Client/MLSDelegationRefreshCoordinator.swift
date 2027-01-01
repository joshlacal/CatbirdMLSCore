import CatbirdMLS
import Foundation

/// Process role participating in App Group SQLCipher OD-1C delegation-refresh coordination (`Spec §4.3`).
public enum MLSDelegationProcessRole: Sendable, Equatable {
  /// Main Catbird app process (`ios-main` / `macos-main`). Permitted to perform DPoP/OAuth
  /// token refreshes when it holds the shared SQLCipher refresh slot.
  case mainApp
  /// iOS Share Extension or quick-reply extension (`ios-share-ext`). Reuses any warm ~4.5-min
  /// lease directly; on a cold cache miss or contention it either holds the exclusive SQLCipher
  /// slot (only when `allowExtensionOAuthRefresh == true`) or hands off to the main app so OAuth
  /// refresh tokens never race across processes.
  case shareExtension(allowExtensionOAuthRefresh: Bool = false)

  public func defaultHolderId(pid: Int32 = ProcessInfo.processInfo.processIdentifier) -> String {
    switch self {
    case .mainApp:
      "ios-main-\(pid)"
    case .shareExtension:
      "ios-share-ext-\(pid)"
    }
  }
}

/// Outcome of coordinating a cold-cache OD-1C `com.atproto.space.getDelegationToken` refresh
/// across the main app and iOS Share Extension via shared App Group SQLCipher.
public enum MLSDelegationRefreshCoordinationOutcome: Sendable, Equatable {
  /// Another call (in this process or a sibling process) already populated a warm ~4.5-min lease;
  /// caller may send immediately without minting a delegation token or refreshing OAuth.
  case warmLease(leaseExpiresAtMs: Int64)
  /// This process acquired the exclusive SQLCipher refresh slot, minted a fresh single-use
  /// delegation token, and persisted the updated proactive lease.
  case refreshed(token: String, lease: ChannelDelegationLeaseRecord)
  /// Active `429 RateLimitExceeded` `Retry-After` window in SQLCipher; caller must back off and
  /// must NOT spin or grant stale-allow.
  case rateLimited(retryAfterMs: Int64)
  /// Share Extension hit a cold cache or slot contention and must hand off the channel send to the
  /// main app via the shared App Group container so OAuth refresh tokens never race.
  case handOffToMainApp(contendingHolderId: String, slotExpiresAtMs: Int64)
  /// Main app observed another process holding the refresh slot past the brief wait budget.
  case slotContended(contendingHolderId: String, slotExpiresAtMs: Int64)
}

/// Coordinates cold-cache OD-1C `com.atproto.space.getDelegationToken` refreshes across the main
/// app and iOS Share Extension over shared App Group SQLCipher (`channel_delegation_leases`,
/// `BEGIN IMMEDIATE` refresh slot) so concurrent processes never race OAuth refresh tokens.
public struct MLSDelegationRefreshCoordinator: Sendable {
  public struct Operations: Sendable {
    public var tryAcquireSlot:
      @Sendable (
        _ channelSpaceUri: String,
        _ groupDid: String,
        _ holderId: String,
        _ slotTtlMs: Int64?
      ) async throws -> DelegationRefreshSlotAcquisition
    public var releaseSlot:
      @Sendable (_ channelSpaceUri: String, _ holderId: String) async throws -> Void
    public var recordLease:
      @Sendable (
        _ channelSpaceUri: String,
        _ groupDid: String,
        _ leaseTtlMs: Int64?
      ) async throws -> ChannelDelegationLeaseRecord
    public var mintDelegationToken:
      @Sendable (_ channelSpaceUri: String, _ groupDid: String) async throws -> String

    public init(
      tryAcquireSlot: @escaping @Sendable (String, String, String, Int64?) async throws -> DelegationRefreshSlotAcquisition,
      releaseSlot: @escaping @Sendable (String, String) async throws -> Void,
      recordLease: @escaping @Sendable (String, String, Int64?) async throws -> ChannelDelegationLeaseRecord,
      mintDelegationToken: @escaping @Sendable (String, String) async throws -> String
    ) {
      self.tryAcquireSlot = tryAcquireSlot
      self.releaseSlot = releaseSlot
      self.recordLease = recordLease
      self.mintDelegationToken = mintDelegationToken
    }
  }

  public static let defaultSlotTtlMs: Int64 = 15000
  public static let defaultProactiveLeaseTtlMs: Int64 = 270_000

  private let operations: Operations

  public init(operations: Operations) {
    self.operations = operations
  }

  @MainActor
  public init(coordinator: MLSClientCoordinator) {
    self.operations = Operations(
      tryAcquireSlot: { spaceUri, groupDid, holderId, slotTtlMs in
        try await coordinator.tryAcquireDelegationRefreshSlot(
          channelSpaceUri: spaceUri,
          groupDid: groupDid,
          holderId: holderId,
          slotTtlMs: slotTtlMs
        )
      },
      releaseSlot: { spaceUri, holderId in
        try await coordinator.releaseDelegationRefreshSlot(
          channelSpaceUri: spaceUri,
          holderId: holderId
        )
      },
      recordLease: { spaceUri, groupDid, leaseTtlMs in
        try await coordinator.recordDelegationLease(
          channelSpaceUri: spaceUri,
          groupDid: groupDid,
          leaseTtlMs: leaseTtlMs
        )
      },
      mintDelegationToken: { spaceUri, groupDid in
        try await coordinator.mintChannelDelegationToken(
          channelSpaceUri: spaceUri,
          groupDid: groupDid
        )
      }
    )
  }

  /// Ensures a valid delegation authorization for `(channelSpaceUri, groupDid)` without racing
  /// OAuth refresh tokens across the main app and Share Extension.
  public func prepareDelegation(
    channelSpaceUri: String,
    groupDid: String,
    role: MLSDelegationProcessRole,
    holderId: String? = nil,
    slotTtlMs: Int64 = defaultSlotTtlMs,
    leaseTtlMs: Int64 = defaultProactiveLeaseTtlMs,
    contendedPollAttempts: Int = 2,
    contendedPollInterval: Duration = .milliseconds(150)
  ) async throws -> MLSDelegationRefreshCoordinationOutcome {
    let resolvedHolder = holderId ?? role.defaultHolderId()
    var slot = try await operations.tryAcquireSlot(channelSpaceUri, groupDid, resolvedHolder, slotTtlMs)

    if let settled = Self.settledOutcome(slot) {
      return settled
    }

    if !slot.acquired {
      if case .shareExtension = role {
        return .handOffToMainApp(
          contendingHolderId: slot.holderId,
          slotExpiresAtMs: slot.slotExpiresAtMs
        )
      }

      // Main app waits briefly for an in-flight sibling holder to finish populating the warm lease.
      for _ in 0 ..< max(0, contendedPollAttempts) {
        try await Task.sleep(for: contendedPollInterval)
        slot = try await operations.tryAcquireSlot(channelSpaceUri, groupDid, resolvedHolder, slotTtlMs)
        if let settled = Self.settledOutcome(slot) {
          return settled
        }
        if slot.acquired {
          break
        }
      }

      if !slot.acquired {
        return .slotContended(
          contendingHolderId: slot.holderId,
          slotExpiresAtMs: slot.slotExpiresAtMs
        )
      }
    }

    // We hold the exclusive SQLCipher refresh slot; always release on exit.
    if case let .shareExtension(allowExtensionOAuthRefresh) = role, !allowExtensionOAuthRefresh {
      try? await operations.releaseSlot(channelSpaceUri, resolvedHolder)
      return .handOffToMainApp(
        contendingHolderId: resolvedHolder,
        slotExpiresAtMs: slot.slotExpiresAtMs
      )
    }

    do {
      let token = try await operations.mintDelegationToken(channelSpaceUri, groupDid)
      let lease = try await operations.recordLease(channelSpaceUri, groupDid, leaseTtlMs)
      try? await operations.releaseSlot(channelSpaceUri, resolvedHolder)
      return .refreshed(token: token, lease: lease)
    } catch {
      try? await operations.releaseSlot(channelSpaceUri, resolvedHolder)
      throw error
    }
  }

  /// The answer a slot attempt already settles: an active rate limit or a warm lease.
  private static func settledOutcome(
    _ slot: DelegationRefreshSlotAcquisition
  ) -> MLSDelegationRefreshCoordinationOutcome? {
    if let retryAfterMs = slot.retryAfterMs, retryAfterMs > 0 {
      return .rateLimited(retryAfterMs: retryAfterMs)
    }
    if slot.existingLeaseValid, let leaseExpiresAtMs = slot.leaseExpiresAtMs {
      return .warmLease(leaseExpiresAtMs: leaseExpiresAtMs)
    }
    return nil
  }
}
