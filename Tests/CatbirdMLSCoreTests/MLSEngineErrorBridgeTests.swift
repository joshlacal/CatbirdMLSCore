// SwiftFormat adds the trailing commas that this rule rejects.
// swiftlint:disable trailing_comma
import CatbirdMLS
@testable import CatbirdMLSCore
import Testing

/// Apps match `MlsError` cases and the engine's message text, so both must survive the
/// engine's move to `MlsFfiError`.
struct MLSEngineErrorBridgeTests {
  @Test func refusalCodesKeepTheirInvalidStateText() {
    let refusals: [(MlsFfiError, String)] = [
      (.AuthRequired(reason: "x"), "AuthRequired"),
      (.DeviceRevoked(reason: "x"), "DeviceRevoked"),
      (.DeviceNotRegistered(reason: "x"), "DeviceNotRegistered"),
      (.DeviceKeyMismatch(reason: "x"), "DeviceKeyMismatch"),
      (.EnrollmentDeviceIdentityMismatch, "EnrollmentDeviceIdentityMismatch"),
      (.ArchiveRestorePending, "ArchiveRestorePending"),
      (.Internal(message: "Invalid state: ExistingDirect"), "ExistingDirect"),
    ]
    for (error, code) in refusals {
      guard case let MlsError.InvalidState(message) = MLSEngineErrorBridge.bridged(error) else {
        Issue.record("\(error) did not become InvalidState")
        continue
      }
      #expect(message == "Invalid state: \(code)")
    }
  }

  @Test func syncIncompleteStillNamesEveryFailedConversation() throws {
    let ids = ["be6f7081-92a3-4eb4-8fc5-a6b7c8d9e001", "be6f7081-92a3-4eb4-8fc5-a6b7c8d9e002"]
    let error = MlsFfiError.SyncIncomplete(
      applied: 3,
      failures: ids.map {
        ConversationSyncFailureItem(conversationId: $0, code: .internal, message: "Invalid state: RateLimited")
      }
    )
    let bridged = try #require(MLSEngineErrorBridge.bridged(error) as? MlsError)
    #expect(bridged.syncIncompleteConversationIDs == Set(ids))
  }

  @Test func channelFailuresPassThroughUnchanged() {
    let error = MlsFfiError.ChannelAccessDenied(channelSpaceUri: "at:space/x", reason: "denied")
    #expect(MLSEngineErrorBridge.bridged(error) as? MlsFfiError == error)
    #expect(MLSClientCoordinator.classifyChannelDelegationError(MLSEngineErrorBridge.bridged(error)) == .channelAccessDenied)
  }

  @Test func rosterSnapshotConflictIsStillRecognised() {
    let conflict = MlsFfiError.Transport(status: 409, retryable: false, message: "SnapshotChanged")
    #expect(MLSClientCoordinator.isSnapshotChangedError(MLSEngineErrorBridge.bridged(conflict)))
  }

  @Test("A bridged subscription error frame still ends the realtime connection")
  func subscriptionErrorFrameEndsConnection() {
    for message in ["SubscriptionStreamError: x", "Invalid state: SubscriptionStreamError: x"] {
      let error = MLSEngineErrorBridge.bridged(.Internal(message: message))
      #expect(MLSRealtimeStreamController.frameFailureEndsConnection(error))
    }
  }
}

// swiftlint:enable trailing_comma
