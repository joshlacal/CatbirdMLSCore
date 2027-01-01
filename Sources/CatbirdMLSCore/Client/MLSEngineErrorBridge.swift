import CatbirdMLS

/// Keeps one error type at the `CatbirdMLSCore` boundary.
///
/// From v1.5.64 the engine throws the structured `MlsFfiError`. Apps classify failures by
/// `MlsError` case and by the engine's message text (`Invalid state: DeviceRevoked`), so a
/// structured error is turned back into the `MlsError` and text that v1.5.61 produced.
/// Workspace channel failures have no older form and pass through unchanged.
enum MLSEngineErrorBridge {
  static func run<T>(_ operation: () throws -> T) throws -> T {
    do {
      return try operation()
    } catch let error as MlsFfiError {
      throw bridged(error)
    }
  }

  // One case per engine error, with no default, so a new engine case fails to compile here.
  // swiftlint:disable:next cyclomatic_complexity function_body_length
  static func bridged(_ error: MlsFfiError) -> Error {
    switch error {
    case .SpacesUnsupportedByPds, .ChannelAuthorizationRequired, .DelegationTokenRejected,
         .ChannelAccessDenied, .PublicReadSpaceForbidden, .ChannelAuthRateLimited:
      return error
    // The chat server's refusal codes. The free-form reason is dropped: apps match the bare code.
    case .AuthRequired: return refusal("AuthRequired")
    case .DeviceRevoked: return refusal("DeviceRevoked")
    case .DeviceNotRegistered: return refusal("DeviceNotRegistered")
    case .DeviceKeyMismatch: return refusal("DeviceKeyMismatch")
    case .EnrollmentDeviceIdentityMismatch: return refusal("EnrollmentDeviceIdentityMismatch")
    case .ArchiveRestorePending: return refusal("ArchiveRestorePending")
    case let .InsufficientPermissions(operation):
      return MlsError.InsufficientPermissions(message: "Insufficient permissions: \(operation)")
    case let .PendingDeviceAccess(reason):
      return MlsError.PendingDeviceAccess(message: "DevicePendingApproval: \(reason)")
    case let .EpochMismatch(local, remote):
      return MlsError.EpochMismatch(message: "Epoch mismatch: local=\(local), remote=\(remote)")
    case let .ForkDetected(id, generation, epoch):
      return MlsError.ForkDetected(
        message: "fork detected for conversation \(id) at generation \(generation), epoch \(epoch)"
      )
    case let .SyncIncomplete(applied, failures):
      let details = failures.map { "conversation \($0.conversationId): \($0.message)" }
      return MlsError.SyncIncomplete(
        message: "sync incomplete (\(applied) applied): \(details.joined(separator: "; "))"
      )
    case let .RosterUnverified(id):
      return MlsError.RosterUnverified(message: "no verified roster for conversation \(id)")
    case let .LocalStateFormatUnsupported(found, required):
      return MlsError.LocalStateFormatUnsupported(
        message: "local state format \(found) is unsupported; format \(required) is required (wipe and re-enrol)"
      )
    case .ContextClosed:
      return MlsError.ContextClosed(message: "Context closed")
    case let .GroupCreationPending(id, retryAt, code):
      return MlsError.GroupCreationPending(
        message: "group creation \(id) is pending until \(retryAt) (\(code))"
      )
    case let .GroupCreationNeedsUserAction(id, reason):
      return MlsError.GroupCreationNeedsUserAction(
        message: "group creation \(id) needs user action: \(reason)"
      )
    case let .GroupCreationRejected(id, code):
      return MlsError.GroupCreationRejected(message: "group creation \(id) was rejected: \(code)")
    case let .GroupCreationCancellationUnproven(id, reason):
      return MlsError.GroupCreationCancellationUnproven(
        message: "cannot cancel group creation \(id): \(reason)"
      )
    case let .DirectRequestPending(peer, id, retryAt, code):
      return MlsError.DirectRequestPending(
        message: "direct request to \(peer) (\(id)) is pending until \(retryAt) (\(code))"
      )
    case let .DirectRequestCancellationUnproven(peer, id, reason):
      return MlsError.DirectRequestCancellationUnproven(
        message: "cannot cancel direct request to \(peer) (\(id)): \(reason)"
      )
    case let .Transport(status, retryable, message):
      let code = status.map { "status \($0), " } ?? ""
      return MlsError.Internal(
        message: "Internal error: Transport error (\(code)retryable=\(retryable)): \(message)"
      )
    case let .InvalidInput(message):
      return MlsError.InvalidInput(message: "Invalid input: \(message)")
    case let .Cryptography(message):
      return MlsError.Cryptography(message: "Cryptography error: \(message)")
    case let .Internal(message):
      return bridgedInternal(message)
    }
  }

  private static func refusal(_ code: String) -> MlsError {
    .InvalidState(message: "Invalid state: \(code)")
  }

  /// The engine folds these older cases into `Internal`, keeping their display text as the message.
  private static func bridgedInternal(_ message: String) -> MlsError {
    if message.hasPrefix("Invalid state: ") {
      return .InvalidState(message: message)
    }
    switch message {
    case "Context not initialized": return .ContextNotInitialized(message: message)
    case "Invalid context handle": return .InvalidContext(message: message)
    case "Storage error": return .StorageError(message: message)
    case "Storage operation failed": return .StorageFailed(message: message)
    default: return .Internal(message: "Internal error: \(message)")
    }
  }
}
