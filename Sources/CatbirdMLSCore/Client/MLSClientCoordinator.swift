@preconcurrency @_exported import CatbirdMLS
import CoreFoundation
import Darwin
import Foundation
import Observation

extension CatbirdMlsClient: @unchecked Sendable {}
extension ConversationRow: @unchecked Sendable {}
extension MessageRow: @unchecked Sendable {}
extension RequestRow: @unchecked Sendable {}
extension GroupMetadataRow: @unchecked Sendable {}
extension SpaceAvatarPointer: @unchecked Sendable {}
extension SpacesEligibilityInput: @unchecked Sendable {}
extension SpacesEligibilityStatus: @unchecked Sendable {}
extension SpacesUnavailableReason: @unchecked Sendable {}
extension LabyrinthBackupStatus: @unchecked Sendable {}
extension GeneratedRecoveryCode: @unchecked Sendable {}
extension LabyrinthRevocationOutcome: @unchecked Sendable {}
extension OtcPairingOffer: @unchecked Sendable {}
extension OtcPairingCompletion: @unchecked Sendable {}
extension PreCutoverWipeReport: @unchecked Sendable {}
extension BackgroundCheckpointReport: @unchecked Sendable {}
extension NotificationPreview: @unchecked Sendable {}
extension PushWakePayload: @unchecked Sendable {}
extension PushFetchBundle: @unchecked Sendable {}
extension FetchedPushEntry: @unchecked Sendable {}
extension FetchedMetadataSnapshot: @unchecked Sendable {}
extension AuthorizedPeerDeviceKey: @unchecked Sendable {}
extension PlatformHttpHeader: @unchecked Sendable {}
extension PlatformHttpRequest: @unchecked Sendable {}
extension PlatformHttpResponse: @unchecked Sendable {}
extension CatbirdMlsClientConfig: @unchecked Sendable {}
extension RequestCapabilities: @unchecked Sendable {}
extension EnrollmentReceipt: @unchecked Sendable {}
extension MemberRole: @unchecked Sendable {}
extension PlatformChangeEvent: @unchecked Sendable {}
extension QueuedLabyrinthArchivePayload: @unchecked Sendable {}
extension SignedPushGatewayRegistration: @unchecked Sendable {}
extension CircleKeyOpenResult: @unchecked Sendable {}
extension CircleKeyWrapRequest: @unchecked Sendable {}
extension CircleKeyWrapResult: @unchecked Sendable {}
extension CircleApproval: @unchecked Sendable {}
extension CircleConfirmationReason: @unchecked Sendable {}
extension CircleRecipientCheck: @unchecked Sendable {}
extension CircleRoster: @unchecked Sendable {}
extension CircleRosterConfirmRequest: @unchecked Sendable {}
extension CircleRosterMember: @unchecked Sendable {}
extension CircleUnapprovedAccount: @unchecked Sendable {}
extension CirclePostOpenRequest: @unchecked Sendable {}
extension CirclePostSealRequest: @unchecked Sendable {}
extension CircleStoryPicture: @unchecked Sendable {}
extension CircleStorySealRequest: @unchecked Sendable {}
extension CircleStorySealResult: @unchecked Sendable {}
extension CircleStoryOpenRequest: @unchecked Sendable {}
extension DeviceRevocationReport: @unchecked Sendable {}
extension LeaveConversationOutcome: @unchecked Sendable {}
extension MailboxReadStateRecord: @unchecked Sendable {}
extension OtcInitiatedSession: @unchecked Sendable {}
extension PeerRepinProposalInfo: @unchecked Sendable {}
extension PendingGroupCreationStatus: @unchecked Sendable {}
extension PendingGroupCreationState: @unchecked Sendable {}
extension RegisteredDeviceInfo: @unchecked Sendable {}
extension UploadedConversationAttachment: @unchecked Sendable {}
extension VoicePrepareResult: @unchecked Sendable {}
extension LabyrinthFlushState: @unchecked Sendable {}
extension LabyrinthFlushReport: @unchecked Sendable {}
extension ArchivedThreadSummary: @unchecked Sendable {}
extension ArchivedThreadList: @unchecked Sendable {}
extension PendingOtcSessionInfo: @unchecked Sendable {}
extension OtcInitiatedPairing: @unchecked Sendable {}
extension OtcPairingPollOutcome: @unchecked Sendable {}
extension LabyrinthRecoveryPresence: @unchecked Sendable {}
extension LabyrinthRecoveryMethodInfo: @unchecked Sendable {}
extension InviteLinkMode: @unchecked Sendable {}
extension InviteLinkModeDto: @unchecked Sendable {}
extension InviteLinkPreviewPlaintext: @unchecked Sendable {}
extension ParsedInviteLinkDto: @unchecked Sendable {}
extension CreateInviteLinkInput: @unchecked Sendable {}
extension InviteLinkInfo: @unchecked Sendable {}
extension InviteLinkPreviewInfo: @unchecked Sendable {}
extension RedeemInviteLinkOutcomeDto: @unchecked Sendable {}
extension JoinRequestInfo: @unchecked Sendable {}
extension OwnJoinRequestInfo: @unchecked Sendable {}
extension RedeemInviteLinkResult: @unchecked Sendable {}
extension ResolveJoinRequestResult: @unchecked Sendable {}
extension PasskeyBundleView: @unchecked Sendable {}
extension PushWakeKind: @unchecked Sendable {}
extension QrRendezvousChannelKind: @unchecked Sendable {}
extension QrRendezvousQrPayload: @unchecked Sendable {}
extension PartridgeAppHandoff: @unchecked Sendable {}
extension RendezvousHandoffBundle: @unchecked Sendable {}
extension QrRendezvousInitiatorHandle: @unchecked Sendable {}
extension QrRendezvousResponderHandle: @unchecked Sendable {}
extension WitnessCrossCheckReport: @unchecked Sendable {}
extension MlsFfiError: @unchecked Sendable {}
extension SyncFailureCode: @unchecked Sendable {}
extension ConversationSyncFailureItem: @unchecked Sendable {}
extension PlatformCallbackError: @unchecked Sendable {}
extension WorkspaceClient: @unchecked Sendable {}
extension WorkspaceBinding: @unchecked Sendable {}
extension WorkspaceBindingStatus: @unchecked Sendable {}
extension ChannelPostPolicy: @unchecked Sendable {}
extension ChannelHistoryPolicy: @unchecked Sendable {}
extension SessionIdentityContext: @unchecked Sendable {}
extension MlsSessionRouting: @unchecked Sendable {}
extension WorkspaceConfigDto: @unchecked Sendable {}
extension CategoryRecordDto: @unchecked Sendable {}
extension ChannelRecordDto: @unchecked Sendable {}
extension WorkspaceSummary: @unchecked Sendable {}
extension JoinedGroupWithoutChannels: @unchecked Sendable {}
extension CreateWorkspaceInput: @unchecked Sendable {}
extension EnableChannelsInput: @unchecked Sendable {}
extension CreateChannelInput: @unchecked Sendable {}
extension JoinChannelInput: @unchecked Sendable {}
extension UpdateChannelCategoryInput: @unchecked Sendable {}
extension ChannelReconciliationOutcome: @unchecked Sendable {}
extension ChannelMessageRow: @unchecked Sendable {}
extension WorkspaceRoleUpdate: @unchecked Sendable {}
extension WorkspaceDriftReport: @unchecked Sendable {}
extension PostPolicyRejectionRecord: @unchecked Sendable {}
extension WorkspaceDiscoveryResult: @unchecked Sendable {}
extension InitializeWorkspaceSpacesInput: @unchecked Sendable {}
extension InitializedWorkspaceSpaces: @unchecked Sendable {}
extension WorkspaceMemberEntryDto: @unchecked Sendable {}
extension WorkspaceChannelSpaceDto: @unchecked Sendable {}
extension WorkspaceSnapshotDto: @unchecked Sendable {}
extension ChannelNotificationMode: @unchecked Sendable {}
extension ChannelRosterParticipant: @unchecked Sendable {}
extension ChannelRosterLeaf: @unchecked Sendable {}
extension PaginatedRosterPage: @unchecked Sendable {}
extension ChannelVerificationProgress: @unchecked Sendable {}
extension ChannelD1QuarantineRecord: @unchecked Sendable {}
extension ChannelHistoryVisibilityDto: @unchecked Sendable {}
extension ChannelEraStateDto: @unchecked Sendable {}
extension ChannelScrollbackSource: @unchecked Sendable {}
extension VerifiedChannelArchiveMessage: @unchecked Sendable {}
extension ChannelScrollbackPage: @unchecked Sendable {}
extension ChannelArchiveFlushReport: @unchecked Sendable {}
extension ChannelArchiveIndexerConfig: @unchecked Sendable {}
extension CachedChannelArchiveToken: @unchecked Sendable {}
extension PartridgeV2GoldenVectorReport: @unchecked Sendable {}
extension ChannelAuthOutageState: @unchecked Sendable {}
extension ChannelDelegationLeaseRecord: @unchecked Sendable {}
extension DelegationRefreshSlotAcquisition: @unchecked Sendable {}
extension ChannelDelegationErrorKind: @unchecked Sendable {}
extension JoinChannelOd1cInput: @unchecked Sendable {}
extension SetWorkspaceBindingResult: @unchecked Sendable {}

/// Sequenced security-relevant `PlatformChangeEvent` delivered by the Rust SDK (`P0 S4`).
/// Preserved in a bounded ring buffer on `MLSClientCoordinator` so burst batches never drop
/// ghost-device, unexpected-leaf, peer-device, or peer-identity-key alerts.
public struct MLSSecurityChangeEvent: Identifiable, Equatable, Sendable {
  public let sequence: UInt64
  public let occurredAt: Date
  public let event: PlatformChangeEvent

  public var id: UInt64 { sequence }

  public init(sequence: UInt64, occurredAt: Date = Date(), event: PlatformChangeEvent) {
    self.sequence = sequence
    self.occurredAt = occurredAt
    self.event = event
  }
}

/// Aggregated result of restoring archived history across all active and OwnerMailbox threads.
@PublicInit
public struct RestoreAllHistoryReport: Equatable, Sendable {
  /// Number of conversations from which at least one archived message was restored.
  public let restoredConversations: Int
  /// Total number of archived messages restored across all conversations.
  public let restoredMessages: Int
  /// Per-conversation restore failures keyed by conversation ID.
  public let failedConversations: [String: String]
  /// Sequencer DIDs that could not be reached when listing archived threads.
  public let incompleteSequencerDids: [String]
}

public enum MLSAppGroupStorage {
  public static let appGroupIdentifier = "group.blue.catbird.shared"
  public static let nseDidCommitDarwinNotification = "blue.catbird.mls.nseDidCommit"
  public static let requiredSpacesScopes: [String] = [
    "atproto",
    "blob:*/*",
    "repo:blue.catbird.partridge.mailboxKeys",
    "repo:blue.catbird.chat.device?action=create",
    "repo:blue.catbird.chat.deviceRevocation?action=create",
    "space:blue.catbird.partridge.mailbox?action=create&action=delete&action=read&action=update&collection=blue.catbird.partridge.attachmentManifest&collection=blue.catbird.partridge.circleOwnerState&collection=blue.catbird.partridge.device&collection=blue.catbird.partridge.epoch&collection=blue.catbird.partridge.epochMember&collection=blue.catbird.partridge.inviteLinkSecret&collection=blue.catbird.partridge.otcSession&collection=blue.catbird.partridge.ownerBatch&collection=blue.catbird.partridge.readState&collection=blue.catbird.partridge.virtualDevice&manage=create&manage=delete",
    "space:blue.catbird.partridge.conversation?action=create&action=delete&action=read&action=update&authority=*&collection=blue.catbird.partridge.attachmentManifest&collection=blue.catbird.partridge.authorRedaction&collection=blue.catbird.partridge.batch&collection=blue.catbird.partridge.mek"
  ]

  private static let didHashCacheLock = NSLock()
  nonisolated(unsafe) private static var cachedDidHashes: [String: (canonical: String, hash: String)] = [:]

  /// Canonicalize an ATProto bare DID (`did:plc:...` or `did:web:<hostname>`) before hashing (`I8`, `acf_7ca33f3c`).
  ///
  /// Matches Rust `catbird_mls::client::config::normalize_account_did` 100%:
  /// - Rejects `#` fragments, `?` queries, `%` percent-encoding, non-ASCII, and internal whitespace/control bytes;
  /// - Rejects uppercase characters in `did:plc:` method-specific identifiers;
  /// - Rejects path-based or port-bearing `did:web:` (`:` or `/`) and lowercases only `did:web:<hostname>`.
  public static func canonicalizeAccountDid(_ rawDid: String) throws -> String {
    didHashCacheLock.lock()
    if let cached = cachedDidHashes[rawDid] {
      didHashCacheLock.unlock()
      return cached.canonical
    }
    didHashCacheLock.unlock()

    let trimmed = rawDid.trimmingCharacters(in: .whitespacesAndNewlines)
    guard !trimmed.isEmpty,
          trimmed.utf8.count <= 2048,
          trimmed.utf8.allSatisfy({ byte in
            byte > 0x20 && byte < 0x7F && byte != 0x23 && byte != 0x3F && byte != 0x25
          })
    else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid ATProto account DID: \(rawDid)")
    }

    let parts = trimmed.split(separator: ":", maxSplits: 2, omittingEmptySubsequences: false)
    guard parts.count == 3 else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid ATProto account DID: \(rawDid)")
    }
    let scheme = String(parts[0])
    let method = String(parts[1])
    let rawSpecific = String(parts[2])
    guard scheme.lowercased() == "did", !method.isEmpty, !rawSpecific.isEmpty else {
      throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid ATProto account DID: \(rawDid)")
    }

    switch method.lowercased() {
    case "plc":
      guard scheme == "did",
            method == "plc",
            rawSpecific.utf8.allSatisfy({ ($0 >= 0x61 && $0 <= 0x7A) || ($0 >= 0x30 && $0 <= 0x39) })
      else {
        throw CatbirdMLS.MlsError.InvalidInput(
          message: "did:plc account DID must be canonical lowercase ASCII: \(rawDid)"
        )
      }
      return "did:plc:\(rawSpecific)"
    case "web":
      guard !rawSpecific.contains(":"), !rawSpecific.contains("/") else {
        throw CatbirdMLS.MlsError.InvalidInput(
          message: "Path-based or port-bearing did:web is not supported in ATProto: \(rawDid)"
        )
      }
      let hostLower = rawSpecific.lowercased()
      let labels = hostLower.split(separator: ".", omittingEmptySubsequences: false)
      let validHost = !labels.isEmpty
        && hostLower.utf8.count <= 253
        && labels.allSatisfy { label in
          !label.isEmpty
            && label.utf8.count <= 63
            && !label.hasPrefix("-")
            && !label.hasSuffix("-")
            && label.utf8.allSatisfy {
              ($0 >= 0x61 && $0 <= 0x7A) || ($0 >= 0x30 && $0 <= 0x39) || $0 == 0x2D
            }
        }
      guard validHost else {
        throw CatbirdMLS.MlsError.InvalidInput(
          message: "Invalid did:web hostname in account DID: \(rawDid)"
        )
      }
      return "did:web:\(hostLower)"
    default:
      throw CatbirdMLS.MlsError.InvalidInput(message: "Unsupported ATProto DID method: \(rawDid)")
    }
  }

  public static func accountDidHash(for accountDid: String) throws -> String {
    didHashCacheLock.lock()
    if let cached = cachedDidHashes[accountDid] {
      didHashCacheLock.unlock()
      return cached.hash
    }
    didHashCacheLock.unlock()

    let canonical = try canonicalizeAccountDid(accountDid)
    let hash = try MLSEngineErrorBridge.run { try accountDidHashHex(accountDid: canonical) }

    didHashCacheLock.lock()
    if cachedDidHashes.count >= 128 {
      cachedDidHashes.removeAll(keepingCapacity: true)
    }
    cachedDidHashes[accountDid] = (canonical: canonical, hash: hash)
    if canonical != accountDid {
      cachedDidHashes[canonical] = (canonical: canonical, hash: hash)
    }
    didHashCacheLock.unlock()
    return hash
  }

  public static func defaultStorageRoot() throws -> URL {
    if let container = FileManager.default.containerURL(
      forSecurityApplicationGroupIdentifier: appGroupIdentifier
    ) {
      return container
    }
    let appSupport = try FileManager.default.url(
      for: .applicationSupportDirectory,
      in: .userDomainMask,
      appropriateFor: nil,
      create: true
    )
    return appSupport.appendingPathComponent("CatbirdSharedFallback", isDirectory: true)
  }

  public static func mlsDirectoryURL(storageRoot: URL) -> URL {
    if storageRoot.lastPathComponent == "catbird-mls" {
      return storageRoot
    }
    return storageRoot.appendingPathComponent("catbird-mls", isDirectory: true)
  }

  public static func databaseURL(storageRoot: URL, accountDid: String) throws -> URL {
    let hash = try accountDidHash(for: accountDid)
    return mlsDirectoryURL(storageRoot: storageRoot).appendingPathComponent("\(hash).db")
  }

  /// Wipe pre-cutover `.sqlite`, `.lease`, and `accounts.json` artifacts and enforce `A-7`/`I8` attributes.
  @discardableResult
  public static func prepareStorageRoot(_ storageRoot: URL) throws -> PreCutoverWipeReport {
    try FileManager.default.createDirectory(at: storageRoot, withIntermediateDirectories: true)
    let mlsDir = mlsDirectoryURL(storageRoot: storageRoot)
    try FileManager.default.createDirectory(at: mlsDir, withIntermediateDirectories: true)
    let report = try MLSEngineErrorBridge.run {
      try wipePreCutoverLocalArtifacts(storageRoot: storageRoot.path)
    }
    try applyProtectionAttributes(toDirectoryAndContents: mlsDir)
    return report
  }

  #if os(iOS) || os(tvOS) || os(watchOS) || os(visionOS)
  private static let protectionResourceKeys: [URLResourceKey] = [.isExcludedFromBackupKey, .fileProtectionKey]
  #else
  private static let protectionResourceKeys: [URLResourceKey] = [.isExcludedFromBackupKey]
  #endif
  private static let protectionResourceKeySet = Set(protectionResourceKeys)

  /// Full `I8` pass: the directory and every entry in it. Run at storage preparation, coordinator
  /// open, resume, and after rare operations that create files. It also records each entry's
  /// identity so `applyProtectionAttributesToNewEntries(in:)` can skip files already covered.
  public static func applyProtectionAttributes(toDirectoryAndContents mlsDir: URL) throws {
    try ensureExcludedFromBackupAndCompleteUntilFirstAuth(at: mlsDir)
    guard let entries = try? FileManager.default.contentsOfDirectory(
      at: mlsDir,
      includingPropertiesForKeys: protectionResourceKeys
    ) else {
      return
    }
    var seen: [String: ProtectedFileIdentity] = [:]
    for entry in entries {
      do {
        try ensureExcludedFromBackupAndCompleteUntilFirstAuth(at: entry)
        if let identity = ProtectedFileIdentity(path: entry.path) {
          seen[entry.lastPathComponent] = identity
        }
      } catch {
        // Left out of `seen`, so the next incremental pass retries it.
      }
    }
    protectedEntriesLock.withLock { protectedEntries[mlsDir.standardizedFileURL.path] = seen }
  }

  /// Incremental `I8` pass for hot paths such as every `sync()`: protects only entries that did
  /// not exist, or were replaced (new inode or birth time, as when SQLite deletes and recreates
  /// the WAL and shared-memory files), since the last pass over `mlsDir`. Costs one `readdir`
  /// plus one `lstat` per entry when nothing changed. Without a prior full pass in this process
  /// it runs one.
  public static func applyProtectionAttributesToNewEntries(in mlsDir: URL) throws {
    let key = mlsDir.standardizedFileURL.path
    guard let known = protectedEntriesLock.withLock({ protectedEntries[key] }) else {
      try applyProtectionAttributes(toDirectoryAndContents: mlsDir)
      return
    }
    let names = try FileManager.default.contentsOfDirectory(atPath: mlsDir.path)
    var current: [String: ProtectedFileIdentity] = [:]
    current.reserveCapacity(names.count)
    var changed = names.count != known.count
    for name in names {
      let entry = mlsDir.appendingPathComponent(name)
      guard let identity = ProtectedFileIdentity(path: entry.path) else { continue }
      if known[name] == identity {
        current[name] = identity
        continue
      }
      changed = true
      do {
        try ensureExcludedFromBackupAndCompleteUntilFirstAuth(at: entry)
        current[name] = identity
      } catch {
        // Not recorded, so the next pass retries it.
      }
    }
    if changed {
      protectedEntriesLock.withLock { protectedEntries[key] = current }
    }
  }

  /// What makes a directory entry the same file for the incremental pass.
  struct ProtectedFileIdentity: Equatable, Sendable {
    let inode: UInt64
    let birthSeconds: Int
    let birthNanoseconds: Int

    init?(path: String) {
      var info = stat()
      guard lstat(path, &info) == 0 else { return nil }
      inode = UInt64(info.st_ino)
      #if canImport(Darwin)
      birthSeconds = Int(info.st_birthtimespec.tv_sec)
      birthNanoseconds = Int(info.st_birthtimespec.tv_nsec)
      #else
      birthSeconds = Int(info.st_ctim.tv_sec)
      birthNanoseconds = Int(info.st_ctim.tv_nsec)
      #endif
    }
  }

  private static let protectedEntriesLock = NSLock()
  nonisolated(unsafe) private static var protectedEntries: [String: [String: ProtectedFileIdentity]] = [:]

  private static func ensureExcludedFromBackupAndCompleteUntilFirstAuth(at url: URL) throws {
    let existing = try? url.resourceValues(forKeys: protectionResourceKeySet)
    if existing?.isExcludedFromBackup != true {
      var mutableURL = url
      var values = URLResourceValues()
      values.isExcludedFromBackup = true
      try mutableURL.setResourceValues(values)
    }
    #if os(iOS) || os(tvOS) || os(watchOS) || os(visionOS)
    if existing?.fileProtection != .completeUntilFirstUserAuthentication {
      try? FileManager.default.setAttributes(
        [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication],
        ofItemAtPath: url.path
      )
    }
    #endif
  }
}

public enum MLSPushExtensionProcessor {
  public static let genericFallbackBody = "New encrypted message"
  /// Static fallback body emitted by `catbird-mls` for content-free wakes on `channel`
  /// conversations with `> 100` active leaves (`Spec §6.2 #7`, `7A`).
  public static let contentFreeChannelFallbackBody = "New channel message"

  /// Returns `true` when the wake carries no inline ciphertext (e.g., `channel` `> 100` leaves
  /// content-free wakes where `ciphertext` is omitted and the NSE must skip inline decryption).
  public static func isContentFreeWake(_ wake: PushWakePayload) -> Bool {
    wake.inlineCiphertext == nil
  }

  /// Returns `true` when `preview` is a Rust-produced content-free fallback for a large channel
  /// (`> 100` leaves) that skipped inline decrypt and entry fetching inside the NSE.
  public static func isContentFreeChannelFallback(
    _ preview: NotificationPreview,
    wake: PushWakePayload
  ) -> Bool {
    preview.fallbackGeneric
      && preview.isDisplayable
      && isContentFreeWake(wake)
      && preview.body == contentFreeChannelFallbackBody
  }

  /// Normalized check matching Rust `PushWakeKind::parse` (`P0 S4`) so iOS NSE and Rust
  /// `catbird-mls` push processor classify `DeviceAdded` security wakes identically.
  public static func isDeviceAddedWakeKind(_ rawKind: String) -> Bool {
    switch rawKind.trimmingCharacters(in: .whitespacesAndNewlines) {
    case "deviceAdded", "device_added", "device-added", "mls_device_added":
      return true
    default:
      return false
    }
  }

  public static func isDeviceAddedWake(_ wake: PushWakePayload) -> Bool {
    isDeviceAddedWakeKind(wake.kind)
  }

  private static let pushDispatchQueue = DispatchQueue(
    label: "blue.catbird.mls.nse.ffi",
    qos: .userInitiated,
    attributes: .concurrent
  )

  @usableFromInline
  internal static let defaultWakeKeyStore = KeychainPlatformKeyStore()

  /// Decodes a canonical `nest` APNs `{"aps": ..., "catbird": {...}}` wake envelope
  /// (as well as legacy `"payload"` or flat `userInfo` dictionaries) into a `PushWakePayload`.
  ///
  /// A `catbird` object with `v == 2` is the sealed envelope
  /// (`docs/security/2026-11-09-sealed-push-wake-envelope.md`): its `kid` is looked up in
  /// `wakeKeys`, the blob is opened, and `recipientAccountHash` is computed locally from the
  /// account the `kid` maps to. An unknown `kid`, a failed open or an unsupported `v` returns
  /// nil, so the caller delivers the notification unchanged. An object without `v` is the
  /// version 1 clear payload.
  public static func decodePushWakePayload(
    from userInfo: [AnyHashable: Any],
    wakeKeys: @autoclosure () -> any PushWakeKeyLookup = defaultWakeKeyStore
  ) -> PushWakePayload? {
    let dict: [String: Any]
    if let nested = unwrapDictionary(userInfo["catbird"]) {
      dict = nested
    } else if let nested = unwrapDictionary(userInfo["payload"]) {
      dict = nested
    } else {
      dict = Dictionary(uniqueKeysWithValues: userInfo.compactMap { k, v in
        (k as? String).map { ($0, v) }
      })
    }

    if dict["v"] != nil {
      switch PushWakeEnvelope.version(of: dict) {
      case PushWakeEnvelope.version:
        return decodeSealedPushWake(dict, wakeKeys: wakeKeys())
      case 1:
        break
      default:
        return nil
      }
    }

    guard let rawConvo = (dict["conversationId"] as? String)
            ?? (dict["conversation_id"] as? String)
            ?? (dict["convo_id"] as? String),
          let rawHash = (dict["recipientAccountHash"] as? String)
            ?? (dict["recipient_account_hash"] as? String)
            ?? (dict["recipient_account"] as? String)
    else { return nil }
    let normalizedHash = rawHash.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
    guard isHex64Lowercase(normalizedHash) else { return nil }

    let kind = (dict["wakeKind"] as? String)
      ?? (dict["wake_kind"] as? String)
      ?? (dict["kind"] as? String)
      ?? (dict["type"] as? String)
      ?? "application"
    let trimmedConvo = rawConvo.trimmingCharacters(in: .whitespacesAndNewlines)
    let canonicalConvo: String
    if let parsedUUID = KeychainPlatformKeyStore.canonicalUUIDv4(trimmedConvo) {
      canonicalConvo = parsedUUID
    } else if isDeviceAddedWakeKind(kind), !trimmedConvo.isEmpty, trimmedConvo.utf8.count <= 128 {
      canonicalConvo = trimmedConvo
    } else {
      return nil
    }
    let generation = parseFlexibleInt64(dict["generation"]) ?? 0
    let entrySeq = parseFlexibleInt64(dict["entrySeq"])
      ?? parseFlexibleInt64(dict["entry_seq"])
      ?? parseFlexibleInt64(dict["seq"])
      ?? 0
    let messageId = (dict["messageId"] as? String)
      ?? (dict["message_id"] as? String)
      ?? "msg-\(entrySeq)"
    let senderDid = (dict["senderDid"] as? String) ?? (dict["sender_did"] as? String)
    let rawCiphertext = (dict["ciphertext"] as? String)
      ?? (dict["inlineCiphertext"] as? String)
      ?? (dict["inline_ciphertext"] as? String)
    let inlineCiphertext = rawCiphertext.flatMap(decodeFlexibleBase64)
    let fetchRequired: Bool = if let b = dict["fetchRequired"] as? Bool {
      b
    } else if let b = dict["fetch_required"] as? Bool {
      b
    } else if let s = (dict["fetchRequired"] as? String) ?? (dict["fetch_required"] as? String),
              let parsed = Bool(s.trimmingCharacters(in: .whitespacesAndNewlines).lowercased())
    {
      parsed
    } else {
      inlineCiphertext == nil
    }

    return PushWakePayload(
      kind: kind,
      conversationId: canonicalConvo,
      generation: generation,
      entrySeq: entrySeq,
      messageId: messageId,
      recipientAccountHash: normalizedHash,
      fetchRequired: fetchRequired,
      senderDid: senderDid,
      inlineCiphertext: inlineCiphertext
    )
  }

  private static func decodeSealedPushWake(
    _ catbird: [String: Any],
    wakeKeys: any PushWakeKeyLookup
  ) -> PushWakePayload? {
    guard let kid = catbird["kid"] as? String else { return nil }

    let keys: PushWakeEnvelope.Keys
    let appId: String
    let recipientAccountHash: String
    if let platformStore = wakeKeys as? KeychainPlatformKeyStore {
      guard let material = platformStore.resolvedPushWakeMaterial(forKid: kid) else {
        return nil
      }
      keys = material.keys
      appId = material.record.appId
      recipientAccountHash = material.accountDidHash
    } else {
      guard let record = wakeKeys.pushWakeKey(forKid: kid),
            let computedHash = try? MLSAppGroupStorage.accountDidHash(for: record.accountDid)
      else { return nil }
      keys = PushWakeEnvelope.Keys(pushKey: record.pushKey)
      appId = record.appId
      recipientAccountHash = computedHash
    }
    guard isHex64Lowercase(recipientAccountHash) else { return nil }

    guard let opened = try? PushWakeEnvelope.open(catbird, keys: keys, appId: appId) else {
      return nil
    }
    let trimmedConvo = opened.header.conversationId.trimmingCharacters(in: .whitespacesAndNewlines)
    let canonicalConvo: String
    if let parsedUUID = KeychainPlatformKeyStore.canonicalUUIDv4(trimmedConvo) {
      canonicalConvo = parsedUUID
    } else if isDeviceAddedWakeKind(opened.header.wakeKind), !trimmedConvo.isEmpty, trimmedConvo.utf8.count <= 128 {
      canonicalConvo = trimmedConvo
    } else {
      return nil
    }

    return PushWakePayload(
      kind: opened.header.wakeKind,
      conversationId: canonicalConvo,
      generation: opened.header.generation,
      entrySeq: opened.header.seq,
      messageId: "msg-\(opened.header.seq)",
      recipientAccountHash: recipientAccountHash,
      fetchRequired: opened.header.fetchRequired,
      senderDid: nil,
      inlineCiphertext: opened.ciphertext
    )
  }

  private static func isHex64Lowercase(_ raw: String) -> Bool {
    raw.utf8.count == 64 && raw.utf8.allSatisfy {
      ($0 >= 0x30 && $0 <= 0x39) || ($0 >= 0x61 && $0 <= 0x66)
    }
  }

  private static func unwrapDictionary(_ value: Any?) -> [String: Any]? {
    if let typed = value as? [String: Any] {
      return typed
    }
    if let anyHashable = value as? [AnyHashable: Any] {
      return Dictionary(uniqueKeysWithValues: anyHashable.compactMap { k, v in
        (k as? String).map { ($0, v) }
      })
    }
    if let jsonStr = value as? String,
       let data = jsonStr.data(using: .utf8),
       let parsed = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any]
    {
      return parsed
    }
    return nil
  }

  private static func parseFlexibleInt64(_ value: Any?) -> Int64? {
    if let i64 = value as? Int64 { return i64 }
    if let i = value as? Int { return Int64(i) }
    if let num = value as? NSNumber { return num.int64Value }
    if let str = value as? String { return Int64(str.trimmingCharacters(in: .whitespacesAndNewlines)) }
    return nil
  }

  private static func decodeFlexibleBase64(_ raw: String) -> Data? {
    let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
    guard !trimmed.isEmpty else { return nil }
    if let direct = Data(base64Encoded: trimmed) {
      return direct
    }
    return Data(base64urlEncoded: trimmed)
  }

  /// Asynchronous entry point for Swift Concurrency callers inside the Notification Service
  /// Extension (`Fault Line 4`, `I10`): hops off Swift's cooperative thread pool onto a dedicated
  /// GCD queue before invoking synchronous Rust FFI + `PushFetchTransport`.
  public static func processAsync(
    storageRoot: URL,
    accountDidHash: String,
    keystore: PushKeystore,
    transport: PushFetchTransport?,
    wake: PushWakePayload,
    postDarwinNotification: Bool = true
  ) async -> NotificationPreview {
    await withCheckedContinuation { continuation in
      pushDispatchQueue.async {
        let preview = process(
          storageRoot: storageRoot,
          accountDidHash: accountDidHash,
          keystore: keystore,
          transport: transport,
          wake: wake,
          postDarwinNotification: postDarwinNotification
        )
        continuation.resume(returning: preview)
      }
    }
  }

  static func shouldPostDidCommit(
    for preview: NotificationPreview,
    requested: Bool
  ) -> Bool {
    requested && preview.receiptVerified && !preview.fallbackGeneric && !preview.fromCache
  }

  public static func process(
    storageRoot: URL,
    accountDidHash: String,
    keystore: PushKeystore,
    transport: PushFetchTransport?,
    wake: PushWakePayload,
    postDarwinNotification: Bool = true
  ) -> NotificationPreview {
    do {
      let normalizedCallerHash = accountDidHash
        .trimmingCharacters(in: .whitespacesAndNewlines)
        .lowercased()
      let normalizedRecipientHash = wake.recipientAccountHash
        .trimmingCharacters(in: .whitespacesAndNewlines)
        .lowercased()
      let trimmedConvo = wake.conversationId.trimmingCharacters(in: .whitespacesAndNewlines)
      let canonicalConvo: String
      if let parsedUUID = KeychainPlatformKeyStore.canonicalUUIDv4(trimmedConvo) {
        canonicalConvo = parsedUUID
      } else if isDeviceAddedWake(wake), !trimmedConvo.isEmpty, trimmedConvo.utf8.count <= 128 {
        canonicalConvo = trimmedConvo
      } else {
        throw CatbirdMLS.MlsError.InvalidInput(
          message: "Push wake account hash or UUIDv4 conversationId failed validation"
        )
      }
      guard isHex64Lowercase(normalizedCallerHash),
            normalizedCallerHash == normalizedRecipientHash
      else {
        throw CatbirdMLS.MlsError.InvalidInput(
          message: "Push wake account hash or UUIDv4 conversationId failed validation"
        )
      }
      var normalizedWake = wake
      normalizedWake.conversationId = canonicalConvo
      normalizedWake.recipientAccountHash = normalizedCallerHash

      if isDeviceAddedWake(normalizedWake) {
        return try processPushNotification(
          storageRoot: storageRoot.path,
          accountDidHash: normalizedCallerHash,
          keystore: keystore,
          transport: nil,
          wake: normalizedWake
        )
      }

      let mlsDir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRoot)
      let safeTransport = transport.map { UniFFINonThrowingPushFetchTransportProxy(inner: $0) }
      var preview = try processPushNotification(
        storageRoot: storageRoot.path,
        accountDidHash: normalizedCallerHash,
        keystore: keystore,
        transport: safeTransport,
        wake: normalizedWake
      )
      if let safeTransport,
         safeTransport.didFailFetch,
         preview.fallbackGeneric,
         !normalizedWake.fetchRequired,
         normalizedWake.inlineCiphertext != nil
      {
        preview = try processPushNotification(
          storageRoot: storageRoot.path,
          accountDidHash: normalizedCallerHash,
          keystore: keystore,
          transport: nil,
          wake: normalizedWake
        )
      }
      try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: mlsDir)
      if shouldPostDidCommit(for: preview, requested: postDarwinNotification) {
        postNseDidCommitDarwinNotification(name: preview.darwinNotificationName)
      }
      return preview
    } catch {
      return NotificationPreview(
        messageId: wake.messageId,
        conversationId: wake.conversationId,
        senderDid: wake.senderDid ?? "",
        senderDisplayName: nil,
        groupTitle: nil,
        body: genericFallbackBody,
        epoch: 0,
        seq: wake.entrySeq,
        fromCache: false,
        fallbackGeneric: true,
        darwinNotificationName: MLSAppGroupStorage.nseDidCommitDarwinNotification,
        receiptVerified: false,
        isOwnSiblingSender: false
      )
    }
  }

  public static func postNseDidCommitDarwinNotification(
    name: String = MLSAppGroupStorage.nseDidCommitDarwinNotification
  ) {
    let center = CFNotificationCenterGetDarwinNotifyCenter()
    CFNotificationCenterPostNotification(
      center,
      CFNotificationName(name as CFString),
      nil,
      nil,
      true
    )
  }
}

private final class UniFFINonThrowingPushFetchTransportProxy: PushFetchTransport, @unchecked Sendable {
  private let inner: PushFetchTransport
  private let lock = NSLock()
  private var failedFetch = false

  var didFailFetch: Bool {
    lock.withLock { failedFetch }
  }

  init(inner: PushFetchTransport) {
    self.inner = inner
  }

  func fetchMissingEntries(
    canonicalQuery: String,
    readHeaders: [PlatformHttpHeader],
    chatDpopToken: String
  ) throws -> PushFetchBundle {
    do {
      return try inner.fetchMissingEntries(
        canonicalQuery: canonicalQuery,
        readHeaders: readHeaders,
        chatDpopToken: chatDpopToken
      )
    } catch {
      lock.withLock { failedFetch = true }
      return PushFetchBundle(entries: [], metadataSnapshot: nil, authorizedDeviceKeys: [])
    }
  }

  func getAuthorizedDeviceKeys(
    did: String,
    chatDpopToken: String?
  ) throws -> [AuthorizedPeerDeviceKey] {
    do {
      return try inner.getAuthorizedDeviceKeys(did: did, chatDpopToken: chatDpopToken)
    } catch {
      return []
    }
  }
}

/// Shields UniFFI `0.28.3` callback traits whose Rust error type is `#[uniffi(flat_error)]` (`MLSError`),
/// because UniFFI `0.28.3`'s generated `try_lift` for `flat_error` panics (`"Can't lift flat errors"`)
/// whenever a foreign callback throws `CALL_ERROR` or `CALL_UNEXPECTED_ERROR` (`P0-7`).
private final class UniFFINonThrowingPlatformTransportProxy: PlatformTransport, @unchecked Sendable {
  private let inner: PlatformTransport

  init(inner: PlatformTransport) {
    self.inner = inner
  }

  func executeHttp(request: PlatformHttpRequest) throws -> PlatformHttpResponse {
    do {
      return try inner.executeHttp(request: request)
    } catch {
      return PetrelPlatformTransport.httpFailure(error)
    }
  }

  func connectRealtimeStream(homeDsEndpoint: String, cursorSeq: Int64?) throws {
    try? inner.connectRealtimeStream(homeDsEndpoint: homeDsEndpoint, cursorSeq: cursorSeq)
  }

  func disconnectRealtimeStream() throws {
    try? inner.disconnectRealtimeStream()
  }
}

private final class CoordinatorObserverBridge: PlatformChangeObserver, @unchecked Sendable {
  private let lock = NSLock()
  private var pendingEvents: [PlatformChangeEvent] = []
  private var drainScheduled = false
  private let forwardBatch: @MainActor @Sendable ([PlatformChangeEvent]) -> Void

  init(forwardBatch: @escaping @MainActor @Sendable ([PlatformChangeEvent]) -> Void) {
    self.forwardBatch = forwardBatch
  }

  func onChange(event: PlatformChangeEvent) {
    var shouldSchedule = false
    lock.lock()
    if pendingEvents.last != event {
      pendingEvents.append(event)
    }
    if !drainScheduled {
      drainScheduled = true
      shouldSchedule = true
    }
    lock.unlock()

    guard shouldSchedule else { return }
    let deliver = forwardBatch
    Task { @MainActor in
      deliver(self.takePendingEvents())
    }
  }

  private func takePendingEvents() -> [PlatformChangeEvent] {
    lock.lock()
    let events = pendingEvents
    pendingEvents.removeAll(keepingCapacity: true)
    drainScheduled = false
    lock.unlock()
    return events
  }
}

private final class DarwinNotificationToken: @unchecked Sendable {
  private let callback: @Sendable () -> Void
  private var isRegistered = true

  init(notificationName: String, callback: @escaping @Sendable () -> Void) {
    self.callback = callback
    let center = CFNotificationCenterGetDarwinNotifyCenter()
    let observerPtr = Unmanaged.passUnretained(self).toOpaque()
    CFNotificationCenterAddObserver(
      center,
      observerPtr,
      { _, observer, _, _, _ in
        guard let observer else { return }
        let token = Unmanaged<DarwinNotificationToken>.fromOpaque(observer).takeUnretainedValue()
        token.callback()
      },
      notificationName as CFString,
      nil,
      .deliverImmediately
    )
  }

  func unregister(notificationName: String) {
    guard isRegistered else { return }
    isRegistered = false
    let center = CFNotificationCenterGetDarwinNotifyCenter()
    CFNotificationCenterRemoveObserver(
      center,
      Unmanaged.passUnretained(self).toOpaque(),
      CFNotificationName(notificationName as CFString),
      nil
    )
  }

  deinit {
    unregister(notificationName: MLSAppGroupStorage.nseDidCommitDarwinNotification)
  }
}

/// Requests in the first 25 ms share a pass. Later requests queue one pass behind it.
@MainActor
final class MLSSyncPassQueue {
  private final class Pass {
    var startedAt: ContinuousClock.Instant?
  }

  private let now: () -> ContinuousClock.Instant
  private var tail: (pass: Pass, task: Task<UInt32, Error>)?

  init(now: @escaping () -> ContinuousClock.Instant = { .now }) {
    self.now = now
  }

  func schedule(_ sync: @escaping @MainActor () async throws -> UInt32) -> Task<UInt32, Error> {
    if let tail {
      guard let startedAt = tail.pass.startedAt else { return tail.task }
      if startedAt.duration(to: now()) < .milliseconds(25) { return tail.task }
    }

    let previous = tail?.task
    let pass = Pass()
    let task = Task { @MainActor in
      if let previous { _ = await previous.result }
      pass.startedAt = self.now()
      defer {
        if self.tail?.pass === pass { self.tail = nil }
      }
      return try await sync()
    }
    tail = (pass, task)
    return task
  }
}

/// Outcome of a key-package inventory check and optional replenishment upload.
@PublicInit
public struct MLSKeyPackageReplenishmentResult: Sendable, Equatable {
  public let availableBefore: UInt64
  public let uploadedCount: UInt32
  public let availableAfter: UInt64
  public let skippedByCooldown: Bool
}

/// Pure sizing and cooldown policy for automatic and forced key-package replenishment.
public enum MLSKeyPackageReplenishmentPolicy {
  /// Matches `KEY_PACKAGE_LOW_THRESHOLD` in Rust and `ChatCheckup.lowKeyPackageCount`.
  public static let defaultLowWaterThreshold: UInt64 = 10
  /// Healthy server-side unused key-package pool size per device (server cap is 1000).
  public static let defaultTargetCount: UInt64 = 20
  /// Maximum packages uploaded in a single `replenishKeyPackages` request (matches Rust `.clamp(1, 32)`).
  public static let maxBatchSize: UInt32 = 32
  /// Minimum interval between automatic (non-forced) inventory checks.
  public static let defaultCheckCooldown: Duration = .seconds(60)

  /// Computes how many fresh key packages to upload for a given server-reported unused count.
  public static func uploadCount(
    available: UInt64,
    lowWaterThreshold: UInt64 = defaultLowWaterThreshold,
    targetCount: UInt64 = defaultTargetCount,
    force: Bool = false,
    minimumUploadCountWhenForced: UInt32 = 0
  ) -> UInt32 {
    let effectiveTarget = max(targetCount, lowWaterThreshold)
    let deficit: UInt64 = effectiveTarget > available ? (effectiveTarget - available) : 0
    if force {
      let requested = max(deficit, UInt64(minimumUploadCountWhenForced))
      guard requested > 0 else { return 0 }
      return UInt32(min(requested, UInt64(maxBatchSize)))
    }
    guard available < lowWaterThreshold else { return 0 }
    let needed = max(deficit, 1)
    return UInt32(min(needed, UInt64(maxBatchSize)))
  }
}

@MainActor
final class MLSKeyPackageReplenishmentCoalescer {
  private let now: () -> ContinuousClock.Instant
  private var inFlightTask: Task<MLSKeyPackageReplenishmentResult, Error>?
  private var lastCheckAt: ContinuousClock.Instant?
  private var lastKnownAvailable: UInt64?

  init(now: @escaping () -> ContinuousClock.Instant = { .now }) {
    self.now = now
  }

  func reset() {
    inFlightTask?.cancel()
    inFlightTask = nil
    lastCheckAt = nil
    lastKnownAvailable = nil
  }

  func ensureReplenished(
    lowWaterThreshold: UInt64,
    targetCount: UInt64,
    cooldown: Duration,
    force: Bool,
    minimumUploadCountWhenForced: UInt32,
    isPendingApproval: @escaping @MainActor () async throws -> Bool,
    fetchAvailableCount: @escaping @MainActor () async throws -> UInt64,
    replenish: @escaping @MainActor (UInt32) async throws -> UInt32
  ) async throws -> MLSKeyPackageReplenishmentResult {
    if force {
      while let existing = inFlightTask {
        _ = try? await existing.value
      }
    } else if let existing = inFlightTask {
      return try await existing.value
    }

    if !force,
       let lastCheck = lastCheckAt,
       lastCheck.duration(to: now()) < cooldown {
      let cached = lastKnownAvailable ?? lowWaterThreshold
      return MLSKeyPackageReplenishmentResult(
        availableBefore: cached,
        uploadedCount: 0,
        availableAfter: cached,
        skippedByCooldown: true
      )
    }

    let task = Task<MLSKeyPackageReplenishmentResult, Error> { @MainActor in
      if (try? await isPendingApproval()) == true {
        try Task.checkCancellation()
        self.lastCheckAt = self.now()
        self.lastKnownAvailable = 0
        return MLSKeyPackageReplenishmentResult(
          availableBefore: 0,
          uploadedCount: 0,
          availableAfter: 0,
          skippedByCooldown: false
        )
      }

      let before = try await fetchAvailableCount()
      try Task.checkCancellation()
      let batch = MLSKeyPackageReplenishmentPolicy.uploadCount(
        available: before,
        lowWaterThreshold: lowWaterThreshold,
        targetCount: targetCount,
        force: force,
        minimumUploadCountWhenForced: minimumUploadCountWhenForced
      )

      var uploaded: UInt32 = 0
      var after = before
      if batch > 0 {
        uploaded = try await replenish(batch)
        try Task.checkCancellation()
        after = (try? await fetchAvailableCount()) ?? (before + UInt64(uploaded))
      }

      self.lastCheckAt = self.now()
      self.lastKnownAvailable = after
      return MLSKeyPackageReplenishmentResult(
        availableBefore: before,
        uploadedCount: uploaded,
        availableAfter: after,
        skippedByCooldown: false
      )
    }

    inFlightTask = task
    defer {
      if inFlightTask == task {
        inFlightTask = nil
      }
    }
    return try await task.value
  }
}

/// `@MainActor` `@Observable` coordinator wrapping the single Rust `CatbirdMlsClient` (`Spec §4`, `§6.3`, `I8`, `I9`, `I11`, `I15`).
@MainActor
@Observable
public final class MLSClientCoordinator {
  public let accountDid: String
  public let accountDidHash: String
  public let storageRootURL: URL
  public let preCutoverWipeReport: PreCutoverWipeReport

  public private(set) var darwinWakeupCount: Int = 0
  public private(set) var changeRevision: UInt64 = 0
  public private(set) var lastChangeEvent: PlatformChangeEvent?
  public private(set) var securityEventRevision: UInt64 = 0
  public private(set) var recentSecurityEvents: [MLSSecurityChangeEvent] = []
  public private(set) var isClosedForSession: Bool = false
  public private(set) var isRealtimeStreamConnected: Bool = false

  @ObservationIgnored private var nextSecurityEventSequence: UInt64 = 0
  /// Unrecognized own devices already reported, keyed by device id and status.
  /// `listDevices()` re-emits the alert for every flagged device on each call, and
  /// screens refresh their device list on `securityEventRevision`; counting only
  /// first sightings keeps that refresh from triggering itself forever.
  @ObservationIgnored private var reportedUnrecognizedOwnDevices: Set<String> = []
  private static let maxRecentSecurityEvents = 64

  @ObservationIgnored let client: CatbirdMlsClient
  @ObservationIgnored private let petrelTransport: PetrelPlatformTransport?
  @ObservationIgnored private let observerBridge: CoordinatorObserverBridge
  @ObservationIgnored private let outboxDrainCoalescer = OutboxDrainCoalescer()
  @ObservationIgnored private let darwinWakeupCoalescer = MLSDarwinPushWakeupCoalescer()
  /// Holds the process awake while a background outbox drain runs and closes storage if the
  /// system is about to suspend it (`I9`). Replaceable in tests.
  @ObservationIgnored var backgroundAssertions: any MLSBackgroundAssertionProviding =
    ProcessInfoBackgroundAssertionProvider()
  @ObservationIgnored private var darwinToken: DarwinNotificationToken?
  @ObservationIgnored private let syncPassQueue = MLSSyncPassQueue()
  @ObservationIgnored private var conversationSyncQueues: [String: MLSSyncPassQueue] = [:]
  @ObservationIgnored private var inFlightListDevicesTask: Task<[RegisteredDeviceInfo], Error>?
  @ObservationIgnored private let keyPackageReplenisher = MLSKeyPackageReplenishmentCoalescer()
  @ObservationIgnored private var realtimeStream: MLSRealtimeStreamController?
  @ObservationIgnored private lazy var realtimeRepair = MLSRealtimeRepairScheduler { [weak self] in
    guard let self, !self.isHandleClosed else { return }
    _ = try await self.sync()
  }
  @ObservationIgnored public var onChangeCallback: (@MainActor (PlatformChangeEvent) -> Void)?
  @ObservationIgnored public var onCloseCallback: (@MainActor () -> Void)?
  /// Shared per-account member and recent-sender cache automatically invalidated on
  /// `PlatformChangeEvent` emissions and cleared on `close()` / `signOutAndWipe()`.
  @ObservationIgnored public let memberCache: MLSConversationMemberCache

  public var isHandleClosed: Bool {
    isClosedForSession || client.isHandleClosed()
  }

  /// Encrypted Circle operations over this account's Rust client.
  public func circleCrypto() -> any CircleOwnerCrypto {
    FFICircleCrypto(client: client)
  }

  /// Circle story sealing and opening over this account's Rust client.
  public func circleStoryCrypto() -> any CircleStoryCrypto {
    FFICircleCrypto(client: client)
  }

  /// Opens a `CatbirdMlsClient` and prepares App Group storage off `@MainActor` on `ffiDispatchQueue`,
  /// hopping to `@MainActor` only to initialize the `@Observable` wrapper and Darwin notification observer (`P0-7`).
  nonisolated public static func open(
    config: CatbirdMlsClientConfig,
    keystore: PlatformKeyStore,
    transport: PlatformTransport
  ) async throws -> MLSClientCoordinator {
    try await openForSession(
      config: config,
      approvingMemberDid: nil,
      keystore: keystore,
      transport: transport
    )
  }

  /// Opens a `CatbirdMlsClient` tagged with optional OAuth group-session `approvingMemberDid`
  /// (`Session.member` when `"Acting as @group via @member"`, `Spec §9.2`).
  nonisolated public static func openForSession(
    config: CatbirdMlsClientConfig,
    approvingMemberDid: String?,
    keystore: PlatformKeyStore,
    transport: PlatformTransport
  ) async throws -> MLSClientCoordinator {
    let canonicalDid = try MLSAppGroupStorage.canonicalizeAccountDid(config.accountDid)
    let storageRootURL = URL(fileURLWithPath: config.storageRoot, isDirectory: true)
    var normalizedConfig = config
    normalizedConfig.accountDid = canonicalDid

    let deferredBox = DeferredCoordinatorBox()
    let bridge = CoordinatorObserverBridge { events in
      deferredBox.coordinator?.recordPlatformChanges(events)
    }

    let safeTransport = UniFFINonThrowingPlatformTransportProxy(inner: transport)
    let (openedClient, combinedRemoved): (CatbirdMlsClient, [String]) = try await withCheckedThrowingContinuation { continuation in
      Self.ffiDispatchQueue.async {
        continuation.resume(with: Result {
          let preWipe = try MLSAppGroupStorage.prepareStorageRoot(storageRootURL)
          let client = try MLSEngineErrorBridge.run {
            try CatbirdMlsClient.openForSession(
              config: normalizedConfig,
              approvingMemberDid: approvingMemberDid,
              keystore: keystore,
              transport: safeTransport,
              observer: bridge
            )
          }
          let mlsDir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
          try MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: mlsDir)
          let sdkWipe = client.preCutoverWipeReport()
          let merged = Array(Set(preWipe.removedFiles + sdkWipe.removedFiles)).sorted()
          return (client, merged)
        })
      }
    }

    let petrelTransport = transport as? PetrelPlatformTransport
    return await MainActor.run {
      let coordinator = MLSClientCoordinator(
        openedClient: openedClient,
        petrelTransport: petrelTransport,
        storageRootURL: storageRootURL,
        preCutoverWipeReport: PreCutoverWipeReport(removedFiles: combinedRemoved),
        observerBridge: bridge
      )
      deferredBox.setCoordinator(coordinator)
      return coordinator
    }
  }

  private init(
    openedClient: CatbirdMlsClient,
    petrelTransport: PetrelPlatformTransport?,
    storageRootURL: URL,
    preCutoverWipeReport: PreCutoverWipeReport,
    observerBridge: CoordinatorObserverBridge
  ) {
    self.accountDid = openedClient.accountDid()
    self.accountDidHash = openedClient.accountDidHash()
    self.storageRootURL = storageRootURL
    self.preCutoverWipeReport = preCutoverWipeReport
    self.client = openedClient
    self.petrelTransport = petrelTransport
    self.observerBridge = observerBridge
    self.memberCache = MLSConversationMemberCache(accountDID: openedClient.accountDid())

    let box = WeakCoordinatorBox(coordinator: self)
    self.darwinToken = DarwinNotificationToken(
      notificationName: MLSAppGroupStorage.nseDidCommitDarwinNotification
    ) {
      Task { @MainActor in
        box.coordinator?.handleDarwinNotification()
      }
    }
  }

  public convenience init(
    config: CatbirdMlsClientConfig,
    keystore: PlatformKeyStore,
    transport: PlatformTransport
  ) throws {
    let canonicalDid = try MLSAppGroupStorage.canonicalizeAccountDid(config.accountDid)
    let storageRootURL = URL(fileURLWithPath: config.storageRoot, isDirectory: true)
    let preWipe = try MLSAppGroupStorage.prepareStorageRoot(storageRootURL)

    var normalizedConfig = config
    normalizedConfig.accountDid = canonicalDid

    let deferredBox = DeferredCoordinatorBox()
    let bridge = CoordinatorObserverBridge { events in
      deferredBox.coordinator?.recordPlatformChanges(events)
    }

    let openedClient = try CatbirdMlsClient.open(
      config: normalizedConfig,
      keystore: keystore,
      transport: UniFFINonThrowingPlatformTransportProxy(inner: transport),
      observer: bridge
    )
    let mlsDir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    try MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: mlsDir)

    let sdkWipe = openedClient.preCutoverWipeReport()
    let combinedRemoved = Array(Set(preWipe.removedFiles + sdkWipe.removedFiles)).sorted()

    self.init(
      openedClient: openedClient,
      petrelTransport: transport as? PetrelPlatformTransport,
      storageRootURL: storageRootURL,
      preCutoverWipeReport: PreCutoverWipeReport(removedFiles: combinedRemoved),
      observerBridge: bridge
    )
    deferredBox.setCoordinator(self)
  }

  nonisolated public static func evaluateEligibility(
    accountDid: String = "did:plc:check",
    pdsEndpoint: String = "https://pds.catbird.blue",
    pdsSupportsSpaces: Bool,
    grantedScopes: [String]
  ) -> SpacesEligibilityStatus {
    evaluateSpacesEligibility(
      input: SpacesEligibilityInput(
        accountDid: accountDid,
        pdsEndpoint: pdsEndpoint,
        pdsSupportsSpaces: pdsSupportsSpaces,
        grantedOauthScopes: grantedScopes
      )
    )
  }

  // MARK: - Core Conversation & Message Operations

  public func checkSpacesEligibility(grantedScopes: [String]) async throws -> SpacesEligibilityStatus {
    let c = client
    let status = try await runOffMain {
      try c.checkSpacesEligibility(grantedOauthScopes: grantedScopes)
    }
    if status.eligible {
      scheduleBackgroundOutboxDrain()
    }
    return status
  }

  public func enrollDevice(grantedScopes: [String]) async throws -> EnrollmentReceipt {
    let c = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    let receipt = try await runOffMain {
      let receipt = try c.enrollDevice(grantedOauthScopes: grantedScopes)
      try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: dir)
      return receipt
    }
    scheduleBackgroundOutboxDrain()
    return receipt
  }

  public func createGroup(
    conversationId: String,
    sequencerDid: String,
    memberDids: [String] = [],
    title: String?,
    description: String?
  ) async throws -> ConversationRow {
    let c = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    let row = try await runOffMain {
      let row = try c.createGroup(
        conversationId: conversationId,
        sequencerDid: sequencerDid,
        memberDids: memberDids,
        title: title,
        description: description
      )
      try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: dir)
      return row
    }
    scheduleBackgroundOutboxDrain()
    return row
  }

  public func pendingGroupCreationStatus(
    conversationId: String
  ) async throws -> PendingGroupCreationStatus? {
    let c = client
    return try await runOffMain {
      try c.pendingGroupCreationStatus(conversationId: conversationId)
    }
  }

  @discardableResult
  public func cancelPendingGroupCreation(conversationId: String) async throws -> Bool {
    let c = client
    return try await runOffMain {
      try c.cancelPendingGroupCreation(conversationId: conversationId)
    }
  }

  public func retryPendingGroupCreation(conversationId: String) async throws -> ConversationRow? {
    let c = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    let row = try await runOffMain {
      let row = try c.retryPendingGroupCreation(conversationId: conversationId)
      if row != nil {
        try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: dir)
      }
      return row
    }
    if row != nil {
      scheduleBackgroundOutboxDrain()
    }
    return row
  }

  public func addGroupMembers(
    conversationId: String,
    memberDids: [String]
  ) async throws -> ConversationRow {
    let c = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    return try await runOffMain {
      let row = try c.addGroupMembers(
        conversationId: conversationId,
        memberDids: memberDids
      )
      try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: dir)
      return row
    }
  }

  public func listMembers(conversationId: String) async throws -> [String] {
    let c = client
    return try await runOffMain {
      try c.listMembers(conversationId: conversationId)
    }
  }

  /// Default concurrency cap for batched FFI reads so parallel SQLCipher reads do not
  /// starve sync or background outbox drains.
  nonisolated public static let defaultBatchReadConcurrency: Int = 6

  /// Executes `operation` for each unique key off `@MainActor` with at most `maxConcurrent`
  /// concurrent workers, checking `Task.isCancelled` before scheduling and inside every worker.
  nonisolated public static func runBoundedBatch<Key: Hashable & Sendable, Value: Sendable>(
    keys: [Key],
    maxConcurrent: Int = defaultBatchReadConcurrency,
    operation: @escaping @Sendable (Key) async -> Value?
  ) async -> [Key: Value] {
    guard !keys.isEmpty, !Task.isCancelled else { return [:] }

    var seen = Set<Key>()
    seen.reserveCapacity(keys.count)
    var uniqueKeys: [Key] = []
    uniqueKeys.reserveCapacity(keys.count)
    for key in keys where seen.insert(key).inserted {
      uniqueKeys.append(key)
    }

    let workerCap = max(1, maxConcurrent)
    var iterator = uniqueKeys.makeIterator()
    var results: [Key: Value] = [:]
    results.reserveCapacity(uniqueKeys.count)

    await withTaskGroup(of: (Key, Value?).self) { group in
      var inFlight = 0
      while inFlight < workerCap, !Task.isCancelled, let nextKey = iterator.next() {
        inFlight += 1
        group.addTask {
          guard !Task.isCancelled else { return (nextKey, nil) }
          let value = await operation(nextKey)
          return (nextKey, value)
        }
      }

      while let (key, value) = await group.next() {
        if let value {
          results[key] = value
        }
        if !Task.isCancelled, let nextKey = iterator.next() {
          group.addTask {
            guard !Task.isCancelled else { return (nextKey, nil) }
            let value = await operation(nextKey)
            return (nextKey, value)
          }
        }
      }
    }

    return results
  }

  /// Fetches `listMembers(conversationId:)` for each unique conversation ID concurrently off
  /// `@MainActor` on `ffiDispatchQueue`, capped at `maxConcurrentReads` workers.
  public func listMembersBatch(
    conversationIds: [String],
    maxConcurrentReads: Int = MLSClientCoordinator.defaultBatchReadConcurrency
  ) async -> [String: [String]] {
    guard !conversationIds.isEmpty, !Task.isCancelled else { return [:] }
    let mlsClient = client
    return await Self.runBoundedBatch(
      keys: conversationIds,
      maxConcurrent: maxConcurrentReads
    ) { conversationId in
      try? await Self.runOffMainCancellable {
        try mlsClient.listMembers(conversationId: conversationId)
      }
    }
  }

  /// Resolves member DIDs for `rows`, reusing `memberCache` entries whose
  /// `(groupID, epoch, generation)` matches and batch-fetching uncached rows concurrently.
  public func cachedOrFetchMembers(
    for rows: [ConversationRow],
    maxConcurrentReads: Int = MLSClientCoordinator.defaultBatchReadConcurrency
  ) async -> [String: [String]] {
    guard !rows.isEmpty, !Task.isCancelled else { return [:] }
    var resolved: [String: [String]] = [:]
    resolved.reserveCapacity(rows.count)
    var uncachedRows: [ConversationRow] = []

    for row in rows {
      let version = MLSConversationMemberCache.MemberVersion(row: row)
      if let cached = memberCache.members(for: row.conversationId, version: version) {
        resolved[row.conversationId] = cached
      } else {
        uncachedRows.append(row)
      }
    }

    guard !uncachedRows.isEmpty, !Task.isCancelled else {
      return resolved
    }

    let fetched = await listMembersBatch(
      conversationIds: uncachedRows.map(\.conversationId),
      maxConcurrentReads: maxConcurrentReads
    )
    guard !Task.isCancelled, !isHandleClosed else { return resolved }

    for row in uncachedRows {
      if let members = fetched[row.conversationId] {
        memberCache.setMembers(
          members,
          for: row.conversationId,
          version: MLSConversationMemberCache.MemberVersion(row: row)
        )
        resolved[row.conversationId] = members
      }
    }
    return resolved
  }

  @discardableResult
  public func replenishKeyPackages(count: UInt32 = 10) async throws -> UInt32 {
    let c = client
    return try await runOffMain {
      try c.replenishKeyPackages(count: count)
    }
  }

  /// This device's unused key-package count, read from the delivery service with a signed
  /// own-device inventory request. Unlike `availablePackageCount` in an unsigned device list,
  /// this reflects what the server holds for this device under its current signing key.
  public func availableKeyPackageCount() async throws -> UInt64 {
    let c = client
    return try await runOffMain {
      try c.availableKeyPackageCount()
    }
  }

  /// Checks this device's server-side unused key-package inventory and uploads a fresh batch
  /// whenever available packages drop below `lowWaterThreshold` (or when `force == true`).
  ///
  /// Concurrent non-forced callers coalesce onto one in-flight pass and respect `cooldown`
  /// (`60s` by default) so startup/resume bursts never spam `mls-ds`. Forced callers (Chat
  /// Checkup, low-inventory push notifications, or E2E `refresh-key-packages`) wait for any
  /// in-flight pass to settle, then bypass cooldown.
  @discardableResult
  public func ensureKeyPackagesReplenishedIfNeeded(
    lowWaterThreshold: UInt64 = MLSKeyPackageReplenishmentPolicy.defaultLowWaterThreshold,
    targetCount: UInt64 = MLSKeyPackageReplenishmentPolicy.defaultTargetCount,
    cooldown: Duration = MLSKeyPackageReplenishmentPolicy.defaultCheckCooldown,
    force: Bool = false,
    minimumUploadCountWhenForced: UInt32 = 0
  ) async throws -> MLSKeyPackageReplenishmentResult {
    try await keyPackageReplenisher.ensureReplenished(
      lowWaterThreshold: lowWaterThreshold,
      targetCount: targetCount,
      cooldown: cooldown,
      force: force,
      minimumUploadCountWhenForced: minimumUploadCountWhenForced,
      isPendingApproval: { [weak self] in
        guard let self else { throw CancellationError() }
        return try await self.isDevicePendingApproval()
      },
      fetchAvailableCount: { [weak self] in
        guard let self else { throw CancellationError() }
        return try await self.availableKeyPackageCount()
      },
      replenish: { [weak self] count in
        guard let self else { throw CancellationError() }
        return try await self.replenishKeyPackages(count: count)
      }
    )
  }

  /// One `sync` pass, then its post-sync work: file protection and the outbox drain. A
  /// `SyncIncomplete` still synced every conversation it does not name, so that work runs before
  /// the error is rethrown. Concurrent callers coalesce onto the in-flight pass (or a single
  /// serialized follow-up pass) to avoid multiplying WAN `getServiceAuth` roundtrips and SQLCipher
  /// lock contention.
  @discardableResult
  public func sync() async throws -> UInt32 {
    try await syncPassQueue.schedule {
      try await self.performSingleSyncPass()
    }.value
  }

  private func performSingleSyncPass() async throws -> UInt32 {
    let c = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    let synced: UInt32
    do {
      synced = try await runOffMain {
        let count = try c.sync()
        // Incremental I8 pass: one readdir and an lstat per entry unless SQLite created or
        // replaced a file, so it runs on every pass rather than only when rows changed.
        try? MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: dir)
        return count
      }
    } catch CatbirdMLS.MlsError.SyncIncomplete(let message) {
      try? await runOffMain { try MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: dir) }
      scheduleBackgroundOutboxDrain()
      throw CatbirdMLS.MlsError.SyncIncomplete(message: message)
    }
    if synced > 0 {
      scheduleBackgroundOutboxDrain()
    }
    return synced
  }

  /// Reconciles a single conversation using 1-RTT `getEntries?includeState=true` without opening
  /// a new `getConversations` inventory session on `mls-ds`. Concurrent callers for the same
  /// conversation coalesce via a per-conversation `MLSSyncPassQueue`.
  @discardableResult
  public func syncConversation(conversationId: String) async throws -> UInt32 {
    let queue: MLSSyncPassQueue
    if let existing = conversationSyncQueues[conversationId] {
      queue = existing
    } else {
      let created = MLSSyncPassQueue()
      conversationSyncQueues[conversationId] = created
      queue = created
    }
    return try await queue.schedule {
      try await self.performSingleConversationSyncPass(conversationId: conversationId)
    }.value
  }

  private func performSingleConversationSyncPass(conversationId: String) async throws -> UInt32 {
    let mlsClient = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    let synced: UInt32
    do {
      synced = try await runOffMain {
        let count = try mlsClient.syncConversation(conversationId: conversationId)
        try? MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: dir)
        return count
      }
    } catch CatbirdMLS.MlsError.SyncIncomplete(let message) {
      try? await runOffMain { try MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: dir) }
      scheduleBackgroundOutboxDrain()
      throw CatbirdMLS.MlsError.SyncIncomplete(message: message)
    }
    if synced > 0 {
      scheduleBackgroundOutboxDrain()
    }
    return synced
  }

  /// Mints a signed one-use `blue.catbird.chat.subscribeEvents` ticket JSON string by reusing the
  /// client's live inventory session (`{"wsUrl","endpoint","ticket","cursor","expiresAt"}`).
  public func prepareSubscriptionTicket() async throws -> String {
    let c = client
    return try await runOffMain {
      try c.prepareSubscriptionTicket()
    }
  }

  /// Decodes and applies one `blue.catbird.chat.subscribeEvents` DAG-CBOR or JSON frame off-main.
  @discardableResult
  public func applyRealtimeEventFrame(frameBytes: Data) async throws -> UInt32 {
    let mlsClient = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    let applied: UInt32
    do {
      applied = try await runOffMain {
        let count = try mlsClient.applyRealtimeEventFrame(frameBytes: frameBytes)
        if count > 0 {
          try? MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: dir)
        }
        return count
      }
    } catch CatbirdMLS.MlsError.SyncIncomplete(let message) {
      try? await runOffMain { try MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: dir) }
      scheduleBackgroundOutboxDrain()
      throw CatbirdMLS.MlsError.SyncIncomplete(message: message)
    }
    if applied > 0 {
      scheduleBackgroundOutboxDrain()
    }
    return applied
  }

  /// Starts the live `subscribeEvents` WebSocket stream for this account (idempotent).
  /// Stopped automatically on `prepareForBackground`, `close`, `signOutAndWipe`, and `deleteAccountData`.
  public func startRealtimeStream() {
    guard !isHandleClosed else { return }
    if realtimeStream == nil {
      let c = client
      #if DEBUG
      let allowLoopback = true
      #else
      let allowLoopback = false
      #endif
      realtimeStream = MLSRealtimeStreamController(
        allowLoopbackPlaintext: allowLoopback,
        addressPolicyExemptHosts: petrelTransport?.firstPartyHosts ?? [],
        prepareTicket: {
          try await withCheckedThrowingContinuation { continuation in
            Self.ffiDispatchQueue.async {
              continuation.resume(with: Result { try MLSEngineErrorBridge.run { try c.prepareSubscriptionTicket() } })
            }
          }
        },
        applyFrame: { [weak self] frameBytes in
          guard let self else { throw CancellationError() }
          return try await self.applyRealtimeEventFrame(frameBytes: frameBytes)
        },
        isHandleClosed: { [weak self] in
          self?.isHandleClosed ?? true
        },
        onAppliedEvents: { [weak self] applied in
          if applied > 0 {
            self?.scheduleBackgroundOutboxDrain()
          }
        },
        onConnectionStateChanged: { [weak self] connected in
          self?.isRealtimeStreamConnected = connected
        },
        onFrameFailure: { [weak self] in self?.realtimeRepair.schedule(after: $0) }
      )
    }
    realtimeStream?.start()
  }

  /// Stops the live `subscribeEvents` WebSocket stream if running.
  public func stopRealtimeStream() {
    realtimeStream?.stop()
    realtimeRepair.cancel()
    isRealtimeStreamConnected = false
  }

  public func listConversations(
    beforeUpdatedMs: Int64? = nil,
    limit: UInt32 = 50
  ) async throws -> [ConversationRow] {
    let c = client
    return try await runOffMain {
      try c.listConversations(beforeUpdatedMs: beforeUpdatedMs, limit: limit)
    }
  }

  public func listMessages(
    conversationId: String,
    beforeSeq: Int64? = nil,
    limit: UInt32 = 100
  ) async throws -> [MessageRow] {
    let c = client
    return try await runOffMain {
      try c.listMessages(conversationId: conversationId, beforeSeq: beforeSeq, limit: limit)
    }
  }

  /// Fetches `listMessages(conversationId:beforeSeq:limit:)` for each unique conversation ID
  /// concurrently off `@MainActor` on `ffiDispatchQueue`, capped at `maxConcurrentReads` workers.
  public func listMessagesBatch(
    conversationIds: [String],
    beforeSeq: Int64? = nil,
    limit: UInt32 = 100,
    maxConcurrentReads: Int = MLSClientCoordinator.defaultBatchReadConcurrency
  ) async -> [String: [MessageRow]] {
    guard !conversationIds.isEmpty, !Task.isCancelled else { return [:] }
    let mlsClient = client
    return await Self.runBoundedBatch(
      keys: conversationIds,
      maxConcurrent: maxConcurrentReads
    ) { conversationId in
      try? await Self.runOffMainCancellable {
        try mlsClient.listMessages(conversationId: conversationId, beforeSeq: beforeSeq, limit: limit)
      }
    }
  }

  public func listRequests(consentFilter: String? = nil) async throws -> [RequestRow] {
    let c = client
    return try await runOffMain {
      try c.listRequests(consentFilter: consentFilter)
    }
  }

  /// Pre-warms a single-use (`<40s`, atomic `pop()`, zero reuse) `com.atproto.server.getServiceAuth`
  /// token for `blue.catbird.chat.sendMessage` in the background (`WP-4`).
  ///
  /// Fire-and-forget safe from `@MainActor` UI entry points (thread appear, composer focus).
  /// Under `D1`, all live sends route through the home DS (`homeDsDid`), so `conversationId` is
  /// accepted for call-site clarity without requiring an SQLite hop.
  nonisolated public func warmSendServiceAuthIfNeeded(conversationId: String? = nil) {
    _ = conversationId
    guard !client.isHandleClosed() else { return }
    petrelTransport?.warmSendServiceAuthIfNeeded()
  }

  /// Awaits completion of a single-use (`<40s`) `sendMessage` service-auth pre-warm when needed.
  @discardableResult
  nonisolated public func warmSendServiceAuthNow(conversationId: String? = nil) async -> Bool {
    _ = conversationId
    guard !client.isHandleClosed(), let petrelTransport else { return false }
    return await petrelTransport.warmSendServiceAuthNow()
  }

  public func sendMessage(
    conversationId: String,
    messageId: String = UUID().uuidString.lowercased(),
    text: String
  ) async throws -> MessageRow {
    let c = client
    let row = try await runOffMain {
      try c.sendMessage(conversationId: conversationId, messageId: messageId, text: text)
    }
    scheduleBackgroundOutboxDrain()
    return row
  }

  @discardableResult
  public func unsendMessage(conversationId: String, messageId: String) async throws -> UInt32 {
    let c = client
    return try await runOffMain {
      try c.unsendMessage(conversationId: conversationId, messageId: messageId)
    }
  }

  /// Erases one message (anyone's) from this account only. The native client deletes the
  /// local copy first and keeps a durable marker so no later sync or restore brings it back;
  /// with history backup on, it also files a tombstone in this account's own mailbox Space so
  /// the account's other devices erase it too. Other members keep their copies. Idempotent.
  public func deleteMessageForMe(conversationId: String, messageId: String) async throws {
    let c = client
    try await runOffMain {
      try c.deleteMessageForMe(conversationId: conversationId, messageId: messageId)
    }
  }

  public func acceptDirectRequest(requestId: String) async throws {
    let c = client
    try await runOffMain {
      try c.acceptDirectRequest(requestId: requestId)
    }
    scheduleBackgroundOutboxDrain()
  }

  public func declineDirectRequest(requestId: String) async throws {
    let c = client
    try await runOffMain {
      try c.declineDirectRequest(requestId: requestId)
    }
  }

  /// Marks the conversation read through `readThroughSeq` in local storage and returns the
  /// number of peer messages still unread above that point.
  @discardableResult
  public func markConversationRead(conversationId: String, readThroughSeq: Int64) async throws -> Int64 {
    let c = client
    return try await runOffMain {
      try c.markConversationRead(conversationId: conversationId, readThroughSeq: readThroughSeq)
    }
  }

  public func acknowledgeEntriesUpTo(conversationId: String, upToSeq: Int64) async throws {
    let c = client
    try await runOffMain {
      try c.acknowledgeEntriesUpTo(conversationId: conversationId, upToSeq: upToSeq)
    }
  }

  public func buildSignedPushGatewayRegistration(
    gatewayUrl: String,
    appId: String,
    pushKey: String,
    enabled: Bool
  ) async throws -> SignedPushGatewayRegistration {
    let c = client
    return try await runOffMain {
      try c.buildSignedPushGatewayRegistration(
        gatewayUrl: gatewayUrl,
        appId: appId,
        pushKey: pushKey,
        enabled: enabled
      )
    }
  }

  public func getGroupMetadata(conversationId: String) async throws -> GroupMetadataRow? {
    let c = client
    return try await runOffMain {
      try c.getGroupMetadata(conversationId: conversationId)
    }
  }

  public func historyBackupEnabled(conversationId: String) async throws -> Bool {
    let c = client
    return try await runOffMain { try c.historyBackupEnabled(conversationId: conversationId) }
  }

  public func setHistoryBackupEnabled(conversationId: String, enabled: Bool) async throws {
    let c = client
    try await runOffMain {
      _ = try c.setHistoryBackupEnabled(conversationId: conversationId, enabled: enabled)
    }
  }

  public func updateGroupMetadata(
    conversationId: String,
    title: String,
    description: String,
    spaceAvatar: SpaceAvatarPointer? = nil
  ) async throws -> GroupMetadataRow {
    let c = client
    return try await runOffMain {
      try c.updateGroupMetadata(
        conversationId: conversationId,
        title: title,
        description: description,
        spaceAvatar: spaceAvatar
      )
    }
  }

  public func removeGroupMember(
    actorRole: MemberRole,
    conversationId: String,
    targetDid: String
  ) async throws {
    let c = client
    try await runOffMain {
      try c.removeGroupMember(
        actorRole: actorRole,
        conversationId: conversationId,
        targetDid: targetDid
      )
    }
  }

  // MARK: - Labyrinth 1.1 Backup, Recovery, & PQ Pairing (D4, I16)

  public func labyrinthStatus() async throws -> LabyrinthBackupStatus {
    let c = client
    return try await runOffMain {
      try c.labyrinthStatus()
    }
  }

  /// Returns a non-nil reason (containing `"LabyrinthMissingAtprotoKem"`) when this account's DID
  /// document lacks `#atproto_kem` so Spaces encrypted backups are unavailable on the account's PDS,
  /// or `nil` when backups are supported or cannot be proven unsupported.
  public func labyrinthBackupUnavailableReason() async throws -> String? {
    let c = client
    let reason = try await runOffMain {
      try c.labyrinthBackupUnavailableReason()
    }
    if let reason, Self.isMissingAtprotoKemMessage(reason) {
      outboxDrainCoalescer.suppressMissingAtprotoKem(forSeconds: Self.missingAtprotoKemCooldownSeconds)
    } else {
      outboxDrainCoalescer.clearMissingAtprotoKemSuppression()
    }
    return reason
  }

  public func labyrinthRecoveryPresence() async throws -> LabyrinthRecoveryPresence {
    let c = client
    return try await runOffMain {
      try c.labyrinthRecoveryPresence()
    }
  }

  public func prepareLabyrinthArchive() async throws -> LabyrinthBackupStatus? {
    let c = client
    let account = accountDid
    let coalescer = outboxDrainCoalescer
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    coalescer.clearMissingAtprotoKemSuppression()
    return try await runOffMain {
      let failures = MLSBackupFlushFailureLog.shared
      do {
        let status = try c.prepareLabyrinthArchive()
        if status != nil {
          try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: dir)
          failures.write(failures.succeeded(account: account))
        }
        return status
      } catch {
        if Self.isMissingAtprotoKemError(error) {
          coalescer.suppressMissingAtprotoKem(forSeconds: Self.missingAtprotoKemCooldownSeconds)
        }
        failures.write(failures.failed(error, account: account))
        throw error
      }
    }
  }

  /// Destructively clears the account's old Labyrinth backup chain and mailbox Space ("Start fresh")
  /// and establishes a brand-new unchained genesis backup at the server's monotonic `restartEpochNumber`.
  public func startFreshLabyrinthBackup() async throws -> LabyrinthBackupStatus {
    let c = client
    let account = accountDid
    let coalescer = outboxDrainCoalescer
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    coalescer.clearMissingAtprotoKemSuppression()
    return try await runOffMain {
      let failures = MLSBackupFlushFailureLog.shared
      do {
        let status = try c.startFreshLabyrinthBackup()
        try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: dir)
        failures.write(failures.succeeded(account: account))
        return status
      } catch {
        if Self.isMissingAtprotoKemError(error) {
          coalescer.suppressMissingAtprotoKem(forSeconds: Self.missingAtprotoKemCooldownSeconds)
        }
        failures.write(failures.failed(error, account: account))
        throw error
      }
    }
  }

  public func listArchivedThreads() async throws -> ArchivedThreadList {
    let c = client
    return try await runOffMain {
      try c.listArchivedThreads()
    }
  }

  public func restoreAllArchivedHistory() async throws -> RestoreAllHistoryReport {
    let activeConversationIds = try await listConversations(limit: 200).map(\.conversationId)
    let archivedThreads = try await listArchivedThreads()
    let mlsClient = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    return try await Self.aggregateArchivedHistoryRestore(
      activeConversationIds: activeConversationIds,
      archivedThreads: archivedThreads,
      onCompletedWithRestoredMessages: {
        try? await Self.runOffMain {
          try MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: dir)
        }
      },
      restoreConversation: { cid in
        try await Self.runOffMainCancellable {
          try mlsClient.restoreConversationFromOwnerMailbox(conversationId: cid)
        }
      }
    )
  }

  nonisolated internal static func aggregateArchivedHistoryRestore(
    activeConversationIds: [String],
    archivedThreads: ArchivedThreadList,
    onCompletedWithRestoredMessages: (() async -> Void)? = nil,
    restoreConversation: (String) async throws -> UInt32
  ) async throws -> RestoreAllHistoryReport {
    var seen: Set<String> = []
    var orderedIds: [String] = []
    orderedIds.reserveCapacity(activeConversationIds.count + archivedThreads.threads.count)
    for cid in activeConversationIds where seen.insert(cid).inserted {
      orderedIds.append(cid)
    }
    for thread in archivedThreads.threads where seen.insert(thread.conversationId).inserted {
      orderedIds.append(thread.conversationId)
    }

    var restoredConversations = 0
    var restoredMessages = 0
    var failedConversations: [String: String] = [:]
    var cancelled = false
    for cid in orderedIds {
      if Task.isCancelled {
        cancelled = true
        break
      }
      do {
        let count = try await restoreConversation(cid)
        if count > 0 {
          restoredConversations += 1
          restoredMessages += Int(count)
        }
      } catch is CancellationError {
        cancelled = true
        break
      } catch {
        failedConversations[cid] = String(describing: error)
      }
    }

    if restoredMessages > 0 {
      await onCompletedWithRestoredMessages?()
    }

    try Task.checkCancellation()
    if cancelled {
      throw CancellationError()
    }

    return RestoreAllHistoryReport(
      restoredConversations: restoredConversations,
      restoredMessages: restoredMessages,
      failedConversations: failedConversations,
      incompleteSequencerDids: archivedThreads.incompleteSequencerDids
    )
  }

  public func acknowledgeRecoveryAttention() async throws -> LabyrinthBackupStatus {
    let c = client
    return try await runOffMain {
      try c.acknowledgeRecoveryAttention()
    }
  }

  public func acknowledgeRecoveryGeneration(expectedGeneration: UInt64) async throws -> LabyrinthBackupStatus {
    let c = client
    return try await runOffMain {
      try c.acknowledgeRecoveryGeneration(expectedGeneration: expectedGeneration)
    }
  }

  public func setupRecoveryCodeWithReceipt() async throws -> GeneratedRecoveryCode {
    let c = client
    let receipt = try await runOffMain { try c.setupRecoveryCodeWithReceipt() }
    scheduleBackgroundOutboxDrain()
    return receipt
  }

  public func setupRecoveryCode() async throws -> String {
    let c = client
    let code = try await runOffMain {
      try c.setupRecoveryCode()
    }
    scheduleBackgroundOutboxDrain()
    return code
  }

  public func restoreWithRecoveryCode(_ code: String) async throws -> LabyrinthBackupStatus {
    let c = client
    let status = try await runOffMain {
      try c.restoreWithRecoveryCode(recoveryCodeInput: code)
    }
    scheduleBackgroundOutboxDrain()
    return status
  }

  public func registerPasskeyPrf(credentialId: Data, prfOutput32: Data) async throws -> LabyrinthBackupStatus {
    try await registerPasskeyPrf(credentialId: credentialId, prfOutput32: prfOutput32, rpId: nil)
  }

  public func registerPasskeyPrf(
    credentialId: Data,
    prfOutput32: Data,
    rpId: String?
  ) async throws -> LabyrinthBackupStatus {
    let c = client
    let status = try await runOffMain {
      try c.registerPasskeyPrfWithRpId(
        credentialId: credentialId,
        prfOutput32: prfOutput32,
        rpId: rpId
      )
    }
    scheduleBackgroundOutboxDrain()
    return status
  }

  public func listPasskeyBundles(forRpId rpId: String) async throws -> [PasskeyBundleView] {
    let c = client
    return try await runOffMain {
      try c.listPasskeyBundlesForRpId(rpId: rpId)
    }
  }

  public func initiateOtcPairing() async throws -> OtcPairingOffer {
    let c = client
    return try await runOffMain {
      try c.initiateOtcPairing()
    }
  }

  public func completeOtcPairing(sixDigitCode: String) async throws -> OtcPairingCompletion {
    let c = client
    let completion = try await runOffMain {
      try c.completeOtcPairing(sixDigitCode: sixDigitCode)
    }
    scheduleBackgroundOutboxDrain()
    return completion
  }

  public func listRecoveryMethods() async throws -> [LabyrinthRecoveryMethodInfo] {
    let c = client
    return try await runOffMain {
      try c.listRecoveryMethods()
    }
  }

  public func removeRecoveryMethod(
    vdeviceId: Data
  ) async throws -> LabyrinthRevocationOutcome {
    let c = client
    let outcome = try await runOffMain {
      try c.removeRecoveryMethod(vdeviceId: vdeviceId)
    }
    scheduleBackgroundOutboxDrain()
    return outcome
  }

  public func revokeLabyrinthDevice(
    targetDeviceId: String
  ) async throws -> LabyrinthRevocationOutcome {
    let c = client
    return try await runOffMain {
      try c.revokeLabyrinthDevice(targetDeviceId: targetDeviceId)
    }
  }

  public func importConversationHistory(
    conversationId: String,
    messages: [MessageRow]
  ) async throws -> UInt32 {
    let c = client
    return try await runOffMain {
      try c.importConversationHistory(conversationId: conversationId, messages: messages)
    }
  }

  public func listPendingLabyrinthQueue(
    conversationId: String? = nil,
    limit: UInt32 = 100
  ) async throws -> [QueuedLabyrinthArchivePayload] {
    let c = client
    return try await runOffMain {
      try c.listPendingLabyrinthQueue(conversationId: conversationId, limit: limit)
    }
  }

  @discardableResult
  public func flushLabyrinthQueueReport() async throws -> LabyrinthFlushReport {
    let c = client
    let coalescer = outboxDrainCoalescer
    let account = accountDid
    coalescer.cancelPendingScheduledDrain()
    coalescer.clearMissingAtprotoKemSuppression()
    return try await runOffMain {
      let failures = MLSBackupFlushFailureLog.shared
      do {
        let report = try c.flushLabyrinthQueueReport()
        failures.write(failures.recordFlushReport(report, account: account))
        return report
      } catch {
        if Self.isMissingAtprotoKemError(error) {
          coalescer.suppressMissingAtprotoKem(forSeconds: Self.missingAtprotoKemCooldownSeconds)
        }
        failures.write(failures.failed(error, account: account))
        throw error
      }
    }
  }

  @discardableResult
  public func flushLabyrinthQueue() async throws -> UInt32 {
    try await flushLabyrinthQueueReport().flushedCount
  }

  @discardableResult
  public func rescueConversationOnKick(conversationId: String) async throws -> UInt32 {
    let c = client
    return try await runOffMain {
      try c.rescueConversationOnKick(conversationId: conversationId)
    }
  }

  @discardableResult
  public func restoreConversationFromOwnerMailbox(conversationId: String) async throws -> UInt32 {
    let c = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    return try await runOffMain {
      let restored = try c.restoreConversationFromOwnerMailbox(conversationId: conversationId)
      if restored > 0 {
        try? MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: dir)
      }
      return restored
    }
  }

  // MARK: - Wave 2 Group Leave, Space Attachments, Multi-Device, OTC, ReadState & Circles

  @discardableResult
  public func leaveConversation(conversationId: String) async throws -> LeaveConversationOutcome {
    let c = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    let outcome = try await runOffMain {
      let result = try c.leaveConversation(conversationId: conversationId)
      try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: dir)
      return result
    }
    scheduleBackgroundOutboxDrain()
    return outcome
  }

  @discardableResult
  public func fulfillPendingGroupLeaves() async throws -> UInt32 {
    let c = client
    return try await runOffMain {
      try c.fulfillPendingGroupLeaves()
    }
  }

  public func closeConversation(conversationId: String) async throws {
    let c = client
    try await runOffMain {
      try c.closeConversation(conversationId: conversationId)
    }
  }

  public func uploadConversationAttachment(
    conversationId: String,
    plaintext: Data,
    mimeType: String
  ) async throws -> UploadedConversationAttachment {
    let c = client
    let uploaded = try await runOffMain {
      try c.uploadConversationAttachment(
        conversationId: conversationId,
        plaintext: plaintext,
        mimeType: mimeType
      )
    }
    scheduleBackgroundOutboxDrain()
    return uploaded
  }

  public func restoreWithPasskeyPrf(
    credentialId: Data,
    prfOutput32: Data
  ) async throws -> LabyrinthBackupStatus {
    let c = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    let status = try await runOffMain {
      let restored = try c.restoreWithPasskeyPrf(credentialId: credentialId, prfOutput32: prfOutput32)
      try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: dir)
      return restored
    }
    scheduleBackgroundOutboxDrain()
    return status
  }

  public func retireCurrentDevice() async throws {
    let c = client
    try await runOffMain {
      try c.retireCurrentDevice()
    }
  }

  public func isDevicePendingApproval() async throws -> Bool {
    let c = client
    return try await runOffMain {
      try c.isDevicePendingApproval()
    }
  }

  public func approveDevice(targetDeviceId: String) async throws {
    let c = client
    try await runOffMain {
      try c.approveDevice(targetDeviceId: targetDeviceId)
    }
    scheduleBackgroundOutboxDrain()
  }

  public func approveDeviceWithKey(
    targetDeviceId: String,
    targetSignaturePublicKey: Data,
    targetAuthGeneration: Int64
  ) async throws {
    let c = client
    try await runOffMain {
      try c.approveDeviceWithKey(
        targetDeviceId: targetDeviceId,
        targetSignaturePublicKey: targetSignaturePublicKey,
        targetAuthGeneration: targetAuthGeneration
      )
    }
    scheduleBackgroundOutboxDrain()
  }

  public func signSiblingLeafApproval(
    targetDeviceId: String,
    targetSignaturePublicKey: Data,
    targetAuthGeneration: Int64
  ) async throws -> String {
    let c = client
    return try await runOffMain {
      try c.signSiblingLeafApproval(
        targetDeviceId: targetDeviceId,
        targetSignaturePublicKey: targetSignaturePublicKey,
        targetAuthGeneration: targetAuthGeneration
      )
    }
  }

  public func issuedSiblingLeafApproval(targetDeviceId: String) async throws -> String? {
    let c = client
    return try await runOffMain {
      try c.issuedSiblingLeafApproval(targetDeviceId: targetDeviceId)
    }
  }

  public func storeOwnAdmissionProof(proofJson: String) async throws {
    let c = client
    try await runOffMain {
      try c.storeOwnAdmissionProof(proofJson: proofJson)
    }
  }

  public func setWitnessEndpoint(_ endpoint: String?) async throws {
    let c = client
    try await runOffMain {
      try c.setWitnessEndpoint(endpoint: endpoint)
    }
  }

  nonisolated public static func parseQrRendezvousPayload(
    _ qrJson: String
  ) throws -> QrRendezvousQrPayload {
    try MLSEngineErrorBridge.run { try CatbirdMLS.parseQrRendezvousPayload(qrJson: qrJson) }
  }

  public func listDevices() async throws -> [RegisteredDeviceInfo] {
    if let existing = inFlightListDevicesTask {
      return try await existing.value
    }
    let c = client
    let task = Task<[RegisteredDeviceInfo], Error> {
      try await self.runOffMain {
        try c.listDevices()
      }
    }
    inFlightListDevicesTask = task
    defer {
      if inFlightListDevicesTask == task {
        inFlightListDevicesTask = nil
      }
    }
    return try await task.value
  }

  @discardableResult
  public func revokeDevice(targetDeviceId: String) async throws -> DeviceRevocationReport {
    let c = client
    let report = try await runOffMain {
      try c.revokeDevice(targetDeviceId: targetDeviceId)
    }
    scheduleBackgroundOutboxDrain()
    return report
  }

  public func deleteAccountData() async throws {
    stopRealtimeStream()
    darwinWakeupCoalescer.setSuspended(true)
    outboxDrainCoalescer.setSuspended(true)
    petrelTransport?.invalidatePrewarmedServiceAuth()
    darwinToken?.unregister(notificationName: MLSAppGroupStorage.nseDidCommitDarwinNotification)
    darwinToken = nil
    await purgeLocalSearchIndex()
    let c = client
    do {
      try await runOffMain {
        try c.deleteAccountData()
      }
    } catch {
      await purgeLocalSearchIndex()
      throw error
    }
    isClosedForSession = true
    await purgeLocalSearchIndex()
  }

  /// Requires completion on every participating delivery service before deleting a hosted account.
  /// The native journal and signing keys stay available if the provider requires another email code.
  public func deleteAccountDataForHostedAccount() async throws {
    let c = client
    try await runOffMain {
      try c.deleteAccountDataForHostedAccount()
    }
  }

  /// Obtains a short-lived, single-use erasure capability from the Labyrinth delivery service
  /// while the account's OAuth session is still live, before `com.atproto.server.deleteAccount`.
  /// Does not destroy any remote encrypted chat backups.
  public func mintHostedAccountErasureCapability() async throws -> LabyrinthErasureCapability {
    if isHandleClosed {
      try await resumeFromBackground()
    }
    guard try await !isDevicePendingApproval() else {
      throw CatbirdMLS.MlsError.InvalidState(message: "Device must be enrolled and approved before minting erasure capability")
    }
    guard let petrelTransport else {
      throw CatbirdMLS.MlsError.InvalidState(message: "Labyrinth transport unavailable for erasure capability")
    }
    return try await petrelTransport.mintLabyrinthErasureCapability(forAccountDid: accountDid)
  }

  /// Redeems a pre-authorized erasure capability after `com.atproto.server.deleteAccount`
  /// succeeds on the hosting PDS, requiring confirmation from every participating delivery service.
  public func redeemHostedAccountErasureCapability(_ capability: LabyrinthErasureCapability) async throws {
    if let petrelTransport {
      try await petrelTransport.redeemLabyrinthErasureCapability(capability)
    } else {
      try await PetrelPlatformTransport.redeemLabyrinthErasureCapabilityStandalone(capability)
    }
  }

  /// Best-effort revocation of an unused erasure capability when hosted account deletion fails
  /// or is aborted prior to PDS deletion.
  public func revokeHostedAccountErasureCapability(_ capability: LabyrinthErasureCapability) async {
    await petrelTransport?.revokeLabyrinthErasureCapability(capability)
  }

  public func startOtcPairing(sixDigitCode: String) async throws -> OtcInitiatedSession {
    let c = client
    return try await runOffMain {
      try c.startOtcPairing(sixDigitCode: sixDigitCode)
    }
  }

  public func respondOtcPairing(sessionIdHex: String, sixDigitCode: String?) async throws {
    let c = client
    try await runOffMain {
      try c.respondOtcPairing(sessionIdHex: sessionIdHex, sixDigitCode: sixDigitCode)
    }
    scheduleBackgroundOutboxDrain()
  }

  public func listPendingOtcSessions() async throws -> [PendingOtcSessionInfo] {
    let c = client
    return try await runOffMain {
      try c.listPendingOtcSessions()
    }
  }

  public func startOtcPairingWithGeneratedCode() async throws -> OtcInitiatedPairing {
    let c = client
    return try await runOffMain {
      try c.startOtcPairingWithGeneratedCode()
    }
  }

  public func pollOtcPairing(sixDigitCode: String) async throws -> OtcPairingPollOutcome {
    let c = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    let outcome = try await runOffMain {
      let result = try c.pollOtcPairing(sixDigitCode: sixDigitCode)
      if case .completed = result {
        try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: dir)
      }
      return result
    }
    if case .completed = outcome {
      scheduleBackgroundOutboxDrain()
    }
    return outcome
  }

  public func cancelOtcPairing() async throws {
    let c = client
    try await runOffMain {
      try c.cancelOtcPairing()
    }
  }

  @discardableResult
  public func verifyAndReindexHistory(conversationId: String) async throws -> UInt32 {
    let c = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    return try await runOffMain {
      let count = try c.verifyAndReindexHistory(conversationId: conversationId)
      if count > 0 {
        try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: dir)
      }
      return count
    }
  }

  public func proposePeerRepin(peerDid: String) async throws -> PeerRepinProposalInfo {
    let c = client
    return try await runOffMain {
      try c.proposePeerRepin(peerDid: peerDid)
    }
  }

  public func repinPeer(peerDid: String, confirmedHead: Data) async throws {
    let c = client
    try await runOffMain {
      try c.repinPeer(peerDid: peerDid, confirmedHead: confirmedHead)
    }
  }

  public func getReadState(conversationId: String) async throws -> MailboxReadStateRecord? {
    let c = client
    return try await runOffMain {
      try c.getReadState(conversationId: conversationId)
    }
  }

  @discardableResult
  public func advanceReadState(
    conversationId: String,
    candidateSeq: UInt64
  ) async throws -> MailboxReadStateRecord {
    let c = client
    return try await runOffMain {
      try c.advanceReadState(conversationId: conversationId, candidateSeq: candidateSeq)
    }
  }

  public func listReadStates() async throws -> [MailboxReadStateRecord] {
    let c = client
    return try await runOffMain {
      try c.listReadStates()
    }
  }

  // MARK: - Group Invite Links & Join Requests (`Spec §5.1–§5.6`, `D1`, `O8`)

  nonisolated public static func parseInviteLinkUrl(
    _ rawUrlOrFragment: String
  ) throws -> ParsedInviteLinkDto {
    try MLSEngineErrorBridge.run {
      try CatbirdMLS.parseInviteLinkUrl(rawUrlOrFragment: rawUrlOrFragment)
    }
  }

  public func createInviteLink(
    _ input: CreateInviteLinkInput
  ) async throws -> InviteLinkInfo {
    let c = client
    return try await runOffMain {
      try c.createInviteLink(input: input)
    }
  }

  public func revokeInviteLink(
    conversationId: String,
    inviteLinkId: String
  ) async throws {
    let c = client
    try await runOffMain {
      try c.revokeInviteLink(conversationId: conversationId, inviteLinkId: inviteLinkId)
    }
  }

  public func previewInviteLink(
    _ rawUrlOrFragment: String
  ) async throws -> InviteLinkPreviewInfo {
    let c = client
    return try await runOffMain {
      try c.previewInviteLink(rawUrlOrFragment: rawUrlOrFragment)
    }
  }

  public func listInviteLinks(
    conversationId: String,
    includeRevoked: Bool = false
  ) async throws -> [InviteLinkInfo] {
    let c = client
    return try await runOffMain {
      try c.listInviteLinks(conversationId: conversationId, includeRevoked: includeRevoked)
    }
  }

  public func redeemInviteLink(
    _ rawUrlOrFragment: String
  ) async throws -> RedeemInviteLinkResult {
    let c = client
    return try await runOffMain {
      try c.redeemInviteLink(rawUrlOrFragment: rawUrlOrFragment)
    }
  }

  public func resolveJoinRequest(
    conversationId: String,
    joinRequestId: String,
    approve: Bool
  ) async throws -> ResolveJoinRequestResult {
    let c = client
    return try await runOffMain {
      try c.resolveJoinRequest(
        conversationId: conversationId,
        joinRequestId: joinRequestId,
        approve: approve
      )
    }
  }

  public func withdrawJoinRequest(
    conversationId: String,
    sequencerDid: String,
    joinRequestId: String
  ) async throws -> OwnJoinRequestInfo {
    let c = client
    return try await runOffMain {
      try c.withdrawJoinRequest(
        conversationId: conversationId,
        sequencerDid: sequencerDid,
        joinRequestId: joinRequestId
      )
    }
  }

  public func listJoinRequests(
    conversationId: String
  ) async throws -> [JoinRequestInfo] {
    let c = client
    return try await runOffMain {
      try c.listJoinRequests(conversationId: conversationId)
    }
  }

  public func listOwnJoinRequests(
    includeResolved: Bool = false
  ) async throws -> [OwnJoinRequestInfo] {
    let c = client
    return try await runOffMain {
      try c.listOwnJoinRequests(includeResolved: includeResolved)
    }
  }

  // MARK: - Voice DSP & Cross-Platform Opus Codec (`FC-09`)

  nonisolated public static func prepareVoiceMessage(
    pcmPath: String,
    sampleRate: UInt32
  ) async throws -> VoicePrepareResult {
    try await withCheckedThrowingContinuation { continuation in
      ffiDispatchQueue.async {
        continuation.resume(with: Result {
          try MLSEngineErrorBridge.run {
            try ffiPrepareVoiceMessage(pcmPath: pcmPath, sampleRate: sampleRate)
          }
        })
      }
    }
  }

  nonisolated public static func decodeOpusToPcm(opusData: Data) async throws -> Data {
    try await withCheckedThrowingContinuation { continuation in
      ffiDispatchQueue.async {
        continuation.resume(with: Result {
          try MLSEngineErrorBridge.run { try ffiDecodeOpusToPcm(opusData: opusData) }
        })
      }
    }
  }

  /// Decodes Opus-in-OGG (`audio/ogg; codecs=opus`) into an in-memory 48 kHz, 16-bit LE mono
  /// RIFF/WAVE container ready for `AVAudioPlayer(data:)` (`FC-09`).
  nonisolated public static func decodeOpusToWav(opusData: Data) async throws -> Data {
    let pcm = try await decodeOpusToPcm(opusData: opusData)
    return wrapPcm16MonoAsWav(pcmData: pcm, sampleRate: 48_000)
  }

  nonisolated internal static func wrapPcm16MonoAsWav(pcmData: Data, sampleRate: UInt32) -> Data {
    let dataSize = UInt32(clamping: pcmData.count)
    let riffChunkSize = 36 &+ dataSize
    let channels: UInt16 = 1
    let bitsPerSample: UInt16 = 16
    let blockAlign: UInt16 = channels * (bitsPerSample / 8)
    let byteRate: UInt32 = sampleRate * UInt32(blockAlign)

    var wav = Data(capacity: 44 + pcmData.count)
    wav.append(contentsOf: "RIFF".utf8)
    withUnsafeBytes(of: riffChunkSize.littleEndian) { wav.append(contentsOf: $0) }
    wav.append(contentsOf: "WAVE".utf8)
    wav.append(contentsOf: "fmt ".utf8)
    withUnsafeBytes(of: UInt32(16).littleEndian) { wav.append(contentsOf: $0) }
    withUnsafeBytes(of: UInt16(1).littleEndian) { wav.append(contentsOf: $0) } // PCM = 1
    withUnsafeBytes(of: channels.littleEndian) { wav.append(contentsOf: $0) }
    withUnsafeBytes(of: sampleRate.littleEndian) { wav.append(contentsOf: $0) }
    withUnsafeBytes(of: byteRate.littleEndian) { wav.append(contentsOf: $0) }
    withUnsafeBytes(of: blockAlign.littleEndian) { wav.append(contentsOf: $0) }
    withUnsafeBytes(of: bitsPerSample.littleEndian) { wav.append(contentsOf: $0) }
    wav.append(contentsOf: "data".utf8)
    withUnsafeBytes(of: dataSize.littleEndian) { wav.append(contentsOf: $0) }
    wav.append(pcmData)
    return wav
  }

  // MARK: - Lifecycle (I9, I11, Sign-Out)

  @discardableResult
  public func prepareForBackground() async throws -> BackgroundCheckpointReport {
    stopRealtimeStream()
    darwinWakeupCoalescer.setSuspended(true)
    outboxDrainCoalescer.setSuspended(true)
    petrelTransport?.invalidatePrewarmedServiceAuth()
    let c = client
    return try await runOffMain {
      try c.prepareForBackground()
    }
  }

  public func resumeFromBackground() async throws {
    let c = client
    let dir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    // Mint the first sync's getConversations/getEntries tokens while the SQLite handle reopens.
    petrelTransport?.warmForegroundReadServiceAuthIfNeeded()
    try await runOffMain {
      try c.resumeFromBackground()
      try? MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: dir)
    }
    isClosedForSession = false
    darwinWakeupCoalescer.setSuspended(false)
    outboxDrainCoalescer.setSuspended(false)
    scheduleBackgroundOutboxDrain()
  }

  public func signOutAndWipe() async throws {
    memberCache.clear()
    onCloseCallback?()
    stopRealtimeStream()
    keyPackageReplenisher.reset()
    darwinWakeupCoalescer.setSuspended(true)
    outboxDrainCoalescer.setSuspended(true)
    petrelTransport?.invalidatePrewarmedServiceAuth()
    darwinToken?.unregister(notificationName: MLSAppGroupStorage.nseDidCommitDarwinNotification)
    darwinToken = nil
    await purgeLocalSearchIndex()
    let c = client
    do {
      try await runOffMain {
        try c.signOutAndWipe()
      }
    } catch {
      await purgeLocalSearchIndex()
      throw error
    }
    isClosedForSession = true
    await purgeLocalSearchIndex()
  }

  public func close() async {
    memberCache.clear()
    onCloseCallback?()
    stopRealtimeStream()
    keyPackageReplenisher.reset()
    darwinWakeupCoalescer.setSuspended(true)
    outboxDrainCoalescer.setSuspended(true)
    petrelTransport?.invalidatePrewarmedServiceAuth()
    darwinToken?.unregister(notificationName: MLSAppGroupStorage.nseDidCommitDarwinNotification)
    darwinToken = nil
    await purgeLocalSearchIndex()
    let c = client
    _ = try? await runOffMain {
      try c.prepareForBackground()
    }
    isClosedForSession = true
    await purgeLocalSearchIndex()
  }

  // MARK: - Internal Observers & Background Outbox Drain

  nonisolated private static let ffiDispatchQueue = DispatchQueue(
    label: "blue.catbird.mls.coordinator.ffi",
    qos: .userInitiated,
    attributes: .concurrent
  )

  nonisolated private static let backgroundMaintenanceQueue = DispatchQueue(
    label: "blue.catbird.mls.coordinator.maintenance",
    qos: .utility,
    attributes: .concurrent
  )

  /// How this account's most recent background backup flush ended; nil when none has run
  /// since the app started.
  public var lastBackupFlushOutcome: MLSBackupFlushOutcome? {
    MLSBackupFlushFailureLog.shared.lastOutcome(account: accountDid)
  }

  /// Matches Rust's 10-minute cooldown when the account's DID document lacks `#atproto_kem`.
  nonisolated private static let missingAtprotoKemCooldownSeconds: UInt64 = 600

  nonisolated internal static func isMissingAtprotoKemMessage(_ message: String) -> Bool {
    message.contains("LabyrinthMissingAtprotoKem")
      || message.contains("native_space_writer_missing_atproto_kem")
  }

  nonisolated internal static func isMissingAtprotoKemError(_ error: Error) -> Bool {
    isMissingAtprotoKemMessage(String(describing: error))
  }

  private func scheduleBackgroundOutboxDrain() {
    guard !isHandleClosed, !outboxDrainCoalescer.isMissingAtprotoKemSuppressed() else { return }
    let coalescer = outboxDrainCoalescer
    let c = client
    let account = accountDid
    let assertions = backgroundAssertions
    coalescer.scheduleDrain(
      on: Self.backgroundMaintenanceQueue,
      debounceNanoseconds: 75_000_000,
      maxWaitNanoseconds: 400_000_000,
      isHandleClosed: { c.isHandleClosed() }
    ) {
      // The flush can block on network reads for seconds and then commit; without an
      // assertion it ran on into suspension mid-commit (0xdead10cc, TestFlight 343).
      OutboxDrainPass.run(
        assertions: assertions,
        coalescer: coalescer,
        closeStorage: { _ = try? c.prepareForBackground() }
      ) { wasCutShort in
        let failures = MLSBackupFlushFailureLog.shared
        do {
          let report = try c.flushLabyrinthQueueReport()
          failures.write(failures.recordFlushReport(report, account: account))
        } catch {
          // A pass stopped by suspension is not a backup failure; it runs again on resume.
          guard !wasCutShort() else { return }
          if Self.isMissingAtprotoKemError(error) {
            coalescer.suppressMissingAtprotoKem(forSeconds: Self.missingAtprotoKemCooldownSeconds)
          }
          failures.write(failures.failed(error, account: account))
        }
      }
    }
  }

  internal func recordPlatformChanges(_ events: [PlatformChangeEvent]) {
    guard !events.isEmpty else { return }
    var recordedSecurity = false
    var recordedChange = false
    for event in events {
      if case let .unrecognizedOwnDeviceDetected(deviceId, status) = event,
         !reportedUnrecognizedOwnDevices.insert("\(deviceId.lowercased())|\(status)").inserted
      {
        // A repeat sighting from `listDevices()`; already recorded and announced.
        continue
      }
      recordedChange = true
      memberCache.handlePlatformChange(event)
      lastChangeEvent = event
      switch event {
      case .unrecognizedOwnDeviceDetected,
           .ownDeviceAddedWithRecoveryCode,
           .unexpectedOwnLeafAdded,
           .peerDeviceAdded,
           .peerIdentityKeyChanged:
        nextSecurityEventSequence &+= 1
        recentSecurityEvents.append(
          MLSSecurityChangeEvent(sequence: nextSecurityEventSequence, event: event)
        )
        if recentSecurityEvents.count > Self.maxRecentSecurityEvents {
          recentSecurityEvents.removeFirst(recentSecurityEvents.count - Self.maxRecentSecurityEvents)
        }
        recordedSecurity = true
      default:
        break
      }
      onChangeCallback?(event)
    }
    if recordedSecurity {
      securityEventRevision &+= 1
    }
    if recordedChange {
      changeRevision &+= 1
    }
  }

  fileprivate func handleDarwinNotification() {
    darwinWakeupCount += 1
    guard !isHandleClosed else { return }
    let mlsClient = client
    let mlsDir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: storageRootURL)
    darwinWakeupCoalescer.schedule(
      on: Self.backgroundMaintenanceQueue,
      isHandleClosed: { mlsClient.isHandleClosed() },
      perform: { [weak self] in
        do {
          try MLSEngineErrorBridge.run {
            try mlsClient.handleDarwinPushWakeup()
          }
          try? MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: mlsDir)
          Task { @MainActor [weak self] in
            self?.scheduleBackgroundOutboxDrain()
          }
        } catch CatbirdMLS.MlsError.SyncIncomplete(let message) {
          try? MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: mlsDir)
          Task { @MainActor [weak self] in
            self?.scheduleBackgroundOutboxDrain()
          }
          throw CatbirdMLS.MlsError.SyncIncomplete(message: message)
        }
      }
    )
  }

  func runOffMain<T: Sendable>(
    _ operation: @escaping @Sendable () throws -> T
  ) async throws -> T {
    try await Self.runOffMain(operation)
  }

  nonisolated private static func runOffMain<T: Sendable>(
    _ operation: @escaping @Sendable () throws -> T
  ) async throws -> T {
    try await withCheckedThrowingContinuation { continuation in
      ffiDispatchQueue.async {
        continuation.resume(with: Result { try MLSEngineErrorBridge.run(operation) })
      }
    }
  }

  nonisolated private static func runOffMainCancellable<T: Sendable>(
    _ operation: @escaping @Sendable () throws -> T
  ) async throws -> T {
    try Task.checkCancellation()
    let flag = BatchCancellationFlag()
    return try await withTaskCancellationHandler {
      try await withCheckedThrowingContinuation { continuation in
        Self.ffiDispatchQueue.async {
          if flag.isCancelled {
            continuation.resume(throwing: CancellationError())
            return
          }
          continuation.resume(with: Result { try MLSEngineErrorBridge.run(operation) })
        }
      }
    } onCancel: {
      flag.cancel()
    }
  }
}

private final class BatchCancellationFlag: @unchecked Sendable {
  private let lock = NSLock()
  private var cancelled = false

  func cancel() {
    lock.lock()
    cancelled = true
    lock.unlock()
  }

  var isCancelled: Bool {
    lock.lock()
    defer { lock.unlock() }
    return cancelled
  }
}

final class OutboxDrainCoalescer: @unchecked Sendable {
  private let lock = NSLock()
  private var isDraining = false
  private var needsAnotherPass = false
  private var isSuspended = false
  private var pendingWorkItem: DispatchWorkItem?
  private var scheduleGeneration: UInt64 = 0
  private var windowFirstRequestedUptimeNs: UInt64?
  private var missingAtprotoKemSuppressedUntilUptimeNs: UInt64?

  func suppressMissingAtprotoKem(
    forSeconds seconds: UInt64,
    nowUptimeNs: UInt64 = DispatchTime.now().uptimeNanoseconds
  ) {
    lock.lock()
    let delta = seconds.multipliedReportingOverflow(by: 1_000_000_000)
    let until = delta.overflow ? UInt64.max : nowUptimeNs.addingReportingOverflow(delta.partialValue).partialValue
    missingAtprotoKemSuppressedUntilUptimeNs = until
    needsAnotherPass = false
    pendingWorkItem?.cancel()
    pendingWorkItem = nil
    windowFirstRequestedUptimeNs = nil
    lock.unlock()
  }

  func clearMissingAtprotoKemSuppression() {
    lock.lock()
    missingAtprotoKemSuppressedUntilUptimeNs = nil
    lock.unlock()
  }

  func isMissingAtprotoKemSuppressed(
    nowUptimeNs: UInt64 = DispatchTime.now().uptimeNanoseconds
  ) -> Bool {
    lock.lock()
    defer { lock.unlock() }
    guard let until = missingAtprotoKemSuppressedUntilUptimeNs else { return false }
    if nowUptimeNs < until {
      return true
    }
    missingAtprotoKemSuppressedUntilUptimeNs = nil
    return false
  }

  func cancelPendingScheduledDrain() {
    lock.lock()
    pendingWorkItem?.cancel()
    pendingWorkItem = nil
    windowFirstRequestedUptimeNs = nil
    lock.unlock()
  }

  func setSuspended(_ suspended: Bool) {
    lock.lock()
    isSuspended = suspended
    if suspended {
      needsAnotherPass = false
      pendingWorkItem?.cancel()
      pendingWorkItem = nil
      windowFirstRequestedUptimeNs = nil
    }
    lock.unlock()
  }

  func scheduleDrain(
    on queue: DispatchQueue,
    debounceNanoseconds: UInt64,
    maxWaitNanoseconds: UInt64,
    makeWorkItem: (@escaping @Sendable () -> Void) -> DispatchWorkItem = { DispatchWorkItem(block: $0) },
    isHandleClosed: @escaping @Sendable () -> Bool,
    perform: @escaping @Sendable () -> Void
  ) {
    lock.lock()
    guard !isSuspended, !isHandleClosed() else {
      lock.unlock()
      return
    }
    if isDraining {
      needsAnotherPass = true
      lock.unlock()
      return
    }

    let nowNs = DispatchTime.now().uptimeNanoseconds
    let firstNs = windowFirstRequestedUptimeNs ?? nowNs
    windowFirstRequestedUptimeNs = firstNs
    let elapsedNs = nowNs >= firstNs ? (nowNs - firstNs) : 0
    let remainingMaxNs = maxWaitNanoseconds > elapsedNs ? (maxWaitNanoseconds - elapsedNs) : 0
    let effectiveDelayNs = min(debounceNanoseconds, remainingMaxNs)

    pendingWorkItem?.cancel()
    scheduleGeneration &+= 1
    let generation = scheduleGeneration
    let item = makeWorkItem { [weak self] in
      guard let self else { return }
      guard self.claimScheduledIteration(generation: generation, isHandleClosed: isHandleClosed) else {
        return
      }
      repeat {
        if !isHandleClosed() {
          perform()
        }
      } while self.completeAndShouldRepeat(isHandleClosed: isHandleClosed)
    }
    pendingWorkItem = item
    lock.unlock()
    queue.asyncAfter(deadline: .now() + .nanoseconds(Int(clamping: effectiveDelayNs)), execute: item)
  }

  private func claimScheduledIteration(generation: UInt64, isHandleClosed: () -> Bool) -> Bool {
    lock.lock()
    defer { lock.unlock() }
    // Dispatch cancellation does not stop a callback that has already started.
    guard pendingWorkItem != nil, generation == scheduleGeneration else { return false }
    pendingWorkItem = nil
    windowFirstRequestedUptimeNs = nil
    guard !isSuspended, !isHandleClosed() else { return false }
    if isDraining {
      needsAnotherPass = true
      return false
    }
    isDraining = true
    needsAnotherPass = false
    return true
  }

  func requestDrain(isHandleClosed: () -> Bool) -> Bool {
    lock.lock()
    defer { lock.unlock() }
    guard !isSuspended, !isHandleClosed() else {
      return false
    }
    if isDraining {
      needsAnotherPass = true
      return false
    }
    isDraining = true
    needsAnotherPass = false
    return true
  }

  func beginFirstIteration(isHandleClosed: () -> Bool) -> Bool {
    lock.lock()
    defer { lock.unlock() }
    if isSuspended || isHandleClosed() {
      isDraining = false
      needsAnotherPass = false
      return false
    }
    needsAnotherPass = false
    return true
  }

  func completeAndShouldRepeat(isHandleClosed: () -> Bool) -> Bool {
    lock.lock()
    defer { lock.unlock() }
    if isSuspended || isHandleClosed() || !needsAnotherPass {
      isDraining = false
      needsAnotherPass = false
      return false
    }
    needsAnotherPass = false
    return true
  }
}

private final class WeakCoordinatorBox: @unchecked Sendable {
  @MainActor weak var coordinator: MLSClientCoordinator?

  @MainActor
  init(coordinator: MLSClientCoordinator) {
    self.coordinator = coordinator
  }
}

private final class DeferredCoordinatorBox: @unchecked Sendable {
  private let lock = NSLock()
  @MainActor private weak var storedCoordinator: MLSClientCoordinator?

  @MainActor
  var coordinator: MLSClientCoordinator? {
    lock.lock()
    defer { lock.unlock() }
    return storedCoordinator
  }

  @MainActor
  func setCoordinator(_ coordinator: MLSClientCoordinator) {
    lock.lock()
    storedCoordinator = coordinator
    lock.unlock()
  }
}

extension CatbirdMLS.MlsError {
  private static let syncIncompleteConversationPattern: Regex<(Substring, Substring)>? = {
    let id = "[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
    return try? Regex("(?:^sync incomplete \\(\\d+ applied\\): |; )conversation (\(id)): ")
  }()

  /// The conversations a `SyncIncomplete` names: each stopped at a step that did not verify or
  /// apply while every other conversation synced. `nil` for any other error. Only canonical
  /// conversation IDs are returned; the failure text itself is never parsed.
  /// ponytail: parses the flat FFI message (`sync incomplete (N applied): conversation <id>: <error>; …`);
  /// a structured `failures` field on the UniFFI error would replace the parse.
  public var syncIncompleteConversationIDs: Set<String>? {
    guard case .SyncIncomplete(let message) = self else { return nil }
    guard let pattern = Self.syncIncompleteConversationPattern else {
      return []
    }
    return Set(message.matches(of: pattern).map { String($0.output.1) })
  }
}

extension CatbirdMLS.MlsFfiError {
  /// The conversations a structured `MlsFfiError.SyncIncomplete` names, or `nil` for other cases.
  public var syncIncompleteConversationIDs: Set<String>? {
    guard case .SyncIncomplete(_, let failures) = self else { return nil }
    return Set(failures.map(\.conversationId))
  }
}
