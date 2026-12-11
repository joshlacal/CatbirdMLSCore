import CatbirdMLS
import Foundation

/// Per-account in-memory cache of MLS conversation memberships, peer-DID lookup index,
/// and recent message senders.
///
/// Shared between `MLSClientCoordinator` (in `CatbirdMLSCore`) and `MLSConversationSummaryCache`
/// (in `Catbird`) so inbox hydration, direct-chat lookups, conflict resolution, and block
/// scanning reuse cached results without redundant per-conversation FFI reads.
///
/// Invariants:
/// - All entries are isolated to a single `accountDID` and cleared on account switch or close.
/// - Member rosters are versioned by `(groupID, epoch, generation)` because MLS application
///   messages never mutate RatchetTree membership without advancing `epoch` or `generation`.
/// - Empty member lists (archive-only before Welcome) are never cached so they are not frozen.
@MainActor
public final class MLSConversationMemberCache {
  /// Version key for RatchetTree group membership (`listMembers`).
  public struct MemberVersion: Equatable, Hashable, Sendable {
    public let groupID: Data
    public let epoch: Int64
    public let generation: Int64

    public init(groupID: Data, epoch: Int64, generation: Int64) {
      self.groupID = groupID
      self.epoch = epoch
      self.generation = generation
    }

    public init(row: ConversationRow) {
      self.groupID = row.groupId
      self.epoch = row.epoch
      self.generation = row.generation
    }
  }

  /// Version key for recent message senders (`listMessages`).
  public struct RecentSendersVersion: Equatable, Hashable, Sendable {
    public let groupID: Data
    public let updatedAtMs: Int64
    public let lastSeq: Int64
    public let epoch: Int64
    public let generation: Int64

    public init(
      groupID: Data,
      updatedAtMs: Int64,
      lastSeq: Int64,
      epoch: Int64,
      generation: Int64
    ) {
      self.groupID = groupID
      self.updatedAtMs = updatedAtMs
      self.lastSeq = lastSeq
      self.epoch = epoch
      self.generation = generation
    }

    public init(row: ConversationRow) {
      self.groupID = row.groupId
      self.updatedAtMs = row.updatedAtMs
      self.lastSeq = row.lastSeq
      self.epoch = row.epoch
      self.generation = row.generation
    }
  }

  /// Cached recent sender snapshot for a conversation at a specific `RecentSendersVersion`.
  public struct CachedRecentSenders: Equatable, Sendable {
    public let version: RecentSendersVersion
    public let senders: [String]
    public let normalizedSenderSet: Set<String>
    public let coveredLimit: UInt32
    /// True when the fetch returned fewer than `coveredLimit` rows, meaning the entire
    /// message history was scanned and no deeper `listMessages` call is needed.
    public let isComplete: Bool

    public init(
      version: RecentSendersVersion,
      senders: [String],
      coveredLimit: UInt32,
      isComplete: Bool
    ) {
      self.version = version
      self.senders = senders
      self.normalizedSenderSet = Set(senders.map { MLSConversationMemberCache.normalizedRootDID($0) })
      self.coveredLimit = coveredLimit
      self.isComplete = isComplete
    }

    public func containsSender(_ did: String) -> Bool {
      let normalized = MLSConversationMemberCache.normalizedRootDID(did)
      guard !normalized.isEmpty else { return false }
      return normalizedSenderSet.contains(normalized)
    }

    public func covers(limit: UInt32) -> Bool {
      isComplete || coveredLimit >= limit
    }
  }

  public private(set) var accountDID: String?

  private var membersByConvoID: [String: (version: MemberVersion, dids: [String])] = [:]
  private var peerConvoIDsByNormalizedDID: [String: Set<String>] = [:]
  private var indexedPeersByConvoID: [String: Set<String>] = [:]
  private var recentSendersByConvoID: [String: CachedRecentSenders] = [:]

  public init(accountDID: String? = nil) {
    self.accountDID = accountDID
  }

  /// Extracts and lowercases the root DID from a credential identity (stripping `#device`).
  nonisolated public static func normalizedRootDID(_ did: String) -> String {
    let root = MLSCredentialBinding.credentialRootDID(did)
    let candidate = root.isEmpty ? did.trimmingCharacters(in: .whitespacesAndNewlines) : root
    return candidate.lowercased()
  }

  /// Resets all cached entries whenever the active account DID changes.
  public func resetIfNeeded(for userDID: String) {
    if let existing = accountDID,
       Self.normalizedRootDID(existing) == Self.normalizedRootDID(userDID)
    {
      return
    }
    accountDID = userDID
    clear()
  }

  /// Clears all cached member rosters, peer-DID index entries, and recent sender snapshots.
  public func clear() {
    membersByConvoID.removeAll()
    peerConvoIDsByNormalizedDID.removeAll()
    indexedPeersByConvoID.removeAll()
    recentSendersByConvoID.removeAll()
  }

  /// Returns cached member DIDs for `conversationID` when the cached `MemberVersion` matches.
  public func members(for conversationID: String, version: MemberVersion) -> [String]? {
    guard let entry = membersByConvoID[conversationID], entry.version == version else {
      return nil
    }
    return entry.dids
  }

  /// Caches non-empty member DIDs for `conversationID` and updates the peer-DID lookup index.
  public func setMembers(_ dids: [String], for conversationID: String, version: MemberVersion) {
    guard !dids.isEmpty else { return }

    removePeerIndexEntries(for: conversationID)
    membersByConvoID[conversationID] = (version, dids)

    let normalizedSelf = accountDID.map { Self.normalizedRootDID($0) }
    var indexedPeers = Set<String>()
    for memberDID in dids {
      let normalized = Self.normalizedRootDID(memberDID)
      guard !normalized.isEmpty else { continue }
      if let normalizedSelf, normalized == normalizedSelf {
        continue
      }
      indexedPeers.insert(normalized)
      peerConvoIDsByNormalizedDID[normalized, default: []].insert(conversationID)
    }
    if !indexedPeers.isEmpty {
      indexedPeersByConvoID[conversationID] = indexedPeers
    }
  }

  /// Returns all cached conversation IDs that include `peerDID` as a member.
  public func conversationIDs(forPeerDID peerDID: String) -> Set<String> {
    let normalized = Self.normalizedRootDID(peerDID)
    guard !normalized.isEmpty else { return [] }
    return peerConvoIDsByNormalizedDID[normalized] ?? []
  }

  /// Returns cached recent senders for `conversationID` when `version` matches.
  public func recentSenders(
    for conversationID: String,
    version: RecentSendersVersion
  ) -> CachedRecentSenders? {
    guard let entry = recentSendersByConvoID[conversationID], entry.version == version else {
      return nil
    }
    return entry
  }

  /// Stores recent senders for `conversationID` at `version`.
  /// Preserves an existing deeper/complete scan at the exact same version.
  public func setRecentSenders(
    _ senders: [String],
    for conversationID: String,
    version: RecentSendersVersion,
    coveredLimit: UInt32,
    isComplete: Bool
  ) {
    if let existing = recentSendersByConvoID[conversationID],
       existing.version == version,
       (existing.isComplete || (!isComplete && existing.coveredLimit > coveredLimit))
    {
      return
    }
    recentSendersByConvoID[conversationID] = CachedRecentSenders(
      version: version,
      senders: senders,
      coveredLimit: coveredLimit,
      isComplete: isComplete
    )
  }

  /// Invalidates both cached members (plus peer-DID index) and recent senders for `conversationID`.
  public func invalidate(conversationID: String) {
    membersByConvoID.removeValue(forKey: conversationID)
    removePeerIndexEntries(for: conversationID)
    recentSendersByConvoID.removeValue(forKey: conversationID)
  }

  /// Invalidates only message-derived state (recent senders) for `conversationID`, keeping
  /// `(groupID, epoch, generation)` member rosters intact across ordinary application messages.
  public func invalidateMessages(conversationID: String) {
    recentSendersByConvoID.removeValue(forKey: conversationID)
  }

  /// Prunes stale entries when cache size drifts beyond `activeIDs.count + 16`.
  public func prune(keeping activeIDs: Set<String>) {
    guard membersByConvoID.count > activeIDs.count + 16
      || recentSendersByConvoID.count > activeIDs.count + 16
    else {
      return
    }
    let staleMemberIDs = membersByConvoID.keys.filter { !activeIDs.contains($0) }
    for id in staleMemberIDs {
      membersByConvoID.removeValue(forKey: id)
      removePeerIndexEntries(for: id)
    }
    recentSendersByConvoID = recentSendersByConvoID.filter { activeIDs.contains($0.key) }
  }

  /// Applies automatic cache invalidation in response to a Rust SDK `PlatformChangeEvent`.
  public func handlePlatformChange(_ event: PlatformChangeEvent) {
    switch event {
    case .messagesUpdated(let conversationId):
      invalidateMessages(conversationID: conversationId)
    case .groupMetadataUpdated(let conversationId):
      invalidate(conversationID: conversationId)
    case .conversationsUpdated:
      clear()
    default:
      break
    }
  }

  private func removePeerIndexEntries(for conversationID: String) {
    guard let oldPeers = indexedPeersByConvoID.removeValue(forKey: conversationID) else {
      return
    }
    for peer in oldPeers {
      if var convos = peerConvoIDsByNormalizedDID[peer] {
        convos.remove(conversationID)
        if convos.isEmpty {
          peerConvoIDsByNormalizedDID.removeValue(forKey: peer)
        } else {
          peerConvoIDsByNormalizedDID[peer] = convos
        }
      }
    }
  }
}
