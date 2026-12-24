import CatbirdMLS
import Foundation

/// The result of wrapping a Circle key to its members.
///
/// `excluded` lists approved members this record was NOT wrapped to, each with
/// the reason the Rust layer gave. An exclusion can be transient (for example a
/// directory or network fault while resolving the member's epoch chain), so
/// callers should retry later rather than treat them as removed.
@PublicInit
public struct CircleKeyWrapOutcome: Sendable {
  public let recordJSON: String
  public let rkey: String
  public let keyVersion: UInt64
  /// A new version: write the record, read it back and pass that text to
  /// `recordCircleKeyVersion`.
  public let createsVersion: Bool
  /// Members the record is wrapped to, without the owner.
  public let recipients: [String]
  public let excluded: [(did: String, reason: String)]

  init(_ result: CircleKeyWrapResult) {
    self.init(
      recordJSON: result.recordJson,
      rkey: result.rkey,
      keyVersion: result.keyVersion,
      createsVersion: result.createsVersion,
      recipients: result.recipientDids,
      excluded: zip(result.excludedDids, result.excludedReasons).map { (did: $0, reason: $1) }
    )
  }
}

/// What the owner's devices do beyond `CircleCrypto`: keep the approved member
/// list and wrap Circle keys to it.
///
/// Who receives a key is decided from that list alone. A member list from a
/// server is only ever passed as `serverMemberDIDs`: it can leave accounts out
/// of a wrap but never bring one in. `serverHighestKeyVersion` is the newest
/// key version the server lists, 0 if none.
///
/// Only `circleRoster` compares the approved list with the server's. The calls
/// that change the list return the resulting entries and nothing about the
/// server, so that "nothing differs" is never read from them.
///
/// Every throwing entry point throws `CircleCryptoError`.
public protocol CircleOwnerCrypto: CircleCrypto {
  /// Wraps `circleKey` to the approved members (and to this account).
  /// `keyVersion` names a recorded version to wrap again; nil creates the next
  /// one, reported in the outcome. `createdAt` is part of the AAD.
  func wrapCircleKey(
    circleID: String,
    keyVersion: UInt64?,
    spaceURI: String,
    reason: String,
    serverMemberDIDs: [String],
    serverHighestKeyVersion: UInt64,
    circleKey: Data,
    createdAt: Date
  ) async throws -> CircleKeyWrapOutcome
  /// Reads and verifies the member list and says what differs on the server.
  func circleRoster(
    circleID: String, serverMemberDIDs: [String], serverHighestKeyVersion: UInt64
  ) async throws -> CircleRoster
  /// The entries this device verified last, for display while the list cannot
  /// be read. Nil when it never verified one.
  func cachedCircleMembers(circleID: String) async throws -> [CircleRosterMember]?
  /// Ids of all Circles this account keeps a member list for.
  func circleIDsWithRoster() async throws -> [String]
  /// Stores the owner's answer to "who is in this Circle?". Always owes a new
  /// key version. Also the first step when creating a Circle.
  func confirmCircleRoster(_ request: CircleRosterConfirmRequest) async throws -> [CircleRosterMember]
  /// Approves an account. `includeMissedPosts` matters only for one removed
  /// earlier: it also gives access to the posts made meanwhile.
  func approveCircleMember(
    circleID: String, did: String, includeMissedPosts: Bool
  ) async throws -> CircleApproval
  /// Removes an account for good. Call before any network call about it.
  func removeCircleMember(circleID: String, did: String) async throws -> [CircleRosterMember]
  /// The server's list now matches decision `seq` about `did`.
  func settleCircleMember(circleID: String, did: String, seq: UInt64) async throws
  /// Sets whether accounts added from now on see earlier posts.
  func setCircleHistoryPolicy(circleID: String, newMembersSeeHistory: Bool) async throws
  /// Owes a new key version, to replace one nobody recorded.
  func replaceCircleKey(circleID: String, serverHighestKeyVersion: UInt64) async throws
  /// Records a version this device created. `recordJSON` is the key record as
  /// read back from the server, not the text that was sent.
  func recordCircleKeyVersion(circleID: String, recordJSON: String) async throws
  /// Whether `did` has verified keys a Circle key could be wrapped to.
  func checkCircleKeyRecipient(did: String) async throws -> CircleRecipientCheck
}

extension FFICircleCrypto: CircleOwnerCrypto {
  public func wrapCircleKey(
    circleID: String,
    keyVersion: UInt64?,
    spaceURI: String,
    reason: String,
    serverMemberDIDs: [String],
    serverHighestKeyVersion: UInt64,
    circleKey: Data,
    createdAt: Date
  ) async throws -> CircleKeyWrapOutcome {
    let request = CircleKeyWrapRequest(
      circleId: circleID,
      keyVersion: keyVersion,
      spaceUri: spaceURI,
      reason: reason,
      serverMemberDids: serverMemberDIDs,
      serverHighestKeyVersion: serverHighestKeyVersion,
      createdAt: CircleCryptoFormat.createdAt(createdAt)
    )
    let client = self.client
    let result = try await Self.offMain {
      try client.circleKeyWrap(req: request, circleKey: circleKey)
    }
    return CircleKeyWrapOutcome(result)
  }

  public func circleRoster(
    circleID: String, serverMemberDIDs: [String], serverHighestKeyVersion: UInt64
  ) async throws -> CircleRoster {
    let client = self.client
    return try await Self.offMain {
      try client.circleRoster(
        circleId: circleID,
        serverMemberDids: serverMemberDIDs,
        serverHighestKeyVersion: serverHighestKeyVersion
      )
    }
  }

  public func cachedCircleMembers(circleID: String) async throws -> [CircleRosterMember]? {
    let client = self.client
    return try await Self.offMain { try client.cachedCircleRoster(circleId: circleID)?.members }
  }

  public func circleIDsWithRoster() async throws -> [String] {
    let client = self.client
    return try await Self.offMain { try client.circleIdsWithRoster() }
  }

  public func confirmCircleRoster(
    _ request: CircleRosterConfirmRequest
  ) async throws -> [CircleRosterMember] {
    let client = self.client
    return try await Self.offMain { try client.confirmCircleRoster(request: request).members }
  }

  public func approveCircleMember(
    circleID: String, did: String, includeMissedPosts: Bool
  ) async throws -> CircleApproval {
    let client = self.client
    return try await Self.offMain {
      try client.approveCircleMember(
        circleId: circleID, did: did, includeMissedPosts: includeMissedPosts
      )
    }
  }

  public func removeCircleMember(circleID: String, did: String) async throws -> [CircleRosterMember] {
    let client = self.client
    return try await Self.offMain {
      try client.removeCircleMember(circleId: circleID, did: did).members
    }
  }

  public func settleCircleMember(circleID: String, did: String, seq: UInt64) async throws {
    let client = self.client
    try await Self.offMain {
      _ = try client.settleCircleMember(circleId: circleID, did: did, seq: seq)
    }
  }

  public func setCircleHistoryPolicy(circleID: String, newMembersSeeHistory: Bool) async throws {
    let client = self.client
    try await Self.offMain {
      _ = try client.setCircleHistoryPolicy(
        circleId: circleID, newMembersSeeHistory: newMembersSeeHistory
      )
    }
  }

  public func replaceCircleKey(circleID: String, serverHighestKeyVersion: UInt64) async throws {
    let client = self.client
    try await Self.offMain {
      _ = try client.replaceCircleKey(
        circleId: circleID, serverHighestKeyVersion: serverHighestKeyVersion
      )
    }
  }

  public func recordCircleKeyVersion(circleID: String, recordJSON: String) async throws {
    let client = self.client
    try await Self.offMain {
      _ = try client.recordCircleKeyVersion(circleId: circleID, recordJson: recordJSON)
    }
  }

  public func checkCircleKeyRecipient(did: String) async throws -> CircleRecipientCheck {
    let client = self.client
    return try await Self.offMain { try client.checkCircleKeyRecipient(did: did) }
  }
}
