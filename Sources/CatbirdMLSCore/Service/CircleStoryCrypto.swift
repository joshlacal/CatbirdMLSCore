import CatbirdMLS
import Foundation

/// The key and details of a story's one encrypted picture. `key` and `iv` are
/// secrets: keep them in memory only and never log them.
@PublicInit
public struct CircleStoryPictureKey: Sendable, Equatable {
  public let cid: String
  public let key: Data
  // swiftlint:disable:next identifier_name
  public let iv: Data
  public let sha256: String
  public let mimeType: String
  public let alt: String?
  public let width: UInt32?
  public let height: UInt32?

  init(_ picture: CircleStoryPicture) {
    self.init(
      cid: picture.cid, key: picture.key, iv: picture.iv, sha256: picture.sha256,
      mimeType: picture.mimeType, alt: picture.alt, width: picture.width, height: picture.height
    )
  }

  var ffi: CircleStoryPicture {
    CircleStoryPicture(
      cid: cid, key: key, iv: iv, sha256: sha256, mimeType: mimeType,
      alt: alt, width: width, height: height
    )
  }
}

extension CircleStoryPictureKey: CustomStringConvertible, CustomDebugStringConvertible {
  public var description: String {
    "CircleStoryPictureKey(cid: \(cid), key: <redacted>)"
  }

  public var debugDescription: String {
    description
  }
}

/// Who posts what, and for how long. The member list is the server's and
/// unverified: it can leave accounts out but never bring one in.
@PublicInit
public struct CircleStoryDraft: Sendable {
  public let circleID: String
  /// The `at:space/` form.
  public let spaceURI: String
  /// Use a new record key for every attempt.
  public let storyURI: String
  public let createdAt: Date
  /// At most 24 hours after `createdAt`.
  public let expiresAt: Date
  public let picture: CircleStoryPictureKey
  public let serverMemberDIDs: [String]
  /// 0 if the server lists no key version.
  public let serverHighestKeyVersion: UInt64
  /// The server's time, never the device clock, which the user can change.
  public let now: Date

  var ffi: CircleStorySealRequest {
    CircleStorySealRequest(
      circleId: circleID,
      spaceUri: spaceURI,
      storyUri: storyURI,
      createdAt: CircleCryptoFormat.createdAt(createdAt),
      expiresAt: CircleCryptoFormat.createdAt(expiresAt),
      picture: picture.ffi,
      serverMemberDids: serverMemberDIDs,
      serverHighestKeyVersion: serverHighestKeyVersion,
      nowMs: CircleStoryCryptoFormat.milliseconds(now)
    )
  }
}

/// A sealed story and who can open it. Nobody can be added later.
/// `serviceHalf` goes to the Circle service only: never store or log it.
@PublicInit
public struct CircleStorySealOutcome: Sendable {
  /// Goes into the record verbatim; re-encoding it breaks the signature.
  public let sealedJSON: String
  public let serviceHalf: Data
  public let serviceHalfCommitment: Data
  public let authorEpochHead: Data
  /// The exact signed strings, for the record and the service.
  public let createdAt: String
  public let expiresAt: String
  /// Members who can open the story, without the owner.
  public let recipients: [String]
  /// Listed by the server but not approved by the owner.
  public let unapproved: [CircleUnapprovedAccount]
  /// Approved but no longer listed by the server.
  public let missing: [String]
  /// Approved members left out, each with the reason.
  public let excluded: [(did: String, reason: String)]
  /// Those of `excluded` whose keys could not be looked up just now.
  public let unreachable: [String]

  init(_ result: CircleStorySealResult, createdAt: String, expiresAt: String) {
    self.init(
      sealedJSON: result.sealedJson,
      serviceHalf: result.serviceHalf,
      serviceHalfCommitment: result.serviceHalfCommitment,
      authorEpochHead: result.authorEpochHead,
      createdAt: createdAt,
      expiresAt: expiresAt,
      recipients: result.recipientDids,
      unapproved: result.unapproved,
      missing: result.missing,
      excluded: zip(result.excludedDids, result.excludedReasons).map { (did: $0, reason: $1) },
      unreachable: result.unreachableDids
    )
  }
}

extension CircleStorySealOutcome: CustomStringConvertible, CustomDebugStringConvertible {
  public var description: String {
    "CircleStorySealOutcome(recipients: \(recipients.count), excluded: \(excluded.count), "
      + "serviceHalf: <redacted>)"
  }

  public var debugDescription: String {
    description
  }
}

/// A published story as read. Pass every string exactly as it stands.
@PublicInit
public struct SealedCircleStory: Sendable {
  /// The `sealed` object cut out of the record's raw bytes.
  public let sealedJSON: String
  public let circleID: String
  public let spaceURI: String
  public let storyURI: String
  /// The repo the story was read from.
  public let authorDID: String
  public let createdAt: String
  public let expiresAt: String

  func ffi(serviceHalf: Data, now: Date) -> CircleStoryOpenRequest {
    CircleStoryOpenRequest(
      sealedJson: sealedJSON,
      circleId: circleID,
      spaceUri: spaceURI,
      storyUri: storyURI,
      authorDid: authorDID,
      createdAt: createdAt,
      expiresAt: expiresAt,
      serviceHalf: serviceHalf,
      nowMs: CircleStoryCryptoFormat.milliseconds(now)
    )
  }
}

/// Sealing and opening Circle stories. Separate from `CircleCrypto`, so that
/// conformers of that protocol need no story support.
///
/// Every entry point throws `CircleCryptoError`.
public protocol CircleStoryCrypto: Sendable {
  /// Seals a story as this account, which must own the Circle.
  func sealStory(_ draft: CircleStoryDraft) async throws -> CircleStorySealOutcome
  /// Verifies and opens a story. `nil` when this account can't open it, for
  /// example because it joined the Circle later.
  func openStory(
    _ story: SealedCircleStory, serviceHalf: Data, now: Date
  ) async throws -> CircleStoryPictureKey?
}

extension FFICircleCrypto: CircleStoryCrypto {
  public func sealStory(_ draft: CircleStoryDraft) async throws -> CircleStorySealOutcome {
    let request = draft.ffi
    let client = self.client
    let result = try await Self.offMain { try client.circleStorySeal(req: request) }
    return CircleStorySealOutcome(
      result, createdAt: request.createdAt, expiresAt: request.expiresAt
    )
  }

  public func openStory(
    _ story: SealedCircleStory, serviceHalf: Data, now: Date
  ) async throws -> CircleStoryPictureKey? {
    let request = story.ffi(serviceHalf: serviceHalf, now: now)
    let client = self.client
    let picture = try await Self.offMain { try client.circleStoryOpen(req: request) }
    return picture.map(CircleStoryPictureKey.init)
  }
}

enum CircleStoryCryptoFormat {
  /// Unix milliseconds, as the FFI takes "now".
  static func milliseconds(_ date: Date) -> UInt64 {
    UInt64(max(0, date.timeIntervalSince1970 * 1000))
  }
}
