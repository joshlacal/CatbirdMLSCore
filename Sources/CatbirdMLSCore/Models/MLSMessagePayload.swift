import Darwin
import Foundation

public enum MLSMessagePayloadValidationError: Error, Equatable, Sendable {
  case invalidGroupInvitation
  case invalidGroupInvitationText
}

// MARK: - Message Type Enum

/// Discriminator for MLS message payload types
public enum MLSMessageType: String, Codable, Sendable, Equatable {
  case text
  case reaction
  case readReceipt
  case typing
  case adminRoster
  case adminAction
  case system
  case deliveryAck       // proof of successful decryption
  case recoveryRequest   // request re-delivery of a missed message
  case edit              // in-place edit of a previously sent text message

  /// Sentinel for a `messageType` string this build doesn't recognize (e.g. a
  /// payload type introduced by a newer client). Decoding falls back to this
  /// case instead of throwing so older clients can gracefully ignore payloads
  /// from newer protocol versions.
  ///
  /// - Important: `.unknown` must never be **encoded** — it exists purely as
  ///   a decode fallback. There is nothing this client could round-trip: the
  ///   original raw type string isn't retained. Producers must always use one
  ///   of the named cases above.
  case unknown = "__unknown__"

  /// Tolerant decode: unrecognized raw values fall back to `.unknown` instead
  /// of throwing, so already-shipped clients don't render error placeholders
  /// when a newer client introduces a payload type they don't know about yet.
  public init(from decoder: Decoder) throws {
    let container = try decoder.singleValueContainer()
    let rawValue = try container.decode(String.self)
    self = MLSMessageType(rawValue: rawValue) ?? .unknown
  }

  // `encode(to:)` is intentionally left to the compiler-synthesized
  // `RawRepresentable`-backed default (encodes `rawValue`). `.unknown` should
  // never reach it in practice since it is a decode-only fallback.
}

// MARK: - Embed Types

/// Rich embed data for MLS messages
public enum MLSEmbedData: Codable, Sendable, Hashable {
  case link(MLSLinkEmbed)
  case gif(MLSGIFEmbed)
  case post(MLSPostEmbed)
  case image(MLSImageEmbed)
  case audio(MLSAudioEmbed)
  case groupInvitation(MLSGroupInvitationReference)
  case unknown(type: String)

  enum CodingKeys: String, CodingKey {
    case type
    case data
  }

  enum EmbedType: String, Codable {
    case link
    case gif
    case post
    case image
    case audio
    case groupInvitation
  }

  public init(from decoder: Decoder) throws {
    let container = try decoder.container(keyedBy: CodingKeys.self)
    let typeString = try container.decode(String.self, forKey: .type)

    guard let type = EmbedType(rawValue: typeString) else {
      self = .unknown(type: typeString)
      return
    }

    switch type {
    case .link:
      let data = try container.decode(MLSLinkEmbed.self, forKey: .data)
      self = .link(data)
    case .gif:
      let data = try container.decode(MLSGIFEmbed.self, forKey: .data)
      self = .gif(data)
    case .post:
      let data = try container.decode(MLSPostEmbed.self, forKey: .data)
      self = .post(data)
    case .image:
      let data = try container.decode(MLSImageEmbed.self, forKey: .data)
      self = .image(data)
    case .audio:
      let data = try container.decode(MLSAudioEmbed.self, forKey: .data)
      self = .audio(data)
    case .groupInvitation:
      let data = try container.decode(MLSGroupInvitationReference.self, forKey: .data)
      try data.validate()
      self = .groupInvitation(data)
    }
  }

  public func encode(to encoder: Encoder) throws {
    var container = encoder.container(keyedBy: CodingKeys.self)

    switch self {
    case .link(let link):
      try container.encode(EmbedType.link, forKey: .type)
      try container.encode(link, forKey: .data)
    case .gif(let gif):
      try container.encode(EmbedType.gif, forKey: .type)
      try container.encode(gif, forKey: .data)
    case .post(let post):
      try container.encode(EmbedType.post, forKey: .type)
      try container.encode(post, forKey: .data)
    case .image(let data):
      try container.encode(EmbedType.image, forKey: .type)
      try container.encode(data, forKey: .data)
    case .audio(let data):
      try container.encode(EmbedType.audio, forKey: .type)
      try container.encode(data, forKey: .data)
    case .groupInvitation(let data):
      try data.validate()
      try container.encode(EmbedType.groupInvitation, forKey: .type)
      try container.encode(data, forKey: .data)
    case .unknown(let type):
      try container.encode(type, forKey: .type)
      // Encode empty object for data to maintain structure
      try container.encode([String: String](), forKey: .data)
    }
  }

  public var cid: String? {
    switch self {
    case .post(let post):
      return post.cid
    case .link, .gif, .image, .audio, .groupInvitation, .unknown:
      return nil
    }
  }

  /// Decode from JSON data
  public static func fromJSONData(_ data: Data) throws -> MLSEmbedData {
    try MLSPayloadJSONCodec.decoder().decode(MLSEmbedData.self, from: data)
  }

  /// Encode to JSON data
  public func toJSONData() throws -> Data {
    try MLSPayloadJSONCodec.encoder().encode(self)
  }
}

/// Navigation-only reference to an independently signed live group invitation.
/// Rendering or receiving this value never accepts the invitation.
public struct MLSGroupInvitationReference: Codable, Sendable, Hashable {
  public let authorityDid: String
  public let conversationId: String
  public let invitationTransitionId: String
  public let invitedByDid: String
  public let invitedByDeviceId: String
  public let recipientDid: String

  public init(
    authorityDid: String,
    conversationId: String,
    invitationTransitionId: String,
    invitedByDid: String,
    invitedByDeviceId: String,
    recipientDid: String
  ) throws {
    self.authorityDid = authorityDid
    self.conversationId = conversationId
    self.invitationTransitionId = invitationTransitionId
    self.invitedByDid = invitedByDid
    self.invitedByDeviceId = invitedByDeviceId
    self.recipientDid = recipientDid
    try validate()
  }

  func validate() throws {
    guard authorityDid == "did:web:chat.catbird.blue",
          isCanonicalUUID(conversationId),
          isCanonicalUUID(invitationTransitionId),
          isCanonicalUUID(invitedByDeviceId),
          isBareDID(invitedByDid),
          isBareDID(recipientDid),
          invitedByDid != recipientDid
    else { throw MLSMessagePayloadValidationError.invalidGroupInvitation }
  }

  private func isCanonicalUUID(_ value: String) -> Bool {
    value == value.lowercased() && UUID(uuidString: value)?.uuidString.lowercased() == value
  }

  private func isBareDID(_ value: String) -> Bool {
    (12 ... 261).contains(value.utf8.count) && value.hasPrefix("did:")
      && !value.contains("#") && !value.contains("?")
  }
}

/// Link/URL preview embed
public struct MLSLinkEmbed: Codable, Sendable, Hashable {
  public let url: String
  public let title: String?
  public let description: String?
  public let thumbnailURL: String?
  public let domain: String?

  public init(
    url: String,
    title: String? = nil,
    description: String? = nil,
    thumbnailURL: String? = nil,
    domain: String? = nil
  ) {
    self.url = url
    self.title = title
    self.description = description
    self.thumbnailURL = thumbnailURL
    self.domain = domain
  }

  enum CodingKeys: String, CodingKey {
    case url
    case title
    case description
    case thumbnailURL = "thumbnail_url"
    case domain
  }
}

/// Tenor GIF embed
public struct MLSGIFEmbed: Codable, Sendable, Hashable {
  public let tenorURL: String
  public let mp4URL: String
  public let title: String?
  public let thumbnailURL: String?
  public let width: Int?
  public let height: Int?

  public init(
    tenorURL: String,
    mp4URL: String,
    title: String? = nil,
    thumbnailURL: String? = nil,
    width: Int? = nil,
    height: Int? = nil
  ) {
    self.tenorURL = tenorURL
    self.mp4URL = mp4URL
    self.title = title
    self.thumbnailURL = thumbnailURL
    self.width = width
    self.height = height
  }

  enum CodingKeys: String, CodingKey {
    case tenorURL = "tenor_url"
    case mp4URL = "mp4_url"
    case title
    case thumbnailURL = "thumbnail_url"
    case width
    case height
  }
}

/// Bluesky post embed for sharing posts in MLS messages
public struct MLSPostEmbed: Codable, Sendable, Hashable {
  public let uri: String
  public let cid: String?
  public let authorDid: String
  public let authorHandle: String?
  public let authorDisplayName: String?
  public let authorAvatar: URL?
  public let text: String?
  public let createdAt: Date?
  public let likeCount: Int?
  public let replyCount: Int?
  public let repostCount: Int?
  public let images: [MLSPostImage]?

  /// Whether this embed has full post data or just a minimal reference
  public var needsFetch: Bool {
    text == nil || authorHandle == nil
  }

  public init(
    uri: String,
    cid: String? = nil,
    authorDid: String,
    authorHandle: String? = nil,
    authorDisplayName: String? = nil,
    authorAvatar: URL? = nil,
    text: String? = nil,
    createdAt: Date? = nil,
    likeCount: Int? = nil,
    replyCount: Int? = nil,
    repostCount: Int? = nil,
    images: [MLSPostImage]? = nil
  ) {
    self.uri = uri
    self.cid = cid
    self.authorDid = authorDid
    self.authorHandle = authorHandle
    self.authorDisplayName = authorDisplayName
    self.authorAvatar = authorAvatar
    self.text = text
    self.createdAt = createdAt
    self.likeCount = likeCount
    self.replyCount = replyCount
    self.repostCount = repostCount
    self.images = images
  }

  enum CodingKeys: String, CodingKey {
    case uri
    case cid
    case authorDid = "author_did"
    case authorHandle = "author_handle"
    case authorDisplayName = "author_display_name"
    case authorAvatar = "author_avatar"
    case text
    case createdAt = "created_at"
    case likeCount = "like_count"
    case replyCount = "reply_count"
    case repostCount = "repost_count"
    case images
  }
}

/// Image attachment in a post embed
public struct MLSPostImage: Codable, Sendable, Hashable {
  public let thumb: URL
  public let fullsize: URL?
  public let alt: String?

  public init(thumb: URL, fullsize: URL? = nil, alt: String? = nil) {
    self.thumb = thumb
    self.fullsize = fullsize
    self.alt = alt
  }
}

// MARK: - Image Embed

/// A first-class image attachment in MLS DMs.
/// The image bytes are encrypted separately (AES-256-GCM) and stored as a blob.
/// This embed carries the decryption key and metadata inside the E2EE MLS message.
public struct MLSImageEmbed: Codable, Sendable, Hashable {
  public let blobId: String
  public let key: Data
  public let iv: Data
  public let sha256: String
  public let contentType: String
  public let size: Int
  public let width: Int
  public let height: Int
  public let altText: String?
  public let blurhash: String?

  public init(
    blobId: String,
    key: Data,
    iv: Data,
    sha256: String,
    contentType: String,
    size: Int,
    width: Int,
    height: Int,
    altText: String? = nil,
    blurhash: String? = nil
  ) {
    self.blobId = blobId
    self.key = key
    self.iv = iv
    self.sha256 = sha256
    self.contentType = contentType
    self.size = size
    self.width = width
    self.height = height
    self.altText = altText
    self.blurhash = blurhash
  }

  enum CodingKeys: String, CodingKey {
    case blobId = "blob_id"
    case key, iv, sha256
    case contentType = "content_type"
    case size, width, height
    case altText = "alt_text"
    case blurhash
  }
}

// MARK: - Audio Embed

/// Encrypted voice message attachment
public struct MLSAudioEmbed: Codable, Sendable, Hashable {
  public let blobId: String
  public let key: Data
  public let iv: Data
  public let sha256: String
  public let contentType: String
  public let size: UInt64
  public let durationMs: UInt64
  public let waveform: [Float]
  public let transcript: String?

  public init(
    blobId: String,
    key: Data,
    iv: Data,
    sha256: String,
    contentType: String,
    size: UInt64,
    durationMs: UInt64,
    waveform: [Float],
    transcript: String? = nil
  ) {
    self.blobId = blobId
    self.key = key
    self.iv = iv
    self.sha256 = sha256
    self.contentType = contentType
    self.size = size
    self.durationMs = durationMs
    self.waveform = waveform
    self.transcript = transcript
  }

  enum CodingKeys: String, CodingKey {
    case blobId = "blob_id"
    case key, iv, sha256
    case contentType = "content_type"
    case size
    case durationMs = "duration_ms"
    case waveform
    case transcript
  }
}

// MARK: - Reaction Payload

/// Encrypted reaction to a message (add or remove emoji)
public struct MLSReactionPayload: Codable, Sendable, Equatable {
  public let messageId: String
  public let emoji: String
  public let action: ReactionAction

  public enum ReactionAction: String, Codable, Sendable {
    case add
    case remove
  }

  public init(messageId: String, emoji: String, action: ReactionAction) {
    self.messageId = messageId
    self.emoji = emoji
    self.action = action
  }
}

// MARK: - Edit Payload

/// In-place edit of a previously sent text message.
/// Wire format: `{"version":1,"messageType":"edit","edit":{"targetMessageId":"<ULID>","newText":"..."}}`
public struct MLSEditPayload: Codable, Sendable, Hashable {
  public let targetMessageId: String
  public let newText: String

  public init(targetMessageId: String, newText: String) {
    self.targetMessageId = targetMessageId
    self.newText = newText
  }
}


// MARK: - Read Receipt Payload

/// Encrypted read receipt for a specific message
public struct MLSReadReceiptPayload: Codable, Sendable, Equatable {
  public let messageId: String

  public init(messageId: String) {
    self.messageId = messageId
  }
}

// MARK: - Delivery Ack Payload

/// Emitted immediately after a device successfully decrypts a message.
/// Sender DID is proven via MLS credential — not included in payload.
public struct MLSDeliveryAckPayload: Codable, Sendable, Equatable {
  public let messageId: String

  public init(messageId: String) {
    self.messageId = messageId
  }
}

/// Emitted by a recipient device that failed to decrypt or missed a message.
/// Distinct from MLS group recovery (epoch/tree divergence).
public struct MLSMessageRecoveryRequestPayload: Codable, Sendable, Equatable {
  public let messageId: String
  public let epoch: Int64
  public let sequenceNumber: Int64

  public init(messageId: String, epoch: Int64, sequenceNumber: Int64) {
    self.messageId = messageId
    self.epoch = epoch
    self.sequenceNumber = sequenceNumber
  }
}

// MARK: - Typing Payload

/// Encrypted typing indicator (ephemeral, not stored)
public struct MLSTypingPayload: Codable, Sendable, Equatable {
  public let isTyping: Bool
  public let ts: Int64?

  public init(isTyping: Bool, ts: Int64? = nil) {
    self.isTyping = isTyping
    self.ts = ts ?? Int64(Date().timeIntervalSince1970 * 1000)
  }
}

// MARK: - Admin Roster Payload

/// Encrypted admin roster distributed via MLS application messages
public struct MLSAdminRosterPayload: Codable, Sendable, Equatable {
  public let version: Int
  public let admins: [String]
  public let hash: String?

  public init(version: Int, admins: [String], hash: String? = nil) {
    self.version = version
    self.admins = admins
    self.hash = hash
  }
}

// MARK: - Admin Action Payload

/// Admin action notification (E2EE)
public struct MLSAdminActionPayload: Codable, Sendable, Equatable {
  public let action: AdminAction
  public let targetDid: String
  public let timestamp: Date
  public let reason: String?

  public enum AdminAction: String, Codable, Sendable {
    case promote
    case demote
    case remove
  }

  public init(
    action: AdminAction, targetDid: String, timestamp: Date = Date(), reason: String? = nil
  ) {
    self.action = action
    self.targetDid = targetDid
    self.timestamp = timestamp
    self.reason = reason
  }
}

// MARK: - Message Payload

/// Encrypted message payload structure for MLS messages
/// This structure is encoded to JSON and then encrypted
public struct MLSMessagePayload: Codable, Sendable {
  /// Protocol version for future compatibility
  public let version: Int

  /// Message type discriminator (required)
  public let messageType: MLSMessageType

  /// Message text content (for messageType: text)
  public let text: String?

  /// Optional embed data (record, link, or GIF)
  public let embed: MLSEmbedData?

  /// Reaction payload (for messageType: reaction)
  public let reaction: MLSReactionPayload?

  /// Edit payload (for messageType: edit)
  public let edit: MLSEditPayload?


  /// Read receipt payload (for messageType: readReceipt)
  public let readReceipt: MLSReadReceiptPayload?

  /// Typing indicator payload (for messageType: typing)
  public let typing: MLSTypingPayload?

  /// Admin roster payload (for messageType: adminRoster)
  public let adminRoster: MLSAdminRosterPayload?

  /// Admin action payload (for messageType: adminAction)
  public let adminAction: MLSAdminActionPayload?

  /// Delivery ack payload (for messageType: deliveryAck)
  public let deliveryAck: MLSDeliveryAckPayload?

  /// Message recovery request payload (for messageType: recoveryRequest)
  public let recoveryRequest: MLSMessageRecoveryRequestPayload?

  /// Set on a re-sent message to identify which original message this recovers.
  /// Nil on normal messages.
  public let recoveredMessageId: String?

  // MARK: - Memberwise Init

  public init(
    version: Int = 1,
    messageType: MLSMessageType,
    text: String? = nil,
    embed: MLSEmbedData? = nil,
    reaction: MLSReactionPayload? = nil,
    edit: MLSEditPayload? = nil,
    readReceipt: MLSReadReceiptPayload? = nil,
    typing: MLSTypingPayload? = nil,
    adminRoster: MLSAdminRosterPayload? = nil,
    adminAction: MLSAdminActionPayload? = nil,
    deliveryAck: MLSDeliveryAckPayload? = nil,
    recoveryRequest: MLSMessageRecoveryRequestPayload? = nil,
    recoveredMessageId: String? = nil
  ) {
    self.version = version
    self.messageType = messageType
    self.text = text
    self.embed = embed
    self.reaction = reaction
    self.edit = edit
    self.readReceipt = readReceipt
    self.typing = typing
    self.adminRoster = adminRoster
    self.adminAction = adminAction
    self.deliveryAck = deliveryAck
    self.recoveryRequest = recoveryRequest
    self.recoveredMessageId = recoveredMessageId
  }

  // MARK: - Factory Methods

  /// Create a text message payload
  public static func text(_ text: String, embed: MLSEmbedData? = nil) -> MLSMessagePayload {
    MLSMessagePayload(
      messageType: .text,
      text: text,
      embed: embed
    )
  }

  /// Creates a text-only navigation note for a separately signed invitation.
  /// The Rust send path revalidates the reference against the exact accepted
  /// direct recipient before encrypting it.
  public static func groupInvitationNote(
    text: String,
    reference: MLSGroupInvitationReference
  ) throws -> MLSMessagePayload {
    guard !text.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
          text.utf8.count <= 16_384
    else { throw MLSMessagePayloadValidationError.invalidGroupInvitationText }
    try reference.validate()
    return MLSMessagePayload(
      messageType: .text,
      text: text,
      embed: .groupInvitation(reference)
    )
  }

  /// Create a reaction payload
  public static func reaction(
    messageId: String,
    emoji: String,
    action: MLSReactionPayload.ReactionAction
  ) -> MLSMessagePayload {
    MLSMessagePayload(
      messageType: .reaction,
      reaction: MLSReactionPayload(messageId: messageId, emoji: emoji, action: action)
    )
  }

  /// Create an edit payload (in-place edit of a previously sent text message)
  public static func edit(targetMessageId: String, newText: String) -> MLSMessagePayload {
    MLSMessagePayload(
      messageType: .edit,
      edit: MLSEditPayload(targetMessageId: targetMessageId, newText: newText)
    )
  }


  /// Create a read receipt payload
  public static func readReceipt(messageId: String) -> MLSMessagePayload {
    MLSMessagePayload(
      messageType: .readReceipt,
      readReceipt: MLSReadReceiptPayload(messageId: messageId)
    )
  }

  /// Create a typing indicator payload
  public static func typing(isTyping: Bool) -> MLSMessagePayload {
    MLSMessagePayload(
      messageType: .typing,
      typing: MLSTypingPayload(isTyping: isTyping)
    )
  }

  /// Create an admin roster payload
  public static func adminRoster(version: Int, admins: [String], hash: String? = nil)
    -> MLSMessagePayload
  {
    MLSMessagePayload(
      messageType: .adminRoster,
      adminRoster: MLSAdminRosterPayload(version: version, admins: admins, hash: hash)
    )
  }

  /// Create an admin action payload
  public static func adminAction(
    action: MLSAdminActionPayload.AdminAction,
    targetDid: String,
    reason: String? = nil
  ) -> MLSMessagePayload {
    MLSMessagePayload(
      messageType: .adminAction,
      adminAction: MLSAdminActionPayload(action: action, targetDid: targetDid, reason: reason)
    )
  }

  /// Create a delivery ack payload (sent after successful decryption)
  public static func deliveryAck(messageId: String) -> MLSMessagePayload {
    MLSMessagePayload(
      messageType: .deliveryAck,
      deliveryAck: MLSDeliveryAckPayload(messageId: messageId)
    )
  }

  /// Create a message recovery request (sent when decryption fails after retries)
  public static func recoveryRequest(
    messageId: String,
    epoch: Int64,
    sequenceNumber: Int64
  ) -> MLSMessagePayload {
    MLSMessagePayload(
      messageType: .recoveryRequest,
      recoveryRequest: MLSMessageRecoveryRequestPayload(
        messageId: messageId,
        epoch: epoch,
        sequenceNumber: sequenceNumber
      )
    )
  }
}

// MARK: - Payload Encoding/Decoding

internal enum MLSPayloadJSONCodec {
  private static let encoderThreadKey = "blue.catbird.mls.payload.jsonEncoder"
  private static let decoderThreadKey = "blue.catbird.mls.payload.jsonDecoder"

  @inline(__always)
  static func encoder() -> JSONEncoder {
    let dict = Thread.current.threadDictionary
    if let cached = dict[encoderThreadKey] as? JSONEncoder {
      return cached
    }
    let encoder = JSONEncoder()
    encoder.dateEncodingStrategy = .iso8601
    dict[encoderThreadKey] = encoder
    return encoder
  }

  @inline(__always)
  static func decoder() -> JSONDecoder {
    let dict = Thread.current.threadDictionary
    if let cached = dict[decoderThreadKey] as? JSONDecoder {
      return cached
    }
    let decoder = JSONDecoder()
    decoder.dateDecodingStrategy = .iso8601
    dict[decoderThreadKey] = decoder
    return decoder
  }
}

extension MLSMessagePayload {
  private enum CodingKeys: String, CodingKey {
    case version
    case messageType
    case text
    case embed
    case reaction
    case edit
    case readReceipt
    case typing
    case adminRoster
    case adminAction
    case deliveryAck
    case recoveryRequest
    case recoveredMessageId
  }

  public init(from decoder: Decoder) throws {
    let container = try decoder.container(keyedBy: CodingKeys.self)
    self.version = try container.decode(Int.self, forKey: .version)
    let type = try container.decode(MLSMessageType.self, forKey: .messageType)
    self.messageType = type

    // Fast dispatch by `messageType`: avoids probing 10 unused optional control keys on every `.text` row.
    switch type {
    case .text:
      self.text = try container.decodeIfPresent(String.self, forKey: .text)
      self.embed = try container.decodeIfPresent(MLSEmbedData.self, forKey: .embed)
      self.recoveredMessageId = try container.decodeIfPresent(String.self, forKey: .recoveredMessageId)
      self.reaction = nil
      self.edit = nil
      self.readReceipt = nil
      self.typing = nil
      self.adminRoster = nil
      self.adminAction = nil
      self.deliveryAck = nil
      self.recoveryRequest = nil
    case .system:
      self.text = try container.decodeIfPresent(String.self, forKey: .text)
      self.embed = nil
      self.reaction = nil
      self.edit = nil
      self.readReceipt = nil
      self.typing = nil
      self.adminRoster = nil
      self.adminAction = nil
      self.deliveryAck = nil
      self.recoveryRequest = nil
      self.recoveredMessageId = nil
    case .reaction:
      self.reaction = try container.decodeIfPresent(MLSReactionPayload.self, forKey: .reaction)
      self.text = try container.decodeIfPresent(String.self, forKey: .text)
      self.embed = nil
      self.edit = nil
      self.readReceipt = nil
      self.typing = nil
      self.adminRoster = nil
      self.adminAction = nil
      self.deliveryAck = nil
      self.recoveryRequest = nil
      self.recoveredMessageId = nil
    case .edit:
      self.edit = try container.decodeIfPresent(MLSEditPayload.self, forKey: .edit)
      self.text = try container.decodeIfPresent(String.self, forKey: .text)
      self.embed = nil
      self.reaction = nil
      self.readReceipt = nil
      self.typing = nil
      self.adminRoster = nil
      self.adminAction = nil
      self.deliveryAck = nil
      self.recoveryRequest = nil
      self.recoveredMessageId = nil
    case .readReceipt:
      self.readReceipt = try container.decodeIfPresent(MLSReadReceiptPayload.self, forKey: .readReceipt)
      self.text = nil
      self.embed = nil
      self.reaction = nil
      self.edit = nil
      self.typing = nil
      self.adminRoster = nil
      self.adminAction = nil
      self.deliveryAck = nil
      self.recoveryRequest = nil
      self.recoveredMessageId = nil
    case .typing:
      self.typing = try container.decodeIfPresent(MLSTypingPayload.self, forKey: .typing)
      self.text = nil
      self.embed = nil
      self.reaction = nil
      self.edit = nil
      self.readReceipt = nil
      self.adminRoster = nil
      self.adminAction = nil
      self.deliveryAck = nil
      self.recoveryRequest = nil
      self.recoveredMessageId = nil
    case .adminRoster:
      self.adminRoster = try container.decodeIfPresent(MLSAdminRosterPayload.self, forKey: .adminRoster)
      self.text = nil
      self.embed = nil
      self.reaction = nil
      self.edit = nil
      self.readReceipt = nil
      self.typing = nil
      self.adminAction = nil
      self.deliveryAck = nil
      self.recoveryRequest = nil
      self.recoveredMessageId = nil
    case .adminAction:
      self.adminAction = try container.decodeIfPresent(MLSAdminActionPayload.self, forKey: .adminAction)
      self.text = nil
      self.embed = nil
      self.reaction = nil
      self.edit = nil
      self.readReceipt = nil
      self.typing = nil
      self.adminRoster = nil
      self.deliveryAck = nil
      self.recoveryRequest = nil
      self.recoveredMessageId = nil
    case .deliveryAck:
      self.deliveryAck = try container.decodeIfPresent(MLSDeliveryAckPayload.self, forKey: .deliveryAck)
      self.text = nil
      self.embed = nil
      self.reaction = nil
      self.edit = nil
      self.readReceipt = nil
      self.typing = nil
      self.adminRoster = nil
      self.adminAction = nil
      self.recoveryRequest = nil
      self.recoveredMessageId = nil
    case .recoveryRequest:
      self.recoveryRequest = try container.decodeIfPresent(MLSMessageRecoveryRequestPayload.self, forKey: .recoveryRequest)
      self.text = nil
      self.embed = nil
      self.reaction = nil
      self.edit = nil
      self.readReceipt = nil
      self.typing = nil
      self.adminRoster = nil
      self.adminAction = nil
      self.deliveryAck = nil
      self.recoveredMessageId = nil
    case .unknown:
      self.text = try container.decodeIfPresent(String.self, forKey: .text)
      self.embed = try container.decodeIfPresent(MLSEmbedData.self, forKey: .embed)
      self.reaction = nil
      self.edit = nil
      self.readReceipt = nil
      self.typing = nil
      self.adminRoster = nil
      self.adminAction = nil
      self.deliveryAck = nil
      self.recoveryRequest = nil
      self.recoveredMessageId = try container.decodeIfPresent(String.self, forKey: .recoveredMessageId)
    }
  }

  public func encode(to encoder: Encoder) throws {
    var container = encoder.container(keyedBy: CodingKeys.self)
    try container.encode(version, forKey: .version)
    try container.encode(messageType, forKey: .messageType)
    try container.encodeIfPresent(text, forKey: .text)
    try container.encodeIfPresent(embed, forKey: .embed)
    try container.encodeIfPresent(reaction, forKey: .reaction)
    try container.encodeIfPresent(edit, forKey: .edit)
    try container.encodeIfPresent(readReceipt, forKey: .readReceipt)
    try container.encodeIfPresent(typing, forKey: .typing)
    try container.encodeIfPresent(adminRoster, forKey: .adminRoster)
    try container.encodeIfPresent(adminAction, forKey: .adminAction)
    try container.encodeIfPresent(deliveryAck, forKey: .deliveryAck)
    try container.encodeIfPresent(recoveryRequest, forKey: .recoveryRequest)
    try container.encodeIfPresent(recoveredMessageId, forKey: .recoveredMessageId)
  }

  private static let fastTextPrefix = Data(#"{"version":1,"messageType":"text","text":""#.utf8)
  private static let fastTextNoBody = Data(#"{"version":1,"messageType":"text"}"#.utf8)

  @inline(__always)
  private static func hasNoJSONSpecialOrControlBytes(_ utf8: UnsafeBufferPointer<UInt8>) -> Bool {
    guard let base = utf8.baseAddress, utf8.count > 0 else { return true }
    if memchr(base, 0x22, utf8.count) != nil || memchr(base, 0x5C, utf8.count) != nil {
      return false
    }
    for i in 0..<utf8.count {
      if base[i] < 0x20 { return false }
    }
    return true
  }

  /// Encode payload to JSON data for encryption
  public func encodeToJSON() throws -> Data {
    if version == 1,
       messageType == .text,
       embed == nil,
       reaction == nil,
       edit == nil,
       readReceipt == nil,
       typing == nil,
       adminRoster == nil,
       adminAction == nil,
       deliveryAck == nil,
       recoveryRequest == nil,
       recoveredMessageId == nil
    {
      guard let text else { return Self.fastTextNoBody }
      var copy = text
      let fastEncoded: Data? = copy.withUTF8 { utf8 in
        guard Self.hasNoJSONSpecialOrControlBytes(utf8) else { return nil }
        let prefix = Self.fastTextPrefix
        let total = prefix.count + utf8.count + 2
        var out = Data(count: total)
        out.withUnsafeMutableBytes { dst in
          guard let dstBase = dst.bindMemory(to: UInt8.self).baseAddress else { return }
          prefix.copyBytes(to: dstBase, count: prefix.count)
          if let srcBase = utf8.baseAddress, utf8.count > 0 {
            memcpy(dstBase.advanced(by: prefix.count), srcBase, utf8.count)
          }
          dstBase[prefix.count + utf8.count] = 0x22
          dstBase[prefix.count + utf8.count + 1] = 0x7D
        }
        return out
      }
      if let fastEncoded {
        return fastEncoded
      }
    }
    return try MLSPayloadJSONCodec.encoder().encode(self)
  }

  /// Decode payload from JSON data after decryption
  public static func decodeFromJSON(_ data: Data) throws -> MLSMessagePayload {
    // Fast C-SIMD (`memcmp`/`memchr`) path for canonical unescaped simple `.text` wire payloads.
    let prefix = Self.fastTextPrefix
    let prefixLen = prefix.count
    if data.count >= prefixLen + 2 {
      let matched: MLSMessagePayload? = data.withUnsafeBytes { raw in
        guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return nil }
        let count = raw.count
        guard base[count - 2] == 0x22, base[count - 1] == 0x7D else { return nil }
        let prefixMatches = prefix.withUnsafeBytes { pRaw -> Bool in
          guard let pBase = pRaw.baseAddress else { return false }
          return memcmp(base, pBase, prefixLen) == 0
        }
        guard prefixMatches else { return nil }
        let bodyPtr = base.advanced(by: prefixLen)
        let bodyLen = count - prefixLen - 2
        let bodySlice = UnsafeBufferPointer(start: bodyPtr, count: bodyLen)
        guard Self.hasNoJSONSpecialOrControlBytes(bodySlice),
              let str = String(bytes: bodySlice, encoding: .utf8)
        else {
          return nil
        }
        return MLSMessagePayload(version: 1, messageType: .text, text: str)
      }
      if let matched {
        return matched
      }
    }
    return try MLSPayloadJSONCodec.decoder().decode(MLSMessagePayload.self, from: data)
  }
}
