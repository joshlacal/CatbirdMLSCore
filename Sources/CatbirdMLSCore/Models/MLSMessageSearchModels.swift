import Foundation

/// Structured embed types indexed in the local MLS embed metadata table.
public enum MLSEmbedFilterKind: String, CaseIterable, Codable, Hashable, Sendable {
  case image
  case audio
  case gif
  case link
  case post

  public init?(embed: MLSEmbedData) {
    switch embed {
    case .image:
      self = .image
    case .audio:
      self = .audio
    case .gif:
      self = .gif
    case .link:
      self = .link
    case .post:
      self = .post
    case .groupInvitation, .unknown:
      return nil
    }
  }
}

/// High-level segmented gallery categories mapped onto `MLSEmbedFilterKind`.
public enum MLSMediaGalleryCategory: String, CaseIterable, Codable, Hashable, Sendable {
  case media
  case links
  case posts

  public var embedKinds: [MLSEmbedFilterKind] {
    switch self {
    case .media:
      return [.image, .gif, .audio]
    case .links:
      return [.link]
    case .posts:
      return [.post]
    }
  }
}

/// A decrypted MLS message match returned by local SQLite FTS5 search.
public struct MLSMessageSearchResult: Identifiable, Equatable, Hashable, Sendable {
  public var id: String { messageId }

  public let messageId: String
  public let conversationId: String
  public let senderDid: String
  public let seq: Int64
  public let createdAtMs: Int64
  public let body: String
  public let snippet: String
  public let matchedEmbedKinds: [MLSEmbedFilterKind]

  public init(
    messageId: String,
    conversationId: String,
    senderDid: String,
    seq: Int64,
    createdAtMs: Int64,
    body: String,
    snippet: String,
    matchedEmbedKinds: [MLSEmbedFilterKind] = []
  ) {
    self.messageId = messageId
    self.conversationId = conversationId
    self.senderDid = senderDid
    self.seq = seq
    self.createdAtMs = createdAtMs
    self.body = body
    self.snippet = snippet
    self.matchedEmbedKinds = matchedEmbedKinds
  }
}

/// A structured media, link, or shared Bluesky post item indexed from a decrypted MLS message.
public struct MLSMediaMessageItem: Identifiable, Equatable, Hashable, Sendable {
  public var id: String { "\(messageId):\(embedKind.rawValue)" }

  public let messageId: String
  public let conversationId: String
  public let senderDid: String
  public let seq: Int64
  public let createdAtMs: Int64
  public let embedKind: MLSEmbedFilterKind
  public let title: String?
  public let subtitle: String?
  public let url: String?
  public let embed: MLSEmbedData

  public init(
    messageId: String,
    conversationId: String,
    senderDid: String,
    seq: Int64,
    createdAtMs: Int64,
    embedKind: MLSEmbedFilterKind,
    title: String?,
    subtitle: String?,
    url: String?,
    embed: MLSEmbedData
  ) {
    self.messageId = messageId
    self.conversationId = conversationId
    self.senderDid = senderDid
    self.seq = seq
    self.createdAtMs = createdAtMs
    self.embedKind = embedKind
    self.title = title
    self.subtitle = subtitle
    self.url = url
    self.embed = embed
  }
}
