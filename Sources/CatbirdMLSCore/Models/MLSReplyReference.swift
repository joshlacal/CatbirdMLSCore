import Foundation

/// Lightweight reference to the message being replied to.
/// Wire format: `{"version":1,"messageType":"text","text":"...","replyTo":{"messageId":"<ID>"}}`
/// Original message plaintext is intentionally omitted so local storage remains the single source of truth.
@PublicInit
public struct MLSReplyReference: Codable, Sendable, Equatable, Hashable {
  public let messageId: String
}
