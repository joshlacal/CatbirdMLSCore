import Foundation

/// A short-lived, single-use authorization artifact obtained from the Labyrinth delivery service
/// (or pre-authorized via `com.atproto.server.getServiceAuth`) while the account's OAuth session
/// is still live, enabling remote encrypted chat backup erasure *after* `com.atproto.server.deleteAccount`
/// succeeds on the hosting PDS.
public struct LabyrinthErasureCapability: Codable, Sendable, Equatable {
  public enum Kind: String, Codable, Sendable, Equatable {
    /// Single-use capability minted by `blue.catbird.labyrinth.mintErasureCapability`.
    case deliveryServiceCapability
    /// Pre-authorized short-lived service-auth JWT scoped strictly to `blue.catbird.labyrinth.deleteAccountData`.
    case preAuthorizedServiceAuth
  }

  public let accountDid: String
  public let capabilityToken: String
  public let deliveryServiceEndpoint: URL
  public let deliveryServiceDid: String
  public let issuedAt: Date
  public let expiresAt: Date
  public let kind: Kind

  public init(
    accountDid: String,
    capabilityToken: String,
    deliveryServiceEndpoint: URL,
    deliveryServiceDid: String,
    issuedAt: Date = Date(),
    expiresAt: Date,
    kind: Kind
  ) {
    self.accountDid = accountDid
    self.capabilityToken = capabilityToken
    self.deliveryServiceEndpoint = deliveryServiceEndpoint
    self.deliveryServiceDid = deliveryServiceDid
    self.issuedAt = issuedAt
    self.expiresAt = expiresAt
    self.kind = kind
  }

  public var isExpired: Bool {
    Date() >= expiresAt
  }
}

extension LabyrinthErasureCapability: CustomStringConvertible, CustomDebugStringConvertible {
  public var description: String {
    "LabyrinthErasureCapability(kind: \(kind.rawValue), deliveryServiceDid: \(deliveryServiceDid), expiresAt: \(expiresAt.timeIntervalSince1970))"
  }

  public var debugDescription: String {
    description
  }
}
