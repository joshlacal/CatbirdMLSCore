// MLSDeviceRecordTypes.swift

import Foundation

public enum MLSWhoCanMessageMe: String, Codable, Sendable {
  case everyone
  case mutuals
  case following
  case nobody
}

@PublicInit
public struct MLSChatPolicy: Sendable, Codable, Equatable {
  public var allowFollowersBypass: Bool? = nil
  public var allowFollowingBypass: Bool? = nil
  public var whoCanMessageMe: MLSWhoCanMessageMe? = nil
  public var autoExpireDays: Int? = nil
}

public struct MLSDeviceVerificationDecision: Sendable {
  public let allowed: Bool
  public let warning: String?
  public let failureReason: String?
}
