import Foundation

/// Errors thrown while assembling a `PartridgeSiblingLeafApproval` for P2 hybrid-PQ QR device approval.
public enum PartridgeSiblingLeafApprovalError: Error, LocalizedError, Equatable, Sendable {
  case coordinatorClosed
  case invalidTargetDeviceId
  case invalidTargetSignaturePublicKey(Int)
  case invalidTargetAuthGeneration(Int64)
  case emptySiblingLeafCertificate
  case malformedSiblingLeafCertificate

  public var errorDescription: String? {
    switch self {
    case .coordinatorClosed:
      "Encrypted chat is closed on this device."
    case .invalidTargetDeviceId:
      "The new device did not provide a valid canonical lowercase UUIDv4 device identifier."
    case let .invalidTargetSignaturePublicKey(byteCount):
      "The new device provided an invalid Ed25519 signature key (\(byteCount) bytes)."
    case let .invalidTargetAuthGeneration(generation):
      "The new device provided an invalid authentication generation (\(generation))."
    case .emptySiblingLeafCertificate:
      "Could not sign a sibling leaf approval certificate for the new device."
    case .malformedSiblingLeafCertificate:
      "The signed sibling leaf approval certificate was malformed."
    }
  }
}

/// Signed sibling-leaf approval payload produced by an existing device for QR rendezvous handoff.
///
/// Contains only the artifacts the local MLS client can truthfully produce today:
/// the signed `blue.catbird.chat.defs#siblingLeafApproval` JSON and its 64-byte Ed25519
/// approval signature (encoded as unpadded base64url).
public struct PartridgeSiblingLeafApproval: Equatable, Hashable, Sendable {
  /// 64-byte Ed25519 signature extracted from `siblingLeafCertJson`, encoded as unpadded base64url.
  public let siblingApproveSig: String
  /// JSON-serialized `blue.catbird.chat.defs#siblingLeafApproval` certificate.
  public let siblingLeafCertJson: String

  public init(siblingApproveSig: String, siblingLeafCertJson: String) {
    self.siblingApproveSig = siblingApproveSig
    self.siblingLeafCertJson = siblingLeafCertJson
  }
}

/// Pure assembly helper for validating a signed `blue.catbird.chat.defs#siblingLeafApproval`
/// certificate and extracting its 64-byte Ed25519 approval signature.
public enum PartridgeSiblingLeafApprovalAssembly {
  public static func assemble(
    siblingLeafCertJson: String
  ) throws -> PartridgeSiblingLeafApproval {
    let trimmedCert = siblingLeafCertJson.trimmingCharacters(in: .whitespacesAndNewlines)
    guard !trimmedCert.isEmpty else {
      throw PartridgeSiblingLeafApprovalError.emptySiblingLeafCertificate
    }
    guard let certData = trimmedCert.data(using: .utf8),
          let certObject = try? JSONSerialization.jsonObject(with: certData) as? [String: Any]
    else {
      throw PartridgeSiblingLeafApprovalError.malformedSiblingLeafCertificate
    }

    let siblingApproveSig = try extractSiblingApproveSignature(from: certObject)

    return PartridgeSiblingLeafApproval(
      siblingApproveSig: siblingApproveSig,
      siblingLeafCertJson: trimmedCert
    )
  }

  /// Extracts the 64-byte Ed25519 approval signature from `"signature": { "$bytes": "<base64>" }`
  /// and encodes it as unpadded base64url.
  static func extractSiblingApproveSignature(
    from certObject: [String: Any]
  ) throws -> String {
    guard let signatureObject = certObject["signature"] as? [String: Any],
          let rawBase64 = signatureObject["$bytes"] as? String,
          let decoded = Data(base64Encoded: rawBase64),
          decoded.count == 64
    else {
      throw PartridgeSiblingLeafApprovalError.malformedSiblingLeafCertificate
    }
    return MLSQrRendezvousOfferPayload.base64URLEncode(decoded)
  }
}

public extension MLSClientCoordinator {
  /// Signs a `blue.catbird.chat.defs#siblingLeafApproval` certificate for a pre-staged new
  /// device identity and extracts its 64-byte Ed25519 approval signature.
  func buildPartridgeSiblingLeafApproval(
    for target: MLSQrRendezvousDeviceIdentity
  ) async throws -> PartridgeSiblingLeafApproval {
    try await buildPartridgeSiblingLeafApproval(
      targetDeviceId: target.deviceId,
      targetSignaturePublicKey: target.signaturePublicKey,
      targetAuthGeneration: target.authGeneration
    )
  }

  /// Signs a `blue.catbird.chat.defs#siblingLeafApproval` certificate for the specified target
  /// device identity and extracts its 64-byte Ed25519 approval signature.
  func buildPartridgeSiblingLeafApproval(
    targetDeviceId: String,
    targetSignaturePublicKey: Data,
    targetAuthGeneration: Int64 = 1
  ) async throws -> PartridgeSiblingLeafApproval {
    guard !isHandleClosed else {
      throw PartridgeSiblingLeafApprovalError.coordinatorClosed
    }
    guard MLSQrRendezvousDeviceIdentity.isCanonicalLowercaseUUIDv4(targetDeviceId) else {
      throw PartridgeSiblingLeafApprovalError.invalidTargetDeviceId
    }
    guard targetSignaturePublicKey.count == 32 else {
      throw PartridgeSiblingLeafApprovalError.invalidTargetSignaturePublicKey(
        targetSignaturePublicKey.count
      )
    }
    guard targetAuthGeneration >= 1 else {
      throw PartridgeSiblingLeafApprovalError.invalidTargetAuthGeneration(targetAuthGeneration)
    }

    let siblingLeafCertJson = try await signSiblingLeafApproval(
      targetDeviceId: targetDeviceId,
      targetSignaturePublicKey: targetSignaturePublicKey,
      targetAuthGeneration: targetAuthGeneration
    )

    return try PartridgeSiblingLeafApprovalAssembly.assemble(
      siblingLeafCertJson: siblingLeafCertJson
    )
  }
}
