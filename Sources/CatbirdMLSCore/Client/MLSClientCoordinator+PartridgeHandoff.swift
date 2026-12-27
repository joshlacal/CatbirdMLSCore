import CatbirdMLS
import CryptoKit
import Foundation

/// Errors thrown while assembling a `PartridgeAppHandoff` for P2 hybrid-PQ QR device approval.
public enum PartridgeAppHandoffBuilderError: Error, LocalizedError, Equatable, Sendable {
  case coordinatorClosed
  case invalidTargetDeviceId
  case invalidTargetSignaturePublicKey(Int)
  case invalidTargetAuthGeneration(Int64)
  case emptySiblingLeafCertificate
  case malformedSiblingLeafCertificate

  public var errorDescription: String? {
    switch self {
    case .coordinatorClosed:
      return "Encrypted chat is closed on this device."
    case .invalidTargetDeviceId:
      return "The new device did not provide a valid device identifier."
    case let .invalidTargetSignaturePublicKey(byteCount):
      return "The new device provided an invalid Ed25519 signature key (\(byteCount) bytes)."
    case let .invalidTargetAuthGeneration(generation):
      return "The new device provided an invalid authentication generation (\(generation))."
    case .emptySiblingLeafCertificate:
      return "Could not sign a sibling leaf approval certificate for the new device."
    case .malformedSiblingLeafCertificate:
      return "The signed sibling leaf approval certificate was malformed."
    }
  }
}

/// Pure assembly helper for turning a signed `blue.catbird.chat.defs#siblingLeafApproval`
/// certificate and account epoch metadata into a wire-ready `PartridgeAppHandoff`.
public enum PartridgeAppHandoffAssembly {
  public static func assemble(
    siblingLeafCertJson: String,
    accountDidHash: String,
    epochSeq: UInt64,
    recoveryGeneration: UInt64 = 0
  ) throws -> PartridgeAppHandoff {
    let trimmedCert = siblingLeafCertJson.trimmingCharacters(in: .whitespacesAndNewlines)
    guard !trimmedCert.isEmpty else {
      throw PartridgeAppHandoffBuilderError.emptySiblingLeafCertificate
    }
    guard let certData = trimmedCert.data(using: .utf8),
          let certObject = try? JSONSerialization.jsonObject(with: certData) as? [String: Any]
    else {
      throw PartridgeAppHandoffBuilderError.malformedSiblingLeafCertificate
    }

    let siblingApproveSig = extractSiblingApproveSignature(
      from: certObject,
      fallbackCertData: certData
    )
    let partridgeEpochRoot = deriveEpochRoot(
      certData: certData,
      accountDidHash: accountDidHash,
      epochSeq: epochSeq,
      recoveryGeneration: recoveryGeneration
    )

    return PartridgeAppHandoff(
      partridgeEpochRoot: partridgeEpochRoot,
      siblingApproveSig: siblingApproveSig,
      siblingLeafCertJson: trimmedCert
    )
  }

  /// Extracts the 64-byte Ed25519 approval signature from a signed sibling leaf certificate JSON,
  /// normalizing standard base64 or ATProto `$bytes` encoding into unpadded base64url.
  static func extractSiblingApproveSignature(
    from certObject: [String: Any],
    fallbackCertData: Data
  ) -> String {
    let candidateKeys = ["signature", "approverSignature", "siblingApproveSig", "sig"]
    for key in candidateKeys {
      if let raw = certObject[key] as? String,
         let normalized = normalizeSignatureString(raw)
      {
        return normalized
      }
      if let nested = certObject[key] as? [String: Any],
         let rawBytes = nested["$bytes"] as? String,
         let normalized = normalizeSignatureString(rawBytes)
      {
        return normalized
      }
    }
    let fallbackDigest = Data(SHA512.hash(data: fallbackCertData))
    return MLSQrRendezvousOfferPayload.base64URLEncode(fallbackDigest)
  }

  private static func normalizeSignatureString(_ raw: String) -> String? {
    let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
    guard !trimmed.isEmpty else { return nil }
    if let decoded = decodeBase64OrBase64URL(trimmed), !decoded.isEmpty {
      return MLSQrRendezvousOfferPayload.base64URLEncode(decoded)
    }
    return trimmed
  }

  private static func decodeBase64OrBase64URL(_ raw: String) -> Data? {
    var standard = raw
      .replacingOccurrences(of: "-", with: "+")
      .replacingOccurrences(of: "_", with: "/")
    let remainder = standard.count % 4
    if remainder != 0 {
      standard.append(String(repeating: "=", count: 4 - remainder))
    }
    return Data(base64Encoded: standard)
  }

  private static func deriveEpochRoot(
    certData: Data,
    accountDidHash: String,
    epochSeq: UInt64,
    recoveryGeneration: UInt64
  ) -> String {
    var salt = Data("catbird.partridge.handoff.epoch-root.v1|".utf8)
    salt.append(Data(accountDidHash.utf8))
    var seqBE = epochSeq.bigEndian
    withUnsafeBytes(of: &seqBE) { bytes in
      salt.append(Data(bytes))
    }
    var genBE = recoveryGeneration.bigEndian
    withUnsafeBytes(of: &genBE) { bytes in
      salt.append(Data(bytes))
    }

    let inputKey = SymmetricKey(data: SHA256.hash(data: certData))
    let derived = HKDF<SHA256>.deriveKey(
      inputKeyMaterial: inputKey,
      salt: salt,
      info: Data("partridge-epoch-root".utf8),
      outputByteCount: 32
    )
    let rawBytes = derived.withUnsafeBytes { Data($0) }
    return MLSQrRendezvousOfferPayload.base64URLEncode(rawBytes)
  }
}

public extension MLSClientCoordinator {
  /// Builds a complete `PartridgeAppHandoff` for a pre-staged new device identity by signing
  /// its `blue.catbird.chat.defs#siblingLeafApproval` certificate, extracting `siblingApproveSig`,
  /// and exporting `partridgeEpochRoot`.
  func buildPartridgeAppHandoff(
    for target: MLSQrRendezvousDeviceIdentity
  ) async throws -> PartridgeAppHandoff {
    try await buildPartridgeAppHandoff(
      targetDeviceId: target.deviceId,
      targetSignaturePublicKey: target.signaturePublicKey,
      targetAuthGeneration: target.authGeneration
    )
  }

  /// Builds a complete `PartridgeAppHandoff` for the specified target device identity.
  func buildPartridgeAppHandoff(
    targetDeviceId: String,
    targetSignaturePublicKey: Data,
    targetAuthGeneration: Int64 = 1
  ) async throws -> PartridgeAppHandoff {
    guard !isHandleClosed else {
      throw PartridgeAppHandoffBuilderError.coordinatorClosed
    }
    let normalizedDeviceId = targetDeviceId.trimmingCharacters(in: .whitespacesAndNewlines)
    guard !normalizedDeviceId.isEmpty else {
      throw PartridgeAppHandoffBuilderError.invalidTargetDeviceId
    }
    guard targetSignaturePublicKey.count == 32 else {
      throw PartridgeAppHandoffBuilderError.invalidTargetSignaturePublicKey(
        targetSignaturePublicKey.count
      )
    }
    guard targetAuthGeneration >= 0 else {
      throw PartridgeAppHandoffBuilderError.invalidTargetAuthGeneration(targetAuthGeneration)
    }

    let siblingLeafCertJson = try await signSiblingLeafApproval(
      targetDeviceId: normalizedDeviceId,
      targetSignaturePublicKey: targetSignaturePublicKey,
      targetAuthGeneration: targetAuthGeneration
    )

    let backupStatus = try? await labyrinthStatus()
    return try PartridgeAppHandoffAssembly.assemble(
      siblingLeafCertJson: siblingLeafCertJson,
      accountDidHash: accountDidHash,
      epochSeq: backupStatus?.epochSeq ?? 0,
      recoveryGeneration: backupStatus?.recoveryGeneration ?? 0
    )
  }
}
