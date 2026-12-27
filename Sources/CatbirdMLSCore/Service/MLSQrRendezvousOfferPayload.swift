import CryptoKit
import Foundation

/// Pre-staged identity of a new device initiating a P2 hybrid-PQ QR rendezvous.
///
/// Carried in the versioned Stage 1 offer payload (never containing DIDs, handles,
/// OAuth tokens, or private keys) and cryptographically bound into `jktNew` so the
/// untrusted relay cannot substitute a different device identity.
public struct MLSQrRendezvousDeviceIdentity: Codable, Equatable, Hashable, Sendable {
  /// Canonical lowercase UUIDv4 logical device identifier for the new device.
  public let deviceId: String
  /// Raw 32-byte Ed25519 signature public key for the new device.
  public let signaturePublicKey: Data
  /// Authentication generation associated with the device's signature key (defaults to `1`).
  public let authGeneration: Int64

  public init(
    deviceId: String,
    signaturePublicKey: Data,
    authGeneration: Int64 = 1
  ) {
    self.deviceId = deviceId
    self.signaturePublicKey = signaturePublicKey
    self.authGeneration = authGeneration
  }

  public var isValid: Bool {
    let trimmed = deviceId.trimmingCharacters(in: .whitespacesAndNewlines)
    return !trimmed.isEmpty && signaturePublicKey.count == 32 && authGeneration >= 0
  }
}

/// Versioned Stage 1 offer framing for stateless hybrid-PQ QR rendezvous (`ML-KEM-768 + X25519`).
///
/// - Version 1 (legacy): Raw `QrRendezvousInitiatorHandle.offerBytes()` posted directly to the relay.
/// - Version 2: Magic prefix `CBRV2\0` followed by a JSON envelope carrying the raw hybrid-PQ
///   `offerBytes`, the pre-staged `MLSQrRendezvousDeviceIdentity`, and the 32-byte `bindingNonce`
///   used to derive `jktNew`.
public enum MLSQrRendezvousOfferPayload {
  public static let currentVersion = 2
  static let v2MagicPrefix = Data("CBRV2\0".utf8)

  public struct DecodedOffer: Equatable, Sendable {
    public let version: Int
    public let offerBytes: Data
    public let deviceIdentity: MLSQrRendezvousDeviceIdentity?
    public let bindingNonce: String?

    public init(
      version: Int,
      offerBytes: Data,
      deviceIdentity: MLSQrRendezvousDeviceIdentity?,
      bindingNonce: String?
    ) {
      self.version = version
      self.offerBytes = offerBytes
      self.deviceIdentity = deviceIdentity
      self.bindingNonce = bindingNonce
    }
  }

  public enum PayloadError: Error, LocalizedError, Equatable, Sendable {
    case invalidDeviceIdentity
    case invalidBindingNonce
    case unsupportedVersion(Int)
    case malformedEnvelope
    case frameTooLarge(Int)
    case integrityMismatch

    public var errorDescription: String? {
      switch self {
      case .invalidDeviceIdentity:
        return "The QR rendezvous offer contained an invalid device identity."
      case .invalidBindingNonce:
        return "The QR rendezvous offer contained an invalid binding nonce."
      case let .unsupportedVersion(version):
        return "Unsupported QR rendezvous offer version \(version)."
      case .malformedEnvelope:
        return "The QR rendezvous offer payload was malformed."
      case let .frameTooLarge(byteCount):
        return "QR rendezvous offer size \(byteCount) bytes exceeds the \(MLSQrRendezvousClient.maxFrameBytes)-byte limit."
      case .integrityMismatch:
        return "The QR rendezvous device identity did not match the authenticated offer transcript."
      }
    }
  }

  private struct EnvelopeV2: Codable {
    let version: Int
    let offerBytes: Data
    let deviceIdentity: MLSQrRendezvousDeviceIdentity
    let bindingNonce: String

    enum CodingKeys: String, CodingKey {
      case version = "v"
      case offerBytes = "offer"
      case deviceIdentity = "device"
      case bindingNonce = "nonce"
    }
  }

  /// Derives the 43-character unpadded base64url `jktNew` binding value that commits to both
  /// `bindingNonce` and `deviceIdentity` inside the hybrid-PQ offer transcript.
  public static func boundJkt(
    bindingNonce: String,
    deviceIdentity: MLSQrRendezvousDeviceIdentity
  ) -> String {
    var hasher = SHA256()
    hasher.update(data: Data("catbird-qr-rendezvous-v2|".utf8))
    hasher.update(data: Data(bindingNonce.utf8))
    hasher.update(data: Data("|".utf8))
    hasher.update(data: Data(deviceIdentity.deviceId.utf8))
    hasher.update(data: Data("|".utf8))
    hasher.update(data: deviceIdentity.signaturePublicKey)
    hasher.update(data: Data("|".utf8))
    var generation = deviceIdentity.authGeneration.bigEndian
    withUnsafeBytes(of: &generation) { bytes in
      hasher.update(data: Data(bytes))
    }
    let digest = Data(hasher.finalize())
    return base64URLEncode(digest)
  }

  /// Encodes Stage 1 offer bytes. When `deviceIdentity` is `nil`, emits raw v1 bytes unchanged.
  public static func encode(
    offerBytes: Data,
    deviceIdentity: MLSQrRendezvousDeviceIdentity?,
    bindingNonce: String? = nil
  ) throws -> Data {
    guard !offerBytes.isEmpty else {
      throw PayloadError.malformedEnvelope
    }
    guard let deviceIdentity else {
      guard offerBytes.count <= MLSQrRendezvousClient.maxFrameBytes else {
        throw PayloadError.frameTooLarge(offerBytes.count)
      }
      return offerBytes
    }
    guard deviceIdentity.isValid else {
      throw PayloadError.invalidDeviceIdentity
    }
    let trimmedNonce = (bindingNonce ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
    guard !trimmedNonce.isEmpty else {
      throw PayloadError.invalidBindingNonce
    }

    let envelope = EnvelopeV2(
      version: currentVersion,
      offerBytes: offerBytes,
      deviceIdentity: deviceIdentity,
      bindingNonce: trimmedNonce
    )
    let encodedJSON = try JSONEncoder().encode(envelope)
    var framed = Data(capacity: v2MagicPrefix.count + encodedJSON.count)
    framed.append(v2MagicPrefix)
    framed.append(encodedJSON)

    guard framed.count <= MLSQrRendezvousClient.maxFrameBytes else {
      throw PayloadError.frameTooLarge(framed.count)
    }
    return framed
  }

  /// Decodes Stage 1 offer bytes, accepting both v2 framed offers and legacy v1 raw offers.
  public static func decode(_ rawBytes: Data) throws -> DecodedOffer {
    guard !rawBytes.isEmpty else {
      throw PayloadError.malformedEnvelope
    }
    guard rawBytes.starts(with: v2MagicPrefix) else {
      return DecodedOffer(
        version: 1,
        offerBytes: rawBytes,
        deviceIdentity: nil,
        bindingNonce: nil
      )
    }

    let jsonBytes = rawBytes.dropFirst(v2MagicPrefix.count)
    let envelope: EnvelopeV2
    do {
      envelope = try JSONDecoder().decode(EnvelopeV2.self, from: jsonBytes)
    } catch {
      throw PayloadError.malformedEnvelope
    }
    guard envelope.version == currentVersion else {
      throw PayloadError.unsupportedVersion(envelope.version)
    }
    guard !envelope.offerBytes.isEmpty else {
      throw PayloadError.malformedEnvelope
    }
    guard envelope.deviceIdentity.isValid else {
      throw PayloadError.invalidDeviceIdentity
    }
    guard !envelope.bindingNonce.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else {
      throw PayloadError.invalidBindingNonce
    }

    return DecodedOffer(
      version: envelope.version,
      offerBytes: envelope.offerBytes,
      deviceIdentity: envelope.deviceIdentity,
      bindingNonce: envelope.bindingNonce
    )
  }

  /// Verifies that a decoded v2 offer's `deviceIdentity` and `bindingNonce` match the
  /// transcript-authenticated `requestedJkt` returned by `QrRendezvousResponderHandle`.
  public static func verifyIntegrity(
    decoded: DecodedOffer,
    requestedJkt: String
  ) throws {
    guard decoded.version >= 2 else { return }
    guard let deviceIdentity = decoded.deviceIdentity,
          let bindingNonce = decoded.bindingNonce
    else {
      throw PayloadError.malformedEnvelope
    }
    let expected = boundJkt(bindingNonce: bindingNonce, deviceIdentity: deviceIdentity)
    guard constantTimeEquals(expected, requestedJkt) else {
      throw PayloadError.integrityMismatch
    }
  }

  static func base64URLEncode(_ data: Data) -> String {
    data.base64EncodedString()
      .replacingOccurrences(of: "+", with: "-")
      .replacingOccurrences(of: "/", with: "_")
      .replacingOccurrences(of: "=", with: "")
  }

  private static func constantTimeEquals(_ lhs: String, _ rhs: String) -> Bool {
    let lhsBytes = Array(lhs.utf8)
    let rhsBytes = Array(rhs.utf8)
    guard lhsBytes.count == rhsBytes.count else { return false }
    var diff: UInt8 = 0
    for index in lhsBytes.indices {
      diff |= lhsBytes[index] ^ rhsBytes[index]
    }
    return diff == 0
  }
}
