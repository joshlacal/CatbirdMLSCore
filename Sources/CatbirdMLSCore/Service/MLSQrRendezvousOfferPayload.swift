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
    Self.isCanonicalLowercaseUUIDv4(deviceId)
      && signaturePublicKey.count == 32
      && authGeneration >= 1
  }

  /// Returns `true` iff `value` is a canonical lowercase RFC 4122 UUIDv4
  /// (`xxxxxxxx-xxxx-4xxx-[89ab]xxx-xxxxxxxxxxxx`) with no surrounding whitespace.
  public static func isCanonicalLowercaseUUIDv4(_ value: String) -> Bool {
    let bytes = Array(value.utf8)
    guard bytes.count == 36,
          bytes[8] == 0x2D,
          bytes[13] == 0x2D,
          bytes[18] == 0x2D,
          bytes[23] == 0x2D,
          bytes[14] == 0x34,
          [0x38, 0x39, 0x61, 0x62].contains(bytes[19])
    else {
      return false
    }
    let hyphenPositions: Set = [8, 13, 18, 23]
    return bytes.enumerated().allSatisfy { index, byte in
      hyphenPositions.contains(index) || isLowercaseHexByte(byte)
    }
  }

  private static func isLowercaseHexByte(_ byte: UInt8) -> Bool {
    (0x30 ... 0x39).contains(byte) || (0x61 ... 0x66).contains(byte)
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
  public static let v2JktPrefix = "v2:"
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
    case versionDowngrade(received: Int, minimumRequired: Int)
    case malformedEnvelope
    case frameTooLarge(Int)
    case integrityMismatch

    public var errorDescription: String? {
      switch self {
      case .invalidDeviceIdentity:
        "The QR rendezvous offer contained an invalid device identity."
      case .invalidBindingNonce:
        "The QR rendezvous offer contained an invalid binding nonce."
      case let .unsupportedVersion(version):
        "Unsupported QR rendezvous offer version \(version)."
      case let .versionDowngrade(received, minimumRequired):
        "The QR rendezvous offer version \(received) is below the required version \(minimumRequired)."
      case .malformedEnvelope:
        "The QR rendezvous offer payload was malformed."
      case let .frameTooLarge(byteCount):
        "QR rendezvous offer size \(byteCount) bytes exceeds the \(MLSQrRendezvousClient.maxFrameBytes)-byte limit."
      case .integrityMismatch:
        "The QR rendezvous device identity did not match the authenticated offer transcript."
      }
    }
  }

  /// Returns `true` iff `jkt` carries the explicit v2 transcript prefix (`v2:`).
  public static func isV2MarkedJkt(_ jkt: String) -> Bool {
    jkt.hasPrefix(v2JktPrefix)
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
    guard let bindingNonce, isValidBindingNonce(bindingNonce) else {
      throw PayloadError.invalidBindingNonce
    }

    let envelope = MLSQrRendezvousOfferEnvelopeV2(
      version: currentVersion,
      offerBytes: offerBytes,
      deviceIdentity: deviceIdentity,
      bindingNonce: bindingNonce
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

  /// Decodes Stage 1 offer bytes, accepting both v2 framed offers and legacy v1 raw offers
  /// unless `minimumVersion` requires a newer offer version.
  public static func decode(
    _ rawBytes: Data,
    minimumVersion: Int = 1
  ) throws -> DecodedOffer {
    guard !rawBytes.isEmpty else {
      throw PayloadError.malformedEnvelope
    }
    guard rawBytes.starts(with: v2MagicPrefix) else {
      guard minimumVersion <= 1 else {
        throw PayloadError.versionDowngrade(received: 1, minimumRequired: minimumVersion)
      }
      return DecodedOffer(
        version: 1,
        offerBytes: rawBytes,
        deviceIdentity: nil,
        bindingNonce: nil
      )
    }

    let jsonBytes = rawBytes.dropFirst(v2MagicPrefix.count)
    let envelope: MLSQrRendezvousOfferEnvelopeV2
    do {
      envelope = try JSONDecoder().decode(MLSQrRendezvousOfferEnvelopeV2.self, from: jsonBytes)
    } catch {
      throw PayloadError.malformedEnvelope
    }
    guard envelope.version == currentVersion else {
      throw PayloadError.unsupportedVersion(envelope.version)
    }
    guard envelope.version >= minimumVersion else {
      throw PayloadError.versionDowngrade(
        received: envelope.version,
        minimumRequired: minimumVersion
      )
    }
    guard !envelope.offerBytes.isEmpty else {
      throw PayloadError.malformedEnvelope
    }
    guard envelope.deviceIdentity.isValid else {
      throw PayloadError.invalidDeviceIdentity
    }
    guard isValidBindingNonce(envelope.bindingNonce) else {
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
  ///
  /// Throws `PayloadError.versionDowngrade` whenever `decoded.version` is below `minimumVersion`
  /// or when `requestedJkt` is v2-marked (`v2:` prefix) while `decoded.version < 2`.
  ///
  /// - Returns: The verified `MLSQrRendezvousDeviceIdentity` for v2 offers, or `nil` for
  ///   legacy v1 offers when `minimumVersion <= 1` and `requestedJkt` is not v2-marked.
  public static func verifyIntegrity(
    decoded: DecodedOffer,
    requestedJkt: String,
    minimumVersion: Int = 1
  ) throws -> MLSQrRendezvousDeviceIdentity? {
    let effectiveMinimum = max(minimumVersion, isV2MarkedJkt(requestedJkt) ? currentVersion : 1)
    guard decoded.version >= effectiveMinimum else {
      throw PayloadError.versionDowngrade(
        received: decoded.version,
        minimumRequired: effectiveMinimum
      )
    }
    guard decoded.version >= 2 else { return nil }
    guard let deviceIdentity = decoded.deviceIdentity,
          let bindingNonce = decoded.bindingNonce
    else {
      throw PayloadError.malformedEnvelope
    }
    guard deviceIdentity.isValid else {
      throw PayloadError.invalidDeviceIdentity
    }
    guard isValidBindingNonce(bindingNonce) else {
      throw PayloadError.invalidBindingNonce
    }
    let expected = boundJkt(bindingNonce: bindingNonce, deviceIdentity: deviceIdentity)
    let normalizedRequestedJkt = isV2MarkedJkt(requestedJkt)
      ? String(requestedJkt.dropFirst(v2JktPrefix.count))
      : requestedJkt
    guard constantTimeEquals(expected, normalizedRequestedJkt) else {
      throw PayloadError.integrityMismatch
    }
    return deviceIdentity
  }

  /// Returns `true` iff `value` is a canonical unpadded base64url encoding of exactly 32 bytes.
  public static func isValidBindingNonce(_ value: String) -> Bool {
    guard value.utf8.count == 43,
          value.utf8.allSatisfy(isBase64URLByte)
    else {
      return false
    }
    let standard = value
      .replacingOccurrences(of: "-", with: "+")
      .replacingOccurrences(of: "_", with: "/") + "="
    guard let decoded = Data(base64Encoded: standard),
          decoded.count == 32
    else {
      return false
    }
    return base64URLEncode(decoded) == value
  }

  static func base64URLEncode(_ data: Data) -> String {
    data.base64EncodedString()
      .replacingOccurrences(of: "+", with: "-")
      .replacingOccurrences(of: "/", with: "_")
      .replacingOccurrences(of: "=", with: "")
  }

  private static func isBase64URLByte(_ byte: UInt8) -> Bool {
    (0x41 ... 0x5A).contains(byte)
      || (0x61 ... 0x7A).contains(byte)
      || (0x30 ... 0x39).contains(byte)
      || byte == 0x2D
      || byte == 0x5F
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

private struct MLSQrRendezvousOfferEnvelopeV2: Codable {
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
