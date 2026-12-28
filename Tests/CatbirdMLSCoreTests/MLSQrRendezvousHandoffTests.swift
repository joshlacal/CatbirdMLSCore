@testable import CatbirdMLSCore
import CryptoKit
import Foundation
import Testing

@Suite("QR Rendezvous Offer Payload & Sibling Leaf Approval Tests")
struct MLSQrRendezvousHandoffTests {
  private static let validDeviceId = "12345678-1234-4123-8123-123456789abc"
  private static let otherDeviceId = "abcdef01-2345-4678-9abc-def012345678"
  private static let rawOffer = Data("opaque-stage1-hybrid-pq-offer".utf8)

  private static func makeNonce(_ byte: UInt8 = 0x22) -> String {
    MLSQrRendezvousOfferPayload.base64URLEncode(Data(repeating: byte, count: 32))
  }

  private static func makeRawV2Frame(
    deviceId: String,
    signaturePublicKey: Data,
    authGeneration: Int64,
    bindingNonce: String
  ) throws -> Data {
    let envelope = RawV2OfferFixture(
      version: 2,
      offer: rawOffer,
      device: MLSQrRendezvousDeviceIdentity(
        deviceId: deviceId,
        signaturePublicKey: signaturePublicKey,
        authGeneration: authGeneration
      ),
      nonce: bindingNonce
    )
    var framed = Data("CBRV2\0".utf8)
    try framed.append(JSONEncoder().encode(envelope))
    return framed
  }

  @Test("v1 offer passthrough returns nil verified identity; v2 returns verified identity")
  func offerPayloadVersioningAndVerifiedReturn() throws {
    let v1Encoded = try MLSQrRendezvousOfferPayload.encode(offerBytes: Self.rawOffer, deviceIdentity: nil)
    #expect(v1Encoded == Self.rawOffer)
    let v1Decoded = try MLSQrRendezvousOfferPayload.decode(v1Encoded)
    #expect(v1Decoded.version == 1)
    #expect(v1Decoded.offerBytes == Self.rawOffer)
    #expect(v1Decoded.deviceIdentity == nil)
    let v1Verified = try MLSQrRendezvousOfferPayload.verifyIntegrity(
      decoded: v1Decoded,
      requestedJkt: Self.makeNonce(0x11)
    )
    #expect(v1Verified == nil)

    let pubKey = Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
    let identity = MLSQrRendezvousDeviceIdentity(
      deviceId: Self.validDeviceId,
      signaturePublicKey: pubKey,
      authGeneration: 1
    )
    let nonce = Self.makeNonce(0x22)
    let jkt = MLSQrRendezvousOfferPayload.boundJkt(bindingNonce: nonce, deviceIdentity: identity)
    #expect(jkt.count == 43)

    let v2Encoded = try MLSQrRendezvousOfferPayload.encode(
      offerBytes: Self.rawOffer,
      deviceIdentity: identity,
      bindingNonce: nonce
    )
    let v2Decoded = try MLSQrRendezvousOfferPayload.decode(v2Encoded)
    #expect(v2Decoded.version == 2)
    #expect(v2Decoded.offerBytes == Self.rawOffer)
    let v2Verified = try MLSQrRendezvousOfferPayload.verifyIntegrity(decoded: v2Decoded, requestedJkt: jkt)
    #expect(v2Verified == identity)
  }

  @Test("encode and decode reject generation 0, uppercase UUID, and non-UUID")
  func encodeAndDecodeRejectInvalidDeviceIdentityInputs() throws {
    let pubKey = Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
    let nonce = Self.makeNonce(0x33)

    try Self.assertInvalidIdentity(
      MLSQrRendezvousDeviceIdentity(deviceId: Self.validDeviceId, signaturePublicKey: pubKey, authGeneration: 0),
      nonce: nonce
    )
    try Self.assertInvalidIdentity(
      MLSQrRendezvousDeviceIdentity(deviceId: Self.validDeviceId.uppercased(), signaturePublicKey: pubKey, authGeneration: 1),
      nonce: nonce
    )
    try Self.assertInvalidIdentity(
      MLSQrRendezvousDeviceIdentity(deviceId: "not-a-uuid", signaturePublicKey: pubKey, authGeneration: 1),
      nonce: nonce
    )
    try Self.assertInvalidIdentity(
      MLSQrRendezvousDeviceIdentity(
        deviceId: "12345678-1234-1123-8123-123456789abc",
        signaturePublicKey: pubKey,
        authGeneration: 1
      ),
      nonce: nonce
    )
  }

  @Test("encode and decode reject invalid or whitespace-padded bindingNonce without trimming")
  func encodeAndDecodeRejectInvalidBindingNonce() throws {
    let pubKey = Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
    let identity = MLSQrRendezvousDeviceIdentity(
      deviceId: Self.validDeviceId,
      signaturePublicKey: pubKey,
      authGeneration: 1
    )
    let validNonce = Self.makeNonce(0x44)

    try Self.assertInvalidNonce("", identity: identity)
    try Self.assertInvalidNonce(" \(validNonce)", identity: identity)
    try Self.assertInvalidNonce("\(validNonce)\n", identity: identity)
    try Self.assertInvalidNonce(Data(repeating: 0x44, count: 32).base64EncodedString(), identity: identity)
    try Self.assertInvalidNonce(
      MLSQrRendezvousOfferPayload.base64URLEncode(Data(repeating: 0x44, count: 31)),
      identity: identity
    )
    try Self.assertInvalidNonce(
      MLSQrRendezvousOfferPayload.base64URLEncode(Data(repeating: 0x44, count: 33)),
      identity: identity
    )
  }

  @Test("Mutating device ID, key, generation, or nonce in a framed offer each fails verifyIntegrity")
  func verifyIntegrityRejectsAnyMutatedField() throws {
    let originalKey = Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
    let otherKey = Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
    let originalIdentity = MLSQrRendezvousDeviceIdentity(
      deviceId: Self.validDeviceId,
      signaturePublicKey: originalKey,
      authGeneration: 1
    )
    let originalNonce = Self.makeNonce(0x55)
    let expectedJkt = MLSQrRendezvousOfferPayload.boundJkt(
      bindingNonce: originalNonce,
      deviceIdentity: originalIdentity
    )

    try Self.assertIntegrityMismatch(
      identity: MLSQrRendezvousDeviceIdentity(deviceId: Self.otherDeviceId, signaturePublicKey: originalKey, authGeneration: 1),
      nonce: originalNonce,
      expectedJkt: expectedJkt
    )
    try Self.assertIntegrityMismatch(
      identity: MLSQrRendezvousDeviceIdentity(deviceId: Self.validDeviceId, signaturePublicKey: otherKey, authGeneration: 1),
      nonce: originalNonce,
      expectedJkt: expectedJkt
    )
    try Self.assertIntegrityMismatch(
      identity: MLSQrRendezvousDeviceIdentity(deviceId: Self.validDeviceId, signaturePublicKey: originalKey, authGeneration: 2),
      nonce: originalNonce,
      expectedJkt: expectedJkt
    )
    try Self.assertIntegrityMismatch(
      identity: originalIdentity,
      nonce: Self.makeNonce(0x66),
      expectedJkt: expectedJkt
    )
  }

  @Test("Stripping CBRV2 envelope fails closed under minimumVersion 2 and v2-marked requestedJkt")
  func verifyIntegrityRejectsStrippedV2Downgrade() throws {
    let pubKey = Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
    let identity = MLSQrRendezvousDeviceIdentity(
      deviceId: Self.validDeviceId,
      signaturePublicKey: pubKey,
      authGeneration: 1
    )
    let nonce = Self.makeNonce(0x77)
    let jkt = MLSQrRendezvousOfferPayload.boundJkt(bindingNonce: nonce, deviceIdentity: identity)

    let v2Encoded = try MLSQrRendezvousOfferPayload.encode(
      offerBytes: Self.rawOffer,
      deviceIdentity: identity,
      bindingNonce: nonce
    )
    let v2Decoded = try MLSQrRendezvousOfferPayload.decode(v2Encoded, minimumVersion: 2)
    let verified = try MLSQrRendezvousOfferPayload.verifyIntegrity(
      decoded: v2Decoded,
      requestedJkt: jkt,
      minimumVersion: 2
    )
    #expect(verified == identity)

    let v2MarkedJkt = "\(MLSQrRendezvousOfferPayload.v2JktPrefix)\(jkt)"
    #expect(MLSQrRendezvousOfferPayload.isV2MarkedJkt(v2MarkedJkt))
    let verifiedWithPrefix = try MLSQrRendezvousOfferPayload.verifyIntegrity(
      decoded: v2Decoded,
      requestedJkt: v2MarkedJkt
    )
    #expect(verifiedWithPrefix == identity)

    // Simulate a malicious relay stripping the CBRV2\0 wrapper and serving only the inner offerBytes.
    let strippedDecoded = try MLSQrRendezvousOfferPayload.decode(v2Decoded.offerBytes)
    #expect(strippedDecoded.version == 1)

    #expect(throws: MLSQrRendezvousOfferPayload.PayloadError.versionDowngrade(received: 1, minimumRequired: 2)) {
      _ = try MLSQrRendezvousOfferPayload.verifyIntegrity(
        decoded: strippedDecoded,
        requestedJkt: jkt,
        minimumVersion: 2
      )
    }

    #expect(throws: MLSQrRendezvousOfferPayload.PayloadError.versionDowngrade(received: 1, minimumRequired: 2)) {
      _ = try MLSQrRendezvousOfferPayload.verifyIntegrity(
        decoded: strippedDecoded,
        requestedJkt: v2MarkedJkt
      )
    }

    #expect(throws: MLSQrRendezvousOfferPayload.PayloadError.versionDowngrade(received: 1, minimumRequired: 2)) {
      _ = try MLSQrRendezvousOfferPayload.decode(v2Decoded.offerBytes, minimumVersion: 2)
    }
  }

  @Test("PartridgeSiblingLeafApprovalAssembly extracts valid 64-byte signature and rejects malformed certs")
  func siblingLeafApprovalAssemblyValidation() throws {
    let rawSig = Data(repeating: 0x5A, count: 64)
    let expectedSig = MLSQrRendezvousOfferPayload.base64URLEncode(rawSig)
    let validCertJSON = #"{"$type":"blue.catbird.chat.defs#siblingLeafApproval","signature":{"$bytes":"\#(rawSig.base64EncodedString())"}}"#

    let approval = try PartridgeSiblingLeafApprovalAssembly.assemble(siblingLeafCertJson: validCertJSON)
    #expect(approval.siblingLeafCertJson == validCertJSON)
    #expect(approval.siblingApproveSig == expectedSig)
    #expect(approval.siblingApproveSig.count == 86)

    #expect(throws: PartridgeSiblingLeafApprovalError.emptySiblingLeafCertificate) {
      _ = try PartridgeSiblingLeafApprovalAssembly.assemble(siblingLeafCertJson: "   ")
    }

    let shortSig = Data(repeating: 0x5A, count: 63).base64EncodedString()
    Self.assertMalformedCertificate("not-json")
    Self.assertMalformedCertificate(#"{"$type":"blue.catbird.chat.defs#siblingLeafApproval"}"#)
    Self.assertMalformedCertificate(
      #"{"$type":"blue.catbird.chat.defs#siblingLeafApproval","approverSignature":{"$bytes":"\#(rawSig.base64EncodedString())"}}"#
    )
    Self.assertMalformedCertificate(
      #"{"$type":"blue.catbird.chat.defs#siblingLeafApproval","signature":"\#(rawSig.base64EncodedString())"}"#
    )
    Self.assertMalformedCertificate(
      #"{"$type":"blue.catbird.chat.defs#siblingLeafApproval","signature":{"$bytes":"\#(shortSig)"}}"#
    )
    Self.assertMalformedCertificate(
      #"{"$type":"blue.catbird.chat.defs#siblingLeafApproval","signature":{"$bytes":"not!valid!base64"}}"#
    )
  }
}

private extension MLSQrRendezvousHandoffTests {
  static func assertInvalidIdentity(
    _ invalid: MLSQrRendezvousDeviceIdentity,
    nonce: String
  ) throws {
    #expect(throws: MLSQrRendezvousOfferPayload.PayloadError.invalidDeviceIdentity) {
      _ = try MLSQrRendezvousOfferPayload.encode(
        offerBytes: rawOffer,
        deviceIdentity: invalid,
        bindingNonce: nonce
      )
    }
    let rawFrame = try makeRawV2Frame(
      deviceId: invalid.deviceId,
      signaturePublicKey: invalid.signaturePublicKey,
      authGeneration: invalid.authGeneration,
      bindingNonce: nonce
    )
    #expect(throws: MLSQrRendezvousOfferPayload.PayloadError.invalidDeviceIdentity) {
      _ = try MLSQrRendezvousOfferPayload.decode(rawFrame)
    }
  }

  static func assertInvalidNonce(
    _ badNonce: String,
    identity: MLSQrRendezvousDeviceIdentity
  ) throws {
    #expect(throws: MLSQrRendezvousOfferPayload.PayloadError.invalidBindingNonce) {
      _ = try MLSQrRendezvousOfferPayload.encode(
        offerBytes: rawOffer,
        deviceIdentity: identity,
        bindingNonce: badNonce
      )
    }
    let rawFrame = try makeRawV2Frame(
      deviceId: identity.deviceId,
      signaturePublicKey: identity.signaturePublicKey,
      authGeneration: identity.authGeneration,
      bindingNonce: badNonce
    )
    #expect(throws: MLSQrRendezvousOfferPayload.PayloadError.invalidBindingNonce) {
      _ = try MLSQrRendezvousOfferPayload.decode(rawFrame)
    }
  }

  static func assertIntegrityMismatch(
    identity: MLSQrRendezvousDeviceIdentity,
    nonce: String,
    expectedJkt: String
  ) throws {
    let tamperedFrame = try MLSQrRendezvousOfferPayload.encode(
      offerBytes: rawOffer,
      deviceIdentity: identity,
      bindingNonce: nonce
    )
    let decoded = try MLSQrRendezvousOfferPayload.decode(tamperedFrame)
    #expect(throws: MLSQrRendezvousOfferPayload.PayloadError.integrityMismatch) {
      _ = try MLSQrRendezvousOfferPayload.verifyIntegrity(decoded: decoded, requestedJkt: expectedJkt)
    }
  }

  static func assertMalformedCertificate(_ certJSON: String) {
    #expect(throws: PartridgeSiblingLeafApprovalError.malformedSiblingLeafCertificate) {
      _ = try PartridgeSiblingLeafApprovalAssembly.assemble(siblingLeafCertJson: certJSON)
    }
  }
}

private struct RawV2OfferFixture: Encodable {
  let version: Int
  let offer: Data
  let device: MLSQrRendezvousDeviceIdentity
  let nonce: String

  enum CodingKeys: String, CodingKey {
    case version = "v"
    case offer
    case device
    case nonce
  }
}
