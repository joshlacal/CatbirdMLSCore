import CatbirdMLS
@testable import CatbirdMLSCore
import CryptoKit
import Foundation
import Testing

@Suite("Partridge Hardening, Push DeviceAdded & P2 QR Rendezvous Tests")
struct PartridgeHardeningAndQRTests {
  @Test("MLSAppGroupStorage.requiredSpacesScopes uses blue.catbird.partridge.* including inviteLinkSecret and mailboxKeys CRUD")
  func requiredSpacesScopesUsesPartridgeNamespace() {
    let scopes = MLSAppGroupStorage.requiredSpacesScopes
    #expect(!scopes.contains(where: { $0.contains("blue.catbird.labyrinth") }))
    #expect(scopes.contains("repo:blue.catbird.partridge.mailboxKeys"))

    let mailbox = scopes.first { $0.hasPrefix("space:blue.catbird.partridge.mailbox?") }
    #expect(mailbox != nil)
    #expect(mailbox?.contains("collection=blue.catbird.partridge.inviteLinkSecret") == true)
    #expect(mailbox?.contains("collection=blue.catbird.partridge.virtualDevice") == true)

    let conversation = scopes.first { $0.hasPrefix("space:blue.catbird.partridge.conversation?") }
    #expect(conversation != nil)
    #expect(conversation?.contains("collection=blue.catbird.partridge.mek") == true)
  }

  private final class NoopPushKeystore: PushKeystore, @unchecked Sendable {
    func loadDbKey(accountDidHash _: String) throws -> Data {
      Data(repeating: 0x01, count: 32)
    }

    func loadSignatureKeypair(keyId _: String) throws -> Data? {
      nil
    }

    func loadCachedChatDpopToken(accountDidHash _: String) throws -> String? {
      nil
    }
  }

  @Test("MLSPushExtensionProcessor routes all DeviceAdded wake variants through Rust without touching SQLite")
  func deviceAddedWakeVariantsRouteThroughRustProcessor() throws {
    let accountHash = try MLSAppGroupStorage.accountDidHash(for: "did:plc:alicepartridge0000000000")
    let tempDir = FileManager.default.temporaryDirectory
      .appendingPathComponent("partridge-push-test-\(UUID().uuidString)", isDirectory: true)
    let newDeviceId = "12345678-1234-4123-8123-123456789abc"
    let keystore = NoopPushKeystore()

    for rawKind in ["deviceAdded", "device_added", "device-added", "mls_device_added"] {
      let userInfo: [AnyHashable: Any] = ["kind": rawKind, "conversation_id": newDeviceId, "generation": 0, "entry_seq": 1, "message_id": "", "recipient_account_hash": accountHash, "fetch_required": false]
      let decoded = MLSPushExtensionProcessor.decodePushWakePayload(from: userInfo)
      let wake = try #require(decoded, "Expected decodePushWakePayload to accept \(rawKind)")
      #expect(MLSPushExtensionProcessor.isDeviceAddedWake(wake))

      let preview = MLSPushExtensionProcessor.process(
        storageRoot: tempDir,
        accountDidHash: accountHash,
        keystore: keystore,
        transport: nil,
        wake: wake,
        postDarwinNotification: false
      )
      #expect(!preview.fallbackGeneric)
      #expect(preview.groupTitle == "New device on your account")
      #expect(preview.body.contains("open Catbird to remove it"))
      #expect(preview.conversationId == newDeviceId)
    }
  }

  private static func makePartridgeHandoffBundle() -> RendezvousHandoffBundle {
    RendezvousHandoffBundle(
      v: 1,
      did: "did:plc:alicepartridge0000000000",
      issuer: nil,
      tokenEndpoint: nil,
      delegatedAuthCode: nil,
      scope: nil,
      appHandoff: PartridgeAppHandoff(
        partridgeEpochRoot: Data(repeating: 0xAA, count: 32).base64EncodedString(),
        siblingApproveSig: Data(repeating: 0xBB, count: 64).base64EncodedString(),
        siblingLeafCertJson: #"{"$type":"blue.catbird.chat.defs#siblingLeafApproval"}"#
      )
    )
  }

  @Test("P2 hybrid-PQ QR rendezvous 3-stage roundtrip derives matching 2-digit check code and rejects wrong code")
  func qrRendezvousHybridPQRoundtripAndCheckCodeEnforcement() throws {
    let jkt = String(repeating: "A", count: 43)
    let initiator = try QrRendezvousInitiatorHandle.start(
      jktNew: jkt,
      clientId: "https://catbird.blue/oauth-client-metadata.json",
      deviceLabel: "iPhone 17 Pro (iOS)"
    )
    let offerBytes = try initiator.offerBytes()
    let channelUrl = "https://chat.catbird.blue/rendezvous/0123456789abcdef0123456789abcdef"
    let qrJson = try initiator.qrPayloadJson(channelUrl: channelUrl)

    let parsed = try MLSClientCoordinator.parseQrRendezvousPayload(qrJson)
    #expect(parsed.v == 1)
    #expect(parsed.r == channelUrl)
    #expect(!parsed.k.isEmpty)

    let responder = try QrRendezvousResponderHandle.acceptOffer(qrJson: qrJson, offerBytes: offerBytes)
    #expect(try responder.requestedJkt() == jkt)
    #expect(try responder.deviceLabel() == "iPhone 17 Pro (iOS)")

    let initiatorCheckCode = try initiator.acceptKemReply(kemAcceptBytes: responder.kemAcceptBytes())
    let responderCheckCode = try responder.checkCode()
    #expect(initiatorCheckCode.count == 2)
    #expect(initiatorCheckCode == responderCheckCode)

    let bundle = Self.makePartridgeHandoffBundle()

    // Wrong 2-digit check code must throw and consume/zeroize the responder handle (anti-brute-force).
    let wrongResponder = try QrRendezvousResponderHandle.acceptOffer(qrJson: qrJson, offerBytes: offerBytes)
    let wrongExpected = try wrongResponder.checkCode()
    let wrongCode = wrongExpected == "00" ? "01" : "00"
    #expect(throws: Error.self) {
      _ = try wrongResponder.sealConfirmedHandoff(enteredCheckCode: wrongCode, bundle: bundle)
    }
    // Second attempt on the consumed responder must fail even with the right code.
    #expect(throws: Error.self) {
      _ = try wrongResponder.sealConfirmedHandoff(enteredCheckCode: wrongExpected, bundle: bundle)
    }

    // Matching check code seals Stage 3 and initiator decrypts the exact handoff bundle.
    let stage3 = try responder.sealConfirmedHandoff(enteredCheckCode: responderCheckCode, bundle: bundle)
    let opened = try initiator.finishHandoff(handoffFrameBytes: stage3)
    #expect(opened == bundle)
  }

  @Test("MLSQrRendezvousClient rejects non-HTTPS, loopback, and oversized relay requests")
  func qrRendezvousClientSSRFAndSizeGuards() async throws {
    let client = MLSQrRendezvousClient()
    let insecureRelayURL = try #require(URL(string: "http://chat.catbird.blue"))
    let loopbackChannelURL = try #require(URL(string: "https://127.0.0.1/rendezvous/abc"))
    let validRelayURL = try #require(URL(string: "https://chat.catbird.blue"))

    do {
      _ = try await client.createChannel(
        relayBaseURL: insecureRelayURL,
        offerBytes: Data("{}".utf8)
      )
      Issue.record("Expected invalidRelayURL for HTTP relayBaseURL")
    } catch let error as MLSQrRendezvousClient.RelayError {
      if case .invalidRelayURL = error {
        // expected
      } else {
        Issue.record("Expected invalidRelayURL, got \(error)")
      }
    } catch {
      Issue.record("Unexpected error: \(error)")
    }

    do {
      _ = try await client.fetchChannel(
        url: loopbackChannelURL,
        ifNoneMatch: nil
      )
      Issue.record("Expected invalidRelayURL for loopback channel URL")
    } catch let error as MLSQrRendezvousClient.RelayError {
      if case .invalidRelayURL = error {
        // expected
      } else {
        Issue.record("Expected invalidRelayURL, got \(error)")
      }
    } catch {
      Issue.record("Unexpected error: \(error)")
    }

    do {
      _ = try await client.createChannel(
        relayBaseURL: validRelayURL,
        offerBytes: Data(repeating: 0x41, count: MLSQrRendezvousClient.maxFrameBytes + 1)
      )
      Issue.record("Expected invalidFrameSize for oversized offer")
    } catch let error as MLSQrRendezvousClient.RelayError {
      #expect(error == .invalidFrameSize(MLSQrRendezvousClient.maxFrameBytes + 1))
    } catch {
      Issue.record("Unexpected error: \(error)")
    }
  }

  @Test("MLSSystemMessagePresentation formats P0 S4 security system message kinds")
  func securitySystemMessageFormatting() {
    let unrecognized = MLSMessagePayload(
      version: 1,
      messageType: .system,
      text: "device.unrecognized_own"
    )
    #expect(MLSSystemMessagePresentation.text(unrecognized).contains("unrecognized device"))

    let ownLeaf = MLSMessagePayload(
      version: 1,
      messageType: .system,
      text: "leaf.unexpected_own"
    )
    #expect(MLSSystemMessagePresentation.text(ownLeaf).contains("unrecognized device"))

    let peerDev = MLSMessagePayload(
      version: 1,
      messageType: .system,
      text: "leaf.peer_device_added"
    )
    #expect(MLSSystemMessagePresentation.text(peerDev).contains("new device"))

    let peerKey = MLSMessagePayload(
      version: 1,
      messageType: .system,
      text: "peer.identity_key_changed"
    )
    #expect(MLSSystemMessagePresentation.text(peerKey).contains("safety key changed"))
  }

  @Test("MLSQrRendezvousOfferPayload v2 roundtrips device identity, verifies bound jkt, and preserves v1 compatibility")
  func qrRendezvousOfferPayloadVersioningAndIntegrity() throws {
    let rawOffer = Data("opaque-stage1-hybrid-pq-offer".utf8)
    let v1Encoded = try MLSQrRendezvousOfferPayload.encode(offerBytes: rawOffer, deviceIdentity: nil)
    #expect(v1Encoded == rawOffer)
    let v1Decoded = try MLSQrRendezvousOfferPayload.decode(v1Encoded)
    #expect(v1Decoded.version == 1)
    #expect(v1Decoded.offerBytes == rawOffer)
    #expect(v1Decoded.deviceIdentity == nil)
    try MLSQrRendezvousOfferPayload.verifyIntegrity(decoded: v1Decoded, requestedJkt: String(repeating: "A", count: 43))

    let pubKey = Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
    let identity = MLSQrRendezvousDeviceIdentity(
      deviceId: "12345678-1234-4123-8123-123456789abc",
      signaturePublicKey: pubKey,
      authGeneration: 1
    )
    let nonce = String(repeating: "B", count: 43)
    let jkt = MLSQrRendezvousOfferPayload.boundJkt(bindingNonce: nonce, deviceIdentity: identity)
    #expect(jkt.count == 43)

    let v2Encoded = try MLSQrRendezvousOfferPayload.encode(
      offerBytes: rawOffer,
      deviceIdentity: identity,
      bindingNonce: nonce
    )
    let v2Decoded = try MLSQrRendezvousOfferPayload.decode(v2Encoded)
    #expect(v2Decoded.version == 2)
    #expect(v2Decoded.offerBytes == rawOffer)
    #expect(v2Decoded.deviceIdentity == identity)
    try MLSQrRendezvousOfferPayload.verifyIntegrity(decoded: v2Decoded, requestedJkt: jkt)

    #expect(throws: MLSQrRendezvousOfferPayload.PayloadError.integrityMismatch) {
      try MLSQrRendezvousOfferPayload.verifyIntegrity(
        decoded: v2Decoded,
        requestedJkt: String(repeating: "C", count: 43)
      )
    }
  }

  @Test("PartridgeAppHandoffAssembly extracts siblingApproveSig and derives 32-byte base64url partridgeEpochRoot")
  func partridgeAppHandoffAssemblyExtractsSignatureAndEpochRoot() throws {
    let rawSig = Data(repeating: 0x5A, count: 64)
    let expectedSig = MLSQrRendezvousOfferPayload.base64URLEncode(rawSig)
    let certJSON = #"{"$type":"blue.catbird.chat.defs#siblingLeafApproval","signature":{"$bytes":"\#(rawSig.base64EncodedString())"}}"#

    let handoff = try PartridgeAppHandoffAssembly.assemble(
      siblingLeafCertJson: certJSON,
      accountDidHash: String(repeating: "a", count: 64),
      epochSeq: 7,
      recoveryGeneration: 2
    )
    #expect(handoff.siblingLeafCertJson == certJSON)
    #expect(handoff.siblingApproveSig == expectedSig)
    #expect(handoff.partridgeEpochRoot.count == 43)
    #expect(!handoff.partridgeEpochRoot.contains("="))

    #expect(throws: PartridgeAppHandoffBuilderError.emptySiblingLeafCertificate) {
      _ = try PartridgeAppHandoffAssembly.assemble(
        siblingLeafCertJson: "   ",
        accountDidHash: String(repeating: "a", count: 64),
        epochSeq: 1
      )
    }
    #expect(throws: PartridgeAppHandoffBuilderError.malformedSiblingLeafCertificate) {
      _ = try PartridgeAppHandoffAssembly.assemble(
        siblingLeafCertJson: "not-json",
        accountDidHash: String(repeating: "a", count: 64),
        epochSeq: 1
      )
    }
  }
}
