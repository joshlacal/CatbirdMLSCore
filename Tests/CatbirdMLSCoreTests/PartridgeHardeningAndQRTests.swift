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
}

@Suite("MLSQrRendezvousClient Same-Origin Pinning & Path Validation Tests", .serialized)
struct MLSQrRendezvousClientOriginPinningTests {
  private static let trustedRelay = URL(string: "https://chat.catbird.blue")!
  private static let channelID = "0123456789abcdef0123456789abcdef"

  private static func makeStubSession() -> URLSession {
    let config = URLSessionConfiguration.ephemeral
    config.protocolClasses = [RelayOriginStubURLProtocol.self]
    return URLSession(configuration: config)
  }

  private static func createResponseJSON(id: String, url: String) -> Data {
    let payload = #"{"id":"\#(id)","url":"\#(url)","expires_in":180,"etag":"\"1\""}"#
    return Data(payload.utf8)
  }

  @Test("createChannel rejects cross-origin host, scheme, port, protocol-relative, bad path, traversal, query, and fragment URLs")
  func createChannelRejectsUntrustedOrMalformedChannelURLs() async throws {
    let session = Self.makeStubSession()
    defer { session.invalidateAndCancel() }
    let client = MLSQrRendezvousClient(session: session)

    let rejectedURLs = [
      "https://evil.example/rendezvous/\(Self.channelID)",
      "http://chat.catbird.blue/rendezvous/\(Self.channelID)",
      "https://chat.catbird.blue:8443/rendezvous/\(Self.channelID)",
      "//evil.example/rendezvous/\(Self.channelID)",
      "https://chat.catbird.blue/other/\(Self.channelID)",
      "/api/rendezvous/\(Self.channelID)",
      "https://chat.catbird.blue/rendezvous/differentid",
      "/rendezvous/../rendezvous/\(Self.channelID)",
      "/rendezvous/\(Self.channelID)/extra",
      "/rendezvous/\(Self.channelID)?leak=1",
      "/rendezvous/\(Self.channelID)#frag",
      "https://user:pass@chat.catbird.blue/rendezvous/\(Self.channelID)",
    ]

    for rawURL in rejectedURLs {
      RelayOriginStubURLProtocol.configure(
        statusCode: 201,
        body: Self.createResponseJSON(id: Self.channelID, url: rawURL)
      )
      do {
        _ = try await client.createChannel(
          relayBaseURL: Self.trustedRelay,
          offerBytes: Data("opaque-offer".utf8)
        )
        Issue.record("Expected invalidRelayURL for returned channel URL: \(rawURL)")
      } catch let error as MLSQrRendezvousClient.RelayError {
        if case .invalidRelayURL = error {
          // expected
        } else {
          Issue.record("Expected invalidRelayURL for \(rawURL), got \(error)")
        }
      } catch {
        Issue.record("Unexpected error for \(rawURL): \(error)")
      }
    }
  }

  @Test("createChannel accepts relative /rendezvous/<id> and same-origin absolute URLs including loopback testing mode")
  func createChannelAcceptsSameOriginChannelURLs() async throws {
    let session = Self.makeStubSession()
    defer { session.invalidateAndCancel() }

    let client = MLSQrRendezvousClient(session: session)
    for rawURL in [
      "/rendezvous/\(Self.channelID)",
      "https://chat.catbird.blue/rendezvous/\(Self.channelID)",
    ] {
      RelayOriginStubURLProtocol.configure(
        statusCode: 201,
        body: Self.createResponseJSON(id: Self.channelID, url: rawURL)
      )
      let created = try await client.createChannel(
        relayBaseURL: Self.trustedRelay,
        offerBytes: Data("opaque-offer".utf8)
      )
      #expect(created.id == Self.channelID)
      #expect(created.url.absoluteString == "https://chat.catbird.blue/rendezvous/\(Self.channelID)")
    }

    let loopbackBase = try #require(URL(string: "http://127.0.0.1:8080"))
    let loopbackClient = MLSQrRendezvousClient(session: session, allowLoopbackForTesting: true)
    RelayOriginStubURLProtocol.configure(
      statusCode: 201,
      body: Self.createResponseJSON(
        id: Self.channelID,
        url: "http://127.0.0.1:8080/rendezvous/\(Self.channelID)"
      )
    )
    let loopbackCreated = try await loopbackClient.createChannel(
      relayBaseURL: loopbackBase,
      offerBytes: Data("opaque-offer".utf8)
    )
    #expect(loopbackCreated.url.absoluteString == "http://127.0.0.1:8080/rendezvous/\(Self.channelID)")

    RelayOriginStubURLProtocol.configure(
      statusCode: 201,
      body: Self.createResponseJSON(
        id: Self.channelID,
        url: "http://127.0.0.1:9090/rendezvous/\(Self.channelID)"
      )
    )
    do {
      _ = try await loopbackClient.createChannel(
        relayBaseURL: loopbackBase,
        offerBytes: Data("opaque-offer".utf8)
      )
      Issue.record("Expected invalidRelayURL for different loopback port")
    } catch let error as MLSQrRendezvousClient.RelayError {
      if case .invalidRelayURL = error {
        // expected
      } else {
        Issue.record("Expected invalidRelayURL, got \(error)")
      }
    }
  }

  @Test("fetchChannel, putChannel, and deleteChannel reject cross-origin and invalid-path URLs before issuing requests")
  func channelOperationsEnforceAllowedRelayOriginsBeforeNetwork() async throws {
    let session = Self.makeStubSession()
    defer { session.invalidateAndCancel() }
    let pinnedClient = MLSQrRendezvousClient(
      session: session,
      allowedRelayOrigins: [Self.trustedRelay]
    )
    let unpinnedClient = MLSQrRendezvousClient(session: session)

    let foreignChannel = try #require(URL(string: "https://evil.example/rendezvous/\(Self.channelID)"))
    let badPathChannel = try #require(URL(string: "https://chat.catbird.blue/not-rendezvous/\(Self.channelID)"))

    RelayOriginStubURLProtocol.configure(statusCode: 200, body: Data("ok".utf8))

    for badURL in [foreignChannel, badPathChannel] {
      do {
        _ = try await pinnedClient.fetchChannel(url: badURL)
        Issue.record("Expected fetchChannel to reject \(badURL)")
      } catch let error as MLSQrRendezvousClient.RelayError {
        if case .invalidRelayURL = error {
          // expected
        } else {
          Issue.record("Expected invalidRelayURL, got \(error)")
        }
      }

      do {
        _ = try await pinnedClient.putChannel(url: badURL, payload: Data("frame".utf8))
        Issue.record("Expected putChannel to reject \(badURL)")
      } catch let error as MLSQrRendezvousClient.RelayError {
        if case .invalidRelayURL = error {
          // expected
        } else {
          Issue.record("Expected invalidRelayURL, got \(error)")
        }
      }

      await pinnedClient.deleteChannel(url: badURL)
    }

    do {
      _ = try await unpinnedClient.fetchChannel(
        url: foreignChannel,
        allowedRelayOrigins: [Self.trustedRelay]
      )
      Issue.record("Expected per-call allowedRelayOrigins to reject foreign host")
    } catch let error as MLSQrRendezvousClient.RelayError {
      if case .invalidRelayURL = error {
        // expected
      } else {
        Issue.record("Expected invalidRelayURL, got \(error)")
      }
    }

    #expect(RelayOriginStubURLProtocol.requestCount == 0)
  }
}

private final class RelayOriginStubURLProtocol: URLProtocol, @unchecked Sendable {
  private static let lock = NSLock()
  private nonisolated(unsafe) static var statusCode = 200
  private nonisolated(unsafe) static var body = Data()
  private nonisolated(unsafe) static var count = 0

  static var requestCount: Int {
    lock.withLock { count }
  }

  static func configure(statusCode: Int, body: Data) {
    lock.withLock {
      self.statusCode = statusCode
      self.body = body
      self.count = 0
    }
  }

  override static func canInit(with _: URLRequest) -> Bool {
    true
  }

  override static func canonicalRequest(for request: URLRequest) -> URLRequest {
    request
  }

  override func startLoading() {
    let (status, payload) = Self.lock.withLock {
      Self.count += 1
      return (Self.statusCode, Self.body)
    }
    guard let url = request.url,
          let response = HTTPURLResponse(
            url: url,
            statusCode: status,
            httpVersion: "HTTP/1.1",
            headerFields: ["Content-Type": "application/json"]
          )
    else {
      client?.urlProtocol(self, didFailWithError: URLError(.badURL))
      return
    }
    client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
    client?.urlProtocol(self, didLoad: payload)
    client?.urlProtocolDidFinishLoading(self)
  }

  override func stopLoading() {}
}
