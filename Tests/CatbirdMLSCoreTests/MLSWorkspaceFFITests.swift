// SwiftFormat adds the trailing commas that this rule rejects.
// swiftlint:disable trailing_comma
@testable import CatbirdMLSCore
import Foundation
import Testing

private final class WorkspaceFFIMockKeyStore: PlatformKeyStore, @unchecked Sendable {
  private let lock = NSLock()
  private var dbKeys: [String: Data] = [:]
  private var sigKeys: [String: Data] = [:]
  private var dpopTokens: [String: String] = [:]

  func loadOrCreateDbKey(accountDidHash: String) throws -> Data {
    lock.lock()
    defer { lock.unlock() }
    if let existing = dbKeys[accountDidHash] {
      return existing
    }
    let fresh = Data(repeating: 0x42, count: 32)
    dbKeys[accountDidHash] = fresh
    return fresh
  }

  func loadSignatureKeypair(keyId: String) throws -> Data? {
    lock.lock()
    defer { lock.unlock() }
    return sigKeys[keyId]
  }

  func storeSignatureKeypair(keyId: String, keypairBytes: Data) throws {
    lock.lock()
    defer { lock.unlock() }
    sigKeys[keyId] = keypairBytes
  }

  func deleteAccountKeys(accountDidHash: String) throws {
    lock.lock()
    defer { lock.unlock() }
    dbKeys.removeValue(forKey: accountDidHash)
    dpopTokens.removeValue(forKey: accountDidHash)
  }

  func loadCachedChatDpopToken(accountDidHash: String) throws -> String? {
    lock.lock()
    defer { lock.unlock() }
    return dpopTokens[accountDidHash]
  }

  func storeCachedChatDpopToken(accountDidHash: String, token: String, expiresAtMs _: Int64) throws {
    lock.lock()
    defer { lock.unlock() }
    dpopTokens[accountDidHash] = token
  }
}

private final class WorkspaceFFIMockTransport: PlatformTransport, @unchecked Sendable {
  func executeHttp(request _: PlatformHttpRequest) throws -> PlatformHttpResponse {
    PlatformHttpResponse(status: 404, headers: [], body: Data())
  }

  func connectRealtimeStream(homeDsEndpoint _: String, cursorSeq _: Int64?) throws {}

  func disconnectRealtimeStream() throws {}
}

struct MLSWorkspaceFFITests {
  @Test func sessionIdentityRoutingEnforcesPersonalMlsBoundary() throws {
    let personal = SessionIdentityContext(
      sessionDid: "did:plc:alice",
      approvingMemberDid: nil
    )
    let personalRouting = try MLSClientCoordinator.resolveMlsActorIdentity(session: personal)
    #expect(personalRouting == .personalAccount(actorDid: "did:plc:alice"))
    let actor = try MLSClientCoordinator.requirePersonalMlsIdentity(session: personal)
    #expect(actor == "did:plc:alice")

    let groupSession = SessionIdentityContext(
      sessionDid: "did:plc:grp123",
      approvingMemberDid: "did:plc:alice"
    )
    let groupRouting = try MLSClientCoordinator.resolveMlsActorIdentity(session: groupSession)
    #expect(
      groupRouting == .routeToApprovingMember(
        groupDid: "did:plc:grp123",
        memberDid: "did:plc:alice"
      )
    )
    #expect(throws: Error.self) {
      _ = try MLSClientCoordinator.requirePersonalMlsIdentity(session: groupSession)
    }
  }

  @Test func workspaceBindingValidationAcceptsValidAndRejectsMismatchedAuthority() throws {
    let valid = WorkspaceBinding(
      groupDid: "did:plc:grp123",
      channelSpaceUri: "at:space/did:plc:grp123/blue.catbird.chat.channels/default",
      channelRkey: "3k2a1b2c3d4e5",
      channelMode: "mls",
      historyPolicy: .fromJoin,
      postPolicy: .moderatorsAndAdmins,
      predecessorConversationId: nil
    )
    try MLSClientCoordinator.validateWorkspaceBinding(valid)

    let spoofed = WorkspaceBinding(
      groupDid: "did:plc:grp123",
      channelSpaceUri: "at:space/did:plc:evil999/blue.catbird.chat.channels/default",
      channelRkey: "3k2a1b2c3d4e5",
      channelMode: "mls",
      historyPolicy: .shared,
      postPolicy: .adminsOnly,
      predecessorConversationId: nil
    )
    #expect(throws: Error.self) {
      try MLSClientCoordinator.validateWorkspaceBinding(spoofed)
    }
  }

  @Test func memberRoleIncludesModeratorVariant() {
    let roles: [MemberRole] = [.admin, .moderator, .member]
    #expect(Set(roles).count == 3)
  }

  @Test @MainActor func coordinatorOpenForSessionAndWorkspaceLocalStateRoundTrip() async throws {
    let tempDir = FileManager.default.temporaryDirectory
      .appendingPathComponent("catbird-ws-ffi-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: tempDir, withIntermediateDirectories: true)
    defer { try? FileManager.default.removeItem(at: tempDir) }

    let config = CatbirdMlsClientConfig(
      storageRoot: tempDir.path,
      accountDid: "did:plc:grp123",
      deviceId: "11111111-2222-4333-8444-555555555555",
      homeDsDid: "did:web:chat.catbird.blue",
      homeDsEndpoint: "https://chat.catbird.blue",
      pdsEndpoint: "https://pds.example.com"
    )
    let coordinator = try await MLSClientCoordinator.openForSession(
      config: config,
      approvingMemberDid: "did:plc:alice",
      keystore: WorkspaceFFIMockKeyStore(),
      transport: WorkspaceFFIMockTransport()
    )

    do {
      #expect(coordinator.isGroupSession == true)
      #expect(coordinator.approvingMemberDid == "did:plc:alice")
      let routing = try await coordinator.sessionMlsRouting()
      #expect(
        routing == .routeToApprovingMember(
          groupDid: "did:plc:grp123",
          memberDid: "did:plc:alice"
        )
      )

      try await coordinator.setLocalBlockedDids(["did:plc:bob", "did:plc:carol"])
      let blocked = try await coordinator.listLocalBlockedDids()
      #expect(blocked == ["did:plc:bob", "did:plc:carol"])

      let rejections = try await coordinator.listPostPolicyRejections(
        conversationId: "11111111-2222-4333-8444-555555555555"
      )
      #expect(rejections.isEmpty)

      try await coordinator.cacheWorkspaceHostHint(
        groupDid: "did:plc:grp123",
        hostOrigin: "https://groups.catbird.blue",
        hostDid: "did:web:groups.catbird.blue"
      )

      _ = coordinator.workspaceClient()

      try await coordinator.setSessionMemberDid(nil)
      #expect(coordinator.isGroupSession == false)
      #expect(coordinator.approvingMemberDid == nil)
      await coordinator.close()
    } catch {
      await coordinator.close()
      throw error
    }
  }

  @Test @MainActor func wave2ChannelNotificationModesAndQuarantineRoundTrip() async throws {
    let tempDir = FileManager.default.temporaryDirectory
      .appendingPathComponent("catbird-ws-w2-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: tempDir, withIntermediateDirectories: true)
    defer { try? FileManager.default.removeItem(at: tempDir) }

    let config = CatbirdMlsClientConfig(
      storageRoot: tempDir.path,
      accountDid: "did:plc:alice",
      deviceId: "11111111-2222-4333-8444-555555555555",
      homeDsDid: "did:web:chat.catbird.blue",
      homeDsEndpoint: "https://chat.catbird.blue",
      pdsEndpoint: "https://pds.example.com"
    )
    let coordinator = try await MLSClientCoordinator.openForSession(
      config: config,
      approvingMemberDid: nil,
      keystore: WorkspaceFFIMockKeyStore(),
      transport: WorkspaceFFIMockTransport()
    )

    do {
      let convoId = "11111111-2222-4333-8444-555555555555"
      #expect(ChannelNotificationMode.defaultForChannelMemberCount(50) == .all)
      #expect(ChannelNotificationMode.defaultForChannelMemberCount(51) == .mentions)
      #expect(ChannelNotificationMode.all.allowsBackgroundApplicationWake)
      #expect(!ChannelNotificationMode.mentions.allowsBackgroundApplicationWake)
      #expect(!ChannelNotificationMode.muted.allowsBackgroundApplicationWake)

      #expect(try await coordinator.getChannelNotificationMode(conversationId: convoId) == .all)
      #expect(try await coordinator.setChannelNotificationMode(conversationId: convoId, mode: .mentions) == .mentions)
      #expect(try await coordinator.getChannelNotificationMode(conversationId: convoId) == .mentions)
      #expect(try await coordinator.setChannelNotificationMode(conversationId: convoId, mode: .muted) == .muted)
      #expect(try await coordinator.getChannelNotificationMode(conversationId: convoId) == .muted)
      #expect(try await coordinator.listChannelD1QuarantinedEntries(conversationId: convoId).isEmpty)

      await coordinator.close()
    } catch {
      await coordinator.close()
      throw error
    }
  }

  @Test func wave2SnapshotChangedErrorAndContentFreeWakeDetection() throws {
    #expect(MLSClientCoordinator.isSnapshotChangedError(MlsFfiError.Internal(message: "SnapshotChanged")))
    let conflict = MlsFfiError.Transport(status: 409, retryable: true, message: "SnapshotChanged")
    #expect(MLSClientCoordinator.isSnapshotChangedError(MLSEngineErrorBridge.bridged(conflict)))
    #expect(MLSClientCoordinator.isSnapshotChangedError(MlsFfiError.Transport(status: 409, retryable: true, message: "SnapshotChanged")))
    #expect(MLSClientCoordinator.isSnapshotChangedError(MlsError.InvalidState(message: "SnapshotChanged: retry")))
    #expect(!MLSClientCoordinator.isSnapshotChangedError(MlsFfiError.InvalidInput(message: "other")))

    let accountHash = try MLSAppGroupStorage.accountDidHash(for: "did:plc:alice")
    let convoId = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
    let contentFreePayload: [AnyHashable: Any] = [
      "catbird": [
        "wakeKind": "applicationMessage",
        "conversationId": convoId,
        "generation": 1,
        "seq": 42,
        "epoch": 9,
        "recipientAccountHash": accountHash,
      ],
    ]
    let wake = try #require(MLSPushExtensionProcessor.decodePushWakePayload(from: contentFreePayload))
    #expect(wake.inlineCiphertext == nil && wake.fetchRequired && MLSPushExtensionProcessor.isContentFreeWake(wake))

    let channelFallback = NotificationPreview(
      messageId: wake.messageId,
      conversationId: convoId,
      senderDid: "",
      senderDisplayName: nil,
      groupTitle: "#general",
      body: MLSPushExtensionProcessor.contentFreeChannelFallbackBody,
      epoch: 9,
      seq: 42,
      fromCache: false,
      fallbackGeneric: true,
      darwinNotificationName: MLSAppGroupStorage.nseDidCommitDarwinNotification,
      receiptVerified: false,
      isOwnSiblingSender: false,
      isDisplayable: true
    )
    #expect(MLSPushExtensionProcessor.isContentFreeChannelFallback(channelFallback, wake: wake))

    var suppressed = channelFallback
    suppressed.isDisplayable = false
    #expect(!MLSPushExtensionProcessor.isContentFreeChannelFallback(suppressed, wake: wake))
  }

  @Test func wave2OutboundValidatorAdmitsOwnPDSGetServiceAuthAndAtgrpNSIDs() throws {
    let ownPDS = try #require(URL(string: "https://pds.catbird.blue"))
    try MLSOutboundHTTPValidator.validatePreparedRequestNSID(
      "com.atproto.server.getServiceAuth",
      method: "GET",
      requestURL: #require(URL(string: "https://pds.catbird.blue/xrpc/com.atproto.server.getServiceAuth?aud=did%3Aweb%3Achat.catbird.blue&lxm=blue.catbird.chat.setConversationPushLevel")),
      ownPDSOrigin: ownPDS
    )
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedNSID("com.atproto.server.getServiceAuth")) {
      try MLSOutboundHTTPValidator.validatePreparedRequestNSID("com.atproto.server.getServiceAuth")
    }
    #expect(throws: MLSOutboundHTTPValidator.ValidationError.disallowedNSID("com.atproto.server.getServiceAuth")) {
      try MLSOutboundHTTPValidator.validatePreparedRequestNSID(
        "com.atproto.server.getServiceAuth",
        method: "GET",
        requestURL: #require(URL(string: "https://evil.example.com/xrpc/com.atproto.server.getServiceAuth")),
        ownPDSOrigin: ownPDS
      )
    }
    try MLSOutboundHTTPValidator.validatePreparedRequestNSID("org.atgrp.createGroup")
    try MLSOutboundHTTPValidator.validatePreparedRequestNSID("org.atgrp.getGroupAuth")
    try MLSOutboundHTTPValidator.validatePreparedRequestNSID("org.atgrp.internal.redeemAdmission")
  }
}

// swiftlint:enable trailing_comma
