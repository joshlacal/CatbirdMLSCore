import CatbirdMLS
@testable import CatbirdMLSCore
import CatbirdMLSTestSupport
import CryptoKit
import Foundation
import PetrelCrypto
import XCTest

/// Labyrinth outbox, kick rescue, and recovery end to end over the production native archive
/// (`LabyrinthSession`) through `PetrelPlatformTransport`, against `NativeArchiveMockNetwork`.
/// Live sends carry DS-signed `I13` receipts, so every id is canonical: bare `did:plc`
/// accounts, UUIDv4 devices, conversations, and messages.
private final class ArchiveRestoreCallRecorder: @unchecked Sendable {
  private let lock = NSLock()
  private var visited: [String] = []
  private var currentActive = 0
  private var maxActive = 0

  func enter(_ cid: String) {
    lock.lock()
    visited.append(cid)
    currentActive += 1
    if currentActive > maxActive {
      maxActive = currentActive
    }
    lock.unlock()
  }

  func exit() {
    lock.lock()
    currentActive -= 1
    lock.unlock()
  }

  func snapshot() -> (visited: [String], maxActive: Int) {
    lock.lock()
    defer { lock.unlock() }
    return (visited, maxActive)
  }
}

private final class R4CreationLossTransport: @unchecked Sendable {
  private let lock = NSLock()
  private var loseNextCreate = true
  private var failNextStateAfterLostCreate = false
  private var createRequests = 0

  var createRequestCount: Int {
    lock.lock()
    defer { lock.unlock() }
    return createRequests
  }

  func execute(_ request: PlatformHttpRequest) throws -> PlatformHttpResponse {
    if request.url.contains("/xrpc/blue.catbird.chat.getConversationState") {
      lock.lock()
      let failState = failNextStateAfterLostCreate
      if failState {
        failNextStateAfterLostCreate = false
      }
      lock.unlock()
      if failState {
        return PlatformHttpResponse(
          status: 503,
          headers: [],
          body: Data(#"{"error":"CapacityUnavailable","message":"state unavailable after lost create"}"#.utf8)
        )
      }
    }

    let create = request.url.hasSuffix("/xrpc/blue.catbird.chat.createConversation")
    let response = NativeArchiveMockNetwork.shared.handle(request)
    guard create else { return response }

    lock.lock()
    createRequests += 1
    let lose = loseNextCreate && response.status < 300
    if lose {
      loseNextCreate = false
      failNextStateAfterLostCreate = true
    }
    lock.unlock()
    if lose {
      return PlatformHttpResponse(
        status: 503,
        headers: [],
        body: Data(#"{"error":"CapacityUnavailable","message":"lost response"}"#.utf8)
      )
    }
    return response
  }
}

private final class R4CreationControlTransport: @unchecked Sendable {
  private let lock = NSLock()
  private var refuseNextCreate = false
  private var expireAllCreates = false
  private var createRequests = 0
  private var mainThreadRequests = 0

  var createRequestCount: Int {
    lock.lock()
    defer { lock.unlock() }
    return createRequests
  }

  var sawMainThreadRequest: Bool {
    lock.lock()
    defer { lock.unlock() }
    return mainThreadRequests > 0
  }

  func refuseOneCreate() {
    lock.lock()
    refuseNextCreate = true
    lock.unlock()
  }

  func expireCreatesUntilCancelled() {
    lock.lock()
    expireAllCreates = true
    lock.unlock()
  }

  func execute(_ request: PlatformHttpRequest) throws -> PlatformHttpResponse {
    let create = request.url.hasSuffix("/xrpc/blue.catbird.chat.createConversation")
    lock.lock()
    if Thread.isMainThread {
      mainThreadRequests += 1
    }
    if create {
      createRequests += 1
    }
    let refuseTransient = create && refuseNextCreate
    if refuseTransient {
      refuseNextCreate = false
    }
    let refuseExpired = create && !refuseTransient && expireAllCreates
    lock.unlock()
    if refuseTransient {
      return PlatformHttpResponse(
        status: 503,
        headers: [],
        body: Data(#"{"error":"CapacityUnavailable","message":"try later"}"#.utf8)
      )
    }
    if refuseExpired {
      return PlatformHttpResponse(
        status: 400,
        headers: [],
        body: Data(#"{"error":"SignedOperationExpired","message":"signed operation expired"}"#.utf8)
      )
    }
    return NativeArchiveMockNetwork.shared.handle(request)
  }
}

final class MLSLabyrinthOutboxAndRestoreE2ETests: XCTestCase {
  private struct Device {
    let config: CatbirdMlsClientConfig
    let keystore: KeychainPlatformKeyStore
    let transport: PetrelPlatformTransport
  }

  private let network = NativeArchiveMockNetwork.shared
  private let dsDid = NativeArchiveMockNetwork.dsDid
  private let batch = NativeArchiveMockNetwork.batch
  private let ownerBatch = NativeArchiveMockNetwork.ownerBatch
  private var roots: [URL] = []
  private var boundedSession: MLSBoundedURLSession!

  override func setUpWithError() throws {
    try super.setUpWithError()
    network.reset()
    boundedSession = MLSBoundedURLSession(protocolClasses: [NativeArchiveMockURLProtocol.self])
  }

  override func tearDownWithError() throws {
    boundedSession?.invalidateAndCancel()
    boundedSession = nil
    let fm = FileManager.default
    let trashRoot = fm.temporaryDirectory.appendingPathComponent("_trash-CatbirdLabyrinthE2E", isDirectory: true)
    try? fm.createDirectory(at: trashRoot, withIntermediateDirectories: true)
    for root in roots {
      try? fm.moveItem(at: root, to: trashRoot.appendingPathComponent(root.lastPathComponent))
    }
    roots = []
    try super.tearDownWithError()
  }

  /// The mock DS answers `enrollDevice` as `mls-ds` R4 does: exactly the lexicon
  /// `blue.catbird.chat.defs#deviceView` naming this device and key at generation 1, which
  /// catbird-mls binds before any PDS write. Enrollment stays create-only per device, and a
  /// `keyId` that does not name the enrolled key is a fixture contract violation.
  func testMockEnrollDeviceAnswersExactR4DeviceView() throws {
    let key = Data((0..<32).map { UInt8($0) })
    let keyId = JWTBase64URL.encode(Data(SHA256.hash(data: key)))
    let deviceId = "e0011000-0000-4000-8000-000000000001"
    let signedAt = "2026-11-08T00:00:00.000Z"
    func enroll(keyId: String) throws -> (status: Int, answer: [String: Any]) {
      var request = URLRequest(url: URL(string: "\(NativeArchiveMockNetwork.dsEndpoint)/xrpc/blue.catbird.chat.enrollDevice")!)
      request.httpMethod = "POST"
      let body: [String: Any] = ["signedRequest": ["body": [
        "actorDid": "did:plc:enrollcontractaaaaaaaaaa", "deviceId": deviceId, "keyId": keyId,
        "signaturePublicKey": ["$bytes": key.base64EncodedString()],
        "keyPackages": [["framing": "mlsMessage"], ["framing": "mlsMessage"]], "signedAt": signedAt,
      ]]]
      let reply = network.handle(request, body: try JSONSerialization.data(withJSONObject: body), onMainThread: false)
      return (reply.status, try XCTUnwrap(JSONSerialization.jsonObject(with: reply.body) as? [String: Any]))
    }

    let first = try enroll(keyId: keyId)
    XCTAssertEqual(first.status, 200)
    let device = try XCTUnwrap(first.answer["device"] as? [String: Any])
    XCTAssertEqual(Set(device.keys), [
      "deviceId", "keyId", "signaturePublicKey", "authGeneration", "status",
      "createdAt", "updatedAt", "availablePackageCount", "reservedPackageCount",
    ])
    XCTAssertEqual(device["deviceId"] as? String, deviceId)
    XCTAssertEqual(device["keyId"] as? String, keyId)
    XCTAssertEqual((device["signaturePublicKey"] as? [String: Any])?["$bytes"] as? String, key.base64EncodedString())
    XCTAssertEqual(device["authGeneration"] as? Int, 1)
    XCTAssertEqual(device["status"] as? String, "active")
    XCTAssertEqual(device["createdAt"] as? String, signedAt)
    XCTAssertEqual(device["updatedAt"] as? String, signedAt)
    XCTAssertEqual(device["availablePackageCount"] as? Int, 2)
    XCTAssertEqual(device["reservedPackageCount"] as? Int, 0)
    XCTAssertEqual(try enroll(keyId: keyId).answer["error"] as? String, "DeviceAlreadyExists")
    XCTAssertTrue(network.contractViolations.isEmpty)

    network.reset()
    XCTAssertEqual(try enroll(keyId: "not-the-enrolled-key").status, 500)
    XCTAssertEqual(network.contractViolations.count, 1)
  }

  /// A committed create whose response was lost leaves a durable genesis journal. Reopening that
  /// account on `MainActor` must be a storage-only operation: replay belongs to explicit sync.
  func testMainActorOpenWithRetainedCreationJournalPerformsNoTransport() async throws {
    let aliceDid = "did:plc:mainopenaaaaaaaaaaaaaaaa"
    let deviceId = "a11ce009-0000-4000-8000-000000000001"
    let conversationId = "6f1c2a3b-4d5e-4f60-8a71-b2c3d4e5f699"
    let root = FileManager.default.temporaryDirectory
      .appendingPathComponent("CatbirdMainOpen-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
    roots.append(root)
    let loss = R4CreationLossTransport()
    let transport = PetrelPlatformTransport(
      homeDsEndpoint: URL(string: NativeArchiveMockNetwork.dsEndpoint),
      homeDsDid: dsDid,
      actorDeviceId: deviceId,
      boundedSession: boundedSession,
      allowLoopbackForTesting: true,
      httpOverride: { try loss.execute($0) }
    )
    let device = Device(
      config: CatbirdMlsClientConfig(
        storageRoot: root.path,
        accountDid: aliceDid,
        deviceId: deviceId,
        homeDsDid: dsDid,
        homeDsEndpoint: NativeArchiveMockNetwork.dsEndpoint,
        pdsEndpoint: NativeArchiveMockNetwork.pdsEndpoint(for: aliceDid)
      ),
      keystore: KeychainPlatformKeyStore(
        service: "blue.catbird.mls.main-open.\(UUID().uuidString)",
        backend: RecordingKeychainBackend()
      ),
      transport: transport
    )

    let first = try await open(device)
    _ = try await first.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await first.setupRecoveryCode()
    do {
      _ = try await first.createGroup(
        conversationId: conversationId,
        sequencerDid: dsDid,
        title: "Retained creation",
        description: nil
      )
      XCTFail("the committed create response should be lost")
    } catch {
      // The transport failure is the positive control; the journal was written before dispatch.
    }
    XCTAssertEqual(loss.createRequestCount, 1)
    await first.close()

    let reopened = try await MainActor.run {
      try MLSClientCoordinator(
        config: device.config,
        keystore: device.keystore,
        transport: device.transport
      )
    }
    XCTAssertEqual(loss.createRequestCount, 1, "open must not replay the pending creation")
    XCTAssertFalse(network.sawMainThreadRequest)
    try await Task.sleep(nanoseconds: 1_100_000_000)
    _ = try await reopened.sync()
    XCTAssertEqual(loss.createRequestCount, 2, "explicit sync replays the retained creation")
    await reopened.close()
  }

  @MainActor
  func testCoordinatorCanInspectRetryAndCancelPendingGroupCreationOffMain() async throws {
    let aliceDid = "did:plc:creationcontrolaaaaaaaaa"
    let deviceId = "a11ce00a-0000-4000-8000-000000000001"
    let retryConversationId = "6f1c2a3b-4d5e-4f60-8a71-b2c3d4e5f69a"
    let cancelConversationId = "6f1c2a3b-4d5e-4f60-8a71-b2c3d4e5f69b"
    let root = FileManager.default.temporaryDirectory
      .appendingPathComponent("CatbirdCreationControl-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
    roots.append(root)
    let control = R4CreationControlTransport()
    let transport = PetrelPlatformTransport(
      homeDsEndpoint: URL(string: NativeArchiveMockNetwork.dsEndpoint),
      homeDsDid: dsDid,
      actorDeviceId: deviceId,
      boundedSession: boundedSession,
      allowLoopbackForTesting: true,
      httpOverride: { try control.execute($0) }
    )
    let device = Device(
      config: CatbirdMlsClientConfig(
        storageRoot: root.path,
        accountDid: aliceDid,
        deviceId: deviceId,
        homeDsDid: dsDid,
        homeDsEndpoint: NativeArchiveMockNetwork.dsEndpoint,
        pdsEndpoint: NativeArchiveMockNetwork.pdsEndpoint(for: aliceDid)
      ),
      keystore: KeychainPlatformKeyStore(
        service: "blue.catbird.mls.creation-control.\(UUID().uuidString)",
        backend: RecordingKeychainBackend()
      ),
      transport: transport
    )
    let coordinator = try MLSClientCoordinator(
      config: device.config,
      keystore: device.keystore,
      transport: device.transport
    )
    _ = try await coordinator.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await coordinator.setupRecoveryCode()

    control.refuseOneCreate()
    do {
      _ = try await coordinator.createGroup(
        conversationId: retryConversationId,
        sequencerDid: dsDid,
        title: "Retry me",
        description: nil
      )
      XCTFail("the first create must remain pending")
    } catch {}
    let pending = try await coordinator.pendingGroupCreationStatus(
      conversationId: retryConversationId
    )
    XCTAssertEqual(pending?.conversationId, retryConversationId)
    XCTAssertEqual(pending?.state, .pendingRetry)
    XCTAssertEqual(pending?.lastErrorCode, "CreationAttemptsMayStillCommit")

    let retried = try await coordinator.retryPendingGroupCreation(
      conversationId: retryConversationId
    )
    XCTAssertEqual(retried?.conversationId, retryConversationId)
    let statusAfterRetry = try await coordinator.pendingGroupCreationStatus(
      conversationId: retryConversationId
    )
    XCTAssertNil(statusAfterRetry)

    control.refuseOneCreate()
    do {
      _ = try await coordinator.createGroup(
        conversationId: cancelConversationId,
        sequencerDid: dsDid,
        title: "Cancel me",
        description: nil
      )
      XCTFail("the second create must remain pending")
    } catch {}
    let cancellable = try await coordinator.pendingGroupCreationStatus(
      conversationId: cancelConversationId
    )
    XCTAssertNotNil(cancellable)
    control.expireCreatesUntilCancelled()
    let cancelled = try await coordinator.cancelPendingGroupCreation(
      conversationId: cancelConversationId
    )
    XCTAssertTrue(cancelled)
    let statusAfterCancel = try await coordinator.pendingGroupCreationStatus(
      conversationId: cancelConversationId
    )
    XCTAssertNil(statusAfterCancel)
    XCTAssertEqual(control.createRequestCount, 4)
    XCTAssertFalse(control.sawMainThreadRequest)
    await coordinator.close()
  }

  func testAutomaticBackgroundOutboxDrainAndOfflineRestartResumeSurvival() async throws {
    let aliceDid = "did:plc:alicee2eoutboxaaaaaaaaaa"
    let conversationId = "6f1c2a3b-4d5e-4f60-8a71-b2c3d4e5f601"
    let onlineMessageId = "6f1c2a3b-4d5e-4f60-8a71-b2c3d4e5f611"
    let offlineMessageId = "6f1c2a3b-4d5e-4f60-8a71-b2c3d4e5f612"
    let convoSpaceURI = conversationSpace(conversationId)
    let alice = try device(did: aliceDid, deviceId: "a11ce001-0000-4000-8000-000000000001", label: "Dev1")

    // 1. Open Device 1, enroll, setup Labyrinth recovery code, create group, and send online message.
    let coordinator1 = try await open(alice)
    _ = try await coordinator1.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await coordinator1.setupRecoveryCode()
    _ = try await coordinator1.createGroup(
      conversationId: conversationId,
      sequencerDid: dsDid,
      title: "Automatic Drain Group",
      description: nil
    )

    let sentOnline = try await coordinator1.sendMessage(
      conversationId: conversationId,
      messageId: onlineMessageId,
      text: "hello automatic background outbox drain"
    )
    XCTAssertEqual(sentOnline.messageId, onlineMessageId)

    // Without calling flushLabyrinthQueue() manually, background drain on ffiDispatchQueue must empty the queue!
    try await waitUntil(timeoutSeconds: 3.0) {
      let pending = try await coordinator1.listPendingLabyrinthQueue(conversationId: conversationId)
      return pending.isEmpty
    }
    XCTAssertEqual(
      network.recordCount(space: convoSpaceURI, repo: aliceDid, collection: batch),
      1,
      "Automatic background drain after sendMessage must commit a batch to the conversation Space"
    )

    // 2. Make conversation Space temporarily offline (HTTP 503): sendMessage MUST still succeed and queue durably!
    network.setStatusOverride(503, forSpace: convoSpaceURI)

    let sentOffline = try await coordinator1.sendMessage(
      conversationId: conversationId,
      messageId: offlineMessageId,
      text: "queued while Space returns 503"
    )
    XCTAssertEqual(sentOffline.messageId, offlineMessageId)

    // The background best-effort drain hits 503 and retains the row without crashing/throwing.
    try await waitUntil(timeoutSeconds: 3.0) { network.overrideRejections(forSpace: convoSpaceURI) > 0 }
    let pendingBeforeRestart = try await coordinator1.listPendingLabyrinthQueue(conversationId: conversationId)
    XCTAssertEqual(pendingBeforeRestart.map(\.messageId), [offlineMessageId])
    XCTAssertNotNil(pendingBeforeRestart.first?.frameNonceB64)

    // 3. Simulate app termination + cold reopen while Space is STILL offline (503).
    await coordinator1.close()

    let coordinatorReopened = try await open(alice)
    let pendingAfterRestart = try await coordinatorReopened.listPendingLabyrinthQueue(conversationId: conversationId)
    XCTAssertEqual(
      pendingAfterRestart.map(\.messageId),
      [offlineMessageId],
      "Queued Labyrinth payload must survive coordinator close/reopen across restarts"
    )

    // 4. Background the app, restore Space availability (200), then resumeFromBackground():
    //    resumeFromBackground() must automatically drain the surviving offline row!
    _ = try await coordinatorReopened.prepareForBackground()
    let closedInBg = await MainActor.run { coordinatorReopened.isHandleClosed }
    XCTAssertTrue(closedInBg)

    network.setStatusOverride(nil, forSpace: convoSpaceURI)
    try await coordinatorReopened.resumeFromBackground()

    try await waitUntil(timeoutSeconds: 3.0) {
      let pending = try await coordinatorReopened.listPendingLabyrinthQueue(conversationId: conversationId)
      return pending.isEmpty
    }
    XCTAssertEqual(
      network.recordCount(space: convoSpaceURI, repo: aliceDid, collection: batch),
      2,
      "resumeFromBackground must automatically drain queued outbox rows to the conversation Space"
    )

    // Explicit flush on empty queue is a clean no-op.
    let explicitZero = try await coordinatorReopened.flushLabyrinthQueue()
    XCTAssertEqual(explicitZero, 0)
    XCTAssertFalse(network.sawMainThreadRequest)

    await coordinatorReopened.close()
    XCTAssertEqual(network.contractViolations, [])
  }

  func testKick403FallbackRescueConversationAndFreshRemovedDeviceArchiveRestoreBlockedWithoutDeletionInventory() async throws {
    let aliceDid = "did:plc:alicekickrestoreaaaaaaaa"
    let bobDid = "did:plc:bobpeerkickbbbbbbbbbbbbb"
    let aliceDevice1 = "a11ce002-0000-4000-8000-000000000001"
    let aliceDevice2 = "a11ce002-0000-4000-8000-000000000002"
    let conversationId = "7a2d3b4c-5e6f-4a70-8b81-c2d3e4f5a602"
    let bobMessageId = "7a2d3b4c-5e6f-4a70-8b81-c2d3e4f5a611"
    let aliceCachedMessageId = "7a2d3b4c-5e6f-4a70-8b81-c2d3e4f5a612"
    let alicePostKickMessageId = "7a2d3b4c-5e6f-4a70-8b81-c2d3e4f5a613"
    let convoSpaceURI = conversationSpace(conversationId)
    let personalMailboxSpaceURI = "at:space/\(aliceDid)/blue.catbird.partridge.mailbox/self"

    // -------------------------------------------------------------------------
    // Device 1 and peer Bob: enroll, live group invite/accept/Welcome, seed Bob + Alice history
    // through the DS (verified I13 receipts), get kicked (403), drain outbox fallback +
    // rescueConversationOnKick, then wipe Device 1!
    // -------------------------------------------------------------------------
    let bob = try await open(try device(did: bobDid, deviceId: "b0b00002-0000-4000-8000-000000000001", label: "Bob"))
    _ = try await bob.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    let device1 = try await open(try device(did: aliceDid, deviceId: aliceDevice1, label: "Dev1"))
    _ = try await device1.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    let recoveryCode = try await device1.setupRecoveryCode()

    _ = try await createGroup(
      conversationId,
      title: "Pre-Kick Conversation",
      owner: device1,
      peer: bob,
      peerDid: bobDid
    )

    _ = try await bob.sendMessage(
      conversationId: conversationId,
      messageId: bobMessageId,
      text: "Bob peer message before kick"
    )
    _ = try await device1.sync()
    _ = try await device1.sendMessage(
      conversationId: conversationId,
      messageId: aliceCachedMessageId,
      text: "Alice cached message before kick"
    )
    let seeded = try await device1.listMessages(conversationId: conversationId, limit: 20)
    XCTAssertEqual(Set(seeded.map(\.messageId)), [bobMessageId, aliceCachedMessageId])
    // Pre-kick history (Bob's witness copy and Alice's own) drains into the conversation Space.
    try await waitUntil(timeoutSeconds: 3.0) {
      try await device1.listPendingLabyrinthQueue(conversationId: conversationId).isEmpty
    }
    let batchesBeforeKick = network.recordCount(space: convoSpaceURI, repo: aliceDid, collection: batch)
    XCTAssertGreaterThanOrEqual(batchesBeforeKick, 1)

    // Kick Alice from the conversation Space (403 on conversation Space, a credential request gets
    // the authority's signed denial; personal mailbox stays 200).
    network.setStatusOverride(403, forSpace: convoSpaceURI)

    _ = try await device1.sendMessage(
      conversationId: conversationId,
      messageId: alicePostKickMessageId,
      text: "Alice message queued right as 403 kick landed"
    )

    // Wait for automatic background drain (or explicit flushLabyrinthQueue) to fall back to personal mailbox Space!
    try await waitUntil(timeoutSeconds: 3.0) {
      let pending = try await device1.listPendingLabyrinthQueue(conversationId: conversationId)
      return pending.isEmpty
    }
    let postFlushExtra = try await device1.flushLabyrinthQueue()
    XCTAssertEqual(postFlushExtra, 0)
    XCTAssertEqual(
      network.recordCount(space: convoSpaceURI, repo: aliceDid, collection: batch),
      batchesBeforeKick,
      "403 conversation Space must reject direct conversation batch writes"
    )
    XCTAssertGreaterThanOrEqual(
      network.recordCount(space: personalMailboxSpaceURI, repo: aliceDid, collection: ownerBatch),
      1,
      "403 kick during outbox drain must fall back to personal mailbox ownerBatch"
    )

    // Rescue the cached history (including Bob's peer message!) into the personal mailbox Space. The
    // post-kick message already fell back there, so the native rescue seals exactly the other two.
    let rescuedCount = try await device1.rescueConversationOnKick(conversationId: conversationId)
    XCTAssertEqual(rescuedCount, 2, "rescueConversationOnKick must owner-archive both pre-kick messages")

    // A second rescue finds every copy already in the owner archive and writes nothing.
    let rescuedSecondPass = try await device1.rescueConversationOnKick(conversationId: conversationId)
    XCTAssertEqual(rescuedSecondPass, 0)

    // Wipe Device 1 completely before restoring on Device 2.
    try await device1.signOutAndWipe()

    // -------------------------------------------------------------------------
    // Device 2: completely fresh storageRoot + fresh KeychainBackend, zero shared local state.
    // Recover the account with the recovery code, then prove archived plaintext remains quarantined
    // when the removed device cannot obtain the conversation's deletion inventory.
    // -------------------------------------------------------------------------
    let device2 = try await open(
      try device(did: aliceDid, deviceId: aliceDevice2, label: "Dev2")
    )

    _ = try await device2.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)

    // Wrong recovery code MUST fail closed.
    do {
      _ = try await device2.restoreWithRecoveryCode("AAAA-BBBB-CCCC-DDDD-EEEE-FFFF")
      XCTFail("Bogus recovery code must fail closed")
    } catch {
      // Expected failure.
    }

    // Introduce 2 character typos (after the 2-character version prefix) into the 40-char recovery code.
    let typoRecoveryCode = Self.injectTwoCharacterTypos(into: recoveryCode)
    let backupStatus = try await device2.restoreWithRecoveryCode(typoRecoveryCode)
    XCTAssertTrue(backupStatus.backupEnabled)
    XCTAssertTrue(backupStatus.hasRecoveryCode)
    XCTAssertTrue(backupStatus.activeDeviceIds.contains(aliceDevice2))

    // Only the Space authority's signed denial of this request proves the removal (`mls-ds`
    // `space_host`): the same refusal unsigned, or its claims altered under the signature, keeps
    // the restore pending with nothing imported.
    for forgery in [NativeArchiveMockNetwork.SpaceDenialForgery.unsigned, .tampered] {
      network.forgeSpaceDenials(forgery)
      let refusalsBefore = network.overrideRejections(forSpace: convoSpaceURI)
      do {
        _ = try await device2.restoreConversationFromOwnerMailbox(conversationId: conversationId)
        XCTFail("A \(forgery) Space denial must not prove the removal")
      } catch MlsError.InvalidState(let message) {
        XCTAssertTrue(message.contains("ArchiveRestorePending"), "\(forgery): \(message)")
      }
      XCTAssertGreaterThan(network.overrideRejections(forSpace: convoSpaceURI), refusalsBefore)
      let imported = try await device2.listMessages(conversationId: conversationId, limit: 20)
      XCTAssertEqual(imported.map(\.messageId), [], "\(forgery)")
    }
    network.forgeSpaceDenials(nil)

    // A faithfully relayed signed denial proves removal and advances beyond ArchiveRestorePending,
    // but it cannot confer access to `getConversationState`. Without that endpoint's account-deletion
    // inventory, the native A1 gate must keep every owner archive entry quarantined.
    let refusalsBeforeInventoryGate = network.overrideRejections(forSpace: convoSpaceURI)
    do {
      _ = try await device2.restoreConversationFromOwnerMailbox(conversationId: conversationId)
      XCTFail("Restore must not expose archive plaintext without deletion inventory")
    } catch MlsError.InvalidState(let message) {
      XCTAssertTrue(message.contains("ArchiveDeletionInventoryUnavailable"), message)
    }
    XCTAssertGreaterThan(
      network.overrideRejections(forSpace: convoSpaceURI),
      refusalsBeforeInventoryGate
    )
    let importedWithoutInventory = try await device2.listMessages(
      conversationId: conversationId,
      limit: 20
    )
    XCTAssertEqual(importedWithoutInventory.map(\.messageId), [])

    XCTAssertFalse(network.sawMainThreadRequest)
    await device2.close()
    await bob.close()
    XCTAssertEqual(network.contractViolations, [])
  }

  func testColdStartEnrollDrainsOfflineQueueConcurrentBurstCoalescesAndClosedHandleRejects() async throws {
    let aliceDid = "did:plc:aliceedgecasesaaaaaaaaaa"
    let conversationId = "8b3e4c5d-6f70-4b81-9c92-d3e4f5a6b703"
    let coldStartMessageId = "8b3e4c5d-6f70-4b81-9c92-d3e4f5a6b710"
    let convoSpaceURI = conversationSpace(conversationId)
    let alice = try device(did: aliceDid, deviceId: "a11ce003-0000-4000-8000-000000000001", label: "Dev1")

    let coordinator1 = try await open(alice)
    _ = try await coordinator1.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await coordinator1.createGroup(
      conversationId: conversationId,
      sequencerDid: dsDid,
      title: "Cold-Start & Burst Group",
      description: nil
    )

    // 1. Queue a message while Space returns 503, terminate coordinator, restore 200, cold-reopen + enrollDevice!
    network.setStatusOverride(503, forSpace: convoSpaceURI)
    _ = try await coordinator1.sendMessage(
      conversationId: conversationId,
      messageId: coldStartMessageId,
      text: "queued offline before cold restart"
    )
    try await waitUntil(timeoutSeconds: 3.0) { network.overrideRejections(forSpace: convoSpaceURI) > 0 }
    await coordinator1.close()

    network.setStatusOverride(nil, forSpace: convoSpaceURI)
    let coordinator2 = try await open(alice)
    let pendingOnColdOpen = try await coordinator2.listPendingLabyrinthQueue(conversationId: conversationId)
    XCTAssertEqual(pendingOnColdOpen.map(\.messageId), [coldStartMessageId])

    _ = try await coordinator2.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    try await waitUntil(timeoutSeconds: 3.0) {
      let pending = try await coordinator2.listPendingLabyrinthQueue(conversationId: conversationId)
      return pending.isEmpty
    }

    // 2. Concurrent 12-message burst coalesces through OutboxDrainCoalescer and commits all 12 rows.
    try await withThrowingTaskGroup(of: Void.self) { group in
      for idx in 0..<12 {
        group.addTask {
          _ = try await coordinator2.sendMessage(
            conversationId: conversationId,
            messageId: String(format: "8b3e4c5d-6f70-4b81-9c92-d3e4f5a6b8%02d", idx),
            text: "burst payload \(idx)"
          )
        }
      }
      try await group.waitForAll()
    }
    try await waitUntil(timeoutSeconds: 3.0) {
      let pending = try await coordinator2.listPendingLabyrinthQueue(conversationId: conversationId)
      return pending.isEmpty
    }
    // Batches also carry `I13` control-entry markers (the group creation here); the rest are
    // the message rows.
    let burstMessageIds = (0..<12).map { String(format: "8b3e4c5d-6f70-4b81-9c92-d3e4f5a6b8%02d", $0) }
    XCTAssertEqual(
      network.archivedMessageIds(space: convoSpaceURI, repo: aliceDid, collection: batch)
        .filter { !$0.hasPrefix("ctrl-") },
      ([coldStartMessageId] + burstMessageIds).sorted(),
      "The cold-start row and all 12 burst rows must each be sealed into the conversation Space exactly once"
    )

    // 3. Empty/unknown conversation rescue & restore boundary cases return 0 cleanly.
    let unknownConversationId = "8b3e4c5d-6f70-4b81-9c92-d3e4f5a6b7ff"
    let emptyRescue = try await coordinator2.rescueConversationOnKick(conversationId: unknownConversationId)
    XCTAssertEqual(emptyRescue, 0)
    let emptyRestore = try await coordinator2.restoreConversationFromOwnerMailbox(conversationId: unknownConversationId)
    XCTAssertEqual(emptyRestore, 0)

    // 4. After prepareForBackground() (handle closed), outbox/rescue/restore fail closed with ContextClosed.
    _ = try await coordinator2.prepareForBackground()
    for closedOp in [
      { _ = try await coordinator2.listPendingLabyrinthQueue() },
      { _ = try await coordinator2.flushLabyrinthQueue() },
      { _ = try await coordinator2.rescueConversationOnKick(conversationId: conversationId) },
      { _ = try await coordinator2.restoreConversationFromOwnerMailbox(conversationId: conversationId) },
    ] {
      do {
        try await closedOp()
        XCTFail("Expected ContextClosed error when SQLite handle is closed")
      } catch CatbirdMLS.MlsError.ContextClosed {
        // Expected.
      }
    }

    await coordinator2.close()
    XCTAssertEqual(network.contractViolations, [])
  }

  func testColdLaunchCheckSpacesEligibilityAutomaticallyDrainsWithoutReEnroll() async throws {
    let aliceDid = "did:plc:alicecoldeligaaaaaaaaaaa"
    let conversationId = "9c4f5d6e-7081-4c92-8da3-e4f5a6b7c804"
    let messageId = "9c4f5d6e-7081-4c92-8da3-e4f5a6b7c811"
    let convoSpaceURI = conversationSpace(conversationId)
    let alice = try device(did: aliceDid, deviceId: "a11ce004-0000-4000-8000-000000000001", label: "Dev1")

    let coordinator1 = try await open(alice)
    _ = try await coordinator1.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await coordinator1.createGroup(
      conversationId: conversationId,
      sequencerDid: dsDid,
      title: "Cold Eligibility Drain",
      description: nil
    )

    network.setStatusOverride(503, forSpace: convoSpaceURI)
    _ = try await coordinator1.sendMessage(
      conversationId: conversationId,
      messageId: messageId,
      text: "queued before app termination on already-enrolled device"
    )
    try await waitUntil(timeoutSeconds: 3.0) { network.overrideRejections(forSpace: convoSpaceURI) > 0 }
    await coordinator1.close()

    // Cold reopen of already-enrolled account: calling checkSpacesEligibility(grantedScopes:)
    // WITHOUT calling enrollDevice or flushLabyrinthQueue must automatically drain the outbox!
    network.setStatusOverride(nil, forSpace: convoSpaceURI)
    let coordinator2 = try await open(alice)
    let pendingOnOpen = try await coordinator2.listPendingLabyrinthQueue(conversationId: conversationId)
    XCTAssertEqual(pendingOnOpen.map(\.messageId), [messageId])

    let eligibility = try await coordinator2.checkSpacesEligibility(
      grantedScopes: MLSAppGroupStorage.requiredSpacesScopes
    )
    XCTAssertTrue(eligibility.eligible)

    try await waitUntil(timeoutSeconds: 3.0) {
      let pending = try await coordinator2.listPendingLabyrinthQueue(conversationId: conversationId)
      return pending.isEmpty
    }
    XCTAssertEqual(
      network.recordCount(space: convoSpaceURI, repo: aliceDid, collection: batch),
      1,
      "Cold-launch checkSpacesEligibility must automatically drain queued outbox rows"
    )

    await coordinator2.close()
    XCTAssertEqual(network.contractViolations, [])
  }

  func testOutboxDrainIgnoresStartedCallbackAfterRescheduling() {
    let coalescer = OutboxDrainCoalescer()
    let queue = DispatchQueue(label: "test.outbox.reschedule")
    let oldStarted = DispatchSemaphore(value: 0)
    let resumeOld = DispatchSemaphore(value: 0)
    let replacementRan = expectation(description: "Only the replacement drains")

    // Hold the dispatch item just before it claims the drain. It has already started,
    // so cancelling it during rescheduling cannot prevent its callback from running.
    coalescer.scheduleDrain(
      on: queue, debounceNanoseconds: 0, maxWaitNanoseconds: 0,
      makeWorkItem: { callback in
        DispatchWorkItem {
          oldStarted.signal()
          resumeOld.wait()
          callback()
        }
      },
      isHandleClosed: { false }
    ) { XCTFail("A superseded work item started a drain") }
    guard oldStarted.wait(timeout: .now() + 5) == .success else {
      resumeOld.signal()
      return XCTFail("The initial dispatch item did not start")
    }

    coalescer.scheduleDrain(
      on: queue, debounceNanoseconds: 0, maxWaitNanoseconds: 0,
      isHandleClosed: { false }
    ) { replacementRan.fulfill() }
    resumeOld.signal()
    wait(for: [replacementRan], timeout: 5)
  }

  func testOutboxDrainCoalescerPreservesPostResumeWakeupUnderPreBackgroundRace() {
    let coalescer = OutboxDrainCoalescer()
    var handleClosed = false

    // 1. Pre-background drain pass starts.
    XCTAssertTrue(coalescer.requestDrain(isHandleClosed: { handleClosed }))
    XCTAssertTrue(coalescer.beginFirstIteration(isHandleClosed: { handleClosed }))

    // 2. App enters background while pass 1 is finishing, then immediately resumes and requests drain.
    coalescer.setSuspended(true)
    handleClosed = true
    handleClosed = false
    coalescer.setSuspended(false)
    XCTAssertFalse(
      coalescer.requestDrain(isHandleClosed: { handleClosed }),
      "In-flight drain pass should coalesce the post-resume wakeup via needsAnotherPass"
    )

    // 3. Pass 1 finishes AFTER resumeFromBackground reopened the handle: must NOT drop needsAnotherPass!
    XCTAssertTrue(
      coalescer.completeAndShouldRepeat(isHandleClosed: { handleClosed }),
      "Atomic completeAndShouldRepeat must observe reopened handle and run the coalesced post-resume pass"
    )
    XCTAssertFalse(
      coalescer.completeAndShouldRepeat(isHandleClosed: { handleClosed }),
      "After post-resume pass completes with no further requests, coalescer must go idle"
    )
  }

  func testMultiConversationHeadOfLineIsolationAndThreeDeviceMultiEpochRecoveryEndToEnd() async throws {
    let aliceDid = "did:plc:alicemultie2eaaaaaaaaaaa"
    let bobDid = "did:plc:bobmultie2ebbbbbbbbbbbbb"
    let ipadDeviceId = "a11ce005-0000-4000-8000-0000000000ad"
    let stalledConvo = "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d905"
    let healthyConvo = "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d906"
    let ep1 = "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d901"
    let ep2 = "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d902"
    let ep3 = "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d903"
    let ep4 = "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d904"
    let stalledSpaceURI = conversationSpace(stalledConvo)
    let healthySpaceURI = conversationSpace(healthyConvo)

    let device1 = try await open(try device(did: aliceDid, deviceId: "a11ce005-0000-4000-8000-000000000001", label: "Dev1"))
    _ = try await device1.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)

    // --- Part A: Per-conversation head-of-line 503 isolation ---
    _ = try await device1.createGroup(
      conversationId: stalledConvo,
      sequencerDid: dsDid,
      title: "Stalled Convo",
      description: nil
    )
    _ = try await device1.createGroup(
      conversationId: healthyConvo,
      sequencerDid: dsDid,
      title: "Healthy Convo",
      description: nil
    )
    network.setStatusOverride(503, forSpace: stalledSpaceURI)

    _ = try await device1.sendMessage(
      conversationId: stalledConvo,
      messageId: "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d915",
      text: "stalled behind 503"
    )
    _ = try await device1.sendMessage(
      conversationId: healthyConvo,
      messageId: "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d916",
      text: "must drain despite earlier stalled conversation"
    )

    try await waitUntil(timeoutSeconds: 3.0) {
      let healthyPending = try await device1.listPendingLabyrinthQueue(conversationId: healthyConvo)
      return healthyPending.isEmpty
    }
    XCTAssertEqual(
      network.recordCount(space: healthySpaceURI, repo: aliceDid, collection: batch),
      1
    )
    try await waitUntil(timeoutSeconds: 3.0) { network.overrideRejections(forSpace: stalledSpaceURI) > 0 }
    let stillStalled = try await device1.listPendingLabyrinthQueue(conversationId: stalledConvo)
    XCTAssertEqual(stillStalled.map(\.messageId), ["ad5e6f70-8192-4da3-9eb4-f5a6b7c8d915"])
    network.setStatusOverride(nil, forSpace: stalledSpaceURI)
    _ = try await device1.flushLabyrinthQueue()

    // --- Part B: Multi-epoch & 3-device recovery chain (native mailbox epochs start at genesis 0) ---
    // Epoch 0 rescue (before OTC & before setupRecoveryCode): Bob's live peer message, received by Device 1.
    let bob = try await open(try device(did: bobDid, deviceId: "b0b00005-0000-4000-8000-000000000001", label: "Bob"))
    _ = try await bob.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await createGroup(ep1, title: "Epoch 1", owner: device1, peer: bob, peerDid: bobDid)
    // Joining queues Bob's first mailbox publication, which reaches `mls-ds` before his PDS. A
    // sender that reads the two in between fails that drain closed and leaves the row queued for
    // the next trigger, so finish the publication before asserting on the automatic drain.
    _ = try await bob.flushLabyrinthQueue()
    _ = try await bob.sendMessage(
      conversationId: ep1,
      messageId: "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d911",
      text: "Bob message at epoch 1"
    )
    _ = try await device1.sync()
    try await waitForSenderCopyPublication(device1, conversationId: ep1)
    let r1 = try await device1.rescueConversationOnKick(conversationId: ep1)
    XCTAssertEqual(r1, 1)

    // Rotate 0 -> 1 via live 2-device CPace + ML-KEM-768 OTC pairing over OwnerMailbox (`otcSession`),
    // rescue Epoch 1, setup recovery code at Epoch 1
    let otcOffer = try await device1.initiateOtcPairing()
    let otcCompanion = try await open(
      try device(did: aliceDid, deviceId: "a11ce005-0000-4000-8000-000000000099", label: "OtcCompanion")
    )
    _ = try await otcCompanion.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    let otcInitiated = try await otcCompanion.startOtcPairing(sixDigitCode: otcOffer.sixDigitCode)
    try await device1.respondOtcPairing(sessionIdHex: otcInitiated.sessionIdHex, sixDigitCode: nil)
    let otcDone = try await otcCompanion.completeOtcPairing(sixDigitCode: otcOffer.sixDigitCode)
    XCTAssertEqual(otcDone.newEpochSeq, 1)
    await otcCompanion.close()

    _ = try await device1.createGroup(
      conversationId: ep2,
      sequencerDid: dsDid,
      title: "Epoch 2",
      description: nil
    )
    _ = try await device1.sendMessage(
      conversationId: ep2,
      messageId: "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d912",
      text: "Alice message at epoch 2"
    )
    // The automatic drain and the kick rescue race for the outbox lock on the concurrent FFI
    // queue. Restore reads the still-readable conversation Space, so publish the sender copy
    // first, as for Epoch 1.
    try await waitForSenderCopyPublication(device1, conversationId: ep2)
    let r2 = try await device1.rescueConversationOnKick(conversationId: ep2)
    XCTAssertEqual(r2, 1)

    let preRevocationCode = try await device1.setupRecoveryCode()

    // The old iPad enrolls into the mailbox with the recovery code (Gate 3 rotation 1 -> 2), then
    // Device 1 revokes its Labyrinth device key (2 -> 3), re-keys the recovery code at Epoch 3
    // (revocation invalidates pre-revocation recovery codes), rescues Epoch 3, and wipes itself.
    let ipad = try await open(try device(did: aliceDid, deviceId: ipadDeviceId, label: "OldIPad"))
    _ = try await ipad.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    let ipadStatus = try await ipad.restoreWithRecoveryCode(preRevocationCode)
    XCTAssertEqual(ipadStatus.epochSeq, 2)
    await ipad.close()
    let oldIPadKey = try XCTUnwrap(network.labyrinthDeviceKeyHex(account: aliceDid, chatDeviceId: ipadDeviceId))

    let revocation = try await device1.revokeLabyrinthDevice(targetDeviceId: oldIPadKey)
    XCTAssertEqual(revocation.status.epochSeq, 3)
    XCTAssertTrue(revocation.status.recoveryNeedsAttention)
    let persistedAttentionStatus = try await device1.labyrinthStatus()
    XCTAssertTrue(
      persistedAttentionStatus.recoveryNeedsAttention,
      "The replacement-code reminder must remain durable after the revocation return value is consumed"
    )
    XCTAssertTrue(revocation.rekeyedPasskeyIds.isEmpty)
    let recoveryCode = try XCTUnwrap(
      revocation.rekeyedRecoveryCode,
      "Revoking with an enrolled recovery code must return its one replacement copy"
    )
    XCTAssertNotEqual(recoveryCode, preRevocationCode)
    XCTAssertGreaterThan(revocation.status.recoveryGeneration, 0)
    let acknowledgedStatus = try await device1.acknowledgeRecoveryGeneration(
      expectedGeneration: revocation.status.recoveryGeneration
    )
    XCTAssertFalse(acknowledgedStatus.recoveryNeedsAttention)
    let postAcknowledgementStatus = try await device1.labyrinthStatus()
    XCTAssertFalse(postAcknowledgementStatus.recoveryNeedsAttention)

    _ = try await device1.createGroup(
      conversationId: ep3,
      sequencerDid: dsDid,
      title: "Epoch 3",
      description: nil
    )
    _ = try await device1.sendMessage(
      conversationId: ep3,
      messageId: "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d913",
      text: "Alice message at epoch 3"
    )
    try await waitForSenderCopyPublication(device1, conversationId: ep3)
    let r3 = try await device1.rescueConversationOnKick(conversationId: ep3)
    XCTAssertEqual(r3, 1)
    try await device1.signOutAndWipe()

    // Device 2 verifies pre-revocation code rejection, then restores with re-keyed code
    // (backward 3->2->1->0, rotates 3->4), rescues Epoch 4, wipes Device 2
    let device2 = try await open(try device(did: aliceDid, deviceId: "a11ce005-0000-4000-8000-000000000002", label: "Dev2"))
    _ = try await device2.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    do {
      _ = try await device2.restoreWithRecoveryCode(preRevocationCode)
      XCTFail("Pre-revocation recovery code must be rejected after device revocation")
    } catch {
      // Expected: pre-revocation recovery code invalidated on device revocation.
    }
    let st2 = try await device2.restoreWithRecoveryCode(recoveryCode)
    XCTAssertEqual(st2.epochSeq, 4)

    for cid in [ep1, ep2, ep3] {
      let count = try await device2.restoreConversationFromOwnerMailbox(conversationId: cid)
      XCTAssertEqual(count, 1, "Device 2 must restore \(cid)")
    }
    let ep1MsgsDev2 = try await device2.listMessages(conversationId: ep1, limit: 10)
    XCTAssertEqual(ep1MsgsDev2.first?.senderDid, bobDid)
    XCTAssertEqual(ep1MsgsDev2.first?.isOwn, false)

    _ = try await device2.createGroup(
      conversationId: ep4,
      sequencerDid: dsDid,
      title: "Epoch 4",
      description: nil
    )
    _ = try await device2.sendMessage(
      conversationId: ep4,
      messageId: "ad5e6f70-8192-4da3-9eb4-f5a6b7c8d914",
      text: "Device 2 message at epoch 4"
    )
    try await waitForSenderCopyPublication(device2, conversationId: ep4)
    let r4 = try await device2.rescueConversationOnKick(conversationId: ep4)
    XCTAssertEqual(r4, 1)
    try await device2.signOutAndWipe()

    // Device 3 restores with the SAME 40-char recoveryCode from Device 1 (rotates 4->5) and recovers all 4 epochs!
    let device3 = try await open(try device(did: aliceDid, deviceId: "a11ce005-0000-4000-8000-000000000003", label: "Dev3"))
    _ = try await device3.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    let st3 = try await device3.restoreWithRecoveryCode(recoveryCode)
    XCTAssertEqual(st3.epochSeq, 5)

    for cid in [ep1, ep2, ep3, ep4] {
      let count = try await device3.restoreConversationFromOwnerMailbox(conversationId: cid)
      XCTAssertEqual(count, 1, "Device 3 must restore \(cid) using original recovery code")
    }
    let ep4MsgsDev3 = try await device3.listMessages(conversationId: ep4, limit: 10)
    XCTAssertEqual(ep4MsgsDev3.first?.senderDid, aliceDid)
    XCTAssertTrue(ep4MsgsDev3.first?.plaintextJson.contains("Device 2 message at epoch 4") ?? false)

    await device3.close()
    await bob.close()
    XCTAssertEqual(network.contractViolations, [])
  }

  /// R4 per-conversation sync reaches Swift as the typed `MlsError.SyncIncomplete`. One
  /// conversation's entry is served with a forged `I13` receipt: the error names exactly that
  /// conversation, the healthy conversation's message is applied and its witness copy still
  /// drains to the conversation Space, and once the genuine entry is served the next sync applies
  /// it (the failed conversation's cursor stayed below the entry).
  func testSyncIncompleteNamesOnlyTheFailedConversationWhileHealthyOnesApplyAndDrain() async throws {
    let aliceDid = "did:plc:alicesyncincompleteaaaaa"
    let bobDid = "did:plc:bobsyncincompletebbbbbbb"
    let forgedConvo = "be6f7081-92a3-4eb4-8fc5-a6b7c8d9e001"
    let healthyConvo = "be6f7081-92a3-4eb4-8fc5-a6b7c8d9e002"
    let forgedMessageId = "be6f7081-92a3-4eb4-8fc5-a6b7c8d9e011"
    let healthyMessageId = "be6f7081-92a3-4eb4-8fc5-a6b7c8d9e012"
    let healthySpaceURI = conversationSpace(healthyConvo)

    let bob = try await open(try device(did: bobDid, deviceId: "b0b00006-0000-4000-8000-000000000001", label: "Bob"))
    _ = try await bob.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    let alice = try await open(try device(did: aliceDid, deviceId: "a11ce006-0000-4000-8000-000000000001", label: "Alice"))
    _ = try await alice.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await createGroup(forgedConvo, title: "Forged", owner: alice, peer: bob, peerDid: bobDid)
    _ = try await createGroup(healthyConvo, title: "Healthy", owner: alice, peer: bob, peerDid: bobDid)
    _ = try await bob.sendMessage(conversationId: forgedConvo, messageId: forgedMessageId, text: "served with a forged receipt")
    _ = try await bob.sendMessage(conversationId: healthyConvo, messageId: healthyMessageId, text: "applies beside the failure")
    let healthyBatchesBefore = network.recordCount(space: healthySpaceURI, repo: aliceDid, collection: batch)

    network.forgeReceipts(messageIds: [forgedMessageId])
    do {
      let applied = try await alice.sync()
      XCTFail("a forged receipt must fail its conversation; sync applied \(applied)")
    } catch let error as CatbirdMLS.MlsError {
      guard case .SyncIncomplete(let message) = error else { return XCTFail("not SyncIncomplete: \(error)") }
      XCTAssertTrue(message.hasPrefix("sync incomplete ("), message)
      XCTAssertEqual(error.syncIncompleteConversationIDs, [forgedConvo], message)
    }
    XCTAssertNil(CatbirdMLS.MlsError.Internal(message: "conversation \(forgedConvo): x").syncIncompleteConversationIDs)

    let healthyIds = try await alice.listMessages(conversationId: healthyConvo, limit: 10).map(\.messageId)
    XCTAssertTrue(healthyIds.contains(healthyMessageId), "the healthy conversation must apply beside the failure")
    let forgedIds = try await alice.listMessages(conversationId: forgedConvo, limit: 10).map(\.messageId)
    XCTAssertFalse(forgedIds.contains(forgedMessageId), "an entry whose receipt does not verify must not apply")
    try await waitUntil(timeoutSeconds: 3.0) {
      network.recordCount(space: healthySpaceURI, repo: aliceDid, collection: batch) > healthyBatchesBefore
    }
    try await waitUntil(timeoutSeconds: 3.0) {
      try await alice.listPendingLabyrinthQueue(conversationId: healthyConvo).isEmpty
    }

    network.forgeReceipts(messageIds: [])
    _ = try await alice.sync()
    let recoveredIds = try await alice.listMessages(conversationId: forgedConvo, limit: 10).map(\.messageId)
    XCTAssertTrue(recoveredIds.contains(forgedMessageId), "the genuine entry must apply on the next sync")

    await alice.close()
    await bob.close()
    XCTAssertEqual(network.contractViolations, [])
  }

  func testInventoryBackoffStillDeliversMessagesFromAnAuthorizedRoom() async throws {
    let aliceDid = "did:plc:alicelimitedinventoryaaa"
    let bobDid = "did:plc:boblimitedinventorybbbbb"
    let aliceDeviceID = "a11ce009-0000-4000-8000-000000000001"
    let roomID = "be6f7081-92a3-4eb4-8fc5-a6b7c8d9e009"
    let alice = try await open(try device(did: aliceDid, deviceId: aliceDeviceID, label: "Alice"))
    let bob = try await open(
      try device(did: bobDid, deviceId: "b0b00009-0000-4000-8000-000000000001", label: "Bob")
    )
    _ = try await alice.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await bob.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await createGroup(roomID, title: "Known room", owner: alice, peer: bob, peerDid: bobDid)

    network.rateLimitInventory(for: aliceDeviceID)
    let messages = [
      ("be6f7081-92a3-4eb4-8fc5-a6b7c8d9e091", "received alongside the first inventory denial"),
      ("be6f7081-92a3-4eb4-8fc5-a6b7c8d9e092", "received during inventory backoff"),
    ]
    for (id, text) in messages {
      _ = try await bob.sendMessage(conversationId: roomID, messageId: id, text: text)
      do {
        _ = try await alice.sync()
        XCTFail("Inventory discovery must remain incomplete")
      } catch let error as CatbirdMLS.MlsError {
        guard case .SyncIncomplete(let message) = error else { return XCTFail("Unexpected error: \(error)") }
        XCTAssertTrue(message.contains("<conversation-inventory>"), message)
        XCTAssertEqual(error.syncIncompleteConversationIDs, [], message)
      }
      let rows = try await alice.listMessages(conversationId: roomID, limit: 10)
      let matching = rows.filter { $0.messageId == id }
      XCTAssertEqual(matching.count, 1)
      XCTAssertEqual(matching.first?.senderDid, bobDid)
      XCTAssertTrue(matching.first?.plaintextJson.contains(text) == true)
      XCTAssertEqual(network.inventoryRateLimitResponseCount, 1, "Retry-After must suppress another inventory request")
    }
    await alice.close()
    await bob.close()
    XCTAssertEqual(network.contractViolations, [])
  }

  /// "Delete for Me" erases a peer's message on this device only: it leaves the local list,
  /// stays gone across a later sync, and a repeated call is a harmless no-op.
  func testDeleteMessageForMeErasesPeerMessageLocallyAndSyncDoesNotResurrectIt() async throws {
    let aliceDid = "did:plc:alicedeleteformeaaaaaaaa"
    let bobDid = "did:plc:bobdeleteformebbbbbbbbbb"
    let conversationId = "d0e1f7a2-92a3-4eb4-8fc5-a6b7c8d9e001"
    let erasedId = "d0e1f7a2-92a3-4eb4-8fc5-a6b7c8d9e011"
    let keptId = "d0e1f7a2-92a3-4eb4-8fc5-a6b7c8d9e012"

    let bob = try await open(try device(did: bobDid, deviceId: "b0b00007-0000-4000-8000-000000000001", label: "Bob"))
    _ = try await bob.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    let alice = try await open(try device(did: aliceDid, deviceId: "a11ce007-0000-4000-8000-000000000001", label: "Alice"))
    _ = try await alice.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await createGroup(conversationId, title: "Delete for me", owner: alice, peer: bob, peerDid: bobDid)
    _ = try await bob.sendMessage(conversationId: conversationId, messageId: erasedId, text: "erase me here")
    _ = try await bob.sendMessage(conversationId: conversationId, messageId: keptId, text: "keep me")
    _ = try await alice.sync()
    let before = try await alice.listMessages(conversationId: conversationId, limit: 20).map(\.messageId)
    XCTAssertTrue(before.contains(erasedId))
    XCTAssertTrue(before.contains(keptId))

    try await alice.deleteMessageForMe(conversationId: conversationId, messageId: erasedId)

    let after = try await alice.listMessages(conversationId: conversationId, limit: 20).map(\.messageId)
    XCTAssertFalse(after.contains(erasedId), "the erased message must leave this device's list")
    XCTAssertTrue(after.contains(keptId), "only the chosen message is erased")

    try await alice.deleteMessageForMe(conversationId: conversationId, messageId: erasedId)
    _ = try await alice.sync()
    let afterSync = try await alice.listMessages(conversationId: conversationId, limit: 20).map(\.messageId)
    XCTAssertFalse(afterSync.contains(erasedId), "a later sync must not bring the message back")

    let bobView = try await bob.listMessages(conversationId: conversationId, limit: 20).map(\.messageId)
    XCTAssertTrue(bobView.contains(erasedId), "the sender keeps their copy")

    await alice.close()
    await bob.close()
    XCTAssertEqual(network.contractViolations, [])
  }

  func testHonestFlushReportAndPrepareLabyrinthArchiveOutcomeTracking() async throws {
    let aliceDid = "did:plc:alicehonestflushaaaaaaaa"
    let conversationId = "e1f2a3b4-5c6d-4e7f-8a9b-0c1d2e3f4a01"
    let messageId = "e1f2a3b4-5c6d-4e7f-8a9b-0c1d2e3f4a11"
    let convoSpaceURI = conversationSpace(conversationId)
    let device1 = try await open(try device(did: aliceDid, deviceId: "a11ce010-0000-4000-8000-000000000001", label: "Dev1"))

    // 1. Freshly enrolled device without an established archive: flush returns .notEstablished
    //    and MUST NOT record a fake "Completed" timestamp (including from enrollDevice's background drain).
    _ = try await device1.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    try await Task.sleep(nanoseconds: 250_000_000)
    let preEstablishReport = try await device1.flushLabyrinthQueueReport()
    XCTAssertEqual(preEstablishReport.state, .notEstablished)
    XCTAssertEqual(preEstablishReport.flushedCount, 0)
    let outcomeBeforeEstablish = await MainActor.run { device1.lastBackupFlushOutcome }
    XCTAssertNil(outcomeBeforeEstablish, ".notEstablished flush must never fabricate a Completed outcome")

    // 2. prepareLabyrinthArchive() establishes archive -> returns Some(status) and records succeeded outcome.
    let prepared = try await device1.prepareLabyrinthArchive()
    let establishedStatus = try XCTUnwrap(prepared)
    XCTAssertTrue(establishedStatus.archiveEstablished)
    let rawOutcomeAfterPrepare = await MainActor.run { device1.lastBackupFlushOutcome }
    let outcomeAfterPrepare = try XCTUnwrap(rawOutcomeAfterPrepare)
    XCTAssertNil(outcomeAfterPrepare.failure)

    let presence = try await device1.labyrinthRecoveryPresence()
    XCTAssertTrue(presence.localState)
    XCTAssertFalse(presence.requiresRecovery)

    // 3. Queue a message while conversation Space is 503 (recording failure), then restore 200 and
    //    call flushLabyrinthQueueReport() -> returns .flushed and records recovery timestamp.
    _ = try await device1.createGroup(
      conversationId: conversationId,
      sequencerDid: dsDid,
      title: "Honest Flush Group",
      description: nil
    )
    network.setStatusOverride(503, forSpace: convoSpaceURI)
    _ = try await device1.sendMessage(
      conversationId: conversationId,
      messageId: messageId,
      text: "honest flush message"
    )
    try await waitUntil(timeoutSeconds: 3.0) { network.overrideRejections(forSpace: convoSpaceURI) > 0 }
    try await waitUntil(timeoutSeconds: 3.0) {
      await MainActor.run { device1.lastBackupFlushOutcome?.failure != nil }
    }

    network.setStatusOverride(nil, forSpace: convoSpaceURI)
    let flushedReport = try await device1.flushLabyrinthQueueReport()
    XCTAssertEqual(flushedReport.state, .flushed)
    XCTAssertGreaterThanOrEqual(flushedReport.flushedCount, 1)
    let rawOutcomeAfterFlush = await MainActor.run { device1.lastBackupFlushOutcome }
    let outcomeAfterFlush = try XCTUnwrap(rawOutcomeAfterFlush)
    XCTAssertNil(outcomeAfterFlush.failure)
    XCTAssertGreaterThanOrEqual(outcomeAfterFlush.date, outcomeAfterPrepare.date)

    // 4. Immediate repeat flush returns .idleFresh and preserves the earlier completion timestamp unchanged.
    try await Task.sleep(nanoseconds: 50_000_000)
    let idleReport = try await device1.flushLabyrinthQueueReport()
    XCTAssertEqual(idleReport.state, .idleFresh)
    XCTAssertEqual(idleReport.flushedCount, 0)
    let outcomeAfterIdle = await MainActor.run { device1.lastBackupFlushOutcome }
    XCTAssertEqual(outcomeAfterIdle, outcomeAfterFlush)

    _ = try await device1.setupRecoveryCode()

    // 5. Device 2 on the same account (remote archive already exists): prepareLabyrinthArchive returns nil
    //    and MUST NOT record a succeeded outcome.
    MLSBackupFlushFailureLog.shared.clear(account: aliceDid)
    let device2 = try await open(try device(did: aliceDid, deviceId: "a11ce010-0000-4000-8000-000000000002", label: "Dev2"))
    _ = try await device2.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    try await Task.sleep(nanoseconds: 250_000_000)
    let beforeDevice2Prepare = await MainActor.run { device2.lastBackupFlushOutcome }
    XCTAssertNil(beforeDevice2Prepare)
    let device2Prepared = try await device2.prepareLabyrinthArchive()
    XCTAssertNil(device2Prepared, "Device 2 must receive nil when remote archive already requires recovery")
    let afterDevice2Prepare = await MainActor.run { device2.lastBackupFlushOutcome }
    XCTAssertNil(afterDevice2Prepare, "prepareLabyrinthArchive returning nil must not record succeeded")

    // 6. When Spaces is unreachable (503), prepareLabyrinthArchive throws and records a failed outcome.
    let failingDid = "did:plc:alicepreparefailaaaaaaaa"
    let failingMailbox = "at:space/\(failingDid)/blue.catbird.partridge.mailbox/self"
    let failingDevice = try await open(try device(did: failingDid, deviceId: "a11ce011-0000-4000-8000-000000000001", label: "FailDev"))
    _ = try await failingDevice.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    network.setStatusOverride(503, forSpace: failingMailbox)
    do {
      _ = try await failingDevice.prepareLabyrinthArchive()
      XCTFail("Expected prepareLabyrinthArchive to throw when mailbox Space returns 503")
    } catch {
      // Expected.
    }
    let rawFailedOutcome = await MainActor.run { failingDevice.lastBackupFlushOutcome }
    let failedOutcome = try XCTUnwrap(rawFailedOutcome)
    XCTAssertNotNil(failedOutcome.failure)

    await failingDevice.close()
    await device2.close()
    await device1.close()
    XCTAssertEqual(network.contractViolations, [])
  }

  func testRestoreAllArchivedHistoryUnionsActiveAndArchivedThreadsAndAggregatesPartialErrors() async throws {
    // Part A: Deterministic union, partial error aggregation, and incompleteSequencerDids forwarding
    // under both explicit serial (maxConcurrent: 1) and bounded concurrent (maxConcurrent > 1) execution.
    enum StubRestoreError: Error, CustomStringConvertible, Sendable {
      case blocked
      var description: String { "blocked-thread" }
    }
    let activeIds = ["c-active-1", "c-shared", "c-active-1"]
    let stubArchivedThreads = ArchivedThreadList(
      threads: [
        ArchivedThreadSummary(conversationId: "c-shared", senderHistory: true, ownerArchive: true),
        ArchivedThreadSummary(conversationId: "c-archived-ok", senderHistory: false, ownerArchive: true),
        ArchivedThreadSummary(conversationId: "c-archived-fail", senderHistory: false, ownerArchive: true)
      ],
      incompleteSequencerDids: ["did:web:unreachable.example"]
    )
    let expectedReport = RestoreAllHistoryReport(
      restoredConversations: 2,
      restoredMessages: 5,
      failedConversations: ["c-archived-fail": "blocked-thread"],
      incompleteSequencerDids: ["did:web:unreachable.example"]
    )

    let serialRecorder = ArchiveRestoreCallRecorder()
    let serialAggregated = await MLSClientCoordinator.aggregateArchivedHistoryRestore(
      activeConversationIds: activeIds,
      archivedThreads: stubArchivedThreads,
      maxConcurrent: 1
    ) { cid in
      serialRecorder.enter(cid)
      defer { serialRecorder.exit() }
      switch cid {
      case "c-active-1": return 0
      case "c-shared": return 2
      case "c-archived-ok": return 3
      case "c-archived-fail": throw StubRestoreError.blocked
      default: return 0
      }
    }
    let serialSnapshot = serialRecorder.snapshot()
    XCTAssertEqual(serialSnapshot.visited, ["c-active-1", "c-shared", "c-archived-ok", "c-archived-fail"])
    XCTAssertEqual(serialSnapshot.maxActive, 1)
    XCTAssertEqual(serialAggregated, expectedReport)

    let concurrentRecorder = ArchiveRestoreCallRecorder()
    let concurrentAggregated = await MLSClientCoordinator.aggregateArchivedHistoryRestore(
      activeConversationIds: activeIds,
      archivedThreads: stubArchivedThreads,
      maxConcurrent: 3
    ) { cid in
      concurrentRecorder.enter(cid)
      defer { concurrentRecorder.exit() }
      try? await Task.sleep(nanoseconds: 5_000_000)
      switch cid {
      case "c-active-1": return 0
      case "c-shared": return 2
      case "c-archived-ok": return 3
      case "c-archived-fail": throw StubRestoreError.blocked
      default: return 0
      }
    }
    let concurrentSnapshot = concurrentRecorder.snapshot()
    XCTAssertEqual(concurrentSnapshot.visited.count, 4)
    XCTAssertEqual(
      Set(concurrentSnapshot.visited),
      Set(["c-active-1", "c-shared", "c-archived-ok", "c-archived-fail"])
    )
    XCTAssertGreaterThan(concurrentSnapshot.maxActive, 1)
    XCTAssertLessThanOrEqual(concurrentSnapshot.maxActive, 3)
    XCTAssertEqual(concurrentAggregated, expectedReport)

    // Part B: End-to-end against NativeArchiveMockNetwork + real Rust listArchivedThreads & restoreAllArchivedHistory.
    let aliceDid = "did:plc:alicerestoreallaaaaaaaaa"
    let bobDid = "did:plc:bobrestoreallbbbbbbbbbbb"
    let healthyConvo = "f1a2b3c4-5d6e-4f70-8a91-b2c3d4e5f601"
    let blockedConvo = "f1a2b3c4-5d6e-4f70-8a91-b2c3d4e5f602"
    let activeConvo = "f1a2b3c4-5d6e-4f70-8a91-b2c3d4e5f603"

    let bob = try await open(try device(did: bobDid, deviceId: "b0b00012-0000-4000-8000-000000000001", label: "Bob"))
    _ = try await bob.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    let device1 = try await open(try device(did: aliceDid, deviceId: "a11ce012-0000-4000-8000-000000000001", label: "Dev1"))
    _ = try await device1.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    let recoveryCode = try await device1.setupRecoveryCode()

    _ = try await createGroup(healthyConvo, title: "Healthy Archived", owner: device1, peer: bob, peerDid: bobDid)
    _ = try await createGroup(blockedConvo, title: "Blocked Archived", owner: device1, peer: bob, peerDid: bobDid)

    _ = try await device1.sendMessage(
      conversationId: healthyConvo,
      messageId: "f1a2b3c4-5d6e-4f70-8a91-b2c3d4e5f611",
      text: "healthy archived message"
    )
    _ = try await device1.sendMessage(
      conversationId: blockedConvo,
      messageId: "f1a2b3c4-5d6e-4f70-8a91-b2c3d4e5f612",
      text: "blocked archived message"
    )
    try await waitForSenderCopyPublication(device1, conversationId: healthyConvo)
    try await waitForSenderCopyPublication(device1, conversationId: blockedConvo)
    _ = try await device1.rescueConversationOnKick(conversationId: healthyConvo)
    _ = try await device1.rescueConversationOnKick(conversationId: blockedConvo)
    try await device1.signOutAndWipe()

    let device2 = try await open(try device(did: aliceDid, deviceId: "a11ce012-0000-4000-8000-000000000002", label: "Dev2"))
    _ = try await device2.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await device2.restoreWithRecoveryCode(recoveryCode)

    // Create an active-only conversation on Device 2 and simulate 403 removal on blockedConvo.
    _ = try await device2.createGroup(
      conversationId: activeConvo,
      sequencerDid: dsDid,
      title: "Active Only",
      description: nil
    )
    let archived = try await device2.listArchivedThreads()
    let archivedIds = Set(archived.threads.map(\.conversationId))
    XCTAssertTrue(archivedIds.contains(healthyConvo))
    XCTAssertTrue(archivedIds.contains(blockedConvo))

    network.setStatusOverride(403, forSpace: conversationSpace(blockedConvo))
    let report = try await device2.restoreAllArchivedHistory()
    XCTAssertEqual(report.restoredConversations, 1)
    XCTAssertEqual(report.restoredMessages, 1)
    XCTAssertEqual(Array(report.failedConversations.keys), [blockedConvo])
    XCTAssertTrue(
      report.failedConversations[blockedConvo]?.contains("ArchiveDeletionInventoryUnavailable") == true,
      "Unexpected failure description: \(report.failedConversations)"
    )
    XCTAssertEqual(report.incompleteSequencerDids, [])

    let restoredMsgs = try await device2.listMessages(conversationId: healthyConvo, limit: 10)
    XCTAssertEqual(restoredMsgs.count, 1)
    XCTAssertTrue(restoredMsgs.first?.plaintextJson.contains("healthy archived message") == true)

    await device2.close()
    await bob.close()
    XCTAssertEqual(network.contractViolations, [])
  }

  func testZeroHexOtcPairingDiscoveryAndNonDestructivePollThroughCoordinator() async throws {
    let aliceDid = "did:plc:aliceotcwrapperaaaaaaaaa"
    let device1 = try await open(try device(did: aliceDid, deviceId: "a11ce013-0000-4000-8000-000000000001", label: "Dev1"))
    _ = try await device1.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    let device2 = try await open(try device(did: aliceDid, deviceId: "a11ce013-0000-4000-8000-000000000002", label: "Dev2"))
    _ = try await device2.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)

    // Device 2 starts pairing with generated code and polls before approval -> .waitingForApproval (non-destructive).
    let initiated = try await device2.startOtcPairingWithGeneratedCode()
    XCTAssertEqual(initiated.sixDigitCode.count, 6)
    XCTAssertEqual(initiated.formattedCode.count, 7)

    let firstPoll = try await device2.pollOtcPairing(sixDigitCode: initiated.sixDigitCode)
    XCTAssertEqual(firstPoll, .waitingForApproval)

    // Device 2 excludes its own pending session; Device 1 discovers it automatically.
    let selfSessions = try await device2.listPendingOtcSessions()
    XCTAssertTrue(selfSessions.isEmpty)

    let discovered = try await device1.listPendingOtcSessions()
    XCTAssertEqual(discovered.map(\.sessionIdHex), [initiated.sessionIdHex])

    // Device 1 approves directly (auto-bootstrapping archive without legacy initiateOtcPairing).
    try await device1.cancelOtcPairing()
    try await device1.respondOtcPairing(sessionIdHex: initiated.sessionIdHex, sixDigitCode: initiated.sixDigitCode)

    // Device 2 polls again with the same code -> completes cleanly!
    let completedPoll = try await device2.pollOtcPairing(sixDigitCode: initiated.sixDigitCode)
    guard case .completed(let completion) = completedPoll else {
      return XCTFail("Expected .completed after responder approval, got \(completedPoll)")
    }
    XCTAssertGreaterThanOrEqual(completion.newEpochSeq, 1)

    await device2.close()
    await device1.close()
    XCTAssertEqual(network.contractViolations, [])
  }

  // MARK: - Helpers

  private func conversationSpace(_ conversationId: String) -> String {
    "at:space/\(dsDid)/blue.catbird.partridge.conversation/\(conversationId)-0"
  }

  /// One device: fresh storage root, fresh Keychain backend, the account's own PDS host.
  private func device(did: String, deviceId: String, label: String) throws -> Device {
    let root = FileManager.default.temporaryDirectory
      .appendingPathComponent("CatbirdLabyrinthE2E-\(label)-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
    roots.append(root)
    return Device(
      config: CatbirdMlsClientConfig(
        storageRoot: root.path,
        accountDid: did,
        deviceId: deviceId,
        homeDsDid: dsDid,
        homeDsEndpoint: NativeArchiveMockNetwork.dsEndpoint,
        pdsEndpoint: NativeArchiveMockNetwork.pdsEndpoint(for: did)
      ),
      keystore: KeychainPlatformKeyStore(
        service: "blue.catbird.mls.e2e.\(label).\(UUID().uuidString)",
        backend: RecordingKeychainBackend()
      ),
      transport: PetrelPlatformTransport(
        homeDsEndpoint: URL(string: NativeArchiveMockNetwork.dsEndpoint),
        ownPdsEndpoint: URL(string: NativeArchiveMockNetwork.pdsEndpoint(for: did)),
        boundedSession: boundedSession
      )
    )
  }

  private func open(_ device: Device) async throws -> MLSClientCoordinator {
    try await MainActor.run {
      try MLSClientCoordinator(config: device.config, keystore: device.keystore, transport: device.transport)
    }
  }

  /// Live group with one peer: invite, participant acceptance, leaf-recovery fulfillment, Welcome join.
  private func createGroup(
    _ conversationId: String,
    title: String,
    owner: MLSClientCoordinator,
    peer: MLSClientCoordinator,
    peerDid: String
  ) async throws -> ConversationRow {
    let row = try await owner.createGroup(
      conversationId: conversationId,
      sequencerDid: dsDid,
      memberDids: [peerDid],
      title: title,
      description: nil
    )
    _ = try await peer.sync()
    _ = try await owner.sync()
    _ = try await peer.sync()
    let joined = try await peer.listConversations(limit: 50).first { $0.conversationId == conversationId }
    XCTAssertEqual(joined?.groupId, row.groupId, "peer must join the same MLS group")
    return row
  }

  // The rescue must follow automatic sender-copy publication. Verify that ordering even on
  // slower hosts doing signed repository and Merkle proof verification across several epochs.
  private func waitForSenderCopyPublication(
    _ device: MLSClientCoordinator,
    conversationId: String,
    file: StaticString = #filePath,
    line: UInt = #line
  ) async throws {
    var pendingMessageIDs: [String] = []
    try await waitUntil(timeoutSeconds: 30, file: file, line: line, description: {
      "sender-copy publication in \(conversationId), pending message IDs \(pendingMessageIDs)"
    }) {
      pendingMessageIDs = try await device.listPendingLabyrinthQueue(conversationId: conversationId).map(\.messageId)
      return pendingMessageIDs.isEmpty
    }
  }

  private func waitUntil(
    timeoutSeconds: TimeInterval,
    file: StaticString = #filePath,
    line: UInt = #line,
    description: () -> String = { "condition" },
    condition: () async throws -> Bool
  ) async throws {
    let deadline = Date().addingTimeInterval(timeoutSeconds)
    while Date() < deadline {
      if try await condition() {
        return
      }
      try await Task.sleep(nanoseconds: 15_000_000)
    }
    let finalCheck = try await condition()
    XCTAssertTrue(finalCheck, "Timed out after \(timeoutSeconds)s waiting for \(description())", file: file, line: line)
  }

  private static func injectTwoCharacterTypos(into code: String) -> String {
    var chars = Array(code)
    var alnumSeen = 0
    var substituted = 0
    for idx in chars.indices {
      if chars[idx].isLetter || chars[idx].isNumber {
        alnumSeen += 1
        if alnumSeen > 2 {
          chars[idx] = (chars[idx] == "A") ? "C" : "A"
          substituted += 1
          if substituted == 2 {
            break
          }
        }
      }
    }
    return String(chars)
  }
}

@MainActor
private final class EventRecorder {
  var events: [PlatformChangeEvent] = []
}
