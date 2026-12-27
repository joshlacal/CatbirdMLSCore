import CatbirdMLS
@testable import CatbirdMLSCore
import CatbirdMLSTestSupport
import Darwin
import Foundation
import Petrel
import Security
import XCTest

/// URLProtocol delivering multi-chunk responses (`64 x 16 KiB = 1 MiB`) to measure
/// `MLSBoundedURLSession` streaming buffer accumulation and outbound validator overhead.
private final class ChunkedBenchmarkURLProtocol: URLProtocol {
  nonisolated(unsafe) static var chunkCount: Int = 64
  nonisolated(unsafe) static var chunkSize: Int = 16 * 1024
  private static let sharedChunk = Data(repeating: 0x61, count: 16 * 1024)
  private static let smallJSON = Data(#"{"ok":true}"#.utf8)

  override class func canInit(with request: URLRequest) -> Bool {
    true
  }

  override class func canonicalRequest(for request: URLRequest) -> URLRequest {
    request
  }

  override func startLoading() {
    guard let url = request.url else {
      client?.urlProtocol(self, didFailWithError: URLError(.badURL))
      return
    }
    let isLarge = url.path.contains("getBlocks")
    let totalBytes = isLarge ? (Self.chunkCount * Self.chunkSize) : Self.smallJSON.count
    let resp = HTTPURLResponse(
      url: url,
      statusCode: 200,
      httpVersion: "HTTP/1.1",
      headerFields: [
        "Content-Type": isLarge ? "application/octet-stream" : "application/json",
        "Content-Length": String(totalBytes),
      ]
    )!
    client?.urlProtocol(self, didReceive: resp, cacheStoragePolicy: .notAllowed)
    if isLarge {
      let chunk = Self.chunkSize == Self.sharedChunk.count
        ? Self.sharedChunk
        : Data(repeating: 0x61, count: Self.chunkSize)
      for _ in 0..<Self.chunkCount {
        client?.urlProtocol(self, didLoad: chunk)
      }
    } else {
      client?.urlProtocol(self, didLoad: Self.smallJSON)
    }
    client?.urlProtocolDidFinishLoading(self)
  }

  override func stopLoading() {}
}

/// KeychainBackend modeling realistic `securityd` IPC roundtrip cost (`150 µs` per read/write)
/// while counting exact Keychain operations.
private final class SimulatedIPCKeychainBackend: KeychainBackend, @unchecked Sendable {
  private let lock = NSLock()
  private var items: [String: [String: Any]] = [:]
  private let ipcMicros: useconds_t
  private(set) var copyMatchingCount: Int = 0
  private(set) var writeCount: Int = 0

  init(ipcMicros: useconds_t = 150) {
    self.ipcMicros = ipcMicros
  }

  private func isDataProtection(_ dict: [String: Any]) -> Bool {
    (dict[kSecUseDataProtectionKeychain as String] as? Bool) ?? false
  }

  private func key(for dict: [String: Any]) -> String {
    let service = dict[kSecAttrService as String] as? String ?? ""
    let account = dict[kSecAttrAccount as String] as? String ?? ""
    let partition = isDataProtection(dict) ? "dp" : "legacy"
    return "\(partition)|\(service)|\(account)"
  }

  private func simulateIPC() {
    if ipcMicros > 0 {
      usleep(ipcMicros)
    }
  }

  func resetCounters() {
    lock.lock()
    copyMatchingCount = 0
    writeCount = 0
    lock.unlock()
  }

  func add(_ attributes: [String: Any]) -> OSStatus {
    simulateIPC()
    lock.lock()
    defer { lock.unlock() }
    writeCount += 1
    let k = key(for: attributes)
    if items[k] != nil {
      return errSecDuplicateItem
    }
    items[k] = attributes
    return errSecSuccess
  }

  func copyMatching(_ query: [String: Any]) -> (OSStatus, AnyObject?) {
    simulateIPC()
    lock.lock()
    defer { lock.unlock() }
    copyMatchingCount += 1
    let k = key(for: query)
    guard let stored = items[k],
          let data = stored[kSecValueData as String] as? Data
    else {
      return (errSecItemNotFound, nil)
    }
    return (errSecSuccess, data as NSData)
  }

  func update(_ query: [String: Any], _ attributesToUpdate: [String: Any]) -> OSStatus {
    simulateIPC()
    lock.lock()
    defer { lock.unlock() }
    writeCount += 1
    let k = key(for: query)
    guard var stored = items[k] else {
      return errSecItemNotFound
    }
    for (attrK, attrV) in attributesToUpdate {
      stored[attrK] = attrV
    }
    items[k] = stored
    return errSecSuccess
  }

  func delete(_ query: [String: Any]) -> OSStatus {
    simulateIPC()
    lock.lock()
    defer { lock.unlock() }
    writeCount += 1
    if query[kSecAttrAccount as String] is String {
      let k = key(for: query)
      return items.removeValue(forKey: k) != nil ? errSecSuccess : errSecItemNotFound
    }
    let service = query[kSecAttrService as String] as? String ?? ""
    let partition = isDataProtection(query) ? "dp" : "legacy"
    let matching = items.keys.filter { $0.hasPrefix("\(partition)|\(service)|") }
    guard !matching.isEmpty else { return errSecItemNotFound }
    for k in matching {
      items.removeValue(forKey: k)
    }
    return errSecSuccess
  }
}

private final class DelayedCapabilitySource: MLSChatCapabilitySource, @unchecked Sendable {
  private let lock = NSLock()
  private let delayNs: UInt64
  private(set) var totalNetworkCalls: Int = 0

  init(delayMs: UInt64 = 8) {
    self.delayNs = delayMs * 1_000_000
  }

  func didDocument(for did: String) async throws -> DIDDocument {
    lock.withLock { totalNetworkCalls += 1 }
    try await Task.sleep(nanoseconds: delayNs)
    return DIDDocument(
      id: did,
      verificationMethod: [
        VerificationMethod(
          id: "\(did)#atproto_kem",
          type: "Multikey",
          controller: did,
          publicKeyMultibase: "zDnaerDaTF5BXEavCrfRZEk316dpbLsfPDZ3WJ5hRTPFU2169"
        ),
      ],
      service: [
        Service(
          id: "#atproto_pds",
          type: "AtprotoPersonalDataServer",
          serviceEndpoint: "https://pds.example.com"
        ),
      ]
    )
  }

  func declarationState(for did: String, pds: URL) async throws -> MLSChatDeclarationState {
    lock.withLock { totalNetworkCalls += 1 }
    try await Task.sleep(nanoseconds: delayNs)
    return .valid
  }

  func deviceRecordCount(for did: String, pds: URL) async throws -> Int {
    lock.withLock { totalNetworkCalls += 1 }
    try await Task.sleep(nanoseconds: delayNs)
    return 2
  }
}

final class MLSPerformanceBenchmarksTests: XCTestCase {
  private var tempRoot: URL!

  override func setUpWithError() throws {
    try super.setUpWithError()
    tempRoot = FileManager.default.temporaryDirectory
      .appendingPathComponent("CatbirdMLSPerfBench-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: tempRoot, withIntermediateDirectories: true)
  }

  override func tearDownWithError() throws {
    if let tempRoot {
      let trashRoot = FileManager.default.temporaryDirectory
        .appendingPathComponent("_trash-CatbirdMLSPerfBench", isDirectory: true)
      try? FileManager.default.createDirectory(at: trashRoot, withIntermediateDirectories: true)
      try? FileManager.default.moveItem(
        at: tempRoot,
        to: trashRoot.appendingPathComponent(tempRoot.lastPathComponent)
      )
    }
    tempRoot = nil
    try super.tearDownWithError()
  }

  private static func micros(_ duration: Duration) -> Double {
    Double(duration.components.seconds) * 1_000_000.0
      + Double(duration.components.attoseconds) / 1_000_000_000_000.0
  }

  private static func stats(_ samplesUs: [Double]) -> (p50: Double, p95: Double, mean: Double) {
    guard !samplesUs.isEmpty else { return (0, 0, 0) }
    let sorted = samplesUs.sorted()
    let p50 = sorted[sorted.count / 2]
    let p95Index = min(sorted.count - 1, Int(Double(sorted.count - 1) * 0.95))
    let p95 = sorted[p95Index]
    let mean = sorted.reduce(0, +) / Double(sorted.count)
    return (p50, p95, mean)
  }

  func testBench1_SQLCipherLifecycleProtectionAndBatchMessageRead() async throws {
    NativeArchiveMockNetwork.shared.reset()
    let boundedSession = MLSBoundedURLSession(protocolClasses: [NativeArchiveMockURLProtocol.self])
    defer { boundedSession.invalidateAndCancel() }

    let accountDid = "did:plc:perfbenchauseraaaaaaaaaa"
    let conversationId = "8a1f2c3e-4b5d-4e6f-8a7b-9c0d1e2f3b01"
    let deviceId = "8a1f2c3e-4b5d-4e6f-8a7b-9c0d1e2f3a01"
    let backend = SimulatedIPCKeychainBackend(ipcMicros: 150)
    let keystore = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.perf1.\(UUID().uuidString)",
      accessGroup: nil,
      backend: backend
    )
    let transport = PetrelPlatformTransport(
      homeDsEndpoint: URL(string: NativeArchiveMockNetwork.dsEndpoint),
      ownPdsEndpoint: URL(string: NativeArchiveMockNetwork.pdsEndpoint(for: accountDid)),
      boundedSession: boundedSession,
      httpOverride: { NativeArchiveMockNetwork.shared.handle($0) }
    )
    let config = CatbirdMlsClientConfig(
      storageRoot: tempRoot.path,
      accountDid: accountDid,
      deviceId: deviceId,
      homeDsDid: NativeArchiveMockNetwork.dsDid,
      homeDsEndpoint: NativeArchiveMockNetwork.dsEndpoint,
      pdsEndpoint: NativeArchiveMockNetwork.pdsEndpoint(for: accountDid)
    )

    let openT0 = ContinuousClock.now
    let coordinator = try await MLSClientCoordinator.open(
      config: config,
      keystore: keystore,
      transport: transport
    )
    let openUs = Self.micros(openT0.duration(to: ContinuousClock.now))

    _ = try await coordinator.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    let convo = try await coordinator.createGroup(
      conversationId: conversationId,
      sequencerDid: NativeArchiveMockNetwork.dsDid,
      title: "Perf Bench Thread",
      description: nil
    )

    // Batch import 200 realistic messages (half incoming canonical payload, half own display JSON)
    let nowMs = Int64(Date().timeIntervalSince1970 * 1000)
    var historyRows: [MessageRow] = []
    historyRows.reserveCapacity(200)
    for seq in 1...200 {
      let msgId = String(format: "8a1f2c3e-4b5d-4e6f-8a7b-%012x", seq)
      let jsonStr: String
      if seq % 2 == 0 {
        jsonStr = #"{"version":1,"messageType":"text","text":"Incoming message number \#(seq) with realistic length"}"#
      } else {
        jsonStr = #"{"text":"Outgoing message number \#(seq) stored as display json"}"#
      }
      historyRows.append(
        MessageRow(
          messageId: msgId,
          conversationId: conversationId,
          groupId: convo.groupId,
          epoch: 0,
          seq: Int64(seq),
          senderDid: accountDid,
          senderDeviceId: deviceId,
          plaintextJson: jsonStr,
          createdAtMs: nowMs + Int64(seq),
          isOwn: seq % 2 != 0
        )
      )
    }

    let importT0 = ContinuousClock.now
    let imported = try await coordinator.importConversationHistory(
      conversationId: conversationId,
      messages: historyRows
    )
    let importUs = Self.micros(importT0.duration(to: ContinuousClock.now))
    XCTAssertEqual(imported, 200)

    // Measure `applyProtectionAttributes` repeated calls (called on every sync > 0 and push)
    let mlsDir = MLSAppGroupStorage.mlsDirectoryURL(storageRoot: tempRoot)
    var protectionSamples: [Double] = []
    for _ in 0..<40 {
      let t0 = ContinuousClock.now
      try MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: mlsDir)
      protectionSamples.append(Self.micros(t0.duration(to: ContinuousClock.now)))
    }
    let protStats = Self.stats(protectionSamples)

    // Measure 25 full conversation + 200-message read + model + payload decode passes
    var readSamples: [Double] = []
    for _ in 0..<25 {
      let t0 = ContinuousClock.now
      let convos = try await coordinator.listConversations(limit: 50)
      let rows = try await coordinator.listMessages(conversationId: conversationId, limit: 200)
      var decodedCount = 0
      for row in rows {
        let model = MLSMessageModel(row: row, currentUserDID: accountDid)
        if model.parsedPayload() != nil {
          decodedCount += 1
        }
      }
      XCTAssertEqual(convos.count, 1)
      XCTAssertEqual(rows.count, 200)
      XCTAssertEqual(decodedCount, 200, "Both incoming wire JSON and outgoing display JSON must decode cleanly")
      readSamples.append(Self.micros(t0.duration(to: ContinuousClock.now)))
    }
    let readStats = Self.stats(readSamples)

    // Measure background checkpoint + foreground resume cycle
    let bgT0 = ContinuousClock.now
    _ = try await coordinator.prepareForBackground()
    try await coordinator.resumeFromBackground()
    let bgResumeUs = Self.micros(bgT0.duration(to: ContinuousClock.now))

    print(
      String(
        format: "[BENCH-1] open=%.0fµs import200=%.0fµs applyProtection(p50=%.1fµs p95=%.1fµs) read200+decode(p50=%.0fµs p95=%.0fµs) bg+resume=%.0fµs",
        openUs, importUs, protStats.p50, protStats.p95, readStats.p50, readStats.p95, bgResumeUs
      )
    )

    await coordinator.close()
  }

  func testBench2_SendPipelinePostSendRefreshAndSyncContention() async throws {
    NativeArchiveMockNetwork.shared.reset()
    let boundedSession = MLSBoundedURLSession(protocolClasses: [NativeArchiveMockURLProtocol.self])
    defer { boundedSession.invalidateAndCancel() }

    let accountDid = "did:plc:perfbenchbuseraaaaaaaaaa"
    let conversationId = "9b1f2c3e-4b5d-4e6f-8a7b-9c0d1e2f3b02"
    let deviceId = "9b1f2c3e-4b5d-4e6f-8a7b-9c0d1e2f3a02"
    let backend = SimulatedIPCKeychainBackend(ipcMicros: 150)
    let keystore = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.perf2.\(UUID().uuidString)",
      accessGroup: nil,
      backend: backend
    )

    let httpCountLock = NSLock()
    nonisolated(unsafe) var totalHttpCalls = 0
    nonisolated(unsafe) var dsHttpCalls = 0
    let transport = PetrelPlatformTransport(
      homeDsEndpoint: URL(string: NativeArchiveMockNetwork.dsEndpoint),
      ownPdsEndpoint: URL(string: NativeArchiveMockNetwork.pdsEndpoint(for: accountDid)),
      boundedSession: boundedSession,
      httpOverride: { req in
        httpCountLock.withLock {
          totalHttpCalls += 1
          if req.url.hasPrefix(NativeArchiveMockNetwork.dsEndpoint) {
            dsHttpCalls += 1
          }
        }
        // Model minimal 1ms local/LAN transport overhead
        usleep(1_000)
        return NativeArchiveMockNetwork.shared.handle(req)
      }
    )
    let config = CatbirdMlsClientConfig(
      storageRoot: tempRoot.path,
      accountDid: accountDid,
      deviceId: deviceId,
      homeDsDid: NativeArchiveMockNetwork.dsDid,
      homeDsEndpoint: NativeArchiveMockNetwork.dsEndpoint,
      pdsEndpoint: NativeArchiveMockNetwork.pdsEndpoint(for: accountDid)
    )

    let coordinator = try await MLSClientCoordinator.open(
      config: config,
      keystore: keystore,
      transport: transport
    )
    _ = try await coordinator.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await coordinator.createGroup(
      conversationId: conversationId,
      sequencerDid: NativeArchiveMockNetwork.dsDid,
      title: "Send Pipeline Bench",
      description: nil
    )

    backend.resetCounters()
    httpCountLock.withLock {
      totalHttpCalls = 0
      dsHttpCalls = 0
    }

    // Simulate 15 sequential live sends, each followed by 2 UI refresh observers
    // (as happens when both send completion and observer notification run `refreshFromCoordinator`:
    // listMessages + markConversationRead + acknowledgeEntriesUpTo)
    var sendStepSamples: [Double] = []
    let burstT0 = ContinuousClock.now
    for i in 1...15 {
      let stepT0 = ContinuousClock.now
      let msgId = String(format: "9b1f2c3e-4b5d-4e6f-8a7b-%012x", i)
      let sent = try await coordinator.sendMessage(
        conversationId: conversationId,
        messageId: msgId,
        text: "Burst chat message \(i)"
      )
      for _ in 0..<2 {
        let rows = try await coordinator.listMessages(conversationId: conversationId, limit: 50)
        let maxSeq = rows.map(\.seq).max() ?? sent.seq
        _ = try await coordinator.markConversationRead(conversationId: conversationId, readThroughSeq: maxSeq)
        try await coordinator.acknowledgeEntriesUpTo(conversationId: conversationId, upToSeq: maxSeq)
      }
      sendStepSamples.append(Self.micros(stepT0.duration(to: ContinuousClock.now)))
    }
    let burstTotalMs = Self.micros(burstT0.duration(to: ContinuousClock.now)) / 1000.0
    let sendStats = Self.stats(sendStepSamples)

    // Also measure 4 concurrent `sync()` calls colliding (AppState + DataSource + Darwin wakeup + poll)
    let syncStormT0 = ContinuousClock.now
    try await withThrowingTaskGroup(of: UInt32.self) { group in
      for _ in 0..<4 {
        group.addTask {
          try await coordinator.sync()
        }
      }
      for try await _ in group {}
    }
    let syncStormMs = Self.micros(syncStormT0.duration(to: ContinuousClock.now)) / 1000.0

    let (observedHttpCalls, observedDsCalls) = httpCountLock.withLock { (totalHttpCalls, dsHttpCalls) }
    let keychainReads = backend.copyMatchingCount
    XCTAssertEqual(NativeArchiveMockNetwork.shared.contractViolations, [])
    // Live DS calls: 15 sends (30 DS calls) + 15 deduplicated acks (vs 30) + 1 coalesced sync (~5 DS calls vs 20) = ~50 DS calls (vs 110 baseline)
    XCTAssertLessThanOrEqual(observedDsCalls, 56)
    // Total HTTP calls including coalesced background Space flushes <= 64 (vs 110 in baseline)
    XCTAssertLessThanOrEqual(observedHttpCalls, 64)

    print(
      String(
        format: "[BENCH-2] burst15_total=%.1fms step(p50=%.0fµs p95=%.0fµs mean=%.0fµs) syncStorm4=%.1fms httpCalls=%d(ds=%d) keychainReads=%d",
        burstTotalMs, sendStats.p50, sendStats.p95, sendStats.mean, syncStormMs, observedHttpCalls, observedDsCalls, keychainReads
      )
    )

    await coordinator.close()
  }

  func testBench3_KeychainAndSealedPushWakeHotPath() throws {
    let backend = SimulatedIPCKeychainBackend(ipcMicros: 150)
    let keystore = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.perf3.\(UUID().uuidString)",
      accessGroup: nil,
      backend: backend
    )
    let accountDid = "did:plc:perfbench3pushwakeuser00"
    let didHash = try MLSAppGroupStorage.accountDidHash(for: accountDid)
    let pushKey = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"

    _ = try keystore.loadOrCreateDbKey(accountDidHash: didHash)
    try keystore.storeSignatureKeypair(
      keyId: "mls-signer:\(didHash)",
      keypairBytes: Data(repeating: 0x42, count: 32)
    )
    try keystore.storeCachedChatDpopToken(
      accountDidHash: didHash,
      token: "eyJhbGciOiJFZERTQSJ9.valid.sig",
      expiresAtMs: Int64(Date().timeIntervalSince1970 * 1000) + 300_000
    )
    try keystore.storePushWakeKey(pushKey: pushKey, appId: "blue.catbird", accountDid: accountDid)

    let header = Data(
      #"{"wakeKind":"application","conversationId":"11111111-2222-4333-8444-555555555555","generation":2,"seq":42,"epoch":4,"fetchRequired":false}"#
        .utf8
    )
    let inlineCt = Data(repeating: 0x7E, count: 512)
    let sealed = try PushWakeEnvelope.seal(
      header: header,
      ciphertext: inlineCt,
      keys: PushWakeEnvelope.Keys(pushKey: pushKey),
      appId: "blue.catbird"
    )
    let userInfo: [AnyHashable: Any] = [
      "aps": ["alert": ["body": "New message"], "mutable-content": 1],
      "catbird": sealed,
    ]

    backend.resetCounters()
    var samples: [Double] = []
    for _ in 0..<80 {
      let t0 = ContinuousClock.now
      let dbKey = try keystore.loadDbKey(accountDidHash: didHash)
      let sigKey = try keystore.loadSignatureKeypair(keyId: "mls-signer:\(didHash)")
      let dpop = try keystore.loadCachedChatDpopToken(accountDidHash: didHash)
      let wake = MLSPushExtensionProcessor.decodePushWakePayload(from: userInfo, wakeKeys: keystore)
      XCTAssertEqual(dbKey.count, 32)
      XCTAssertEqual(sigKey?.count, 32)
      XCTAssertNotNil(dpop)
      XCTAssertEqual(wake?.entrySeq, 42)
      samples.append(Self.micros(t0.duration(to: ContinuousClock.now)))
    }
    let st = Self.stats(samples)
    XCTAssertEqual(backend.copyMatchingCount, 80 * 5, "Read each credential once and resolve the push key index and record")
    print(
      String(
        format: "[BENCH-3] keychain+sealedWake x80: p50=%.1fµs p95=%.1fµs mean=%.1fµs keychainReads=%d",
        st.p50, st.p95, st.mean, backend.copyMatchingCount
      )
    )
  }

  func testBench4_TransportBufferingValidatorPayloadHexAndCapabilityMicrobench() async throws {
    let boundedSession = MLSBoundedURLSession(protocolClasses: [ChunkedBenchmarkURLProtocol.self])
    defer { boundedSession.invalidateAndCancel() }

    let transport = PetrelPlatformTransport(
      homeDsEndpoint: URL(string: "https://chat.catbird.blue"),
      ownPdsEndpoint: URL(string: "https://pds.catbird.blue"),
      boundedSession: boundedSession
    )

    // 4a. Streaming 1 MiB (64 x 16 KiB chunks) + SSRF/NSID validation x 30
    var streamSamples: [Double] = []
    for i in 0..<30 {
      let t0 = ContinuousClock.now
      let resp = try await Task.detached {
        try transport.executeHttp(
          request: PlatformHttpRequest(
            method: "GET",
            url: "https://chat.catbird.blue/xrpc/com.atproto.sync.getBlocks?did=did%3Aplc%3Aalice&cids=bafy\(i)",
            headers: [PlatformHttpHeader(name: "Accept", value: "application/octet-stream")],
            body: nil
          )
        )
      }.value
      XCTAssertEqual(resp.status, 200)
      XCTAssertEqual(resp.body.count, 64 * 16 * 1024)
      streamSamples.append(Self.micros(t0.duration(to: ContinuousClock.now)))
    }
    let streamStats = Self.stats(streamSamples)

    // 4b. Small XRPC validation + execution x 200
    let smallT0 = ContinuousClock.now
    try await Task.detached {
      for i in 0..<200 {
        let url = (i % 4 == 0)
          ? "https://pds.catbird.blue/xrpc/com.atproto.identity.resolveDid?did=did%3Aplc%3Apeer\(i)"
          : "https://chat.catbird.blue/xrpc/blue.catbird.chat.getEntries?conversationId=conv-\(i)&afterSeq=0"
        let resp = try transport.executeHttp(
          request: PlatformHttpRequest(
            method: "GET",
            url: url,
            headers: [PlatformHttpHeader(name: "Authorization", value: "Bearer test-token")],
            body: nil
          )
        )
        XCTAssertEqual(resp.status, 200)
      }
    }.value
    let smallPerReqUs = Self.micros(smallT0.duration(to: ContinuousClock.now)) / 200.0

    // 4c. MLSMessagePayload encode + decode x 2,000
    let payloads: [MLSMessagePayload] = [
      .text("Hello world! Checking MLS payload speed"),
      .text("Check this link", embed: .link(MLSLinkEmbed(url: "https://catbird.blue", title: "Catbird"))),
      .reaction(messageId: "01ARZ3NDEKTSV4RRFFQ69G5FAV", emoji: "🔥", action: .add),
      .edit(targetMessageId: "01ARZ3NDEKTSV4RRFFQ69G5FAV", newText: "Updated message text"),
    ]
    let encodedPayloads = try payloads.map { try $0.encodeToJSON() }
    let payloadT0 = ContinuousClock.now
    for i in 0..<2_000 {
      let idx = i & 3
      let data = try payloads[idx].encodeToJSON()
      let decoded = try MLSMessagePayload.decodeFromJSON(encodedPayloads[idx])
      XCTAssertEqual(decoded.version, 1)
      XCTAssertFalse(data.isEmpty)
    }
    let payloadTotalUs = Self.micros(payloadT0.duration(to: ContinuousClock.now))

    // 4d. Hex encode + decode x 2,000 (32-byte group ID)
    let sampleBytes = Data((0..<32).map { UInt8($0 * 7 &+ 3) })
    let hexT0 = ContinuousClock.now
    for _ in 0..<2_000 {
      let hex = sampleBytes.hexEncodedString()
      let roundTrip = Data(hexEncoded: hex)
      XCTAssertEqual(roundTrip?.count, 32)
    }
    let hexTotalUs = Self.micros(hexT0.duration(to: ContinuousClock.now))

    // 4e. MLSChatCapabilityResolver: 12 concurrent requests across 3 unique DIDs
    let capSource = DelayedCapabilitySource(delayMs: 8)
    let resolver = MLSChatCapabilityResolver(source: capSource)
    let dids = [
      "did:plc:capbenchuseraaaaaaaaaa01",
      "did:plc:capbenchuseraaaaaaaaaa02",
      "did:plc:capbenchuseraaaaaaaaaa03",
    ]
    let capT0 = ContinuousClock.now
    await withTaskGroup(of: MLSChatCapability.self) { group in
      for i in 0..<12 {
        let did = dids[i % dids.count]
        group.addTask {
          await resolver.capability(for: did)
        }
      }
      for await res in group {
        XCTAssertEqual(res, .capable)
      }
    }
    let capMs = Self.micros(capT0.duration(to: ContinuousClock.now)) / 1000.0
    XCTAssertEqual(
      capSource.totalNetworkCalls,
      9,
      "12 concurrent capability lookups across 3 unique DIDs must coalesce to 3 lookups x 3 queries = 9 calls"
    )

    print(
      String(
        format: "[BENCH-4] stream1MB(p50=%.0fµs p95=%.0fµs) xrpcValidateExec=%.1fµs/req payload2000=%.0fµs hex2000=%.0fµs cap12x3=(%.1fms, netCalls=%d)",
        streamStats.p50, streamStats.p95, smallPerReqUs, payloadTotalUs, hexTotalUs, capMs, capSource.totalNetworkCalls
      )
    )
  }

  func testBench5_PayloadFastPathAndKeychainCacheInvalidationInvariants() throws {
    // 1. Verify simple & escaped outgoing display JSON (`{"text":"..."}`) and wire JSON decode identically
    let outgoingSimple = MessageRow(
      messageId: "9b1f2c3e-4b5d-4e6f-8a7b-000000000001",
      conversationId: "9b1f2c3e-4b5d-4e6f-8a7b-9c0d1e2f3b02",
      groupId: Data(repeating: 0x11, count: 32),
      epoch: 1,
      seq: 1,
      senderDid: "did:plc:perfbenchauseraaaaaaaaaa",
      senderDeviceId: "9b1f2c3e-4b5d-4e6f-8a7b-9c0d1e2f3a01",
      plaintextJson: #"{"text":"Fast path outgoing text 🚀"}"#,
      createdAtMs: 1_730_000_000_000,
      isOwn: true
    )
    let outgoingEscaped = MessageRow(
      messageId: "9b1f2c3e-4b5d-4e6f-8a7b-000000000002",
      conversationId: "9b1f2c3e-4b5d-4e6f-8a7b-9c0d1e2f3b02",
      groupId: Data(repeating: 0x11, count: 32),
      epoch: 1,
      seq: 2,
      senderDid: "did:plc:perfbenchauseraaaaaaaaaa",
      senderDeviceId: "9b1f2c3e-4b5d-4e6f-8a7b-9c0d1e2f3a01",
      plaintextJson: #"{"text":"Line 1\n\"Quoted\" \\ slash"}"#,
      createdAtMs: 1_730_000_001_000,
      isOwn: true
    )
    let modelSimple = MLSMessageModel(row: outgoingSimple, currentUserDID: outgoingSimple.senderDid)
    let modelEscaped = MLSMessageModel(row: outgoingEscaped, currentUserDID: outgoingEscaped.senderDid)
    XCTAssertEqual(modelSimple.parsedPayload()?.text, "Fast path outgoing text 🚀")
    XCTAssertEqual(modelSimple.parsedPayload()?.messageType, .text)
    XCTAssertEqual(modelEscaped.parsedPayload()?.text, "Line 1\n\"Quoted\" \\ slash")
    XCTAssertEqual(modelEscaped.parsedPayload()?.messageType, .text)

    // Auth material is shared between the app and its notification extension.
    let did = "did:plc:perfcacheinvalidationaaa"
    let didHash = try MLSAppGroupStorage.accountDidHash(for: did)
    let backend = SimulatedIPCKeychainBackend(ipcMicros: 10)
    let storeA = KeychainPlatformKeyStore(service: "blue.catbird.mls.cachetest", accessGroup: nil, backend: backend)
    let storeB = KeychainPlatformKeyStore(service: "blue.catbird.mls.cachetest", accessGroup: nil, backend: backend)
    let expiry = Int64(Date().timeIntervalSince1970 * 1000) + 600_000
    try storeB.storeCachedChatDpopToken(accountDidHash: didHash, token: "first-token", expiresAtMs: expiry)
    XCTAssertEqual(try storeA.loadCachedChatDpopToken(accountDidHash: didHash), "first-token")
    try storeB.storeCachedChatDpopToken(accountDidHash: didHash, token: "refreshed-token", expiresAtMs: expiry)
    XCTAssertEqual(try storeA.loadCachedChatDpopToken(accountDidHash: didHash), "refreshed-token")

    let oldDbKey = try storeA.loadOrCreateDbKey(accountDidHash: didHash)
    XCTAssertEqual(try storeB.loadDbKey(accountDidHash: didHash), oldDbKey)
    let sigKeyId = "mls-signer:\(didHash)"
    let firstSigner = Data(repeating: 0xBB, count: 32)
    let nextSigner = Data(repeating: 0xBC, count: 32)
    try storeB.storeSignatureKeypair(keyId: sigKeyId, keypairBytes: firstSigner)
    XCTAssertEqual(try storeA.loadSignatureKeypair(keyId: sigKeyId), firstSigner)
    try storeB.storeSignatureKeypair(keyId: sigKeyId, keypairBytes: nextSigner)
    XCTAssertEqual(try storeA.loadSignatureKeypair(keyId: sigKeyId), nextSigner)
    let wakeRaw = Data(repeating: 0xCC, count: 32).base64urlEncodedString()
    try storeA.storePushWakeKey(
      pushKey: wakeRaw,
      appId: "blue.catbird",
      accountDid: did
    )
    let wakeKeys = PushWakeEnvelope.Keys(pushKey: wakeRaw)
    XCTAssertNotNil(storeA.resolvedPushWakeMaterial(forKid: wakeKeys.kid))

    let rotated = Data(repeating: 0xDD, count: 32).base64urlEncodedString()
    let rotatedKid = PushWakeEnvelope.Keys(pushKey: rotated).kid
    try storeB.storePushWakeKey(pushKey: rotated, appId: "blue.catbird", accountDid: did)
    XCTAssertNil(storeA.resolvedPushWakeMaterial(forKid: wakeKeys.kid))
    XCTAssertNotNil(storeA.resolvedPushWakeMaterial(forKid: rotatedKid))

    try storeB.deleteAccountKeys(accountDidHash: didHash)
    XCTAssertThrowsError(try storeA.loadDbKey(accountDidHash: didHash))
    XCTAssertNil(try storeA.loadSignatureKeypair(keyId: sigKeyId))
    XCTAssertNil(try storeA.loadCachedChatDpopToken(accountDidHash: didHash))
    XCTAssertNil(storeA.resolvedPushWakeMaterial(forKid: rotatedKid))
    let newDbKey = try storeB.loadOrCreateDbKey(accountDidHash: didHash)
    XCTAssertNotEqual(oldDbKey, newDbKey)
    XCTAssertEqual(try storeA.loadOrCreateDbKey(accountDidHash: didHash), newDbKey)
  }

  func testBench6_WP4SendServiceAuthPrewarmOneRttLatencyAndZeroJtiReuse() async throws {
    NativeArchiveMockNetwork.shared.reset()
    let boundedSession = MLSBoundedURLSession(protocolClasses: [NativeArchiveMockURLProtocol.self])
    defer { boundedSession.invalidateAndCancel() }

    let accountDid = "did:plc:perfbenchwpfouraaaaaaaaa"
    let conversationId = "9b1f2c3e-4b5d-4e6f-8a7b-9c0d1e2f3b06"
    let deviceId = "9b1f2c3e-4b5d-4e6f-8a7b-9c0d1e2f3a06"
    let keystore = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.perf6.\(UUID().uuidString)",
      accessGroup: nil,
      backend: SimulatedIPCKeychainBackend(ipcMicros: 10)
    )

    let stateLock = NSLock()
    nonisolated(unsafe) var wanLatencyEnabled = false
    nonisolated(unsafe) var mintedCounter = 0
    nonisolated(unsafe) var seenBearerTokens = Set<String>()
    nonisolated(unsafe) var seenSendTokens = Set<String>()
    nonisolated(unsafe) var replayViolations = 0

    let transport = PetrelPlatformTransport(
      boundAccountDid: accountDid,
      homeDsEndpoint: URL(string: NativeArchiveMockNetwork.dsEndpoint),
      homeDsDid: NativeArchiveMockNetwork.dsDid,
      ownPdsEndpoint: URL(string: NativeArchiveMockNetwork.pdsEndpoint(for: accountDid)),
      actorDeviceId: deviceId,
      boundedSession: boundedSession,
      httpOverride: { req in
        let isDs = req.url.hasPrefix(NativeArchiveMockNetwork.dsEndpoint) && req.url.contains("/xrpc/blue.catbird.")
        let simulateWan = stateLock.withLock { wanLatencyEnabled }
        if isDs {
          let authHeader = req.headers.first {
            $0.name.caseInsensitiveCompare("Authorization") == .orderedSame
          }?.value ?? ""
          guard authHeader.hasPrefix("Bearer jti-") else {
            return PlatformHttpResponse(
              status: 401,
              headers: [PlatformHttpHeader(name: "content-type", value: "application/json")],
              body: Data(#"{"error":"MissingServiceAuth","message":"expected single-use Bearer token"}"#.utf8)
            )
          }
          let token = String(authHeader.dropFirst("Bearer ".count))
          let isReplay: Bool = stateLock.withLock {
            if !seenBearerTokens.insert(token).inserted {
              replayViolations += 1
              return true
            }
            if req.url.hasSuffix("/xrpc/blue.catbird.chat.sendMessage") {
              seenSendTokens.insert(token)
            }
            return false
          }
          if isReplay {
            return PlatformHttpResponse(
              status: 401,
              headers: [PlatformHttpHeader(name: "content-type", value: "application/json")],
              body: Data(#"{"error":"ReplayDetected","message":"ENFORCE_JTI single-use violation"}"#.utf8)
            )
          }
          if simulateWan {
            // 25ms WAN RTT to mls-ds
            usleep(25_000)
          }
        }
        return NativeArchiveMockNetwork.shared.handle(req)
      },
      serviceAuthMinter: { aud, lxm in
        let simulateWan = stateLock.withLock { wanLatencyEnabled }
        if simulateWan {
          // 25ms WAN RTT to nest -> own PDS for com.atproto.server.getServiceAuth
          try await Task.sleep(nanoseconds: 25_000_000)
        }
        let id = stateLock.withLock { () -> Int in
          mintedCounter += 1
          return mintedCounter
        }
        return (accountDid: accountDid, token: "jti-\(id)-\(aud)-\(lxm)")
      }
    )

    let config = CatbirdMlsClientConfig(
      storageRoot: tempRoot.path,
      accountDid: accountDid,
      deviceId: deviceId,
      homeDsDid: NativeArchiveMockNetwork.dsDid,
      homeDsEndpoint: NativeArchiveMockNetwork.dsEndpoint,
      pdsEndpoint: NativeArchiveMockNetwork.pdsEndpoint(for: accountDid)
    )

    let coordinator = try await MLSClientCoordinator.open(
      config: config,
      keystore: keystore,
      transport: transport
    )
    _ = try await coordinator.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await coordinator.createGroup(
      conversationId: conversationId,
      sequencerDid: NativeArchiveMockNetwork.dsDid,
      title: "WP-4 Prewarm Bench",
      description: nil
    )

    stateLock.withLock {
      wanLatencyEnabled = true
      seenSendTokens.removeAll()
      replayViolations = 0
    }

    // 1. Measure 8 cold un-warmed sends (2 sequential 25ms WAN RTTs: getServiceAuth + sendMessage)
    var coldSamplesMs: [Double] = []
    for i in 1...8 {
      transport.invalidatePrewarmedServiceAuth()
      let msgId = String(format: "9b1f2c3e-4b5d-4e6f-8a7b-c01d%08x", i)
      let t0 = ContinuousClock.now
      _ = try await coordinator.sendMessage(
        conversationId: conversationId,
        messageId: msgId,
        text: "Cold 2-RTT message \(i)"
      )
      coldSamplesMs.append(Self.micros(t0.duration(to: ContinuousClock.now)) / 1000.0)
    }
    transport.invalidatePrewarmedServiceAuth()

    // 2. Measure 8 WP-4 pre-warmed sends (composer focus warms first slot; post-send replenishment warms subsequent slots)
    coordinator.warmSendServiceAuthIfNeeded(conversationId: conversationId)
    let warmedInitial = await coordinator.warmSendServiceAuthNow(conversationId: conversationId)
    XCTAssertTrue(warmedInitial)

    var warmSamplesMs: [Double] = []
    for i in 1...8 {
      let msgId = String(format: "9b1f2c3e-4b5d-4e6f-8a7b-face%08x", i)
      let t0 = ContinuousClock.now
      _ = try await coordinator.sendMessage(
        conversationId: conversationId,
        messageId: msgId,
        text: "Warm 1-RTT message \(i)"
      )
      warmSamplesMs.append(Self.micros(t0.duration(to: ContinuousClock.now)) / 1000.0)
      if i < 8 {
        // Simulate human typing cadence (>25ms) so background post-send replenishment completes
        _ = await coordinator.warmSendServiceAuthNow(conversationId: conversationId)
      }
    }

    let coldStats = Self.stats(coldSamplesMs)
    let warmStats = Self.stats(warmSamplesMs)
    let speedup = coldStats.p50 / max(warmStats.p50, 0.1)
    let (uniqueSendTokens, replays) = stateLock.withLock { (seenSendTokens.count, replayViolations) }

    XCTAssertEqual(replays, 0, "ENFORCE_JTI: pre-warmed service-auth tokens must NEVER be reused")
    XCTAssertEqual(uniqueSendTokens, 16, "All 16 sends must carry distinct single-use jti tokens")
    assertPerformanceTimingRatioIfEnabled(measured: warmStats.p50, baseline: coldStats.p50, maxRatio: 0.78, "1-RTT warm send must eliminate the 25ms getServiceAuth WAN RTT")

    print(
      String(
        format: "[BENCH-6] coldSend2RTT(p50=%.1fms p95=%.1fms) warmSend1RTT(p50=%.1fms p95=%.1fms speedup=%.2fx) sendJtiUnique=%d/16 replayViolations=%d",
        coldStats.p50, coldStats.p95, warmStats.p50, warmStats.p95, speedup, uniqueSendTokens, replays
      )
    )

    // Verify prepareForBackground immediately evicts any pre-warmed token
    _ = await coordinator.warmSendServiceAuthNow(conversationId: conversationId)
    XCTAssertTrue(transport.hasFreshPrewarmedSendServiceAuth)
    _ = try await coordinator.prepareForBackground()
    XCTAssertFalse(transport.hasFreshPrewarmedSendServiceAuth)

    await coordinator.close()
  }

  func testBench7_WP4PrewarmConcurrencyExpiryAccountSwitchAndLxmIsolation() async throws {
    let boundedSession = MLSBoundedURLSession(protocolClasses: [NativeArchiveMockURLProtocol.self])
    defer { boundedSession.invalidateAndCancel() }

    let aliceDid = "did:plc:alicewpfourboundaaaaaaaa"
    let bobDid = "did:plc:bobwpfourboundbbbbbbbbbb"
    let homeUrl = URL(string: "https://chat.catbird.blue")!
    let homeDid = "did:web:chat.catbird.blue"

    let lock = NSLock()
    nonisolated(unsafe) var simulatedNowNs: UInt64 = 1_000_000_000
    nonisolated(unsafe) var activeDid = aliceDid
    nonisolated(unsafe) var mintCount = 0
    nonisolated(unsafe) var observedTokens: [String] = []
    nonisolated(unsafe) var seenSet = Set<String>()
    nonisolated(unsafe) var replayCount = 0

    let transport = PetrelPlatformTransport(
      boundAccountDid: aliceDid,
      homeDsEndpoint: homeUrl,
      homeDsDid: homeDid,
      boundedSession: boundedSession,
      httpOverride: { req in
        let auth = req.headers.first { $0.name.caseInsensitiveCompare("Authorization") == .orderedSame }?.value ?? ""
        lock.withLock {
          observedTokens.append(auth)
          if !seenSet.insert(auth).inserted {
            replayCount += 1
          }
        }
        return PlatformHttpResponse(status: 200, headers: [], body: Data("{}".utf8))
      },
      serviceAuthMinter: { aud, lxm in
        try await Task.sleep(nanoseconds: 5_000_000)
        let (did, seq) = lock.withLock { () -> (String, Int) in
          mintCount += 1
          return (activeDid, mintCount)
        }
        return (accountDid: did, token: "tok-\(seq)-\(lxm)-\(aud)")
      },
      activeAccountDidProvider: {
        lock.withLock { activeDid }
      },
      uptimeNanosecondsProvider: {
        lock.withLock { simulatedNowNs }
      }
    )

    // 1. 10 concurrent warmSendServiceAuthIfNeeded() calls coalesce into 1 single mint
    await withTaskGroup(of: Bool.self) { group in
      for _ in 0..<10 {
        group.addTask { await transport.warmSendServiceAuthNow() }
      }
      for await ok in group {
        XCTAssertTrue(ok)
      }
    }
    // Calling again while fresh (<38s) does zero additional mints
    let alreadyWarm = await transport.warmSendServiceAuthNow()
    XCTAssertTrue(alreadyWarm)
    XCTAssertEqual(lock.withLock { mintCount }, 1)

    // 2. Non-sendMessage DS endpoint (getEntries) MUST NOT consume the sendMessage prewarm slot
    let getEntriesResp = try await callFromForeignThread {
      try transport.executeHttp(
        request: PlatformHttpRequest(
          method: "GET",
          url: "https://chat.catbird.blue/xrpc/blue.catbird.chat.getEntries?conversationId=abc",
          headers: [],
          body: nil
        )
      )
    }
    XCTAssertEqual(getEntriesResp.status, 200)
    XCTAssertTrue(transport.hasFreshPrewarmedSendServiceAuth, "getEntries must not pop sendMessage slot")
    XCTAssertEqual(lock.withLock { mintCount }, 2)

    // 3. 12 concurrent sendMessage requests race on 1 warm slot -> 1 pops, 11 mint fresh, ZERO duplicates
    try await withThrowingTaskGroup(of: UInt16.self) { group in
      for _ in 0..<12 {
        group.addTask {
          try await callFromForeignThread {
            try transport.executeHttp(
              request: PlatformHttpRequest(
                method: "POST",
                url: "https://chat.catbird.blue/xrpc/blue.catbird.chat.sendMessage",
                headers: [],
                body: Data("{}".utf8)
              )
            ).status
          }
        }
      }
      for try await status in group {
        XCTAssertEqual(status, 200)
      }
    }
    XCTAssertEqual(lock.withLock { replayCount }, 0, "Zero JTI reuse under 12-way send concurrency")

    // 4. Expiry strictly <40s (39s elapsed >= 38s cutoff) evicts stale token and mints fresh
    transport.invalidatePrewarmedServiceAuth()
    _ = await transport.warmSendServiceAuthNow()
    let mintsBeforeExpiry = lock.withLock { mintCount }
    lock.withLock { simulatedNowNs += 39_000_000_000 } // +39s
    XCTAssertFalse(transport.hasFreshPrewarmedSendServiceAuth)
    let postExpiryResp = try await callFromForeignThread {
      try transport.executeHttp(
        request: PlatformHttpRequest(
          method: "POST",
          url: "https://chat.catbird.blue/xrpc/blue.catbird.chat.sendMessage",
          headers: [],
          body: Data("{}".utf8)
        )
      )
    }
    XCTAssertEqual(postExpiryResp.status, 200)
    XCTAssertGreaterThan(lock.withLock { mintCount }, mintsBeforeExpiry, "Expired (<40s) prewarm slot must re-mint")

    // 5. Account switch after pre-warm refuses with 401 and evicts pre-warmed slot
    transport.invalidatePrewarmedServiceAuth()
    _ = await transport.warmSendServiceAuthNow()
    XCTAssertTrue(transport.hasFreshPrewarmedSendServiceAuth)
    lock.withLock { activeDid = bobDid }
    let wrongAccountResp = try await callFromForeignThread {
      try transport.executeHttp(
        request: PlatformHttpRequest(
          method: "POST",
          url: "https://chat.catbird.blue/xrpc/blue.catbird.chat.sendMessage",
          headers: [],
          body: Data("{}".utf8)
        )
      )
    }
    XCTAssertEqual(wrongAccountResp.status, 401)
    XCTAssertFalse(transport.hasFreshPrewarmedSendServiceAuth)
    XCTAssertEqual(lock.withLock { replayCount }, 0)
  }
}
