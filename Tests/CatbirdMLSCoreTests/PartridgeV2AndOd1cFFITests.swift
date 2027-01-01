// Each test walks one golden-vector file or one two-process scenario from start to finish.
// swiftlint:disable file_length type_body_length function_body_length
// SwiftFormat adds the trailing commas that this rule rejects.
// swiftlint:disable trailing_comma
@testable import CatbirdMLSCore
import CryptoKit
import Foundation
import Testing

/// Independent Swift CryptoKit + UniFFI cross-language verification of
/// `labyrinth/vectors/partridge_v2_channel_eras.json`, copied into `ChannelVectors` (`Spec §7.1–§7.3`, Task W3-1)
/// and Wave 3 + Wave 4 `OD-1C` Apple FFI contracts (`Task W4-2`).
struct PartridgeV2AndOd1cFFITests {
  private static func loadGoldenVectorsJSON() throws -> String {
    let vectorsURL = try #require(
      Bundle.module.url(
        forResource: "partridge_v2_channel_eras", withExtension: "json", subdirectory: "ChannelVectors"
      )
    )
    return try String(contentsOf: vectorsURL, encoding: .utf8)
  }

  private static func decodeHex(_ hex: String) throws -> Data {
    let cleaned = hex.trimmingCharacters(in: .whitespacesAndNewlines)
    #expect(cleaned.count % 2 == 0)
    var out = Data()
    out.reserveCapacity(cleaned.count / 2)
    var idx = cleaned.startIndex
    while idx < cleaned.endIndex {
      let next = cleaned.index(idx, offsetBy: 2)
      let byte = try #require(UInt8(cleaned[idx ..< next], radix: 16))
      out.append(byte)
      idx = next
    }
    return out
  }

  private static func hexString(_ data: Data) -> String {
    data.map { String(format: "%02x", $0) }.joined()
  }

  private static func hkdfSHA256(ikm: Data, salt: Data, info: Data, outputByteCount: Int) -> Data {
    let effectiveSalt = salt.isEmpty ? Data(repeating: 0, count: 32) : salt
    let derived = HKDF<SHA256>.deriveKey(
      inputKeyMaterial: SymmetricKey(data: ikm),
      salt: effectiveSalt,
      info: info,
      outputByteCount: outputByteCount
    )
    return derived.withUnsafeBytes { Data($0) }
  }

  private static func cborUint(major: UInt8, value: UInt64) -> Data {
    let prefix = major << 5
    if value < 24 {
      return Data([prefix | UInt8(value)])
    }
    if value < 256 {
      return Data([prefix | 24, UInt8(value)])
    }
    if value < 65536 {
      var bigEndian = UInt16(value).bigEndian
      return Data([prefix | 25]) + withUnsafeBytes(of: &bigEndian) { Data($0) }
    }
    if value < (UInt64(1) << 32) {
      var bigEndian = UInt32(value).bigEndian
      return Data([prefix | 26]) + withUnsafeBytes(of: &bigEndian) { Data($0) }
    }
    var bigEndian = value.bigEndian
    return Data([prefix | 27]) + withUnsafeBytes(of: &bigEndian) { Data($0) }
  }

  private enum SimpleCBOR {
    case uint(UInt64)
    case bytes(Data)
    case text(String)
    case array([SimpleCBOR])
    case map([String: SimpleCBOR])

    func encode() -> Data {
      switch self {
      case let .uint(value):
        return PartridgeV2AndOd1cFFITests.cborUint(major: 0, value: value)
      case let .bytes(data):
        return PartridgeV2AndOd1cFFITests.cborUint(major: 2, value: UInt64(data.count)) + data
      case let .text(string):
        let utf8 = Data(string.utf8)
        return PartridgeV2AndOd1cFFITests.cborUint(major: 3, value: UInt64(utf8.count)) + utf8
      case let .array(items):
        var out = PartridgeV2AndOd1cFFITests.cborUint(major: 4, value: UInt64(items.count))
        for item in items {
          out.append(item.encode())
        }
        return out
      case let .map(dict):
        let pairs: [(Data, Data)] = dict.map { key, value in
          (SimpleCBOR.text(key).encode(), value.encode())
        }.sorted { lhs, rhs in
          lhs.0.lexicographicallyPrecedes(rhs.0)
        }
        var out = PartridgeV2AndOd1cFFITests.cborUint(major: 5, value: UInt64(pairs.count))
        for (key, value) in pairs {
          out.append(key)
          out.append(value)
        }
        return out
      }
    }
  }

  @Test("Swift CryptoKit & UniFFI cross-language parity with labyrinth/vectors/partridge_v2_channel_eras.json")
  func partridgeV2GoldenVectorsCrossLanguageParity() throws {
    let rawJSON = try Self.loadGoldenVectorsJSON()

    // 1. Verify via Rust UniFFI bridge (`verify_partridge_v2_golden_vectors`)
    let report = try MLSClientCoordinator.verifyPartridgeV2GoldenVectors(vectorsJson: rawJSON)
    #expect(report.schemaVersion == 1)
    #expect(report.checksPassed >= 15)
    #expect(report.selectedWitnesses == ["did:plc:dave00000000000000000000", "did:plc:carol0000000000000000000"])

    // Non-vacuous negative check: tamper 1 hex char in shardCapability.ed25519PubkeyHex -> must fail closed.
    let docObj = try #require(
      try JSONSerialization.jsonObject(with: Data(rawJSON.utf8)) as? [String: Any]
    )
    var tamperedDoc = docObj
    var tamperedShard = try #require(tamperedDoc["shardCapability"] as? [String: Any])
    let origPubkey = try #require(tamperedShard["ed25519PubkeyHex"] as? String)
    let flippedFirst = origPubkey.first == "0" ? "1" : "0"
    tamperedShard["ed25519PubkeyHex"] = flippedFirst + String(origPubkey.dropFirst())
    tamperedDoc["shardCapability"] = tamperedShard
    let tamperedData = try JSONSerialization.data(withJSONObject: tamperedDoc)
    let tamperedJSON = try #require(String(data: tamperedData, encoding: .utf8))
    #expect(throws: Error.self) {
      _ = try MLSClientCoordinator.verifyPartridgeV2GoldenVectors(vectorsJson: tamperedJSON)
    }

    // 2. Independent pure-Swift CryptoKit verification (HKDF-SHA256, SHA-256, Ed25519, canonical DAG-CBOR)
    let inputs = try #require(docObj["inputs"] as? [String: Any])
    let cid = try #require(inputs["conversationId"] as? String)
    let cidBytes16 = try Self.decodeHex(cid.replacingOccurrences(of: "-", with: ""))
    #expect(Self.hexString(cidBytes16) == (inputs["conversationIdBytes16Hex"] as? String))

    let gen = try UInt64(#require(inputs["generation"] as? Int))
    let senderDid = try #require(inputs["senderDid"] as? String)
    let era0In = try #require(inputs["era0"] as? [String: Any])
    let era1In = try #require(inputs["era1"] as? [String: Any])
    let era0Id = try UInt64(#require(era0In["eraId"] as? Int))
    let era0Open = try UInt64(#require(era0In["openingEpoch"] as? Int))
    let era1Id = try UInt64(#require(era1In["eraId"] as? Int))
    let era1Open = try UInt64(#require(era1In["openingEpoch"] as? Int))

    let era0Doc = try #require(docObj["era0"] as? [String: Any])
    let era1Doc = try #require(docObj["era1"] as? [String: Any])

    let era0Ctx = SimpleCBOR.map([
      "conversationId": .bytes(cidBytes16),
      "generation": .uint(gen),
      "eraId": .uint(era0Id),
      "openingEpoch": .uint(era0Open),
    ]).encode()
    #expect(Self.hexString(era0Ctx) == (era0Doc["exporterContextCborHex"] as? String))

    let era1Ctx = SimpleCBOR.map([
      "conversationId": .bytes(cidBytes16),
      "generation": .uint(gen),
      "eraId": .uint(era1Id),
      "openingEpoch": .uint(era1Open),
    ]).encode()
    #expect(Self.hexString(era1Ctx) == (era1Doc["exporterContextCborHex"] as? String))

    let era0Root = try Self.decodeHex(#require(era0Doc["eraRootHex"] as? String))
    let era1Root = try Self.decodeHex(#require(era1Doc["eraRootHex"] as? String))

    let era0ReadSecret = Self.hkdfSHA256(
      ikm: era0Root,
      salt: Data(),
      info: Data("blue.catbird.partridge.era-read.v2\0".utf8),
      outputByteCount: 32
    )
    #expect(Self.hexString(era0ReadSecret) == (era0Doc["eraReadSecretHex"] as? String))

    var chainKeys: [Data] = [
      Self.hkdfSHA256(
        ikm: era0Root,
        salt: Data(),
        info: Data("blue.catbird.partridge.era-chain.v2\0".utf8),
        outputByteCount: 32
      ),
    ]
    for _ in 0 ..< 3 {
      let stepInput = try Data("blue.catbird.partridge.era-chain-step.v2\0".utf8) + #require(chainKeys.last)
      chainKeys.append(Data(SHA256.hash(data: stepInput)))
    }
    let expectedChainKeys = try #require(era0Doc["chainKeysHex"] as? [String])
    #expect(chainKeys.map(Self.hexString) == expectedChainKeys)

    // Mode B
    let modeBDoc = try #require(docObj["modeB"] as? [String: Any])
    let modeBStep = try #require(modeBDoc["chainStep"] as? Int)
    let modeBEpoch = try UInt64(#require(modeBDoc["epoch"] as? Int))
    let modeBKey = Self.hkdfSHA256(
      ikm: chainKeys[modeBStep],
      salt: Data(),
      info: Data("blue.catbird.partridge.era-msg.v2\0".utf8),
      outputByteCount: 32
    )
    #expect(Self.hexString(modeBKey) == (modeBDoc["epochArchiveKeyHex"] as? String))

    let modeBBatchKey = Self.hkdfSHA256(
      ikm: modeBKey,
      salt: Data(),
      info: Data("blue.catbird.partridge.sender-batch.v2\0".utf8) + Data(senderDid.utf8),
      outputByteCount: 32
    )
    #expect(Self.hexString(modeBBatchKey) == (modeBDoc["senderBatchKeyHex"] as? String))

    let modeBEpochCtx = SimpleCBOR.map([
      "conversationId": .bytes(cidBytes16),
      "generation": .uint(gen),
      "epoch": .uint(modeBEpoch),
    ]).encode()
    let modeBMekId = Self.hkdfSHA256(
      ikm: modeBKey,
      salt: Data(),
      info: Data("blue.catbird.partridge.epoch-mek-id.v2\0".utf8) + modeBEpochCtx,
      outputByteCount: 12
    )
    #expect(Self.hexString(modeBMekId) == (modeBDoc["mekIdHex"] as? String))
    #expect(Self.hexString(modeBMekId) == report.modeBMekIdHex)

    // Mode A
    let modeADoc = try #require(docObj["modeA"] as? [String: Any])
    let modeAEpoch = try UInt64(#require(modeADoc["epoch"] as? Int))
    let modeACtx = SimpleCBOR.map([
      "conversationId": .bytes(cidBytes16),
      "generation": .uint(gen),
      "epoch": .uint(modeAEpoch),
    ]).encode()
    #expect(Self.hexString(modeACtx) == (modeADoc["exporterContextCborHex"] as? String))

    let modeAKey = try Self.decodeHex(#require(modeADoc["epochArchiveKeyHex"] as? String))
    let modeABatchKey = Self.hkdfSHA256(
      ikm: modeAKey,
      salt: Data(),
      info: Data("blue.catbird.partridge.sender-batch.v2\0".utf8) + Data(senderDid.utf8),
      outputByteCount: 32
    )
    #expect(Self.hexString(modeABatchKey) == (modeADoc["senderBatchKeyHex"] as? String))

    let modeAMekId = Self.hkdfSHA256(
      ikm: modeAKey,
      salt: Data(),
      info: Data("blue.catbird.partridge.epoch-mek-id.v2\0".utf8) + modeACtx,
      outputByteCount: 12
    )
    #expect(Self.hexString(modeAMekId) == (modeADoc["mekIdHex"] as? String))
    #expect(Self.hexString(modeAMekId) == report.modeAMekIdHex)

    // Per-era shard capability Ed25519 seed & public key
    let shardDoc = try #require(docObj["shardCapability"] as? [String: Any])
    let expectedSpaceUri = "at:space/\(senderDid)/blue.catbird.partridge.conversation/\(cid)-\(gen)-\(era0Id)"
    #expect(expectedSpaceUri == (shardDoc["spaceUri"] as? String))
    #expect(expectedSpaceUri == report.era0SpaceUri)
    let capInfo = Data("era-read-cap|conv=\(cid)|gen=\(gen)|era=\(era0Id)".utf8)
    let capSeed = Self.hkdfSHA256(
      ikm: era0ReadSecret,
      salt: Data("blue.catbird.partridge.era-read-cap.v2".utf8),
      info: capInfo,
      outputByteCount: 32
    )
    #expect(Self.hexString(capSeed) == (shardDoc["ed25519SeedHex"] as? String))
    let capSigningKey = try Curve25519.Signing.PrivateKey(rawRepresentation: capSeed)
    #expect(Self.hexString(capSigningKey.publicKey.rawRepresentation) == (shardDoc["ed25519PubkeyHex"] as? String))

    // EraLink key & AAD CBOR + 0xFF03 CBOR
    let eraLinkDoc = try #require(docObj["eraLink"] as? [String: Any])
    let eraLinkKey = Self.hkdfSHA256(
      ikm: era1Root,
      salt: Data(),
      info: Data("blue.catbird.partridge.era-link.v2\0".utf8),
      outputByteCount: 32
    )
    #expect(Self.hexString(eraLinkKey) == (eraLinkDoc["eraLinkKeyHex"] as? String))
    let eraLinkAad = SimpleCBOR.map([
      "conversationId": .bytes(cidBytes16),
      "generation": .uint(gen),
      "eraId": .uint(era1Id),
    ]).encode()
    #expect(Self.hexString(eraLinkAad) == (eraLinkDoc["aadCborHex"] as? String))

    let extensionsDoc = try #require(docObj["extensions"] as? [String: Any])
    let inputsDoc = try #require(docObj["inputs"] as? [String: Any])
    let era0LastActivityMs = try UInt64(#require((inputsDoc["era0"] as? [String: Any])?["lastActivityMs"] as? Int))
    let era1LastActivityMs = try UInt64(#require((inputsDoc["era1"] as? [String: Any])?["lastActivityMs"] as? Int))
    let ff03Cbor = SimpleCBOR.map([
      "v": .uint(1),
      "eras": .array([
        .map([
          "generation": .uint(gen),
          "eraId": .uint(era1Id),
          "openingEpoch": .uint(era1Open),
          "eraRoot": .bytes(era1Root),
          "lastActivityMs": .uint(era1LastActivityMs),
        ]),
        .map([
          "generation": .uint(gen),
          "eraId": .uint(era0Id),
          "openingEpoch": .uint(era0Open),
          "eraRoot": .bytes(era0Root),
          "lastActivityMs": .uint(era0LastActivityMs),
        ]),
      ]),
    ]).encode()
    #expect(Self.hexString(ff03Cbor) == (extensionsDoc["ff03CborHex"] as? String))

    // Deterministic k=2 recent-sender witness sampling
    let witnessDoc = try #require(docObj["witnessSelection"] as? [String: Any])
    let witnessSeq = try UInt64(#require(witnessDoc["seq"] as? Int))
    let messageSenderDid = try #require(witnessDoc["messageSenderDid"] as? String)
    let lookbackSenders = try #require(witnessDoc["lookbackSenders"] as? [String])
    var seqBE = witnessSeq.bigEndian
    let seqBytes = withUnsafeBytes(of: &seqBE) { Data($0) }
    var seen = Set<String>()
    var scored: [(Data, String)] = []
    for candidate in lookbackSenders where candidate != messageSenderDid && seen.insert(candidate).inserted {
      let digest = Data(SHA256.hash(data: Data(cid.utf8) + seqBytes + Data(candidate.utf8)))
      scored.append((digest, candidate))
    }
    scored.sort { lhs, rhs in
      if lhs.0 != rhs.0 {
        return lhs.0.lexicographicallyPrecedes(rhs.0)
      }
      return lhs.1 < rhs.1
    }
    let expectedWitnesses = try #require(witnessDoc["selectedWitnesses"] as? [String])
    #expect(Array(scored.prefix(2).map(\.1)) == expectedWitnesses)
  }

  @Test("Wave 4 OD-1C helpers, legacy-PDS detection, outage projection & NSID validation")
  func wave4Od1cPureHelpersAndValidators() throws {
    let groupDid = "did:plc:groupod1c00000000000000"
    let spaceUri = "at:space/\(groupDid)/blue.catbird.chat.channels/default"

    #expect(try MLSClientCoordinator.delegationTokenAudience(groupDid: groupDid) == "\(groupDid)#atproto_pds")
    #expect(try MLSClientCoordinator.channelSpaceGroupDid(channelSpaceUri: spaceUri) == groupDid)

    // Legacy PDS Spaces unsupported MUST match 404 / MethodNotFound / XRPCNotSupported ONLY, never 400 InvalidRequest.
    #expect(MLSClientCoordinator.isLegacyPdsSpacesUnsupported(status: 404, body: Data("{\"error\":\"NotFound\"}".utf8)))
    #expect(MLSClientCoordinator.isLegacyPdsSpacesUnsupported(status: 400, body: Data("{\"error\":\"MethodNotFound\"}".utf8)))
    #expect(MLSClientCoordinator.isLegacyPdsSpacesUnsupported(status: 501, body: Data("{\"error\":\"XRPCNotSupported\"}".utf8)))
    #expect(!MLSClientCoordinator.isLegacyPdsSpacesUnsupported(status: 400, body: Data("{\"error\":\"InvalidRequest\"}".utf8)))
    #expect(!MLSClientCoordinator.isLegacyPdsSpacesUnsupported(status: 429, body: Data("{\"error\":\"RateLimitExceeded\"}".utf8)))

    // Error classifiers
    #expect(
      MLSClientCoordinator.classifyChannelDelegationError(
        MlsFfiError.SpacesUnsupportedByPds(pdsEndpoint: "https://old.pds", reason: "404")
      ) == .spacesUnsupportedByPds
    )
    #expect(
      MLSClientCoordinator.classifyChannelDelegationError(
        MlsFfiError.ChannelAuthRateLimited(channelSpaceUri: spaceUri, retryAfterSeconds: 45, reason: "429")
      ) == .rateLimitExceeded(retryAfterSeconds: 45)
    )
    #expect(
      MLSClientCoordinator.classifyChannelDelegationError(
        MlsFfiError.PublicReadSpaceForbidden(channelSpaceUri: spaceUri, reason: "publicRead")
      ) == .publicReadSpaceForbidden
    )

    // History visibility DTO conversion helpers
    #expect(ChannelHistoryVisibilityDto.from(historyPolicy: .shared, rollingDays: nil) == .shared)
    #expect(ChannelHistoryVisibilityDto.from(historyPolicy: .shared, rollingDays: 30) == .rollingDays(rollingDays: 30))
    #expect(ChannelHistoryVisibilityDto.from(historyPolicy: .fromJoin, rollingDays: 30) == .fromJoin)
    #expect(ChannelHistoryVisibilityDto.rollingDays(rollingDays: 14).channelHistoryPolicy == .shared)
    #expect(ChannelHistoryVisibilityDto.rollingDays(rollingDays: 14).rollingDaysCount == 14)

    // Wave 3 + Wave 4 NSIDs admitted by MLSOutboundHTTPValidator
    try MLSOutboundHTTPValidator.validatePreparedRequestNSID("com.atproto.space.getDelegationToken")
    try MLSOutboundHTTPValidator.validatePreparedRequestNSID("blue.catbird.chat.getChannelArchiveToken")
    try MLSOutboundHTTPValidator.validatePreparedRequestNSID("blue.catbird.partridge.putChannelArchiveBatch")
    try MLSOutboundHTTPValidator.validatePreparedRequestNSID("blue.catbird.partridge.getChannelArchivePage")
  }

  @Test @MainActor func wave3AndWave4CoordinatorRoundTripAndMultiProcessShareCoordination() async throws {
    let tempDir = FileManager.default.temporaryDirectory
      .appendingPathComponent("catbird-ws-w34-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: tempDir, withIntermediateDirectories: true)
    defer { try? FileManager.default.removeItem(at: tempDir) }

    let keyStore = InMemoryWave34KeyStore()
    let config = CatbirdMlsClientConfig(
      storageRoot: tempDir.path,
      accountDid: "did:plc:alicew34000000000000000",
      deviceId: "11111111-2222-4333-8444-555555555599",
      homeDsDid: "did:web:chat.catbird.blue",
      homeDsEndpoint: "https://chat.catbird.blue",
      pdsEndpoint: "https://pds.example.com"
    )
    let coordinator = try await MLSClientCoordinator.openForSession(
      config: config,
      approvingMemberDid: nil,
      keystore: keyStore,
      transport: RejectingWave34Transport()
    )

    do {
      let convoId = "11111111-2222-4333-8444-555555555599"
      let groupDid = "did:plc:groupw34000000000000000"
      let spaceUri = "at:space/\(groupDid)/blue.catbird.chat.channels/default"

      // Wave 3: historyVisibility & Archive Indexer config
      let defaultVis = try await coordinator.getChannelHistoryVisibility(conversationId: convoId)
      // A channel with no signed setting must not expose history from before a member joined.
      #expect(defaultVis == .fromJoin)
      let rollingState = try await coordinator.setChannelHistoryVisibility(
        conversationId: convoId,
        visibility: .rollingDays(rollingDays: 30)
      )
      #expect(rollingState.historyVisibility == .rollingDays(rollingDays: 30))
      #expect(try await coordinator.getChannelHistoryVisibility(conversationId: convoId) == .rollingDays(rollingDays: 30))

      let fromJoinState = try await coordinator.setChannelHistoryVisibility(
        conversationId: convoId,
        visibility: .fromJoin
      )
      #expect(fromJoinState.historyVisibility == .fromJoin)

      try await coordinator.setChannelArchiveIndexerConfig(
        conversationId: convoId,
        archiveIndexerDid: "did:web:archive.catbird.blue",
        archiveIndexerEndpoint: "https://archive.catbird.blue"
      )
      let indexerCfg = try await coordinator.getChannelArchiveIndexerConfig(conversationId: convoId)
      #expect(indexerCfg.archiveIndexerDid == "did:web:archive.catbird.blue")
      #expect(indexerCfg.archiveIndexerEndpoint == "https://archive.catbird.blue")

      // Wave 4: OD-1C global & per-channel toggle + multi-process SQLCipher refresh slot coordination
      #expect(try await coordinator.isOd1cEnforcementEnabled() == false)
      try await coordinator.setOd1cEnforcementEnabled(true)
      #expect(try await coordinator.isOd1cEnforcementEnabled() == true)
      #expect(try await coordinator.isWorkspaceOd1cEnforcementEnabled() == true)

      try await coordinator.setChannelOd1cEnabled(conversationId: convoId, enabled: true)
      #expect(try await coordinator.isChannelOd1cEnabled(conversationId: convoId) == true)

      // 1. Cold-cache Share Extension refuses to race OAuth refresh -> hands off to main app and releases slot.
      let mintCounter = DelegationMintCounter()
      let refreshCoord = MLSDelegationRefreshCoordinator(
        operations: MLSDelegationRefreshCoordinator.Operations(
          tryAcquireSlot: { space, group, holder, ttl in
            try await coordinator.tryAcquireDelegationRefreshSlot(
              channelSpaceUri: space,
              groupDid: group,
              holderId: holder,
              slotTtlMs: ttl
            )
          },
          releaseSlot: { space, holder in
            try await coordinator.releaseDelegationRefreshSlot(channelSpaceUri: space, holderId: holder)
          },
          recordLease: { space, group, ttl in
            try await coordinator.recordDelegationLease(
              channelSpaceUri: space,
              groupDid: group,
              leaseTtlMs: ttl
            )
          },
          mintDelegationToken: { _, _ in
            let next = await mintCounter.increment()
            return "eyJ-single-use-delegation-token-\(next)"
          }
        )
      )

      let extCold = try await refreshCoord.prepareDelegation(
        channelSpaceUri: spaceUri,
        groupDid: groupDid,
        role: .shareExtension(allowExtensionOAuthRefresh: false),
        holderId: "ios-share-ext"
      )
      guard case .handOffToMainApp = extCold else {
        Issue.record("Expected Share Extension cold cache to hand off to main app without refreshing OAuth")
        await coordinator.close()
        return
      }
      #expect(await mintCounter.value == 0)

      // 2. Main app acquires released slot, mints 1 token, and records warm ~4.5m lease.
      let mainRefresh = try await refreshCoord.prepareDelegation(
        channelSpaceUri: spaceUri,
        groupDid: groupDid,
        role: .mainApp,
        holderId: "ios-main"
      )
      guard case let .refreshed(mintedToken, lease) = mainRefresh else {
        Issue.record("Expected main app to mint single-use delegation token and record proactive lease")
        await coordinator.close()
        return
      }
      #expect(mintedToken == "eyJ-single-use-delegation-token-1")
      #expect(await mintCounter.value == 1)
      #expect(lease.leaseExpiresAtMs > lease.lastVerifiedAtMs)

      // 3. Subsequent Share Extension call sees the warm lease in shared App Group SQLCipher -> 0 OAuth calls!
      let extWarm = try await refreshCoord.prepareDelegation(
        channelSpaceUri: spaceUri,
        groupDid: groupDid,
        role: .shareExtension(allowExtensionOAuthRefresh: false),
        holderId: "ios-share-ext"
      )
      guard case let .warmLease(warmExpiry) = extWarm else {
        Issue.record("Expected Share Extension to reuse warm lease from shared App Group SQLCipher")
        await coordinator.close()
        return
      }
      #expect(warmExpiry == lease.leaseExpiresAtMs)
      #expect(await mintCounter.value == 1)

      // 4. Outage state defaults to inactive and active list empty.
      let outage = try await coordinator.getSpaceAuthOutageState(channelSpaceUri: spaceUri)
      #expect(!outage.active)
      #expect(try await coordinator.listActiveChannelAuthOutages().isEmpty)

      await coordinator.close()
    } catch {
      await coordinator.close()
      throw error
    }
  }
}

private final class InMemoryWave34KeyStore: PlatformKeyStore, @unchecked Sendable {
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
    let fresh = Data(repeating: 0x37, count: 32)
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

private final class RejectingWave34Transport: PlatformTransport, @unchecked Sendable {
  func executeHttp(request _: PlatformHttpRequest) throws -> PlatformHttpResponse {
    PlatformHttpResponse(status: 404, headers: [], body: Data())
  }

  func connectRealtimeStream(homeDsEndpoint _: String, cursorSeq _: Int64?) throws {}
  func disconnectRealtimeStream() throws {}
}

private actor DelegationMintCounter {
  private(set) var value: Int = 0

  func increment() -> Int {
    value += 1
    return value
  }
}

// swiftlint:enable type_body_length function_body_length trailing_comma
