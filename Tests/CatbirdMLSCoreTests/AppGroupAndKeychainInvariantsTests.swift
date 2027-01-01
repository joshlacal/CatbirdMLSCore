import CatbirdMLS
@testable import CatbirdMLSCore
import CatbirdMLSTestSupport
import Darwin
import Foundation
import os
import Petrel
import Security
import XCTest

final class RecordingKeychainBackend: KeychainBackend, @unchecked Sendable {
  private let lock = NSLock()
  private var items: [String: [String: Any]] = [:]
  private(set) var recordedAddCalls: [[String: Any]] = []
  private(set) var recordedCopyMatchingCalls: [[String: Any]] = []
  private(set) var recordedUpdateCalls: [[String: Any]] = []
  private(set) var recordedDeleteCalls: [[String: Any]] = []
  var addStatusOverride: ((_ attributes: [String: Any]) -> OSStatus?)?

  private func isDataProtection(_ dict: [String: Any]) -> Bool {
    (dict[kSecUseDataProtectionKeychain as String] as? Bool) ?? false
  }

  private func compositeKey(for dict: [String: Any]) -> String {
    let service = dict[kSecAttrService as String] as? String ?? ""
    let account = dict[kSecAttrAccount as String] as? String ?? ""
    let partition = isDataProtection(dict) ? "dp" : "legacy"
    return "\(partition)|\(service)|\(account)"
  }

  func add(_ attributes: [String: Any]) -> OSStatus {
    lock.lock()
    recordedAddCalls.append(attributes)
    let statusOverride = addStatusOverride
    lock.unlock()

    if let status = statusOverride?(attributes) {
      return status
    }

    lock.lock()
    defer { lock.unlock() }
    let key = compositeKey(for: attributes)
    if items[key] != nil {
      return errSecDuplicateItem
    }
    items[key] = attributes
    return errSecSuccess
  }

  func copyMatching(_ query: [String: Any]) -> (OSStatus, AnyObject?) {
    lock.lock()
    defer { lock.unlock() }
    recordedCopyMatchingCalls.append(query)
    if query[kSecReturnAttributes as String] as? Bool == true,
       query[kSecAttrAccount as String] == nil {
      let service = query[kSecAttrService as String] as? String ?? ""
      let partition = isDataProtection(query) ? "dp" : "legacy"
      let prefix = "\(partition)|\(service)|"
      let rows: [[String: Any]] = items.compactMap { entryKey, stored in
        guard entryKey.hasPrefix(prefix) else { return nil }
        return stored
      }
      guard !rows.isEmpty else { return (errSecItemNotFound, nil) }
      return (errSecSuccess, rows as AnyObject)
    }
    let key = compositeKey(for: query)
    guard let stored = items[key],
          let data = stored[kSecValueData as String] as? Data
    else {
      return (errSecItemNotFound, nil)
    }
    return (errSecSuccess, data as NSData)
  }

  func update(_ query: [String: Any], _ attributesToUpdate: [String: Any]) -> OSStatus {
    lock.lock()
    defer { lock.unlock() }
    recordedUpdateCalls.append(query)
    let key = compositeKey(for: query)
    guard var stored = items[key] else {
      return errSecItemNotFound
    }
    for (k, v) in attributesToUpdate {
      stored[k] = v
    }
    items[key] = stored
    return errSecSuccess
  }

  func delete(_ query: [String: Any]) -> OSStatus {
    lock.lock()
    defer { lock.unlock() }
    recordedDeleteCalls.append(query)
    if query[kSecAttrAccount as String] is String {
      let key = compositeKey(for: query)
      return items.removeValue(forKey: key) != nil ? errSecSuccess : errSecItemNotFound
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

  var storedAccounts: [String] {
    lock.lock()
    defer { lock.unlock() }
    return items.values.compactMap { $0[kSecAttrAccount as String] as? String }
  }

  func storedAccounts(dataProtection: Bool) -> [String] {
    lock.lock()
    defer { lock.unlock() }
    let prefix = dataProtection ? "dp|" : "legacy|"
    return items.compactMap { entryKey, stored in
      guard entryKey.hasPrefix(prefix) else { return nil }
      return stored[kSecAttrAccount as String] as? String
    }
  }

  func storedData(service: String, account: String, dataProtection: Bool) -> Data? {
    lock.lock()
    defer { lock.unlock() }
    let partition = dataProtection ? "dp" : "legacy"
    return items["\(partition)|\(service)|\(account)"]?[kSecValueData as String] as? Data
  }

  func seed(service: String, account: String, data: Data, dataProtection: Bool) {
    lock.lock()
    defer { lock.unlock() }
    var attrs: [String: Any] = [
      kSecClass as String: kSecClassGenericPassword,
      kSecAttrService as String: service,
      kSecAttrAccount as String: account,
      kSecValueData as String: data
    ]
    if dataProtection {
      attrs[kSecUseDataProtectionKeychain as String] = true
      attrs[kSecAttrSynchronizable as String] = kCFBooleanFalse as Any
      attrs[kSecAttrAccessible as String] = kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly
    }
    items[compositeKey(for: attrs)] = attrs
  }
}

private final class StubPlatformTransport: PlatformTransport, @unchecked Sendable {
  func executeHttp(request: PlatformHttpRequest) throws -> PlatformHttpResponse {
    PlatformHttpResponse(status: 200, headers: [], body: Data("{}".utf8))
  }
  func connectRealtimeStream(homeDsEndpoint: String, cursorSeq: Int64?) throws {}
  func disconnectRealtimeStream() throws {}
}

final class AppGroupAndKeychainInvariantsTests: XCTestCase {
  private var tempRoot: URL!

  override func setUpWithError() throws {
    try super.setUpWithError()
    tempRoot = FileManager.default.temporaryDirectory
      .appendingPathComponent("CatbirdMLSCleanSlate-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: tempRoot, withIntermediateDirectories: true)
  }

  override func tearDownWithError() throws {
    if let tempRoot {
      let trashRoot = FileManager.default.temporaryDirectory
        .appendingPathComponent("_trash-CatbirdMLSCleanSlate", isDirectory: true)
      try? FileManager.default.createDirectory(at: trashRoot, withIntermediateDirectories: true)
      try? FileManager.default.moveItem(
        at: tempRoot,
        to: trashRoot.appendingPathComponent(tempRoot.lastPathComponent)
      )
    }
    tempRoot = nil
    try super.tearDownWithError()
  }

  func testI8LegacyAppGroupWipeAndFileProtectionAttributes() async throws {
    let mlsSubdir = tempRoot.appendingPathComponent("catbird-mls", isDirectory: true)
    try FileManager.default.createDirectory(at: mlsSubdir, withIntermediateDirectories: true)
    try Data("legacy-accounts".utf8).write(to: tempRoot.appendingPathComponent("accounts.json"))
    try Data("legacy-accounts-2".utf8).write(to: mlsSubdir.appendingPathComponent("accounts.json"))
    try Data("legacy-lease".utf8).write(to: mlsSubdir.appendingPathComponent("user.lease"))
    try Data("legacy-sqlite".utf8).write(to: tempRoot.appendingPathComponent("mls_messages.sqlite"))
    try Data("legacy-sqlite-2".utf8).write(to: mlsSubdir.appendingPathComponent("old.sqlite"))

    let backend = RecordingKeychainBackend()
    let keystore = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.test.\(UUID().uuidString)",
      backend: backend
    )
    let accountDid = "  did:web:AliceCleanSlate123.example  "
    let expectedHash = try MLSAppGroupStorage.accountDidHash(for: accountDid)

    let storageRootPath = tempRoot.path
    let config = CatbirdMlsClientConfig(
      storageRoot: storageRootPath,
      accountDid: accountDid,
      deviceId: "5a0f1c2e-3b4d-4e6f-8a7b-9c0d1e2f3a41",
      homeDsDid: "did:web:chat.catbird.blue",
      homeDsEndpoint: "https://chat.catbird.blue",
      pdsEndpoint: "https://pds.catbird.blue"
    )

    let coordinator = try await MainActor.run {
      try MLSClientCoordinator(
        config: config,
        keystore: keystore,
        transport: StubPlatformTransport()
      )
    }

    XCTAssertFalse(FileManager.default.fileExists(atPath: tempRoot.appendingPathComponent("accounts.json").path))
    XCTAssertFalse(FileManager.default.fileExists(atPath: mlsSubdir.appendingPathComponent("accounts.json").path))
    XCTAssertFalse(FileManager.default.fileExists(atPath: mlsSubdir.appendingPathComponent("user.lease").path))
    XCTAssertFalse(FileManager.default.fileExists(atPath: tempRoot.appendingPathComponent("mls_messages.sqlite").path))
    XCTAssertFalse(FileManager.default.fileExists(atPath: mlsSubdir.appendingPathComponent("old.sqlite").path))

    let entries = try FileManager.default.contentsOfDirectory(atPath: mlsSubdir.path)
    XCTAssertFalse(entries.isEmpty)
    for entry in entries {
      let allowed = entry == "\(expectedHash).db"
        || entry == "\(expectedHash).db-wal"
        || entry == "\(expectedHash).db-shm"
      XCTAssertTrue(allowed, "Unexpected file in <AppGroup>/catbird-mls/: \(entry)")
    }

    let dbURL = try MLSAppGroupStorage.databaseURL(storageRoot: tempRoot, accountDid: accountDid)
    XCTAssertEqual(dbURL.lastPathComponent, "\(expectedHash).db")
    let resourceValues = try dbURL.resourceValues(forKeys: [.isExcludedFromBackupKey])
    XCTAssertEqual(resourceValues.isExcludedFromBackup, true)

    await coordinator.close()
  }

  /// `listDevices()` re-emits an unrecognized-own-device alert for every flagged
  /// device on each call, and device screens reload on `securityEventRevision`.
  /// A repeat sighting must not count as a new event, or that reload loops forever.
  func testRepeatUnrecognizedOwnDeviceAlertIsNotANewSecurityEvent() async throws {
    let keystore = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.test.\(UUID().uuidString)",
      backend: RecordingKeychainBackend()
    )
    let config = CatbirdMlsClientConfig(
      storageRoot: tempRoot.path,
      accountDid: "did:web:RepeatAlert.example",
      deviceId: "5a0f1c2e-3b4d-4e6f-8a7b-9c0d1e2f3a42",
      homeDsDid: "did:web:chat.catbird.blue",
      homeDsEndpoint: "https://chat.catbird.blue",
      pdsEndpoint: "https://pds.catbird.blue"
    )
    let coordinator = try await MainActor.run {
      try MLSClientCoordinator(config: config, keystore: keystore, transport: StubPlatformTransport())
    }

    await MainActor.run {
      let alert = PlatformChangeEvent.unrecognizedOwnDeviceDetected(
        deviceId: "A82DDF50-4E75-4E87-BFFF-A23DBA969C0E",
        status: "pds_only"
      )
      coordinator.recordPlatformChanges([alert])
      let security = coordinator.securityEventRevision
      let change = coordinator.changeRevision
      XCTAssertEqual(coordinator.recentSecurityEvents.count, 1)

      // Same device and status, as the next `listDevices()` reports it (any case).
      coordinator.recordPlatformChanges([
        .unrecognizedOwnDeviceDetected(deviceId: "a82ddf50-4e75-4e87-bfff-a23dba969c0e", status: "pds_only")
      ])
      XCTAssertEqual(coordinator.securityEventRevision, security)
      XCTAssertEqual(coordinator.changeRevision, change)
      XCTAssertEqual(coordinator.recentSecurityEvents.count, 1)

      // A new status for the same device is a new alert.
      coordinator.recordPlatformChanges([
        .unrecognizedOwnDeviceDetected(deviceId: "a82ddf50-4e75-4e87-bfff-a23dba969c0e", status: "pending_approval")
      ])
      XCTAssertEqual(coordinator.securityEventRevision, security + 1)
      XCTAssertEqual(coordinator.changeRevision, change + 1)
      XCTAssertEqual(coordinator.recentSecurityEvents.count, 2)
    }

    await coordinator.close()
  }

  func testProtectionPassRepairsExistingFileAfterItsBackupAttributeChanges() throws {
    let file = tempRoot.appendingPathComponent("existing.db")
    try Data([0]).write(to: file)
    try MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: tempRoot)

    var changedFile = URL(fileURLWithPath: file.path)
    var values = URLResourceValues()
    values.isExcludedFromBackup = false
    try changedFile.setResourceValues(values)
    try MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: tempRoot)
    let actual = try URL(fileURLWithPath: file.path).resourceValues(forKeys: [.isExcludedFromBackupKey])
    XCTAssertEqual(actual.isExcludedFromBackup, true)
  }

  func testIncrementalProtectionPassCoversNewAndReplacedEntries() throws {
    let db = tempRoot.appendingPathComponent("acct.db")
    try Data([0]).write(to: db)
    try MLSAppGroupStorage.applyProtectionAttributes(toDirectoryAndContents: tempRoot)

    // A file created after the full pass (as SQLite creates -wal) is protected incrementally.
    let wal = tempRoot.appendingPathComponent("acct.db-wal")
    try Data([1]).write(to: wal)
    try MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: tempRoot)
    XCTAssertEqual(try wal.resourceValues(forKeys: [.isExcludedFromBackupKey]).isExcludedFromBackup, true)

    // Deleted and recreated under the same name: a new file identity, so protected again.
    try FileManager.default.removeItem(at: wal)
    try Data([2]).write(to: wal)
    var unprotected = URL(fileURLWithPath: wal.path)
    var cleared = URLResourceValues()
    cleared.isExcludedFromBackup = false
    try unprotected.setResourceValues(cleared)
    try MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: tempRoot)
    XCTAssertEqual(try URL(fileURLWithPath: wal.path).resourceValues(forKeys: [.isExcludedFromBackupKey]).isExcludedFromBackup, true)
    XCTAssertEqual(try URL(fileURLWithPath: db.path).resourceValues(forKeys: [.isExcludedFromBackupKey]).isExcludedFromBackup, true)
  }

  func testIncrementalProtectionPassWithoutPriorFullPassRunsFullPass() throws {
    let dir = tempRoot.appendingPathComponent("fresh-\(UUID().uuidString)")
    try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
    let file = dir.appendingPathComponent("x.db")
    try Data([0]).write(to: file)
    try MLSAppGroupStorage.applyProtectionAttributesToNewEntries(in: dir)
    XCTAssertEqual(try file.resourceValues(forKeys: [.isExcludedFromBackupKey]).isExcludedFromBackup, true)
    XCTAssertEqual(try dir.resourceValues(forKeys: [.isExcludedFromBackupKey]).isExcludedFromBackup, true)
  }

  func testI8KeychainPlatformKeyStoreUsesAfterFirstUnlockThisDeviceOnlyAndDidHash() throws {
    let backend = RecordingKeychainBackend()
    let keystore = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.test.\(UUID().uuidString)",
      backend: backend
    )
    let rawDid = "did:web:KeychainUser99.example"
    let didHash = try MLSAppGroupStorage.accountDidHash(for: rawDid)
    XCTAssertEqual(
      try MLSAppGroupStorage.canonicalizeAccountDid(rawDid),
      "did:web:keychainuser99.example"
    )
    // acf_7ca33f3c: reject uppercase did:plc, fragments, queries, percent-encoding, and path did:web.
    for invalidDid in [
      "DID:PLC:KeychainUser99",
      "did:plc:AliceUpper",
      "did:plc:valid123#atproto",
      "did:plc:valid123?foo=bar",
      "did:web:example.com:path",
      "did:web:example.com%3A443",
    ] {
      XCTAssertThrowsError(try MLSAppGroupStorage.canonicalizeAccountDid(invalidDid))
    }

    let dbKey1 = try keystore.loadOrCreateDbKey(accountDidHash: didHash)
    XCTAssertEqual(dbKey1.count, 32)
    let dbKey2 = try keystore.loadDbKey(accountDidHash: didHash)
    XCTAssertEqual(dbKey1, dbKey2)

    let sigBytes = Data(repeating: 0xAB, count: 64)
    try keystore.storeSignatureKeypair(keyId: "\(didHash):dev-1", keypairBytes: sigBytes)
    XCTAssertEqual(try keystore.loadSignatureKeypair(keyId: "\(didHash):dev-1"), sigBytes)

    let nowMs = Int64(Date().timeIntervalSince1970 * 1000)
    try keystore.storeCachedChatDpopToken(
      accountDidHash: didHash,
      token: "valid-dpop-jwt",
      expiresAtMs: nowMs + 60_000
    )
    XCTAssertEqual(try keystore.loadCachedChatDpopToken(accountDidHash: didHash), "valid-dpop-jwt")

    try keystore.storeCachedChatDpopToken(
      accountDidHash: didHash,
      token: "expired-dpop-jwt",
      expiresAtMs: nowMs - 1_000
    )
    XCTAssertNil(try keystore.loadCachedChatDpopToken(accountDidHash: didHash))

    XCTAssertGreaterThanOrEqual(backend.recordedAddCalls.count, 3)
    for addCall in backend.recordedAddCalls {
      let accessible = addCall[kSecAttrAccessible as String] as? String
      XCTAssertEqual(
        accessible,
        kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly as String,
        "Keychain item must use AfterFirstUnlockThisDeviceOnly from creation (A-8)"
      )
      let accountAttr = addCall[kSecAttrAccount as String] as? String ?? ""
      XCTAssertFalse(accountAttr.lowercased().contains("did:plc:"), "Keychain account must never contain raw DID")
      XCTAssertTrue(accountAttr.contains(didHash), "Keychain account must be keyed by sha256(normalized_did)")
    }

    try keystore.deleteAccountKeys(accountDidHash: didHash)
    XCTAssertNil(try keystore.loadSignatureKeypair(keyId: "\(didHash):dev-1"))
    XCTAssertNil(try keystore.loadCachedChatDpopToken(accountDidHash: didHash))
    XCTAssertThrowsError(try keystore.loadDbKey(accountDidHash: didHash))
  }

  func testColdRestartDeleteAccountKeysWipesEnrolledMlsSignerKeypair() throws {
    let backend = RecordingKeychainBackend()
    let serviceName = "blue.catbird.mls.test.coldrestart.\(UUID().uuidString)"
    let didHash = try MLSAppGroupStorage.accountDidHash(for: "did:plc:coldrestartwipeuser")

    // Process launch #1: Rust CatbirdMlsClient.enroll_device stores mls-signer:<didHash>
    let keystoreLaunch1 = KeychainPlatformKeyStore(service: serviceName, backend: backend)
    let signerBytes = Data("{\"public\":[1,2,3],\"private\":[4,5,6]}".utf8)
    try keystoreLaunch1.storeSignatureKeypair(keyId: "mls-signer:\(didHash)", keypairBytes: signerBytes)
    _ = try keystoreLaunch1.loadOrCreateDbKey(accountDidHash: didHash)
    XCTAssertEqual(try keystoreLaunch1.loadSignatureKeypair(keyId: "mls-signer:\(didHash)"), signerBytes)

    // Process launch #2 (cold restart -> empty in-memory knownKeyIdsByAccountHash): sign-out wipe!
    let keystoreLaunch2 = KeychainPlatformKeyStore(service: serviceName, backend: backend)
    try keystoreLaunch2.deleteAccountKeys(accountDidHash: didHash)
    XCTAssertNil(
      try keystoreLaunch2.loadSignatureKeypair(keyId: "mls-signer:\(didHash)"),
      "Cold-restart deleteAccountKeys must deterministically wipe mls-signer:<didHash> from Keychain"
    )
    XCTAssertThrowsError(try keystoreLaunch2.loadDbKey(accountDidHash: didHash))
  }

  func testDeviceIdKeychainRoundTripAndAccountWipe() throws {
    let backend = RecordingKeychainBackend()
    let serviceName = "blue.catbird.mls.test.deviceid.\(UUID().uuidString)"
    let keystore = KeychainPlatformKeyStore(service: serviceName, backend: backend)
    let didHash = try MLSAppGroupStorage.accountDidHash(for: "did:plc:deviceidroundtripaaaaaaa")
    let expectedAccount = KeychainPlatformKeyStore.deviceIdAccount(for: didHash)
    XCTAssertEqual(expectedAccount, "device-id:\(didHash)")

    // Missing item returns nil cleanly.
    XCTAssertNil(try keystore.loadDeviceId(accountDidHash: didHash))

    // Store uppercase UUIDv4 -> stored as canonical lowercase with ThisDeviceOnly + non-synchronizable.
    let rawDeviceId = "5A0F1C2E-3B4D-4E6F-8A7B-9C0D1E2F3A41"
    let canonicalDeviceId = rawDeviceId.lowercased()
    try keystore.storeDeviceId(rawDeviceId, accountDidHash: didHash)

    let addCall = try XCTUnwrap(backend.recordedAddCalls.last)
    XCTAssertEqual(addCall[kSecAttrAccount as String] as? String, expectedAccount)
    XCTAssertEqual(
      addCall[kSecAttrAccessible as String] as? String,
      kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly as String
    )
    XCTAssertEqual(addCall[kSecAttrSynchronizable as String] as? Bool, false)

    XCTAssertEqual(try keystore.loadDeviceId(accountDidHash: didHash), canonicalDeviceId)

    // Updating overwrites in place and reads back canonical lowercase.
    let replacementId = "6b102d3f-4c5e-4f70-9b8c-0d1e2f3a4b52"
    try keystore.storeDeviceId(replacementId, accountDidHash: didHash)
    XCTAssertEqual(try keystore.loadDeviceId(accountDidHash: didHash), replacementId)

    // deleteAccountKeys deterministically removes device-id:<didHash>.
    try keystore.deleteAccountKeys(accountDidHash: didHash)
    XCTAssertNil(try keystore.loadDeviceId(accountDidHash: didHash))
    XCTAssertFalse(backend.storedAccounts.contains(expectedAccount))
  }

  /// Review Focus #1: Locked Keychain (`errSecInteractionNotAllowed`) or any non-`errSecItemNotFound`
  /// status MUST throw from `loadDeviceId` instead of returning `nil`, and invalid UUIDv4 inputs
  /// MUST be rejected with `MlsError.InvalidInput`.
  func testDeviceIdKeychainPropagatesLockedErrorAndRejectsNonUUIDv4() throws {
    final class FailingReadKeychainBackend: KeychainBackend, @unchecked Sendable {
      let readStatus: OSStatus
      init(readStatus: OSStatus) { self.readStatus = readStatus }
      func add(_ attributes: [String: Any]) -> OSStatus { errSecSuccess }
      func copyMatching(_ query: [String: Any]) -> (OSStatus, AnyObject?) { (readStatus, nil) }
      func update(_ query: [String: Any], _ attributesToUpdate: [String: Any]) -> OSStatus { errSecItemNotFound }
      func delete(_ query: [String: Any]) -> OSStatus { errSecSuccess }
    }

    let didHash = try MLSAppGroupStorage.accountDidHash(for: "did:plc:lockeddeviceidtestaaaaaa")

    for lockedStatus in [errSecInteractionNotAllowed, errSecAuthFailed] {
      let lockedStore = KeychainPlatformKeyStore(
        service: "blue.catbird.mls.test.locked.\(UUID().uuidString)",
        backend: FailingReadKeychainBackend(readStatus: lockedStatus)
      )
      do {
        let loaded = try lockedStore.loadDeviceId(accountDidHash: didHash)
        XCTFail("Expected loadDeviceId to throw for OSStatus \(lockedStatus), got \(String(describing: loaded))")
      } catch CatbirdMLS.MlsError.StorageError(let message) {
        XCTAssertTrue(message.contains("\(lockedStatus)"), "Unexpected error message: \(message)")
      } catch {
        XCTFail("Expected MlsError.StorageError for OSStatus \(lockedStatus), got \(error)")
      }
    }

    let backend = RecordingKeychainBackend()
    let store = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.test.invaliduuid.\(UUID().uuidString)",
      backend: backend
    )
    let invalidInputs = [
      "",
      "not-a-uuid",
      "5a0f1c2e-3b4d-1e6f-8a7b-9c0d1e2f3a41", // UUIDv1 (wrong version nibble)
      "5a0f1c2e-3b4d-7e6f-8a7b-9c0d1e2f3a41", // UUIDv7 (wrong version nibble)
      "5a0f1c2e-3b4d-4e6f-0a7b-9c0d1e2f3a41", // non-RFC4122 variant nibble
      "5a0f1c2e-3b4d-4e6f-ca7b-9c0d1e2f3a41", // non-RFC4122 variant nibble
      " 5a0f1c2e-3b4d-4e6f-8a7b-9c0d1e2f3a41 ", // surrounding whitespace
    ]
    for bad in invalidInputs {
      do {
        try store.storeDeviceId(bad, accountDidHash: didHash)
        XCTFail("Expected storeDeviceId to reject invalid UUIDv4 input: '\(bad)'")
      } catch CatbirdMLS.MlsError.InvalidInput {
        // Expected.
      } catch {
        XCTFail("Expected MlsError.InvalidInput for '\(bad)', got \(error)")
      }
    }
    XCTAssertTrue(backend.recordedAddCalls.isEmpty)

    // Corrupt non-UUIDv4 bytes stored in Keychain must fail closed with StorageError.
    let corruptAccount = KeychainPlatformKeyStore.deviceIdAccount(for: didHash)
    _ = backend.add([
      kSecClass as String: kSecClassGenericPassword,
      kSecAttrService as String: store.service,
      kSecAttrAccount as String: corruptAccount,
      kSecUseDataProtectionKeychain as String: true,
      kSecAttrSynchronizable as String: kCFBooleanFalse as Any,
      kSecValueData as String: Data("corrupt-not-uuid".utf8),
    ])
    XCTAssertThrowsError(try store.loadDeviceId(accountDidHash: didHash)) { error in
      guard case CatbirdMLS.MlsError.StorageError = error else {
        return XCTFail("Expected StorageError on corrupt Keychain device-id, got \(error)")
      }
    }
  }

  func testDataProtectionAttributesEnforcedForAllMlsItemClasses() throws {
    let backend = RecordingKeychainBackend()
    let service = "blue.catbird.mls.test.dp.\(UUID().uuidString)"
    let keystore = KeychainPlatformKeyStore(service: service, accessGroup: "TEAMID.blue.catbird.shared", backend: backend)
    let accountDid = "did:plc:dpattributestestaaaaaaaa"
    let didHash = try MLSAppGroupStorage.accountDidHash(for: accountDid)
    let deviceId = "5a0f1c2e-3b4d-4e6f-8a7b-9c0d1e2f3a41"
    let pushKey = Data(repeating: 0x42, count: 32).base64urlEncodedString()
    let nowMs = Int64(Date().timeIntervalSince1970 * 1000)

    _ = try keystore.loadOrCreateDbKey(accountDidHash: didHash)
    try keystore.storeSignatureKeypair(keyId: "mls-signer:\(didHash)", keypairBytes: Data(repeating: 0xAA, count: 64))
    try keystore.storeDeviceId(deviceId, accountDidHash: didHash)
    try keystore.storeCachedChatDpopToken(accountDidHash: didHash, token: "dpop-jwt", expiresAtMs: nowMs + 60_000)
    try keystore.storePushWakeKey(pushKey: pushKey, appId: "blue.catbird", accountDid: accountDid)

    let expectedPrefixes = ["dbkey:", "sigkey:", "device-id:", "chatdpop:", "pushwake:", "pushwakekid:"]
    let addedAccounts = backend.recordedAddCalls.compactMap { $0[kSecAttrAccount as String] as? String }
    for prefix in expectedPrefixes {
      XCTAssertTrue(
        addedAccounts.contains(where: { $0.hasPrefix(prefix) }),
        "Expected SecItemAdd call for prefix \(prefix)"
      )
    }

    for addCall in backend.recordedAddCalls {
      XCTAssertEqual(addCall[kSecUseDataProtectionKeychain as String] as? Bool, true)
      XCTAssertEqual(
        addCall[kSecAttrAccessible as String] as? String,
        kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly as String
      )
      XCTAssertEqual(addCall[kSecAttrSynchronizable as String] as? Bool, false)
      XCTAssertEqual(addCall[kSecAttrAccessGroup as String] as? String, "TEAMID.blue.catbird.shared")
    }

    // Exercise primary update, read, and delete paths and confirm Data Protection flag is set.
    try keystore.storeSignatureKeypair(keyId: "mls-signer:\(didHash)", keypairBytes: Data(repeating: 0xBB, count: 64))
    XCTAssertTrue(backend.recordedUpdateCalls.allSatisfy { ($0[kSecUseDataProtectionKeychain as String] as? Bool) == true })
    XCTAssertEqual(try keystore.loadSignatureKeypair(keyId: "mls-signer:\(didHash)"), Data(repeating: 0xBB, count: 64))
    XCTAssertTrue(
      backend.recordedCopyMatchingCalls.contains(where: {
        ($0[kSecAttrAccount as String] as? String) == "sigkey:mls-signer:\(didHash)"
          && ($0[kSecUseDataProtectionKeychain as String] as? Bool) == true
      })
    )
    try keystore.deletePushWakeKey(accountDid: accountDid)
    XCTAssertTrue(
      backend.recordedDeleteCalls.contains(where: {
        ($0[kSecAttrAccount as String] as? String) == "pushwake:\(didHash)"
          && ($0[kSecUseDataProtectionKeychain as String] as? Bool) == true
      })
    )
  }

  #if os(macOS)
  func testMacOSLazyReadThroughMigrationPromotesLegacyItemsAndDeletesLegacyCopy() throws {
    let backend = RecordingKeychainBackend()
    let service = "blue.catbird.mls.test.migrate.\(UUID().uuidString)"
    let keystore = KeychainPlatformKeyStore(service: service, accessGroup: "TEAMID.blue.catbird.shared", backend: backend)
    let accountDid = "did:plc:macoslegacymigrateaaaaaa"
    let didHash = try MLSAppGroupStorage.accountDidHash(for: accountDid)

    let dbKeyBytes = Data((0..<32).map { UInt8($0) })
    let sigBytes = Data(repeating: 0xCD, count: 64)
    let deviceId = "5a0f1c2e-3b4d-4e6f-8a7b-9c0d1e2f3a41"
    let pushKey = Data(repeating: 0x55, count: 32).base64urlEncodedString()
    let wakeRecord = PushWakeKeyRecord(pushKey: pushKey, appId: "blue.catbird", accountDid: accountDid)
    let wakeData = try MLSPayloadJSONCodec.encoder().encode(wakeRecord)

    backend.seed(service: service, account: "dbkey:\(didHash)", data: dbKeyBytes, dataProtection: false)
    backend.seed(service: service, account: "sigkey:mls-signer:\(didHash)", data: sigBytes, dataProtection: false)
    backend.seed(service: service, account: "device-id:\(didHash)", data: Data(deviceId.utf8), dataProtection: false)
    backend.seed(service: service, account: "pushwake:\(didHash)", data: wakeData, dataProtection: false)
    backend.seed(service: service, account: "pushwakekid:\(wakeRecord.kid)", data: Data(accountDid.utf8), dataProtection: false)

    XCTAssertEqual(try keystore.loadOrCreateDbKey(accountDidHash: didHash), dbKeyBytes)
    XCTAssertEqual(try keystore.loadSignatureKeypair(keyId: "mls-signer:\(didHash)"), sigBytes)
    XCTAssertEqual(try keystore.loadDeviceId(accountDidHash: didHash), deviceId)
    XCTAssertEqual(keystore.pushWakeKey(forKid: wakeRecord.kid), wakeRecord)

    // Every migrated item must now live byte-for-byte in the Data Protection partition
    // and be removed from the legacy partition.
    XCTAssertEqual(backend.storedData(service: service, account: "dbkey:\(didHash)", dataProtection: true), dbKeyBytes)
    XCTAssertEqual(backend.storedData(service: service, account: "sigkey:mls-signer:\(didHash)", dataProtection: true), sigBytes)
    XCTAssertEqual(backend.storedData(service: service, account: "device-id:\(didHash)", dataProtection: true), Data(deviceId.utf8))
    XCTAssertEqual(backend.storedData(service: service, account: "pushwake:\(didHash)", dataProtection: true), wakeData)
    XCTAssertEqual(backend.storedData(service: service, account: "pushwakekid:\(wakeRecord.kid)", dataProtection: true), Data(accountDid.utf8))
    XCTAssertTrue(backend.storedAccounts(dataProtection: false).isEmpty)

    for addCall in backend.recordedAddCalls {
      XCTAssertEqual(addCall[kSecUseDataProtectionKeychain as String] as? Bool, true)
      XCTAssertEqual(
        addCall[kSecAttrAccessible as String] as? String,
        kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly as String
      )
      XCTAssertEqual(addCall[kSecAttrSynchronizable as String] as? Bool, false)
    }
  }

  func testMacOSLazyMigrationWriteFailurePreservesLegacyItemAndThrowsStorageError() throws {
    let backend = RecordingKeychainBackend()
    let service = "blue.catbird.mls.test.migratefail.\(UUID().uuidString)"
    let keystore = KeychainPlatformKeyStore(service: service, backend: backend)
    let didHash = try MLSAppGroupStorage.accountDidHash(for: "did:plc:macosmigratefailaaaaaaaa")
    let legacyDbKey = Data(repeating: 0x77, count: 32)

    backend.seed(service: service, account: "dbkey:\(didHash)", data: legacyDbKey, dataProtection: false)
    backend.addStatusOverride = { attrs in
      if (attrs[kSecUseDataProtectionKeychain as String] as? Bool) == true {
        return errSecIO
      }
      return nil
    }

    XCTAssertThrowsError(try keystore.loadDbKey(accountDidHash: didHash)) { error in
      guard case CatbirdMLS.MlsError.StorageError = error else {
        return XCTFail("Expected MlsError.StorageError on migration write failure, got \(error)")
      }
    }
    XCTAssertThrowsError(try keystore.loadOrCreateDbKey(accountDidHash: didHash)) { error in
      guard case CatbirdMLS.MlsError.StorageError = error else {
        return XCTFail("Expected MlsError.StorageError on loadOrCreateDbKey migration failure, got \(error)")
      }
    }

    // Legacy item must remain intact when Data Protection write fails.
    XCTAssertEqual(backend.storedData(service: service, account: "dbkey:\(didHash)", dataProtection: false), legacyDbKey)
    XCTAssertNil(backend.storedData(service: service, account: "dbkey:\(didHash)", dataProtection: true))
  }

  func testMacOSLazyMigrationDuplicateRaceDeletesLegacyAndReturnsDataProtectionValue() throws {
    let backend = RecordingKeychainBackend()
    let service = "blue.catbird.mls.test.migraterace.\(UUID().uuidString)"
    let keystore = KeychainPlatformKeyStore(service: service, backend: backend)
    let didHash = try MLSAppGroupStorage.accountDidHash(for: "did:plc:macosmigrateraceaaaaaaaa")
    let legacyBytes = Data(repeating: 0x11, count: 32)
    let racedDPBytes = Data(repeating: 0x22, count: 32)

    backend.seed(service: service, account: "dbkey:\(didHash)", data: legacyBytes, dataProtection: false)
    backend.addStatusOverride = { [weak backend] attrs in
      guard (attrs[kSecUseDataProtectionKeychain as String] as? Bool) == true else { return nil }
      // Simulate a concurrent process (e.g. NotificationServiceExtension) finishing migration first.
      backend?.seed(service: service, account: "dbkey:\(didHash)", data: racedDPBytes, dataProtection: true)
      return errSecDuplicateItem
    }

    let loaded = try keystore.loadDbKey(accountDidHash: didHash)
    XCTAssertEqual(loaded, racedDPBytes)
    XCTAssertNil(backend.storedData(service: service, account: "dbkey:\(didHash)", dataProtection: false))
    XCTAssertEqual(backend.storedData(service: service, account: "dbkey:\(didHash)", dataProtection: true), racedDPBytes)
  }

  func testMacOSLockedPrimaryKeychainDoesNotMaskErrorOrFallbackToLegacy() throws {
    final class LockedDataProtectionBackend: KeychainBackend, @unchecked Sendable {
      let lockedStatus: OSStatus
      private let lock = NSLock()
      private(set) var sawLegacyRead = false

      init(lockedStatus: OSStatus) { self.lockedStatus = lockedStatus }
      func add(_ attributes: [String: Any]) -> OSStatus { errSecSuccess }
      func copyMatching(_ query: [String: Any]) -> (OSStatus, AnyObject?) {
        if (query[kSecUseDataProtectionKeychain as String] as? Bool) == true {
          return (lockedStatus, nil)
        }
        lock.lock()
        sawLegacyRead = true
        lock.unlock()
        return (errSecSuccess, Data("5a0f1c2e-3b4d-4e6f-8a7b-9c0d1e2f3a41".utf8) as NSData)
      }
      func update(_ query: [String: Any], _ attributesToUpdate: [String: Any]) -> OSStatus { errSecItemNotFound }
      func delete(_ query: [String: Any]) -> OSStatus { errSecSuccess }
    }

    let didHash = try MLSAppGroupStorage.accountDidHash(for: "did:plc:macoslockeddpkeychainaaa")
    for status in [errSecInteractionNotAllowed, errSecMissingEntitlement] {
      let backend = LockedDataProtectionBackend(lockedStatus: status)
      let store = KeychainPlatformKeyStore(service: "blue.catbird.mls.test.lockeddp.\(UUID().uuidString)", backend: backend)
      XCTAssertThrowsError(try store.loadDeviceId(accountDidHash: didHash)) { error in
        guard case CatbirdMLS.MlsError.StorageError = error else {
          return XCTFail("Expected StorageError for OSStatus \(status), got \(error)")
        }
      }
      XCTAssertThrowsError(try store.loadOrCreateDbKey(accountDidHash: didHash)) { error in
        guard case CatbirdMLS.MlsError.StorageError = error else {
          return XCTFail("Expected StorageError for OSStatus \(status), got \(error)")
        }
      }
      XCTAssertFalse(backend.sawLegacyRead, "Primary error \(status) must not fall back to legacy keychain")
    }
  }

  func testMacOSUpsertRemovesStaleLegacyShadowAndDeleteAccountKeysWipesBothPartitions() throws {
    let backend = RecordingKeychainBackend()
    let service = "blue.catbird.mls.test.dualwipe.\(UUID().uuidString)"
    let keystore = KeychainPlatformKeyStore(service: service, backend: backend)
    let aliceDid = "did:plc:macosdualwipealiceaaaaaa"
    let bobDid = "did:plc:macosdualwipebobbbbbbbbb"
    let aliceHash = try MLSAppGroupStorage.accountDidHash(for: aliceDid)
    let bobHash = try MLSAppGroupStorage.accountDidHash(for: bobDid)

    let oldDeviceId = "5a0f1c2e-3b4d-4e6f-8a7b-9c0d1e2f3a41"
    let newDeviceId = "6b102d3f-4c5e-4f70-9b8c-0d1e2f3a4b52"
    backend.seed(service: service, account: "device-id:\(aliceHash)", data: Data(oldDeviceId.utf8), dataProtection: false)

    // Upsert must write to Data Protection and delete the stale legacy shadow item.
    try keystore.storeDeviceId(newDeviceId, accountDidHash: aliceHash)
    XCTAssertEqual(backend.storedData(service: service, account: "device-id:\(aliceHash)", dataProtection: true), Data(newDeviceId.utf8))
    XCTAssertNil(backend.storedData(service: service, account: "device-id:\(aliceHash)", dataProtection: false))

    // Seed both Data Protection and legacy items for Alice (including dynamic sigkey) and Bob.
    backend.seed(service: service, account: "dbkey:\(aliceHash)", data: Data(repeating: 0x01, count: 32), dataProtection: true)
    backend.seed(service: service, account: "dbkey:\(aliceHash)", data: Data(repeating: 0x02, count: 32), dataProtection: false)
    backend.seed(service: service, account: "sigkey:\(aliceHash):cold-legacy", data: Data([1, 2, 3]), dataProtection: false)
    backend.seed(service: service, account: "sigkey:\(aliceHash):cold-dp", data: Data([4, 5, 6]), dataProtection: true)
    backend.seed(service: service, account: "dbkey:\(bobHash)", data: Data(repeating: 0x09, count: 32), dataProtection: true)
    backend.seed(service: service, account: "sigkey:\(bobHash):cold-legacy", data: Data([7, 8, 9]), dataProtection: false)

    try keystore.deleteAccountKeys(accountDidHash: aliceHash)

    XCTAssertFalse(backend.storedAccounts(dataProtection: true).contains(where: { $0.contains(aliceHash) }))
    XCTAssertFalse(backend.storedAccounts(dataProtection: false).contains(where: { $0.contains(aliceHash) }))
    XCTAssertNotNil(backend.storedData(service: service, account: "dbkey:\(bobHash)", dataProtection: true))
    XCTAssertNotNil(backend.storedData(service: service, account: "sigkey:\(bobHash):cold-legacy", dataProtection: false))
  }
  #endif

  /// Live path (no offline create fallback): bare `did:plc`, UUIDv4 ids, an enrolled device, and
  /// DS-signed responses from `NativeArchiveMockNetwork`.
  func testI9PrepareForBackgroundClosesSqliteHandleAndResumesCleanly() async throws {
    NativeArchiveMockNetwork.shared.reset()
    let boundedSession = MLSBoundedURLSession(protocolClasses: [NativeArchiveMockURLProtocol.self])
    defer { boundedSession.invalidateAndCancel() }
    let backend = RecordingKeychainBackend()
    let keystore = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.test.\(UUID().uuidString)",
      backend: backend
    )
    let accountDid = "did:plc:backgroundtestaaaaaaaaaa"
    let conversationId = "5a0f1c2e-3b4d-4e6f-8a7b-9c0d1e2f3b01"
    let storageRootPath = tempRoot.path
    let config = CatbirdMlsClientConfig(
      storageRoot: storageRootPath,
      accountDid: accountDid,
      deviceId: "5a0f1c2e-3b4d-4e6f-8a7b-9c0d1e2f3a42",
      homeDsDid: NativeArchiveMockNetwork.dsDid,
      homeDsEndpoint: NativeArchiveMockNetwork.dsEndpoint,
      pdsEndpoint: NativeArchiveMockNetwork.pdsEndpoint(for: accountDid)
    )
    let transport = PetrelPlatformTransport(
      homeDsEndpoint: URL(string: NativeArchiveMockNetwork.dsEndpoint),
      ownPdsEndpoint: URL(string: NativeArchiveMockNetwork.pdsEndpoint(for: accountDid)),
      boundedSession: boundedSession
    )

    let coordinator = try await MainActor.run {
      try MLSClientCoordinator(
        config: config,
        keystore: keystore,
        transport: transport
      )
    }

    let dbPath = try MLSAppGroupStorage.databaseURL(storageRoot: tempRoot, accountDid: accountDid)
      .standardizedFileURL.path
    _ = try await coordinator.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    _ = try await coordinator.createGroup(
      conversationId: conversationId,
      sequencerDid: NativeArchiveMockNetwork.dsDid,
      title: "Background Safe Group",
      description: nil
    )

    try await coordinator.prepareForBackground()
    let closedFlag = await MainActor.run { coordinator.isHandleClosed }
    XCTAssertTrue(closedFlag, "I9: prepareForBackground must close the SQLite handle")
    XCTAssertEqual(
      openFileDescriptorPaths(matching: dbPath),
      [],
      "I9: zero open SQLite file descriptors may remain after prepareForBackground()"
    )

    try await coordinator.resumeFromBackground()
    let reopenedFlag = await MainActor.run { coordinator.isHandleClosed }
    XCTAssertFalse(reopenedFlag)
    let convos = try await coordinator.listConversations(limit: 10)
    XCTAssertEqual(convos.map(\.conversationId), [conversationId])

    await coordinator.close()
  }

  func testI15SpacesEligibilityRequiresPdsSupportAndFullLabyrinthScopes() {
    let allScopes = MLSAppGroupStorage.requiredSpacesScopes

    let unsupported = MLSClientCoordinator.evaluateEligibility(
      pdsSupportsSpaces: false,
      grantedScopes: allScopes
    )
    XCTAssertFalse(unsupported.eligible)
    XCTAssertTrue(unsupported.blueskyDmsAvailable, "I15: Standard Bluesky DMs must remain available")
    XCTAssertEqual(unsupported.reason, .pdsDoesNotSupportSpaces)

    let missingSpaceScope = MLSClientCoordinator.evaluateEligibility(
      pdsSupportsSpaces: true,
      grantedScopes: Array(allScopes.dropLast())
    )
    XCTAssertFalse(missingSpaceScope.eligible)
    XCTAssertTrue(missingSpaceScope.blueskyDmsAvailable)
    XCTAssertEqual(
      missingSpaceScope.reason,
      .missingOAuthScopes(missingScopes: [
        "space:blue.catbird.partridge.conversation?action=create&action=delete&action=read&action=update&authority=*&collection=blue.catbird.partridge.attachmentManifest&collection=blue.catbird.partridge.authorRedaction&collection=blue.catbird.partridge.batch&collection=blue.catbird.partridge.mek"
      ])
    )

    // A session granted only the retired Labyrinth Space scopes must re-authorize.
    let oldScopeSession = MLSClientCoordinator.evaluateEligibility(
      pdsSupportsSpaces: true,
      grantedScopes: Array(allScopes.prefix(4)) + [
        "space:blue.catbird.partridge.mailbox?manage=create&manage=delete",
        "space:blue.catbird.partridge.conversation?authority=*"
      ]
    )
    XCTAssertFalse(oldScopeSession.eligible)
    XCTAssertEqual(oldScopeSession.reason, .missingOAuthScopes(missingScopes: Array(allScopes.suffix(3))))

    let ready = MLSClientCoordinator.evaluateEligibility(
      pdsSupportsSpaces: true,
      grantedScopes: allScopes
    )
    XCTAssertTrue(ready.eligible)
    XCTAssertEqual(ready.reason, .available)
  }

  func testA3AndA5OutboundHTTPValidatorRejectsSSRFAndDisallowedNSIDs() throws {
    let blockedEndpoints = [
      "https://127.0.0.1",
      "https://192.168.1.1",
      "https://10.0.0.1",
      "https://169.254.169.254",
      "https://[::1]",
      "https://localhost",
      "https://metadata.internal",
      "https://pds.example.com:8443",
      "https://pds.example.com#fragment",
      "http://pds.example.com",
      "https://user:pass@pds.example.com",
    ]
    for raw in blockedEndpoints {
      if let url = URL(string: raw) {
        XCTAssertThrowsError(try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(url))
      }
    }
    XCTAssertNoThrow(
      try MLSOutboundHTTPValidator.validatePublicHTTPSServiceEndpoint(URL(string: "https://chat.catbird.blue")!)
    )
    XCTAssertNoThrow(
      try MLSOutboundHTTPValidator.validatePreparedRequestNSID("com.atproto.space.getBlob")
    )
    XCTAssertNoThrow(
      try MLSOutboundHTTPValidator.validatePreparedRequestNSID("blue.catbird.push.registerKey")
    )
    for allowedRepoNSID in [
      "com.atproto.repo.uploadBlob",
      "com.atproto.repo.putRecord",
      "com.atproto.repo.getRecord",
      "com.atproto.repo.listRecords",
    ] {
      XCTAssertNoThrow(
        try MLSOutboundHTTPValidator.validatePreparedRequestNSID(allowedRepoNSID)
      )
    }
    XCTAssertThrowsError(
      try MLSOutboundHTTPValidator.validatePreparedRequestNSID("com.atproto.identity.resolveDid")
    )
    XCTAssertNoThrow(
      try MLSOutboundHTTPValidator.validatePreparedRequestNSID(
        "com.atproto.identity.resolveDid",
        method: "GET",
        requestURL: URL(string: "https://pds.catbird.blue/xrpc/com.atproto.identity.resolveDid?did=did%3Aplc%3Aabc")!,
        ownPDSOrigin: URL(string: "https://pds.catbird.blue")!
      )
    )
    XCTAssertThrowsError(
      try MLSOutboundHTTPValidator.validatePreparedRequestNSID("com.atproto.server.createAppPassword")
    )
    XCTAssertThrowsError(
      try MLSOutboundHTTPValidator.validatePreparedRequestNSID("com.atproto.repo.deleteRecord")
    )
    XCTAssertThrowsError(
      try MLSOutboundHTTPValidator.validatePreparedRequestNSID("com.atproto.repo.applyWrites")
    )

    // deleteRecord passes only as the native Labyrinth mailboxKeys purge shape.
    let repo = "did:plc:alicecleanuseraaaaaaaaaa"
    func deletion(_ fields: [String: Any], method: String = "POST") throws -> String {
      try MLSOutboundHTTPValidator.mailboxKeysDeletionRepo(
        method: method,
        body: try JSONSerialization.data(withJSONObject: fields)
      )
    }
    let purge: [String: Any] = [
      "repo": repo, "collection": "blue.catbird.partridge.mailboxKeys", "rkey": "self", "swapRecord": "bafyreiswap"
    ]
    XCTAssertEqual(try deletion(purge), repo)
    XCTAssertEqual(try deletion(purge.merging(["rkey": "000000000003"]) { $1 }), repo)
    for rejected: [String: Any] in [
      purge.merging(["collection": "app.bsky.feed.post"]) { $1 },
      purge.merging(["rkey": "3l2hx5kz7ab2c"]) { $1 },
      purge.merging(["rkey": "00000000003"]) { $1 },
      purge.merging(["swapRecord": ""]) { $1 },
      purge.merging(["validate": false]) { $1 },
      purge.filter { $0.key != "swapRecord" },
      purge.merging(["repo": "self"]) { $1 },
    ] {
      XCTAssertThrowsError(try deletion(rejected), "\(rejected)")
    }
    XCTAssertThrowsError(try deletion(purge, method: "GET"))
    XCTAssertThrowsError(try MLSOutboundHTTPValidator.mailboxKeysDeletionRepo(method: "POST", body: nil))
  }

  /// Even the exact purge shape needs the signed-in PDS session to bind `repo`.
  func testMailboxKeysDeletionWithoutSignedInSessionIsRejected() async throws {
    let transport = PetrelPlatformTransport(
      homeDsEndpoint: URL(string: "https://chat.catbird.blue"),
      boundedSession: MLSBoundedURLSession(protocolClasses: [])
    )
    let body = try JSONSerialization.data(withJSONObject: [
      "repo": "did:plc:alicecleanuseraaaaaaaaaa", "collection": "blue.catbird.partridge.mailboxKeys",
      "rkey": "self", "swapRecord": "bafyreiswap",
    ])
    let request = PlatformHttpRequest(
      method: "POST",
      url: "https://pds.catbird.blue/xrpc/com.atproto.repo.deleteRecord",
      headers: [PlatformHttpHeader(name: "content-type", value: "application/json")],
      body: body
    )
    let rawOutcome = await Task.detached { Result { try transport.executeHttpRaw(request: request) } }.value
    XCTAssertThrowsError(try rawOutcome.get()) { error in
      XCTAssertEqual(
        error as? MLSOutboundHTTPValidator.ValidationError,
        .disallowedNSID("com.atproto.repo.deleteRecord")
      )
    }
    let ffiOutcome = await Task.detached { Result { try transport.executeHttp(request: request) } }.value
    XCTAssertEqual(try ffiOutcome.get().status, 400)
  }

  /// `P0-7`: `MLSClientCoordinator.open` runs SQLCipher/FFI initialization off `@MainActor`,
  /// and foreign Swift callback errors map to `CatbirdMLS.MlsError` instead of panicking in Rust
  /// via UniFFI `0.28.3` `flat_error` `CALL_UNEXPECTED_ERROR`.
  func testP07AsyncOpenRunsOffMainActorAndCallbackThrowNeverTrapsAcrossUniFFI() async throws {
    struct ArbitraryForeignCallbackError: Error, LocalizedError {
      var errorDescription: String? { "simulated foreign callback throw" }
    }
    final class ThreadRecordingKeystoreProxy: PlatformKeyStore, @unchecked Sendable {
      let inner: KeychainPlatformKeyStore
      private let lock = NSLock()
      private(set) var sawMainThreadDuringOpen = false
      init(inner: KeychainPlatformKeyStore) { self.inner = inner }
      func loadOrCreateDbKey(accountDidHash: String) throws -> Data {
        lock.lock()
        if Thread.isMainThread { sawMainThreadDuringOpen = true }
        lock.unlock()
        return try inner.loadOrCreateDbKey(accountDidHash: accountDidHash)
      }
      func loadDbKey(accountDidHash: String) throws -> Data {
        try inner.loadDbKey(accountDidHash: accountDidHash)
      }
      func loadSignatureKeypair(keyId: String) throws -> Data? {
        try inner.loadSignatureKeypair(keyId: keyId)
      }
      func storeSignatureKeypair(keyId: String, keypairBytes: Data) throws {
        try inner.storeSignatureKeypair(keyId: keyId, keypairBytes: keypairBytes)
      }
      func deleteAccountKeys(accountDidHash: String) throws {
        try inner.deleteAccountKeys(accountDidHash: accountDidHash)
      }
      func loadCachedChatDpopToken(accountDidHash: String) throws -> String? {
        try inner.loadCachedChatDpopToken(accountDidHash: accountDidHash)
      }
      func storeCachedChatDpopToken(accountDidHash: String, token: String, expiresAtMs: Int64) throws {
        try inner.storeCachedChatDpopToken(accountDidHash: accountDidHash, token: token, expiresAtMs: expiresAtMs)
      }
    }

    let innerKeystore = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.test.p07.\(UUID().uuidString)",
      backend: RecordingKeychainBackend()
    )
    let proxyKeystore = ThreadRecordingKeystoreProxy(inner: innerKeystore)
    let accountDid = "did:plc:p07asyncopenuseraaaaaaaa"
    let transport = PetrelPlatformTransport(
      homeDsEndpoint: URL(string: "https://chat.catbird.blue"),
      ownPdsEndpoint: URL(string: "https://pds.catbird.blue"),
      boundedSession: MLSBoundedURLSession(protocolClasses: []),
      httpOverride: { _ in
        throw ArbitraryForeignCallbackError()
      }
    )
    let config = CatbirdMlsClientConfig(
      storageRoot: tempRoot.path,
      accountDid: accountDid,
      deviceId: "5a0f1c2e-3b4d-4e6f-8a7b-9c0d1e2f3a99",
      homeDsDid: "did:web:chat.catbird.blue",
      homeDsEndpoint: "https://chat.catbird.blue",
      pdsEndpoint: "https://pds.catbird.blue"
    )

    let coordinator = try await MainActor.run {
      Task {
        try await MLSClientCoordinator.open(
          config: config,
          keystore: proxyKeystore,
          transport: transport
        )
      }
    }.value

    XCTAssertFalse(
      proxyKeystore.sawMainThreadDuringOpen,
      "P0-7: MLSClientCoordinator.open must open SQLCipher/Rust FFI off the main thread"
    )

    do {
      _ = try await coordinator.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
      XCTFail("Expected enrollDevice to fail when transport throws ArbitraryForeignCallbackError")
    } catch let mlsError as CatbirdMLS.MlsError {
      XCTAssertFalse(String(describing: mlsError).isEmpty)
    } catch let ffiError as CatbirdMLS.MlsFfiError {
      XCTAssertFalse(String(describing: ffiError).isEmpty)
    } catch {
      XCTFail("Expected CatbirdMLS.MlsError or MlsFfiError across UniFFI, got \(error)")
    }

    await coordinator.close()
  }

  /// `P0-8`: When `atProtoClient` is configured and `getServiceAuth` fails on a `homeDs`
  /// `blue.catbird.chat.*` XRPC call, `PetrelPlatformTransport` MUST fail closed and never
  /// fall through to an unauthenticated HTTP request against `homeDs`.
  func testP08GetServiceAuthFailureFailsClosedWithoutUnauthenticatedHomeDsFallback() async throws {
    final class HomeDsSpyProtocol: URLProtocol {
      private static let lock = NSLock()
      nonisolated(unsafe) private static var observedURLs: [String] = []
      static func reset() {
        lock.lock()
        observedURLs = []
        lock.unlock()
      }
      static func snapshot() -> [String] {
        lock.lock()
        defer { lock.unlock() }
        return observedURLs
      }
      override class func canInit(with request: URLRequest) -> Bool { true }
      override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }
      override func startLoading() {
        if let u = request.url?.absoluteString {
          Self.lock.lock()
          Self.observedURLs.append(u)
          Self.lock.unlock()
        }
        let resp = HTTPURLResponse(url: request.url!, statusCode: 200, httpVersion: "HTTP/1.1", headerFields: [:])!
        client?.urlProtocol(self, didReceive: resp, cacheStoragePolicy: .notAllowed)
        client?.urlProtocol(self, didLoad: Data("{}".utf8))
        client?.urlProtocolDidFinishLoading(self)
      }
      override func stopLoading() {}
    }

    HomeDsSpyProtocol.reset()
    let spySession = MLSBoundedURLSession(protocolClasses: [HomeDsSpyProtocol.self])
    defer { spySession.invalidateAndCancel() }

    // Unauthenticated ATProtoClient bound to local loopback/invalid port so getServiceAuth fails immediately.
    let unauthedClient = await ATProtoClient(baseURL: URL(string: "http://127.0.0.1:1")!)
    let transport = PetrelPlatformTransport(
      atProtoClient: unauthedClient,
      homeDsEndpoint: URL(string: "https://chat.catbird.blue"),
      homeDsDid: "did:web:chat.catbird.blue",
      ownPdsEndpoint: URL(string: "https://pds.catbird.blue"),
      boundedSession: spySession
    )
    let request = PlatformHttpRequest(
      method: "GET",
      url: "https://chat.catbird.blue/xrpc/blue.catbird.chat.getConversationState?conversationId=5a0f1c2e-3b4d-4e6f-8a7b-9c0d1e2f3b01",
      headers: [],
      body: nil
    )

    let outcome = await Task.detached { Result { try transport.executeHttp(request: request) } }.value
    XCTAssertGreaterThanOrEqual(try outcome.get().status, 400)
    XCTAssertEqual(
      HomeDsSpyProtocol.snapshot(),
      [],
      "P0-8: getServiceAuth failure must fail closed with zero unauthenticated requests sent to homeDs"
    )
  }

  func testHostTransportPreservesTerminalErrorsAndRedactsFailureDetails() throws {
    let cases: [(Error, UInt16, String)] = [
      (URLError(.badURL), 400, "InvalidRequest"),
      (URLError(.userAuthenticationRequired), 401, "AuthenticationRequired"),
      (NetworkError.securityViolation, 403, "Forbidden"),
      (NetworkError.responseLimitExceeded("PRIVATE-SENTINEL"), 413, "ResponseTooLarge"),
      (URLError(.networkConnectionLost, userInfo: [NSLocalizedDescriptionKey: "PRIVATE-SENTINEL"]), 503, "ServiceUnavailable"),
    ]
    for (error, status, reason) in cases {
      let response = PetrelPlatformTransport.httpFailure(error)
      XCTAssertEqual(response.status, status)
      let body = try XCTUnwrap(JSONSerialization.jsonObject(with: response.body) as? [String: String])
      XCTAssertEqual(body["error"], reason)
      XCTAssertFalse(String(decoding: response.body, as: UTF8.self).contains("PRIVATE-SENTINEL"))
    }
  }

  func testMissingReplyIsRecoverableThroughTheGeneratedTransportCallback() async throws {
    let root = tempRoot.path
    try await Task.detached {
      let account = "did:plc:transportlossaaaaaaaaaaa"
      let device = UUID().uuidString.lowercased()
      let network = NativeArchiveMockNetwork()
      let dropped = OSAllocatedUnfairLock(initialState: false)
      let transport = PetrelPlatformTransport(
        homeDsEndpoint: URL(string: NativeArchiveMockNetwork.dsEndpoint),
        homeDsDid: NativeArchiveMockNetwork.dsDid,
        ownPdsEndpoint: URL(string: NativeArchiveMockNetwork.pdsEndpoint(for: account)),
        actorDeviceId: device,
        httpOverride: { request in
          if request.url.hasSuffix("/blue.catbird.partridge.deleteAccountData"),
             dropped.withLock({ alreadyDropped in
               if alreadyDropped { return false }
               alreadyDropped = true
               return true
             }) {
            throw URLError(.networkConnectionLost)
          }
          return network.handle(request)
        }
      )
      let config = CatbirdMlsClientConfig(storageRoot: root, accountDid: account, deviceId: device,
        homeDsDid: NativeArchiveMockNetwork.dsDid, homeDsEndpoint: NativeArchiveMockNetwork.dsEndpoint,
        pdsEndpoint: NativeArchiveMockNetwork.pdsEndpoint(for: account))
      let keys = KeychainPlatformKeyStore(service: "blue.catbird.mls.test." + device, backend: RecordingKeychainBackend())
      let client = try CatbirdMlsClient.open(config: config, keystore: keys, transport: transport, observer: nil)
      _ = try client.enrollDevice(grantedOauthScopes: MLSAppGroupStorage.requiredSpacesScopes)
      XCTAssertThrowsError(try client.deleteAccountData())
      XCTAssertTrue(dropped.withLock { $0 })
      XCTAssertFalse(client.isHandleClosed())
      try client.deleteAccountData()
      XCTAssertTrue(client.isHandleClosed())
    }.value
  }

  private func openFileDescriptorPaths(matching targetPath: String) -> [String] {
    var matches: [String] = []
    for fd in 0..<1024 {
      var buffer = [UInt8](repeating: 0, count: Int(MAXPATHLEN))
      let rc = buffer.withUnsafeMutableBytes { rawBuf in
        fcntl(Int32(fd), F_GETPATH, rawBuf.baseAddress!)
      }
      if rc != -1 {
        let prefix = buffer.prefix { $0 != 0 }
        let path = String(decoding: prefix, as: UTF8.self)
        if path == targetPath || path.hasPrefix(targetPath + "-") {
          matches.append(path)
        }
      }
    }
    return matches
  }
}
