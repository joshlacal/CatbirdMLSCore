import CatbirdMLS
import Foundation
import Security

public protocol KeychainBackend: Sendable {
  func add(_ attributes: [String: Any]) -> OSStatus
  func copyMatching(_ query: [String: Any]) -> (OSStatus, AnyObject?)
  func update(_ query: [String: Any], _ attributesToUpdate: [String: Any]) -> OSStatus
  func delete(_ query: [String: Any]) -> OSStatus
}

public final class SystemKeychainBackend: KeychainBackend {
  public init() {}

  public func add(_ attributes: [String: Any]) -> OSStatus {
    SecItemAdd(attributes as CFDictionary, nil)
  }

  public func copyMatching(_ query: [String: Any]) -> (OSStatus, AnyObject?) {
    var result: AnyObject?
    let status = SecItemCopyMatching(query as CFDictionary, &result)
    return (status, result)
  }

  public func update(_ query: [String: Any], _ attributesToUpdate: [String: Any]) -> OSStatus {
    SecItemUpdate(query as CFDictionary, attributesToUpdate as CFDictionary)
  }

  public func delete(_ query: [String: Any]) -> OSStatus {
    SecItemDelete(query as CFDictionary)
  }
}

private struct CachedChatDpopEnvelope: Codable {
  let token: String
  let expiresAtMs: Int64
}

/// What the Notification Service Extension needs to open a sealed (version 2) push
/// wake addressed to one account: the gateway-issued `pushKey`, the `appId` it was
/// registered under (part of the AEAD associated data) and the account it belongs to.
public struct PushWakeKeyRecord: Codable, Equatable, Sendable {
  public let pushKey: String
  public let appId: String
  public let accountDid: String
  public let kid: String

  public init(pushKey: String, appId: String, accountDid: String) {
    self.pushKey = pushKey
    self.appId = appId
    self.accountDid = accountDid
    self.kid = PushWakeEnvelope.Keys(pushKey: pushKey).kid
  }
}

/// Resolves the `kid` of a sealed push wake to the key that opens it.
public protocol PushWakeKeyLookup: Sendable {
  func pushWakeKey(forKid kid: String) -> PushWakeKeyRecord?
}

internal struct ResolvedPushWakeMaterial: Sendable {
  let record: PushWakeKeyRecord
  let keys: PushWakeEnvelope.Keys
  let accountDidHash: String
}

/// Thin Keychain-backed implementation of `PlatformKeyStore` & `PushKeystore` (`Spec §6.3`, `I8`, `A-7`, `A-8`, `I10`).
///
/// Security invariants:
/// - All items are stored in the Data Protection Keychain (`kSecUseDataProtectionKeychain: true`,
///   `kSecAttrSynchronizable: false`), with transparent read-through migration from the legacy
///   file keychain on macOS.
/// - All items are created with `kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly` on initial `SecItemAdd` (`A-8`).
/// - All account keys are keyed strictly by `sha256(normalized_did)` (`I8`, `A-7`), never raw DIDs.
/// - `loadCachedChatDpopToken` returns `nil` when missing or expired, never attempting OAuth refresh (`I10`).
public final class KeychainPlatformKeyStore: PlatformKeyStore, PushKeystore, @unchecked Sendable {
  public let service: String
  public let accessGroup: String?
  private let backend: KeychainBackend
  private let lock = NSLock()
  private var knownSignatureKeyIdsByAccount: [String: Set<String>] = [:]

  private static let resolvedGroupLock = NSLock()
  nonisolated(unsafe) private static var cachedResolvedGroups: [String: String] = [:]

  /// Resolves the `{TeamID}.{suffix}` Keychain access group from entitlements (`macOS`) or Keychain probe (`iOS`).
  public static func resolvedAccessGroup(suffix: String = "blue.catbird.shared") -> String? {
    #if targetEnvironment(simulator)
      return nil
    #else
      resolvedGroupLock.lock()
      if let cached = cachedResolvedGroups[suffix] {
        resolvedGroupLock.unlock()
        return cached
      }
      resolvedGroupLock.unlock()

      let resolved: String?
      #if os(macOS) || targetEnvironment(macCatalyst)
        if let task = SecTaskCreateFromSelf(nil),
           let value = SecTaskCopyValueForEntitlement(task, "keychain-access-groups" as CFString, nil),
           let groups = value as? [String]
        {
          resolved = groups.first(where: { $0.hasSuffix(suffix) })
        } else {
          resolved = nil
        }
      #else
        let probeService = "blue.catbird.mls.accessGroupProbe"
        let probeAccount = UUID().uuidString
        let addQuery: [CFString: Any] = [
          kSecClass: kSecClassGenericPassword,
          kSecAttrService: probeService,
          kSecAttrAccount: probeAccount,
          kSecValueData: Data([0]),
          kSecAttrAccessible: kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly,
        ]
        _ = SecItemAdd(addQuery as CFDictionary, nil)

        let matchQuery: [CFString: Any] = [
          kSecClass: kSecClassGenericPassword,
          kSecAttrService: probeService,
          kSecAttrAccount: probeAccount,
          kSecReturnAttributes: kCFBooleanTrue as Any,
          kSecMatchLimit: kSecMatchLimitOne,
        ]
        var item: AnyObject?
        let status = SecItemCopyMatching(matchQuery as CFDictionary, &item)
        _ = SecItemDelete([
          kSecClass: kSecClassGenericPassword,
          kSecAttrService: probeService,
          kSecAttrAccount: probeAccount,
        ] as CFDictionary)
        if status == errSecSuccess,
           let attrs = item as? [String: Any],
           let defaultGroup = attrs[kSecAttrAccessGroup as String] as? String,
           let teamPrefix = defaultGroup.split(separator: ".").first
        {
          resolved = "\(teamPrefix).\(suffix)"
        } else {
          resolved = nil
        }
      #endif

      if let resolved {
        resolvedGroupLock.lock()
        cachedResolvedGroups[suffix] = resolved
        resolvedGroupLock.unlock()
      }
      return resolved
    #endif
  }

  public init(
    service: String = "blue.catbird.mls.clean-slate",
    accessGroup: String? = KeychainPlatformKeyStore.resolvedAccessGroup(),
    backend: KeychainBackend = SystemKeychainBackend()
  ) {
    self.service = service
    self.accessGroup = accessGroup
    self.backend = backend
  }

  // The app and its notification extension share these items. Consult the keychain on
  // every credential lookup so rotation and removal are visible to both processes.
  public func loadOrCreateDbKey(accountDidHash: String) throws -> Data {
    try Self.mapCallbackError {
      try Self.validateDidHash(accountDidHash)
      let account = Self.dbKeyAccount(for: accountDidHash)
      if let existing = try readData(account: account) {
        guard existing.count == 32 else {
          throw CatbirdMLS.MlsError.StorageError(
            message: "Corrupt DB key length (\(existing.count) bytes) in Keychain"
          )
        }
        return existing
      }

      var generated = Data(count: 32)
      let rngStatus = generated.withUnsafeMutableBytes { rawBuffer -> Int32 in
        guard let base = rawBuffer.baseAddress else { return errSecParam }
        return SecRandomCopyBytes(kSecRandomDefault, 32, base)
      }
      guard rngStatus == errSecSuccess else {
        throw CatbirdMLS.MlsError.StorageError(
          message: "SecRandomCopyBytes failed with status \(rngStatus)"
        )
      }

      var addAttrs = baseQuery(account: account)
      addAttrs[kSecValueData as String] = generated
      addAttrs[kSecAttrAccessible as String] = kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly
      addAttrs[kSecAttrSynchronizable as String] = kCFBooleanFalse

      let status = backend.add(addAttrs)
      if status == errSecDuplicateItem {
        if let raced = try readData(account: account), raced.count == 32 {
          return raced
        }
      }
      guard status == errSecSuccess else {
        throw CatbirdMLS.MlsError.StorageError(
          message: "Keychain SecItemAdd(dbkey) failed with OSStatus \(status)"
        )
      }
      return generated
    }
  }

  public func loadDbKey(accountDidHash: String) throws -> Data {
    try Self.mapCallbackError {
      try Self.validateDidHash(accountDidHash)
      let account = Self.dbKeyAccount(for: accountDidHash)
      guard let existing = try readData(account: account) else {
        throw CatbirdMLS.MlsError.StorageError(
          message: "Missing SQLCipher DB key for account hash \(accountDidHash.prefix(12))"
        )
      }
      guard existing.count == 32 else {
        throw CatbirdMLS.MlsError.StorageError(
          message: "Invalid SQLCipher DB key length (\(existing.count))"
        )
      }
      return existing
    }
  }

  public func loadSignatureKeypair(keyId: String) throws -> Data? {
    try Self.mapCallbackError {
      guard !keyId.isEmpty else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Empty signature keyId")
      }
      return try readData(account: Self.sigKeyAccount(for: keyId))
    }
  }

  public func storeSignatureKeypair(keyId: String, keypairBytes: Data) throws {
    try Self.mapCallbackError {
      guard !keyId.isEmpty, !keypairBytes.isEmpty else {
        throw CatbirdMLS.MlsError.InvalidInput(message: "Invalid signature keypair input")
      }
      let account = Self.sigKeyAccount(for: keyId)
      try upsertData(account: account, data: keypairBytes)
      lock.lock()
      defer { lock.unlock() }
      for segment in keyId.split(separator: ":") {
        let candidate = String(segment).lowercased()
        if candidate.count == 64 && candidate.utf8.allSatisfy({
          ($0 >= 0x30 && $0 <= 0x39) || ($0 >= 0x61 && $0 <= 0x66)
        }) {
          knownSignatureKeyIdsByAccount[candidate, default: []].insert(keyId)
        }
      }
    }
  }

  public func deleteAccountKeys(accountDidHash: String) throws {
    try Self.mapCallbackError {
      try Self.validateDidHash(accountDidHash)
      let normalized = accountDidHash.lowercased()
      var failures: [String] = []

      func recordDelete(_ account: String) {
        let status = deleteAccountItem(account: account)
        if status != errSecSuccess && status != errSecItemNotFound {
          failures.append("\(account.prefix(24)):OSStatus(\(status))")
        }
      }

      do {
        if let record = try loadPushWakeRecord(didHash: normalized) {
          recordDelete(Self.pushWakeKidAccount(for: record.kid))
        }
      } catch {
        failures.append("loadPushWakeRecord:\(error)")
      }

      let deterministicAccounts = [
        Self.dbKeyAccount(for: normalized),
        Self.chatDpopAccount(for: normalized),
        Self.deviceIdAccount(for: normalized),
        Self.pushWakeAccount(for: normalized),
        // Deterministic cleanup across cold app restarts where in-memory tracking is empty (`I8`).
        Self.sigKeyAccount(for: "mls-signer:\(normalized)"),
        Self.sigKeyAccount(for: "mls-push-gw-signer:\(normalized)"),
        Self.sigKeyAccount(for: "\(normalized):sig"),
      ]
      var deletedSet = Set<String>()
      for account in deterministicAccounts where deletedSet.insert(account).inserted {
        recordDelete(account)
      }

      lock.lock()
      let trackedSigKeys = knownSignatureKeyIdsByAccount.removeValue(forKey: normalized) ?? []
      lock.unlock()
      for sigKeyId in trackedSigKeys {
        let account = Self.sigKeyAccount(for: sigKeyId)
        if deletedSet.insert(account).inserted {
          recordDelete(account)
        }
      }

      // Sweep all generic-password items in `service` so cold-restart dynamic `sigkey:` items
      // (or orphaned `pushwakekid:` entries) scoped to `normalized` are never left behind.
      do {
        var allAccounts = try listServiceAccounts()
        #if os(macOS)
          allAccounts.append(contentsOf: try listLegacyServiceAccounts())
        #endif
        for account in allAccounts where !deletedSet.contains(account) {
          if account.lowercased().contains(normalized) {
            deletedSet.insert(account)
            recordDelete(account)
          } else if account.hasPrefix("pushwakekid:"),
                    let rawDid = try? readData(account: account),
                    let storedDid = String(data: rawDid, encoding: .utf8),
                    (try? MLSAppGroupStorage.accountDidHash(for: storedDid)) == normalized
          {
            deletedSet.insert(account)
            recordDelete(account)
          }
        }
      } catch {
        failures.append("listServiceAccounts:\(error)")
      }

      guard failures.isEmpty else {
        throw CatbirdMLS.MlsError.StorageError(
          message: "Keychain account key wipe incomplete for \(normalized.prefix(12)): \(failures.joined(separator: ", "))"
        )
      }
    }
  }

  /// Keychain account identifier for an account's device-scoped installation `device_id`.
  public static func deviceIdAccount(for normalizedDidHash: String) -> String {
    "device-id:\(normalizedDidHash)"
  }

  /// Loads this installation's Keychain-bound canonical lowercase UUIDv4 `device_id`.
  ///
  /// Returns `nil` ONLY when Keychain reports `errSecItemNotFound`. Any other `OSStatus`
  /// (such as `errSecInteractionNotAllowed` before first unlock) throws `MlsError.StorageError`
  /// so callers never mint a replacement ID while Keychain is locked.
  public func loadDeviceId(accountDidHash: String) throws -> String? {
    try Self.mapCallbackError {
      try Self.validateDidHash(accountDidHash)
      let account = Self.deviceIdAccount(for: accountDidHash)
      guard let data = try readData(account: account) else {
        return nil
      }
      guard let raw = String(data: data, encoding: .utf8),
            let canonical = Self.canonicalUUIDv4(raw)
      else {
        throw CatbirdMLS.MlsError.StorageError(
          message: "Corrupt device ID stored in Keychain for account hash \(accountDidHash.prefix(12))"
        )
      }
      return canonical
    }
  }

  /// Persists this installation's canonical lowercase UUIDv4 `device_id` in device-only Keychain
  /// (`kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly`, non-synchronizable).
  public func storeDeviceId(_ deviceId: String, accountDidHash: String) throws {
    try Self.mapCallbackError {
      try Self.validateDidHash(accountDidHash)
      guard let canonical = Self.canonicalUUIDv4(deviceId) else {
        throw CatbirdMLS.MlsError.InvalidInput(
          message: "Device ID must be a canonical RFC 4122 UUIDv4"
        )
      }
      try upsertData(account: Self.deviceIdAccount(for: accountDidHash), data: Data(canonical.utf8))
    }
  }

  public func loadCachedChatDpopToken(accountDidHash: String) throws -> String? {
    try Self.mapCallbackError {
      try Self.validateDidHash(accountDidHash)
      let account = Self.chatDpopAccount(for: accountDidHash)
      guard let raw = try readData(account: account),
            let decoded = try? MLSPayloadJSONCodec.decoder().decode(CachedChatDpopEnvelope.self, from: raw)
      else {
        return nil
      }
      let nowMs = Int64(Date().timeIntervalSince1970 * 1000)
      guard decoded.expiresAtMs > nowMs, !decoded.token.isEmpty else {
        return nil
      }
      return decoded.token
    }
  }

  public func storeCachedChatDpopToken(
    accountDidHash: String,
    token: String,
    expiresAtMs: Int64
  ) throws {
    try Self.mapCallbackError {
      try Self.validateDidHash(accountDidHash)
      let encoded = try MLSPayloadJSONCodec.encoder().encode(
        CachedChatDpopEnvelope(token: token, expiresAtMs: expiresAtMs)
      )
      try upsertData(account: Self.chatDpopAccount(for: accountDidHash), data: encoded)
    }
  }

  // MARK: - Sealed push wake keys

  /// Stores the account's `pushKey` and the `kid -> account DID` index entry, replacing
  /// (and un-indexing) any previous key for the same account.
  public func storePushWakeKey(pushKey: String, appId: String, accountDid: String) throws {
    let didHash = try MLSAppGroupStorage.accountDidHash(for: accountDid)
    let record = PushWakeKeyRecord(pushKey: pushKey, appId: appId, accountDid: accountDid)
    let previous = try loadPushWakeRecord(didHash: didHash)
    try upsertData(account: Self.pushWakeAccount(for: didHash), data: MLSPayloadJSONCodec.encoder().encode(record))
    try upsertData(account: Self.pushWakeKidAccount(for: record.kid), data: Data(accountDid.utf8))
    if let previous, previous.kid != record.kid {
      let status = deleteAccountItem(account: Self.pushWakeKidAccount(for: previous.kid))
      guard status == errSecSuccess || status == errSecItemNotFound else {
        throw CatbirdMLS.MlsError.StorageError(
          message: "Keychain SecItemDelete(pushwakekid) failed: \(status)"
        )
      }
    }
  }

  /// Removes the account's `pushKey` and its `kid` index entry. Safe when none is stored.
  public func deletePushWakeKey(accountDid: String) throws {
    try deletePushWakeKey(normalizedDidHash: try MLSAppGroupStorage.accountDidHash(for: accountDid))
  }

  private func deletePushWakeKey(normalizedDidHash didHash: String) throws {
    if let record = try loadPushWakeRecord(didHash: didHash) {
      let kidStatus = deleteAccountItem(account: Self.pushWakeKidAccount(for: record.kid))
      guard kidStatus == errSecSuccess || kidStatus == errSecItemNotFound else {
        throw CatbirdMLS.MlsError.StorageError(
          message: "Keychain SecItemDelete(pushwakekid) failed: \(kidStatus)"
        )
      }
    }
    let wakeStatus = deleteAccountItem(account: Self.pushWakeAccount(for: didHash))
    guard wakeStatus == errSecSuccess || wakeStatus == errSecItemNotFound else {
      throw CatbirdMLS.MlsError.StorageError(
        message: "Keychain SecItemDelete(pushwake) failed: \(wakeStatus)"
      )
    }
  }

  internal func resolvedPushWakeMaterial(forKid kid: String) -> ResolvedPushWakeMaterial? {
    guard kid.count == 16,
          kid.utf8.allSatisfy({ ($0 >= 0x30 && $0 <= 0x39) || ($0 >= 0x61 && $0 <= 0x66) })
    else { return nil }

    guard let rawDid = try? readData(account: Self.pushWakeKidAccount(for: kid)),
          let accountDid = String(data: rawDid, encoding: .utf8),
          let didHash = try? MLSAppGroupStorage.accountDidHash(for: accountDid),
          let record = try? loadPushWakeRecord(didHash: didHash),
          record.kid == kid,
          record.accountDid == accountDid
    else { return nil }

    let derivedKeys = PushWakeEnvelope.Keys(pushKey: record.pushKey)
    guard derivedKeys.kid == kid else { return nil }

    return ResolvedPushWakeMaterial(
      record: record,
      keys: derivedKeys,
      accountDidHash: didHash
    )
  }

  private func loadPushWakeRecord(didHash: String) throws -> PushWakeKeyRecord? {
    guard let raw = try readData(account: Self.pushWakeAccount(for: didHash)) else { return nil }
    return try? MLSPayloadJSONCodec.decoder().decode(PushWakeKeyRecord.self, from: raw)
  }

  private static func pushWakeAccount(for didHash: String) -> String {
    "pushwake:\(didHash)"
  }

  private static func pushWakeKidAccount(for kid: String) -> String {
    "pushwakekid:\(kid)"
  }

  // MARK: - Private Helpers

  private static func mapCallbackError<T>(_ operation: () throws -> T) throws -> T {
    do {
      return try operation()
    } catch let mlsError as CatbirdMLS.MlsError {
      throw mlsError
    } catch {
      throw CatbirdMLS.MlsError.StorageError(message: String(describing: error))
    }
  }

  private static func validateDidHash(_ hash: String) throws {
    guard hash.count == 64,
          hash.utf8.allSatisfy({
            ($0 >= 0x30 && $0 <= 0x39) || ($0 >= 0x61 && $0 <= 0x66)
          })
    else {
      throw CatbirdMLS.MlsError.InvalidInput(
        message: "Account key must be 64-char lowercase hex sha256(normalized_did)"
      )
    }
  }

  /// Validates an RFC 4122 UUIDv4 (`xxxxxxxx-xxxx-4xxx-[89ab]xxx-xxxxxxxxxxxx`) and returns
  /// its canonical lowercase representation, or `nil` if malformed.
  internal static func canonicalUUIDv4(_ raw: String) -> String? {
    let lowered = raw.lowercased()
    let bytes = Array(lowered.utf8)
    guard bytes.count == 36 else { return nil }
    for idx in 0..<36 {
      let byte = bytes[idx]
      switch idx {
      case 8, 13, 18, 23:
        guard byte == 0x2D else { return nil } // '-'
      case 14:
        guard byte == 0x34 else { return nil } // '4' (UUIDv4 version nibble)
      case 19:
        guard byte == 0x38 || byte == 0x39 || byte == 0x61 || byte == 0x62 else {
          return nil // '8', '9', 'a', 'b' (RFC 4122 variant nibble)
        }
      default:
        let isDigit = byte >= 0x30 && byte <= 0x39
        let isLowerHex = byte >= 0x61 && byte <= 0x66
        guard isDigit || isLowerHex else { return nil }
      }
    }
    return lowered
  }

  private static func dbKeyAccount(for didHash: String) -> String {
    "dbkey:\(didHash)"
  }

  private static func sigKeyAccount(for keyId: String) -> String {
    "sigkey:\(keyId)"
  }

  private static func chatDpopAccount(for didHash: String) -> String {
    "chatdpop:\(didHash)"
  }

  private func baseQuery(account: String) -> [String: Any] {
    var query: [String: Any] = [
      kSecClass as String: kSecClassGenericPassword,
      kSecAttrService as String: service,
      kSecAttrAccount as String: account,
      kSecUseDataProtectionKeychain as String: true,
      kSecAttrSynchronizable as String: kCFBooleanFalse as Any
    ]
    if let accessGroup, !accessGroup.isEmpty {
      query[kSecAttrAccessGroup as String] = accessGroup
    }
    return query
  }

  #if os(macOS)
  private func legacyBaseQuery(account: String) -> [String: Any] {
    [
      kSecClass as String: kSecClassGenericPassword,
      kSecAttrService as String: service,
      kSecAttrAccount as String: account
    ]
  }
  #endif

  private func readData(account: String) throws -> Data? {
    var query = baseQuery(account: account)
    query[kSecReturnData as String] = kCFBooleanTrue
    query[kSecMatchLimit as String] = kSecMatchLimitOne
    let (status, result) = backend.copyMatching(query)
    if status == errSecSuccess {
      return result as? Data
    }
    if status != errSecItemNotFound {
      throw CatbirdMLS.MlsError.StorageError(
        message: "Keychain SecItemCopyMatching(\(account.prefix(16))) failed: \(status)"
      )
    }

    #if os(macOS)
      return try migrateLegacyItemIfPresent(account: account)
    #else
      return nil
    #endif
  }

  #if os(macOS)
  private func migrateLegacyItemIfPresent(account: String) throws -> Data? {
    var legacyQuery = legacyBaseQuery(account: account)
    legacyQuery[kSecReturnData as String] = kCFBooleanTrue
    legacyQuery[kSecMatchLimit as String] = kSecMatchLimitOne
    let (legacyStatus, legacyResult) = backend.copyMatching(legacyQuery)
    if legacyStatus == errSecItemNotFound {
      return nil
    }
    guard legacyStatus == errSecSuccess else {
      throw CatbirdMLS.MlsError.StorageError(
        message: "Keychain legacy SecItemCopyMatching(\(account.prefix(16))) failed: \(legacyStatus)"
      )
    }
    guard let legacyData = legacyResult as? Data else {
      return nil
    }

    var addAttrs = baseQuery(account: account)
    addAttrs[kSecValueData as String] = legacyData
    addAttrs[kSecAttrAccessible as String] = kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly
    addAttrs[kSecAttrSynchronizable as String] = kCFBooleanFalse
    let addStatus = backend.add(addAttrs)

    switch addStatus {
    case errSecSuccess:
      _ = backend.delete(legacyBaseQuery(account: account))
      return legacyData
    case errSecDuplicateItem:
      // Concurrent migration race (e.g., main macOS app and NotificationServiceExtension):
      // the item is already promoted in the Data Protection Keychain. Remove the legacy copy
      // and re-read the authoritative Data Protection value.
      _ = backend.delete(legacyBaseQuery(account: account))
      var rereadQuery = baseQuery(account: account)
      rereadQuery[kSecReturnData as String] = kCFBooleanTrue
      rereadQuery[kSecMatchLimit as String] = kSecMatchLimitOne
      let (rereadStatus, rereadResult) = backend.copyMatching(rereadQuery)
      guard rereadStatus == errSecSuccess else {
        throw CatbirdMLS.MlsError.StorageError(
          message: "Keychain SecItemCopyMatching(\(account.prefix(16))) after migration race failed: \(rereadStatus)"
        )
      }
      return rereadResult as? Data
    default:
      // Never delete the legacy copy if writing to the Data Protection Keychain failed.
      throw CatbirdMLS.MlsError.StorageError(
        message: "Keychain migration SecItemAdd(\(account.prefix(16))) failed: \(addStatus)"
      )
    }
  }
  #endif

  private func upsertData(account: String, data: Data) throws {
    let query = baseQuery(account: account)
    let updateStatus = backend.update(query, [kSecValueData as String: data])
    if updateStatus == errSecSuccess {
      #if os(macOS)
        _ = backend.delete(legacyBaseQuery(account: account))
      #endif
      return
    }
    if updateStatus != errSecItemNotFound {
      _ = backend.delete(query)
    }
    var addAttrs = query
    addAttrs[kSecValueData as String] = data
    addAttrs[kSecAttrAccessible as String] = kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly
    addAttrs[kSecAttrSynchronizable as String] = kCFBooleanFalse
    let addStatus = backend.add(addAttrs)
    guard addStatus == errSecSuccess else {
      throw CatbirdMLS.MlsError.StorageError(
        message: "Keychain SecItemAdd(\(account.prefix(16))) failed: \(addStatus)"
      )
    }
    #if os(macOS)
      _ = backend.delete(legacyBaseQuery(account: account))
    #endif
  }

  private func listServiceAccounts() throws -> [String] {
    var query: [String: Any] = [
      kSecClass as String: kSecClassGenericPassword,
      kSecAttrService as String: service,
      kSecUseDataProtectionKeychain as String: true,
      kSecAttrSynchronizable as String: kCFBooleanFalse as Any,
      kSecReturnAttributes as String: kCFBooleanTrue as Any,
      kSecMatchLimit as String: kSecMatchLimitAll
    ]
    if let accessGroup, !accessGroup.isEmpty {
      query[kSecAttrAccessGroup as String] = accessGroup
    }
    return try extractServiceAccounts(from: query, label: "service")
  }

  #if os(macOS)
  private func listLegacyServiceAccounts() throws -> [String] {
    let query: [String: Any] = [
      kSecClass as String: kSecClassGenericPassword,
      kSecAttrService as String: service,
      kSecReturnAttributes as String: kCFBooleanTrue as Any,
      kSecMatchLimit as String: kSecMatchLimitAll
    ]
    return try extractServiceAccounts(from: query, label: "legacy service")
  }
  #endif

  private func extractServiceAccounts(from query: [String: Any], label: String) throws -> [String] {
    let (status, result) = backend.copyMatching(query)
    if status == errSecItemNotFound {
      return []
    }
    guard status == errSecSuccess else {
      throw CatbirdMLS.MlsError.StorageError(
        message: "Keychain SecItemCopyMatching(\(label)) failed: \(status)"
      )
    }
    if let rows = result as? [[String: Any]] {
      return rows.compactMap { $0[kSecAttrAccount as String] as? String }
    }
    if let single = result as? [String: Any],
       let account = single[kSecAttrAccount as String] as? String
    {
      return [account]
    }
    return []
  }

  @discardableResult
  private func deleteAccountItem(account: String) -> OSStatus {
    let primaryStatus = backend.delete(baseQuery(account: account))
    #if os(macOS)
      let legacyStatus = backend.delete(legacyBaseQuery(account: account))
      if primaryStatus != errSecSuccess && primaryStatus != errSecItemNotFound {
        return primaryStatus
      }
      if legacyStatus != errSecSuccess && legacyStatus != errSecItemNotFound {
        return legacyStatus
      }
      return (primaryStatus == errSecSuccess || legacyStatus == errSecSuccess)
        ? errSecSuccess
        : errSecItemNotFound
    #else
      return primaryStatus
    #endif
  }
}

extension KeychainPlatformKeyStore: PushWakeKeyLookup {
  /// `kid -> account DID -> pushKey`. Returns nil for an unknown `kid`, and for an
  /// index entry whose account no longer holds a key deriving that `kid`.
  public func pushWakeKey(forKid kid: String) -> PushWakeKeyRecord? {
    resolvedPushWakeMaterial(forKid: kid)?.record
  }
}
