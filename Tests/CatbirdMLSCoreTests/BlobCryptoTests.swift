import CatbirdMLSCore
import CryptoKit
import Foundation
import Testing

@Suite("BlobCrypto")
struct BlobCryptoTests {
  @Test func decryptAsyncRoundTripsAndMatchesSyncDecrypt() async throws {
    let plaintext = Data(repeating: 0xAB, count: 64 * 1024)
    let encrypted = try BlobCrypto.encrypt(plaintext: plaintext)

    let syncDecrypted = try BlobCrypto.decrypt(
      ciphertext: encrypted.ciphertext,
      key: encrypted.key,
      iv: encrypted.iv,
      expectedSHA256: encrypted.sha256
    )
    let asyncDecrypted = try await BlobCrypto.decryptAsync(
      ciphertext: encrypted.ciphertext,
      key: encrypted.key,
      iv: encrypted.iv,
      expectedSHA256: encrypted.sha256
    )

    #expect(syncDecrypted == plaintext)
    #expect(asyncDecrypted == plaintext)
  }

  @Test @MainActor func decryptAsyncCallableFromMainActor() async throws {
    let plaintext = Data("hello encrypted mls media".utf8)
    let encrypted = try BlobCrypto.encrypt(plaintext: plaintext)

    let decrypted = try await BlobCrypto.decryptAsync(
      ciphertext: encrypted.ciphertext,
      key: encrypted.key,
      iv: encrypted.iv,
      expectedSHA256: encrypted.sha256
    )

    #expect(decrypted == plaintext)
  }

  @Test func decryptAsyncPreservesBlobCryptoErrors() async throws {
    let plaintext = Data("integrity check payload".utf8)
    let encrypted = try BlobCrypto.encrypt(plaintext: plaintext)

    await #expect(throws: BlobCryptoError.integrityCheckFailed) {
      _ = try await BlobCrypto.decryptAsync(
        ciphertext: encrypted.ciphertext,
        key: encrypted.key,
        iv: encrypted.iv,
        expectedSHA256: String(repeating: "0", count: 64)
      )
    }

    let truncated = Data(repeating: 0x02, count: 16)
    let truncatedHash = SHA256.hash(data: truncated).map { String(format: "%02x", $0) }.joined()
    await #expect(throws: BlobCryptoError.decryptionFailed) {
      _ = try await BlobCrypto.decryptAsync(
        ciphertext: truncated,
        key: encrypted.key,
        iv: encrypted.iv,
        expectedSHA256: truncatedHash
      )
    }
    let wrongKey = Data(repeating: 0xFF, count: 32)
    await #expect(throws: Error.self) {
      _ = try await BlobCrypto.decryptAsync(
        ciphertext: encrypted.ciphertext,
        key: wrongKey,
        iv: encrypted.iv,
        expectedSHA256: encrypted.sha256
      )
    }
  }

  @Test func decryptAsyncRespectsCancellation() async throws {
    let plaintext = Data(repeating: 0xCD, count: 1024)
    let encrypted = try BlobCrypto.encrypt(plaintext: plaintext)

    let task = Task<Data, Error> {
      try await Task.sleep(for: .milliseconds(50))
      return try await BlobCrypto.decryptAsync(
        ciphertext: encrypted.ciphertext,
        key: encrypted.key,
        iv: encrypted.iv,
        expectedSHA256: encrypted.sha256
      )
    }
    task.cancel()

    await #expect(throws: CancellationError.self) {
      _ = try await task.value
    }
  }
}
