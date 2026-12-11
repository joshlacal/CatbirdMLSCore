import CatbirdMLSCore
import CryptoKit
import Foundation
import Testing

@Suite("BlobCrypto")
struct BlobCryptoTests {
  @Test("decryptAsync roundtrips plaintext when called from MainActor")
  @MainActor
  func decryptAsyncRoundtripsFromMainActor() async throws {
    let plaintext = Data(repeating: 0xAB, count: 64 * 1024)
    let encrypted = try BlobCrypto.encrypt(plaintext: plaintext)

    let decrypted = try await BlobCrypto.decryptAsync(
      ciphertext: encrypted.ciphertext,
      key: encrypted.key,
      iv: encrypted.iv,
      expectedSHA256: encrypted.sha256
    )

    #expect(decrypted == plaintext)
  }

  @Test("decryptAsync preserves integrityCheckFailed error")
  func decryptAsyncRejectsTamperedDigest() async throws {
    let plaintext = Data("hello encrypted world".utf8)
    let encrypted = try BlobCrypto.encrypt(plaintext: plaintext)

    await #expect(throws: BlobCryptoError.integrityCheckFailed) {
      _ = try await BlobCrypto.decryptAsync(
        ciphertext: encrypted.ciphertext,
        key: encrypted.key,
        iv: encrypted.iv,
        expectedSHA256: String(repeating: "0", count: 64)
      )
    }
  }

  @Test("decryptAsync preserves decryptionFailed error for truncated ciphertext")
  func decryptAsyncRejectsTruncatedCiphertext() async throws {
    let truncated = Data(repeating: 0x04, count: 10)
    let digest = SHA256.hash(data: truncated).map { String(format: "%02x", $0) }.joined()
    let key = Data(repeating: 0x11, count: 32)
    let nonce = Data(repeating: 0x22, count: 12)

    await #expect(throws: BlobCryptoError.decryptionFailed) {
      _ = try await BlobCrypto.decryptAsync(
        ciphertext: truncated,
        key: key,
        iv: nonce,
        expectedSHA256: digest
      )
    }
  }

  @Test("decryptAsync rejects wrong decryption key")
  func decryptAsyncRejectsWrongKey() async throws {
    let plaintext = Data("secret payload".utf8)
    let encrypted = try BlobCrypto.encrypt(plaintext: plaintext)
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

  @Test("decryptAsync respects task cancellation")
  func decryptAsyncRespectsCancellation() async throws {
    let plaintext = Data("cancel-me".utf8)
    let encrypted = try BlobCrypto.encrypt(plaintext: plaintext)

    let cancelledTask = Task<Data, Error> {
      try await Task.sleep(for: .milliseconds(20))
      return try await BlobCrypto.decryptAsync(
        ciphertext: encrypted.ciphertext,
        key: encrypted.key,
        iv: encrypted.iv,
        expectedSHA256: encrypted.sha256
      )
    }
    cancelledTask.cancel()

    await #expect(throws: CancellationError.self) {
      _ = try await cancelledTask.value
    }
  }
}
