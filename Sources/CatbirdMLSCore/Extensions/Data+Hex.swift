import CryptoKit
import Foundation

@usableFromInline
internal let mlsLowerHexDigits: StaticString = "0123456789abcdef"

@inline(__always)
internal func mlsHexNibble(_ byte: UInt8) -> UInt8? {
  switch byte {
  case 0x30...0x39:
    return byte &- 0x30
  case 0x41...0x46:
    return byte &- 0x41 &+ 10
  case 0x61...0x66:
    return byte &- 0x61 &+ 10
  default:
    return nil
  }
}

@inline(__always)
internal func mlsFormatLowerHex(_ bytes: UnsafeRawBufferPointer) -> String {
  let count = bytes.count
  guard count > 0 else { return "" }
  return mlsLowerHexDigits.withUTF8Buffer { table in
    String(unsafeUninitializedCapacity: count &* 2) { dst in
      var outIdx = 0
      for i in 0..<count {
        let b = bytes[i]
        dst[outIdx] = table[Int(b >> 4)]
        dst[outIdx &+ 1] = table[Int(b & 0x0F)]
        outIdx &+= 2
      }
      return outIdx
    }
  }
}

public extension Data {
  /// Initialize Data from a hex-encoded string
  /// - Parameter hexEncoded: A hex string (e.g., "0123456789abcdef")
  /// - Returns: Data initialized from the hex string, or nil if invalid
  init?(hexEncoded string: String) {
    let utf8Count = string.utf8.count
    guard utf8Count & 1 == 0 else { return nil }
    if utf8Count == 0 {
      self = Data()
      return
    }
    var copy = string
    let decoded: Data? = copy.withUTF8 { src in
      let byteCount = src.count >> 1
      var out = Data(count: byteCount)
      let ok = out.withUnsafeMutableBytes { dst -> Bool in
        guard let dstBase = dst.bindMemory(to: UInt8.self).baseAddress else { return true }
        var srcIdx = 0
        for dstIdx in 0..<byteCount {
          guard let hi = mlsHexNibble(src[srcIdx]),
                let lo = mlsHexNibble(src[srcIdx &+ 1])
          else {
            return false
          }
          dstBase[dstIdx] = (hi << 4) | lo
          srcIdx &+= 2
        }
        return true
      }
      return ok ? out : nil
    }
    guard let decoded else { return nil }
    self = decoded
  }

  /// Encode this Data as a hex string
  /// - Returns: Hex-encoded string (e.g., "0123456789abcdef")
  func hexEncodedString() -> String {
    withUnsafeBytes { mlsFormatLowerHex($0) }
  }

  /// Initialize Data from a base64url-encoded string
  /// - Parameter base64url: A base64url string (RFC 4648 Section 5)
  /// - Returns: Data initialized from the base64url string, or nil if invalid
  init?(base64urlEncoded string: String) {
    let len = string.utf8.count
    if len == 0 {
      self = Data()
      return
    }
    guard len & 3 != 1 else { return nil }
    let pad = (4 - (len & 3)) & 3
    var copy = string
    let b64Data = copy.withUTF8 { src -> Data in
      var out = Data(count: src.count + pad)
      out.withUnsafeMutableBytes { dst in
        guard let base = dst.bindMemory(to: UInt8.self).baseAddress else { return }
        for i in 0..<src.count {
          let b = src[i]
          if b == 0x2D { // '-'
            base[i] = 0x2B // '+'
          } else if b == 0x5F { // '_'
            base[i] = 0x2F // '/'
          } else {
            base[i] = b
          }
        }
        for p in 0..<pad {
          base[src.count + p] = 0x3D // '='
        }
      }
      return out
    }
    guard let data = Data(base64Encoded: b64Data) else {
      return nil
    }
    self = data
  }

  /// Encode this Data as a base64url string
  /// - Returns: Base64url-encoded string (RFC 4648 Section 5)
  func base64urlEncodedString() -> String {
    let b64 = base64EncodedData()
    guard !b64.isEmpty else { return "" }
    return b64.withUnsafeBytes { raw in
      var effectiveCount = raw.count
      while effectiveCount > 0 && raw[effectiveCount - 1] == 0x3D {
        effectiveCount -= 1
      }
      return String(unsafeUninitializedCapacity: effectiveCount) { dst in
        for i in 0..<effectiveCount {
          let b = raw[i]
          if b == 0x2B { // '+'
            dst[i] = 0x2D // '-'
          } else if b == 0x2F { // '/'
            dst[i] = 0x5F // '_'
          } else {
            dst[i] = b
          }
        }
        return effectiveCount
      }
    }
  }

  /// SHA-256 hash as hex string
  var sha256Hex: String {
    SHA256.hash(data: self).hexEncodedString()
  }
}

// MARK: - SHA256 Digest Extension

public extension SHA256.Digest {
  /// Encode this SHA256 digest as a hex string
  /// - Returns: Hex-encoded string
  func hexEncodedString() -> String {
    withUnsafeBytes { mlsFormatLowerHex($0) }
  }
}
