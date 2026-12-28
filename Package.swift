// swift-tools-version: 6.0
// Clean-slate CatbirdMLSCore manifest: thin Swift wrapper over Rust-owned SQLCipher + OpenMLS SDK.
// Zero GRDB dependency (I1 / G1).

import CompilerPluginSupport
#if canImport(CryptoKit)
import CryptoKit
#endif
import Foundation
import PackageDescription

let environment = ProcessInfo.processInfo.environment
let packageRoot = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
let siblingRoot = packageRoot.deletingLastPathComponent()

func siblingPathIfAvailable(_ name: String) -> String? {
  let candidate = siblingRoot.appendingPathComponent(name, isDirectory: true).standardizedFileURL
  let manifest = candidate.appendingPathComponent("Package.swift")
  var isDirectory: ObjCBool = false
  guard FileManager.default.fileExists(atPath: candidate.path, isDirectory: &isDirectory),
        isDirectory.boolValue,
        FileManager.default.fileExists(atPath: manifest.path),
        candidate.resolvingSymlinksInPath() == candidate
  else {
    return nil
  }
  return candidate.path
}

let localIntegration = environment["CATBIRD_MLS_LOCAL_INTEGRATION"]
if let localIntegration, !["0", "1"].contains(localIntegration) {
  fatalError("CATBIRD_MLS_LOCAL_INTEGRATION must be exactly 0 or 1")
}
let forceRemote = localIntegration == "0"
let sdkDependencies: [Package.Dependency]
if !forceRemote,
   let localPetrel = siblingPathIfAvailable("Petrel"),
   let localPetrelCatbird = siblingPathIfAvailable("PetrelCatbird")
{
  sdkDependencies = [
    .package(path: localPetrel),
    .package(path: localPetrelCatbird),
  ]
} else {
  sdkDependencies = [
    .package(
      url: "https://github.com/joshlacal/Petrel.git",
      revision: "07afd7a7c0a6d1912cc168ccbb94bbdd90139684"
    ),
    .package(
      url: "https://github.com/joshlacal/PetrelCatbird.git",
      revision: "337334b5c25e0ee5c0a2e9eeb6d5adace3a9cede"
    ),
  ]
}

let localFFI = "Sources/CatbirdMLSFFI.xcframework"
let localFFIPath = packageRoot.appendingPathComponent(localFFI).standardizedFileURL
let simulatorFFI = "Sources/CatbirdMLSFFISimulator.xcframework"
let simulatorFFIPath = packageRoot.appendingPathComponent(simulatorFFI).standardizedFileURL
let deviceFFI = "Sources/CatbirdMLSFFIDevice.xcframework"
let deviceFFIPath = packageRoot.appendingPathComponent(deviceFFI).standardizedFileURL

func readObject(_ file: URL) -> [String: Any]? {
  guard let data = try? Data(contentsOf: file) else { return nil }
  return (try? JSONSerialization.jsonObject(with: data)) as? [String: Any]
}

#if !canImport(CryptoKit)
func pureSwiftSHA256Hex(_ data: Data) -> String {
  let k: [UInt32] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
  ]

  var h0: UInt32 = 0x6a09e667
  var h1: UInt32 = 0xbb67ae85
  var h2: UInt32 = 0x3c6ef372
  var h3: UInt32 = 0xa54ff53a
  var h4: UInt32 = 0x510e527f
  var h5: UInt32 = 0x9b05688c
  var h6: UInt32 = 0x1f83d9ab
  var h7: UInt32 = 0x5be0cd19
  var w = [UInt32](repeating: 0, count: 64)

  func rotr(_ x: UInt32, _ n: UInt32) -> UInt32 {
    (x >> n) | (x << (32 - n))
  }

  func compress(_ block: UnsafeRawBufferPointer, offset: Int) {
    for i in 0..<16 {
      let base = offset + i * 4
      w[i] = (UInt32(block[base]) << 24)
        | (UInt32(block[base + 1]) << 16)
        | (UInt32(block[base + 2]) << 8)
        | UInt32(block[base + 3])
    }
    for i in 16..<64 {
      let s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >> 3)
      let s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >> 10)
      w[i] = w[i - 16] &+ s0 &+ w[i - 7] &+ s1
    }

    var a = h0
    var b = h1
    var c = h2
    var d = h3
    var e = h4
    var f = h5
    var g = h6
    var h = h7

    for i in 0..<64 {
      let s1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)
      let ch = (e & f) ^ (~e & g)
      let temp1 = h &+ s1 &+ ch &+ k[i] &+ w[i]
      let s0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)
      let maj = (a & b) ^ (a & c) ^ (b & c)
      let temp2 = s0 &+ maj

      h = g
      g = f
      f = e
      e = d &+ temp1
      d = c
      c = b
      b = a
      a = temp1 &+ temp2
    }

    h0 = h0 &+ a
    h1 = h1 &+ b
    h2 = h2 &+ c
    h3 = h3 &+ d
    h4 = h4 &+ e
    h5 = h5 &+ f
    h6 = h6 &+ g
    h7 = h7 &+ h
  }

  let count = data.count
  let fullBytes = (count / 64) * 64
  let remainder = count - fullBytes
  let tailLength = remainder < 56 ? 64 : 128
  var tail = [UInt8](repeating: 0, count: tailLength)

  data.withUnsafeBytes { raw in
    var offset = 0
    while offset < fullBytes {
      compress(raw, offset: offset)
      offset += 64
    }
    for i in 0..<remainder {
      tail[i] = raw[fullBytes + i]
    }
  }

  tail[remainder] = 0x80
  let bitLength = UInt64(count) &* 8
  for i in 0..<8 {
    tail[tailLength - 8 + i] = UInt8((bitLength >> UInt64(56 - i * 8)) & 0xff)
  }

  tail.withUnsafeBytes { tailRaw in
    var offset = 0
    while offset < tailLength {
      compress(tailRaw, offset: offset)
      offset += 64
    }
  }

  let hexDigits = Array("0123456789abcdef")
  var output = ""
  output.reserveCapacity(64)
  for word in [h0, h1, h2, h3, h4, h5, h6, h7] {
    for shift in stride(from: 28, through: 0, by: -4) {
      output.append(hexDigits[Int((word >> shift) & 0x0f)])
    }
  }
  return output
}
#endif

func digest(_ file: URL) -> String? {
  guard let data = try? Data(contentsOf: file, options: .mappedIfSafe) else { return nil }
  #if canImport(CryptoKit)
  return SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined()
  #else
  return pureSwiftSHA256Hex(data)
  #endif
}

let bindingHash = digest(packageRoot.appendingPathComponent("Sources/CatbirdMLS/CatbirdMLS.swift"))

func qualifiedLocalArtifact(_ url: URL, scope: String) -> Bool {
  let receiptPath: String
  switch scope {
  case "apple-all-targets": receiptPath = "DevelopmentIntegration/spaces-apple-artifact-manifest.json"
  case "ios-arm64-simulator-only": receiptPath = ".build/qualified-simulator-ffi.json"
  case "ios-arm64-device-only": receiptPath = ".build/qualified-device-ffi.json"
  default: return false
  }
  let receiptURL = packageRoot.appendingPathComponent(receiptPath)
  let selectedInputs = packageRoot.appendingPathComponent("DevelopmentIntegration/spaces-selected-inputs.json")
  guard let receipt = readObject(receiptURL),
        let selection = receipt["selected_inputs"] as? [String: Any],
        let selectionHash = digest(selectedInputs), selection["sha256"] as? String == selectionHash,
        let source = receipt["source"] as? [String: Any], let bundle = source["bundle_sha256"] as? String,
        let marker = readObject(url.appendingPathComponent("labyrinth-space-protocol.json")),
        marker["sourceFingerprint"] as? String == bundle, marker["artifactScope"] as? String == scope,
        marker["protocolVersion"] as? Int == 20261023, (marker["features"] as? [String])?.contains("labyrinth") == true,
        let bindingHash, marker["generatedSwiftSHA256"] as? String == bindingHash,
        let libraryHashes = marker["librarySHA256"] as? [String: String], !libraryHashes.isEmpty
  else { return false }
  guard let framework = receipt["framework"] as? [String: Any],
        let files = framework["files"] as? [String: [String: Any]],
        Set(libraryHashes.keys) == Set(files.keys.filter { $0.hasSuffix("/libCatbirdMLSFFI.a") })
  else { return false }
  if scope == "ios-arm64-device-only" {
    guard receipt["scope"] as? String == "apple-native-uniffi-device-only",
          receipt["qualification"] as? String == "unreviewed-candidate",
          let build = receipt["build"] as? [String: Any],
          build["apple_artifact_scope"] as? String == scope,
          build["apple_targets"] as? [String] == ["aarch64-apple-ios"],
          Set(libraryHashes.keys) == ["ios-arm64/libCatbirdMLSFFI.a"],
          files["Info.plist"] != nil, files["labyrinth-space-protocol.json"] != nil
    else { return false }
  }
  return files.allSatisfy { path, record in
    guard let expected = record["sha256"] as? String else { return false }
    return digest(url.appendingPathComponent(path)) == expected
  }
}

let selectedLocalRelativeFFI: String? = {
  let candidates = [(localFFI, localFFIPath, "apple-all-targets"), (simulatorFFI, simulatorFFIPath, "ios-arm64-simulator-only")]
  if let explicit = environment["CATBIRD_MLS_FFI_PATH"] {
    let selected = URL(fileURLWithPath: explicit).standardizedFileURL
    // A one-device candidate must never participate in automatic or release selection.
    let explicitCandidates = candidates + [(deviceFFI, deviceFFIPath, "ios-arm64-device-only")]
    guard let (name, url, scope) = explicitCandidates.first(where: { $0.1 == selected }), qualifiedLocalArtifact(url, scope: scope) else {
      fatalError("CATBIRD_MLS_FFI_PATH does not match the recorded native source, Swift bindings and library checksums. Rebuild the XCFramework and regenerate its Apple artifact manifest.")
    }
    return name
  }
  guard !forceRemote else { return nil }
  for (name, url, scope) in candidates where FileManager.default.fileExists(atPath: url.path) {
    guard qualifiedLocalArtifact(url, scope: scope) else {
      fatalError("Local XCFramework does not match the recorded native source, Swift bindings and library checksums. Rebuild and regenerate the Apple artifact manifest.")
    }
    return name
  }
  return nil
}()

func publishedArtifact() -> Target {
  let target: Target = .binaryTarget(
    name: "CatbirdMLSFFI",
    url: "https://github.com/joshlacal/CatbirdMLSCore/releases/download/v1.5.61/CatbirdMLSFFI.xcframework.zip",
    checksum: "8fd7c94089e0cb5415b1df8c654efee2264507debbd4b3b18cefff324e185208"
  )
  // SwiftPM evaluates repository revisions through a virtual /Package.swift before
  // creating a checkout. Only the manifest is materialized for that subprocess.
  // The checkout evaluation below verifies the same pinned target against its receipts.
  if #filePath == "/Package.swift", !FileManager.default.fileExists(atPath: #filePath) {
    return target
  }
  let qualified = readObject(packageRoot.appendingPathComponent("DevelopmentIntegration/spaces-apple-artifact-manifest.json"))
  let selectedInputs = packageRoot.appendingPathComponent("DevelopmentIntegration/spaces-selected-inputs.json")
  guard let published = readObject(packageRoot.appendingPathComponent("Scripts/ffi-release-inputs.json")),
        let bindingHash, published["generated_swift_sha256"] as? String == bindingHash,
        let tag = published["release_tag"] as? String, let checksum = published["archive_sha256"] as? String,
        target.url == "https://github.com/joshlacal/CatbirdMLSCore/releases/download/\(tag)/CatbirdMLSFFI.xcframework.zip",
        target.checksum == checksum,
        let selection = qualified?["selected_inputs"] as? [String: Any],
        let selectionHash = digest(selectedInputs), selection["sha256"] as? String == selectionHash,
        let source = qualified?["source"] as? [String: Any],
        let repositories = source["repositories"] as? [String: [String: Any]],
        let publishedSources = published["sources"] as? [String: String],
        let pathDependencies = source["local_path_dependencies"] as? [String: Any],
        pathDependencies["catbird-atproto"] != nil, pathDependencies["labyrinth"] != nil,
        (["catbird-mls"] + Array(pathDependencies.keys)).allSatisfy({ name in
          guard let commit = repositories[name]?["commit"] as? String, commit.count == 40 else { return false }
          return publishedSources[name] == commit
        }) else {
    fatalError("No published CatbirdMLSFFI release matches the selected native sources, Swift bindings and archive. Supply the locally verified XCFramework or publish a matching binary release.")
  }
  return target
}

let ffiTarget: Target = selectedLocalRelativeFFI.map {
  .binaryTarget(name: "CatbirdMLSFFI", path: $0)
} ?? publishedArtifact()

let package = Package(
  name: "CatbirdMLSCore",
  platforms: [
    .iOS(.v18),
    .macOS(.v15),
  ],
  products: [
    .library(
      name: "CatbirdMLSCore",
      targets: ["CatbirdMLSCore"]
    ),
    .library(
      name: "CatbirdNetGuard",
      targets: ["CatbirdNetGuard"]
    ),
    .library(
      name: "CatbirdMLSTestSupport",
      targets: ["CatbirdMLSTestSupport"]
    ),
  ],
  dependencies: sdkDependencies + [
    .package(url: "https://github.com/swiftlang/swift-syntax", "600.0.0"..<"700.0.0"),
  ],
  targets: [
    .macro(
      name: "CatbirdMLSCoreMacrosPlugin",
      dependencies: [
        .product(name: "SwiftSyntax", package: "swift-syntax"),
        .product(name: "SwiftSyntaxBuilder", package: "swift-syntax"),
        .product(name: "SwiftSyntaxMacros", package: "swift-syntax"),
        .product(name: "SwiftCompilerPlugin", package: "swift-syntax"),
        .product(name: "SwiftDiagnostics", package: "swift-syntax"),
      ]
    ),
    .target(
      name: "CatbirdNetGuard",
      dependencies: [
        .product(name: "PetrelNetGuard", package: "Petrel"),
      ]
    ),
    .target(
      name: "CatbirdMLSCore",
      dependencies: [
        "CatbirdMLS",
        "CatbirdMLSCoreMacrosPlugin",
        "CatbirdNetGuard",
        "Petrel",
        .product(name: "PetrelCatbird", package: "PetrelCatbird"),
      ],
      swiftSettings: [
        .define("CATBIRD_MLS_CLEAN_SLATE"),
        // Keep Swift 5 mode for UniFFI bindings compatibility
        .swiftLanguageMode(.v5),
      ],
      linkerSettings: [
        .linkedFramework("Security"),
        .linkedFramework("SystemConfiguration"),
      ]
    ),
    .target(
      name: "CatbirdMLS",
      dependencies: ["CatbirdMLSFFI"],
      path: "Sources/CatbirdMLS",
      swiftSettings: [
        .swiftLanguageMode(.v5),
      ]
    ),
    .target(
      name: "CatbirdMLSTestSupport",
      dependencies: [
        "CatbirdMLS",
        "Petrel",
        .product(name: "PetrelCatbird", package: "PetrelCatbird"),
      ]
    ),
    ffiTarget,
    .testTarget(
      name: "CatbirdNetGuardTests",
      dependencies: ["CatbirdNetGuard"]
    ),
    .testTarget(
      name: "CatbirdMLSCoreMacrosTests",
      dependencies: [
        "CatbirdMLSCoreMacrosPlugin",
        .product(name: "SwiftSyntaxMacrosTestSupport", package: "swift-syntax"),
      ]
    ),
    .testTarget(
      name: "CatbirdMLSCoreTests",
      dependencies: ["CatbirdMLSCore", "CatbirdMLS", "CatbirdMLSTestSupport"],
      resources: [.copy("SignedWakeFixture")],
      swiftSettings: [
        .define("CATBIRD_MLS_CLEAN_SLATE"),
      ]
    ),
    .testTarget(
      name: "CatbirdMLSGolden50Tests",
      dependencies: ["CatbirdMLSCore", "CatbirdMLS"],
      swiftSettings: [
        .define("CATBIRD_MLS_CLEAN_SLATE"),
      ]
    ),
  ]
)
