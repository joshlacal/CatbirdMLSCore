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
      revision: "e3c7df15838a70c047e57b8998be92f7414e4a7b"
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

func digest(_ file: URL) -> String? {
  #if canImport(CryptoKit)
  guard let data = try? Data(contentsOf: file, options: .mappedIfSafe) else { return nil }
  return SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined()
  #else
  return nil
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
      dependencies: []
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
