// swift-tools-version: 6.0
// Standalone macOS unit-test host. It has no distributable product.
import CompilerPluginSupport
import PackageDescription

let package = Package(
  name: "CatbirdMLSArchiveFixtureTests",
  platforms: [.macOS(.v15)],
  dependencies: [
    .package(path: "../Petrel"),
    .package(path: "../PetrelCatbird"),
    .package(url: "https://github.com/swiftlang/swift-syntax", "600.0.0"..<"700.0.0"),
  ],
  targets: [
    .binaryTarget(name: "CatbirdMLSFFI", path: "CatbirdMLSFFI.xcframework"),
    .target(name: "CatbirdMLS", dependencies: ["CatbirdMLSFFI"], swiftSettings: [.swiftLanguageMode(.v5)]),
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
      name: "CatbirdMLSCore",
      dependencies: [
        "CatbirdMLS",
        "CatbirdMLSCoreMacrosPlugin",
        "Petrel",
        .product(name: "PetrelCatbird", package: "PetrelCatbird"),
      ],
      swiftSettings: [.define("CATBIRD_MLS_CLEAN_SLATE"), .swiftLanguageMode(.v5)],
      linkerSettings: [.linkedFramework("Security"), .linkedFramework("SystemConfiguration")]
    ),
    .target(
      name: "CatbirdMLSTestSupport",
      dependencies: [
        "CatbirdMLS",
        "Petrel",
        .product(name: "PetrelCatbird", package: "PetrelCatbird"),
      ]
    ),
    .testTarget(
      name: "CatbirdMLSCoreMacrosTests",
      dependencies: [
        "CatbirdMLSCoreMacrosPlugin",
        .product(name: "SwiftSyntaxMacrosTestSupport", package: "swift-syntax"),
      ]
    ),
    .testTarget(
      name: "CatbirdMLSCoreTests", dependencies: ["CatbirdMLSCore", "CatbirdMLS", "CatbirdMLSTestSupport"],
      resources: [.copy("SignedWakeFixture")], swiftSettings: [.define("CATBIRD_MLS_CLEAN_SLATE")]
    ),
    .testTarget(
      name: "CatbirdMLSGolden50Tests", dependencies: ["CatbirdMLSCore", "CatbirdMLS"],
      swiftSettings: [.define("CATBIRD_MLS_CLEAN_SLATE")]
    ),
  ]
)
