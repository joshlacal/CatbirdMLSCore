// swift-tools-version: 6.0
// Standalone macOS unit-test host. It has no distributable product.
import PackageDescription

let package = Package(
  name: "CatbirdMLSArchiveFixtureTests",
  platforms: [.macOS(.v15)],
  dependencies: [
    .package(path: "../Petrel"),
    .package(path: "../PetrelCatbird"),
  ],
  targets: [
    .binaryTarget(name: "CatbirdMLSFFI", path: "CatbirdMLSFFI.xcframework"),
    .target(name: "CatbirdMLS", dependencies: ["CatbirdMLSFFI"], swiftSettings: [.swiftLanguageMode(.v5)]),
    .target(
      name: "CatbirdMLSCore",
      dependencies: ["CatbirdMLS", "Petrel", .product(name: "PetrelCatbird", package: "PetrelCatbird")],
      swiftSettings: [.define("CATBIRD_MLS_CLEAN_SLATE"), .swiftLanguageMode(.v5)],
      linkerSettings: [.linkedFramework("Security"), .linkedFramework("SystemConfiguration")]
    ),
    .testTarget(
      name: "CatbirdMLSCoreTests", dependencies: ["CatbirdMLSCore", "CatbirdMLS"],
      resources: [.copy("SignedWakeFixture")], swiftSettings: [.define("CATBIRD_MLS_CLEAN_SLATE")]
    ),
    .testTarget(
      name: "CatbirdMLSGolden50Tests", dependencies: ["CatbirdMLSCore", "CatbirdMLS"],
      swiftSettings: [.define("CATBIRD_MLS_CLEAN_SLATE")]
    ),
  ]
)
