# CatbirdMLSCore

CatbirdMLSCore connects Apple apps and their Notification Service Extensions (NSEs) to the Rust client for Messaging Layer Security (MLS). Rust manages group state, the SQLCipher database, sync and Labyrinth history backup. The Swift package supplies Keychain access, shared App Group paths, Petrel network transport and push processing.

The package supports iOS 18 and macOS 15 or later. Build with Xcode 27 and Swift 6.4 for the pinned Petrel dependencies. The package manifest selects the Apple binary, and its release receipt records the archive checksum, generated Swift interface and exact Rust revisions. [Package manifest](Package.swift) · [Release receipt](Scripts/ffi-release-inputs.json) · [Release notes](RELEASE_NOTES.md)

## Documentation

API reference (DocC): <https://joshlacal.github.io/CatbirdMLSCore/>. Build it locally with `Scripts/build-docs-site.sh`.

## Layout

```text
Sources/CatbirdMLS/CatbirdMLS.swift        UniFFI interface written by Scripts/rebuild-ffi.sh (never hand-edit)
Sources/CatbirdMLSFFI.xcframework          local native build (gitignored) + labyrinth-space-protocol.json marker
Sources/CatbirdMLSCore/
  Client/MLSClientCoordinator.swift        MLSAppGroupStorage, MLSPushExtensionProcessor, MLSClientCoordinator
  KeyStore/KeychainPlatformKeyStore.swift  PlatformKeyStore + PushKeystore
  Transport/PetrelPlatformTransport.swift  PlatformTransport + PushFetchTransport
  Service/                                 MLSOutboundHTTPValidator, MLSPublicPDSReader, BlobCrypto
  Models/, Extensions/                     payload/presentation types, hex helpers
DevelopmentIntegration/                    sibling-integration wrapper and Space artifact manifests
Scripts/                                   rebuild-ffi.sh, apple-artifact-manifest.py, release tooling
Tests/CatbirdMLSCoreTests/                 XCTest suites; NativeArchiveMockNetwork mocks DS, PDS and Space hosts
```

## Shared app and NSE database

The app and the NSE open the same per-account SQLCipher file, `<App Group container>/catbird-mls/<accountDidHash>.db` in `group.blue.catbird.shared`. Rust reconciles `PRAGMA data_version` inside every write transaction, so each process reloads state the other committed. The NSE posts `blue.catbird.mls.nseDidCommit` after it commits, and `MLSClientCoordinator` reacts to it. The NSE never refreshes OAuth; without a cached token it shows a generic body. Details and invariants: [CLAUDE.md](CLAUDE.md#shared-app-and-nse-database).

## Spaces scopes

Spaces-backed chat needs the OAuth scopes in `MLSAppGroupStorage.requiredSpacesScopes`, including the two explicit Labyrinth Space scopes (`action=` and `collection=` spelled out). A session granted only the retired `space:blue.catbird.labyrinth.mailbox?manage=create&manage=delete` and `space:blue.catbird.labyrinth.conversation?authority=*` forms is reported as `.missingOAuthScopes` and must re-authorize. Exact strings: [CLAUDE.md](CLAUDE.md#spaces-eligibility-and-oauth-scopes).

## Building

From the package root, build with the published framework and pinned remote Swift dependencies.

```sh
unset CATBIRD_MLS_FFI_PATH
CATBIRD_MLS_LOCAL_INTEGRATION=0 swift build
```

For development against local source, place the Petrel and PetrelCatbird repositories beside this package. SwiftPM uses both siblings when available. A local framework must match its recorded source selection, generated Swift interface and library hashes.

If you changed the Rust code, rebuild the framework, generate its full artifact manifest, and verify the manifest before running the sibling tests. The integration guide gives the commands and explains how to select a simulator-only framework. [Build and verify local artifacts](DevelopmentIntegration/README.md)

With the matching inputs in place, run the package tests through the wrapper. It checks the dependency graph and records the revisions used for the run.

```sh
DevelopmentIntegration/run-local.sh swift test --scratch-path .build-local-integration
```

## License

[MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE).
