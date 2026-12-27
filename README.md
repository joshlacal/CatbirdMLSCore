# CatbirdMLSCore

CatbirdMLSCore connects Apple apps and their Notification Service Extensions (NSEs) to the Rust client for Messaging Layer Security (`catbird-mls`, hybrid OpenMLS suite `0x0010` `MLKEM768X25519`). Rust manages group state, the SQLCipher database, sync, Circles crypto, and 5-plane decoupled Partridge (`labyrinth` crate, `blue.catbird.partridge.*`, `CB-44`–`CB-48`) history backup. The Swift package supplies Keychain access, shared App Group paths, Petrel network transport, `CatbirdNetGuard` SSRF/DNS/redirect validation, stateless QR Partridge handoff (`MLSQrRendezvousClient`), and NSE push decryption.

The package supports iOS 18 and macOS 15 or later. Build with Xcode 27 and Swift 6.4 for the Petrel dependencies. The package manifest itself uses Swift tools 6.0.

## Which versions does this checkout use?

Read these files at the revision your app resolves. The newest available release may differ from the one selected by that revision.

- [Package.swift](Package.swift) selects the remote Petrel and PetrelCatbird revisions and the native `CatbirdMLSFFI` download URL and checksum.
- [Package.resolved](Package.resolved) records the remote Swift package graph. A local development build can use sibling checkouts instead.
- [The native release receipt](Scripts/ffi-release-inputs.json) records the release tag, archive checksum, generated Swift checksum and source commits used to build the binary. The Swift and Rust parts of a dependency can come from different commits.

Keep the generated Swift interface and its framework together. See the [release notes](RELEASE_NOTES.md) for changes by version.

## Documentation

API reference (DocC): <https://joshlacal.github.io/CatbirdMLSCore/>. Build it locally with `Scripts/build-docs-site.sh`.

## Layout

```text
Sources/CatbirdMLS/CatbirdMLS.swift        UniFFI interface written by Scripts/rebuild-ffi.sh (never hand-edit)
Sources/CatbirdMLSFFI.xcframework          local native build (gitignored) + labyrinth-space-protocol.json marker
Sources/CatbirdNetGuard/                   SSRF, DNS-resolution, redirect-blocking, and bounded URLSession guard
Sources/CatbirdMLSCore/
  Client/MLSClientCoordinator.swift        MLSAppGroupStorage, MLSPushExtensionProcessor, MLSClientCoordinator
  KeyStore/KeychainPlatformKeyStore.swift  PlatformKeyStore + PushKeystore
  Transport/PetrelPlatformTransport.swift  PlatformTransport + PushFetchTransport (with 401 ReplayDetected GET retry)
  Service/                                 MLSOutboundHTTPValidator, MLSPublicPDSReader, MLSQrRendezvousClient, BlobCrypto, CircleCrypto
  Models/, Extensions/                     MLSMessagePayload, MLSReplyReference, LabyrinthErasureCapability, presentation types
DevelopmentIntegration/                    sibling-integration wrapper and Space artifact manifests
Scripts/                                   rebuild-ffi.sh, apple-artifact-manifest.py, release tooling
Tests/CatbirdMLSCoreTests/                 XCTest suites; NativeArchiveMockNetwork mocks DS, PDS, witness, recovery, and Space hosts
```

## Shared app and NSE database

The app and the NSE open the same per-account SQLCipher file, `<App Group container>/catbird-mls/<accountDidHash>.db` in `group.blue.catbird.shared`. Rust reconciles `PRAGMA data_version` inside every `BEGIN IMMEDIATE` write transaction (`I7`), so each process reloads state the other committed; `prepareForBackground()` suspends admissions, checkpoints the WAL, and closes the handle before suspension (`I9`, avoiding `0xdead10cc`). The NSE posts `blue.catbird.mls.nseDidCommit` after a verified commit (`I11`), and `MLSClientCoordinator` reacts via `handleDarwinPushWakeup()`. The NSE never refreshes OAuth (`I10`); without a cached token it shows a generic body (or labels unsequenced inline `<= 2,200` B wakes with `receiptVerified == false`, `I12`). Details and invariants: [CLAUDE.md](CLAUDE.md#shared-app-and-nse-database).

## Transport & `ReplayDetected` handling

`PetrelPlatformTransport` routes `blue.catbird.chat.*` straight to the account's home `mls-ds` with a `getServiceAuth` token (never through Nest), forwards `Atproto-Space-Mac`, `Atproto-Space-Credential`, and `catbird-space-read-cap+jwt` headers verbatim to PDSes / `#atproto_spaces`, and routes witness/recovery calls to `#labyrinth_witness` and `#labyrinth_recovery`. When an idempotent `GET` fails with HTTP 401 `ReplayDetected`, `PetrelPlatformTransport` retries once with a freshly minted `getServiceAuth` token (`#88`). All outbound HTTP and WebSocket connections pass `CatbirdNetGuard` and `MLSOutboundHTTPValidator`.

## Spaces scopes (`blue.catbird.partridge.*`)

Use `MLSAppGroupStorage.requiredSpacesScopes` in [MLSClientCoordinator.swift](Sources/CatbirdMLSCore/Client/MLSClientCoordinator.swift) for the complete OAuth grants. The list includes repository permissions for device registration and revocation, plus explicit actions and collections for mailbox and conversation Spaces. On a host with Spaces support, a session holding only retired `blue.catbird.labyrinth.*` or default-action grants needs reauthorization. See [eligibility and scope checks](CLAUDE.md#spaces-eligibility-and-oauth-scopes).

## Building

To build from the package root with the remote dependencies and framework selected by [Package.swift](Package.swift), clear any explicit local framework path first. An explicit path takes precedence even when automatic local integration is disabled.

```sh
unset CATBIRD_MLS_FFI_PATH
CATBIRD_MLS_LOCAL_INTEGRATION=0 swift build
```

For local development, unset `CATBIRD_MLS_LOCAL_INTEGRATION` and place `Petrel` and `PetrelCatbird` beside this package. SwiftPM uses both siblings when their manifests are available in real directories. A local framework must match its recorded source selection, generated Swift interface and library hashes.

In the shared development workspace, export `CTL_AGENT` with your registered agent name before using `ctl`. If you changed Rust code in `../catbird-mls`, `../catbird-atproto`, or `../labyrinth`, rebuild the XCFramework through the shared Xcode `ctl` slot (with `CMAKE_POLICY_VERSION_MINIMUM=3.5` for CMake 4.x), then regenerate and verify `DevelopmentIntegration/spaces-apple-artifact-manifest.json`:

```sh
CMAKE_POLICY_VERSION_MINIMUM=3.5 ~/.cargo/bin/ctl run --slot xcode -- ./Scripts/rebuild-ffi.sh
```

See [Build and verify local artifacts](DevelopmentIntegration/README.md) for manifest generation and simulator-only builds. With matching inputs in place, run the package tests through the sibling-verification wrapper:

```sh
~/.cargo/bin/ctl run --slot xcode -- DevelopmentIntegration/run-local.sh swift test --scratch-path .build-local-integration
```

Pull-request CI runs `Scripts/ci-swift-test.sh` against the published release XCFramework (skipping `CatbirdMLSGolden50Tests`, Circle story round trips, and the 19 synthetic `did:plc` fixture tests). Daily automated CI coverage of all 19 fixture tests and Circle story round trips is owned by `.github/workflows/nightly-local-ffi.yml`; `DevelopmentIntegration/run-native-archive-tests.sh` is the local Apple Silicon developer workflow for running the archive fixture suite against a non-distributable debug fixture archive (see [Native archive fixture suite on macOS](DevelopmentIntegration/README.md#native-archive-fixture-suite-on-macos)).

## Local lint & hooks

Install `lefthook`, `swiftlint`, and `swiftformat` once to run the CI SwiftLint and SwiftFormat gates locally before pushing:

```sh
brew install lefthook swiftlint swiftformat
lefthook install
```

Jujutsu (`jj`) does not invoke native git hooks automatically. Run the hooks manually before pushing:

```sh
lefthook run pre-commit
lefthook run pre-push
```

## License

[MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE).
