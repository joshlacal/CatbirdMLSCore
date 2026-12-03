# CatbirdMLSCore

Thin Swift package over the Rust `catbird-mls` SDK, shared by the Catbird app and its Notification Service Extension (NSE). Rust owns MLS state, SQLCipher storage, sync and Labyrinth backup. This package supplies the Apple side: Keychain storage, App Group paths, the Petrel-backed network transport, NSE push processing and Darwin wake-ups. There is no GRDB layer.

> **Release status (`v1.5.29`, 2026-12-03).** `main` ships the release-qualified `v1.5.29` Apple `CatbirdMLSFFI.xcframework` built across the 4-shard macOS CI matrix and verified by `DevelopmentIntegration/spaces-apple-artifact-manifest.json`. It includes OpenMLS `0.10.0-rc.1` hybrid post-quantum suite `0x0010` (`MLS_128_MLKEM768X25519_AES128GCM_SHA256_Ed25519`), Labyrinth Space history backup & guided recovery (`#39`), named-account logout pin alignment (`#41`), and encrypted group invite-link & join-request APIs (`createInviteLink`, `listInviteLinks`, `previewInviteLink`, `redeemInviteLink`, `revokeInviteLink`, `resolveJoinRequest`, `withdrawJoinRequest`, `listJoinRequests`, `listOwnJoinRequests` in `#42`).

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

`Package.swift` uses the sibling `Petrel` and `PetrelCatbird` checkouts when they exist and selects `Sources/CatbirdMLSFFI.xcframework` when its protocol marker is valid. Set `CATBIRD_MLS_LOCAL_INTEGRATION=0` to resolve the pinned remote Swift packages and the published `v1.5.29` XCFramework release verified against `Sources/CatbirdMLS/CatbirdMLS.swift` and `DevelopmentIntegration/spaces-apple-artifact-manifest.json`.

```sh
# Rebuild from sibling catbird-mls, catbird-atproto and Labyrinth sources (all Apple targets)
CMAKE_POLICY_VERSION_MINIMUM=3.5 Scripts/rebuild-ffi.sh

# Check the build receipt against the current sources and framework
python3 Scripts/apple-artifact-manifest.py verify DevelopmentIntegration/spaces-apple-artifact-manifest.json

# Build and test against the exact siblings (verifies the dependency graph and writes provenance)
DevelopmentIntegration/run-local.sh swift test --scratch-path .build-local-integration
```

Receipt generation, the simulator-only framework and provenance rules: [DevelopmentIntegration/README.md](DevelopmentIntegration/README.md). Publishing a new release binary is a release gate that needs Josh's approval.

Never boot or touch the `iPhone 18 Pro Max` simulator (`51D953A5-461C-42C0-A947-C13930EE1BE2`); use `iPhone 17 Pro` or a scratch simulator.

## License

MIT
