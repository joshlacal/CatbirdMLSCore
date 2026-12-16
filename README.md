# CatbirdMLSCore

CatbirdMLSCore connects Apple apps and their Notification Service Extensions (NSEs) to the Rust client for Messaging Layer Security (`catbird-mls`, OpenMLS `0.10.0-rc.1` hybrid post-quantum suite `0x0010` `MLKEM768X25519`). Rust manages group state, the SQLCipher database, sync, Circles crypto, and 5-plane decoupled Partridge (`labyrinth` crate, `blue.catbird.partridge.*`, `CB-44`–`CB-48`) history backup. The Swift package supplies Keychain access, shared App Group paths, Petrel network transport, `CatbirdNetGuard` SSRF/DNS/redirect validation, stateless QR Partridge handoff (`MLSQrRendezvousClient`), and NSE push decryption.

The package supports iOS 18 and macOS 15 or later (`swift-tools-version: 6.0`; build with Xcode 27 and Swift 6.4 for the pinned `Petrel` dependencies). On `main`, `Package.swift` pins:
- **`CatbirdMLSFFI` `v1.5.48`** (`checksum: 36492e8a88a1a55c7aa52722a43a87bba7a44986fc80da1f2620c52eb7f721ba`, built from `catbird-mls` `5818029b9b56` and `labyrinth` `0fd437c1df0b` for Workstream D `#96`: `0xFF02` leaf floor, v6 MLS-bound AAD, explicit Hard Shred),
- **`Petrel`** `3.3.0` (`5e67a9da6379853b96a81febe3348ad337c07e5b`),
- **`PetrelCatbird`** (`619743d72809d85a1a95cb99f984430582d9da20`).

[Package manifest](Package.swift) · [Release receipt](Scripts/ffi-release-inputs.json) · [Release notes](RELEASE_NOTES.md)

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

Spaces-backed chat and history backup require the OAuth scopes in `MLSAppGroupStorage.requiredSpacesScopes` under the active **`blue.catbird.partridge.*`** namespace (`#94`), with explicit `action=` and `collection=` parameters spelled out. Any session holding only retired `blue.catbird.labyrinth.*` grants or default-action `space:...?manage=create&manage=delete` / `space:...?authority=*` grants is reported as `.missingOAuthScopes` and must re-authorize (`/auth/upgrade`). Exact strings: [CLAUDE.md](CLAUDE.md#spaces-eligibility-and-oauth-scopes).

## Building

From the package root, build with the published `v1.5.48` framework and pinned remote Swift dependencies:

```sh
unset CATBIRD_MLS_FFI_PATH
CATBIRD_MLS_LOCAL_INTEGRATION=0 swift build
```

For development against local source, place the `Petrel` and `PetrelCatbird` repositories beside this package. SwiftPM uses both siblings when available. A local framework must match its recorded source selection, generated Swift interface and library hashes.

If you changed Rust code in `../catbird-mls`, `../catbird-atproto`, or `../labyrinth`, rebuild the XCFramework through the shared Xcode `ctl` slot (with `CMAKE_POLICY_VERSION_MINIMUM=3.5` for CMake 4.x), then regenerate and verify `DevelopmentIntegration/spaces-apple-artifact-manifest.json`:

```sh
CTL_AGENT=<agent> CMAKE_POLICY_VERSION_MINIMUM=3.5 ~/.cargo/bin/ctl run --slot xcode -- ./Scripts/rebuild-ffi.sh
```

See [Build and verify local artifacts](DevelopmentIntegration/README.md) for manifest generation and simulator-only builds. With matching inputs in place, run the package tests through the sibling-verification wrapper:

```sh
CTL_AGENT=<agent> ~/.cargo/bin/ctl run --slot xcode -- DevelopmentIntegration/run-local.sh swift test --scratch-path .build-local-integration
```

## License

[MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE).
