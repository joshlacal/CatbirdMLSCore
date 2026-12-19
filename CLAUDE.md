# CLAUDE.md

Guidance for coding agents when working in `CatbirdMLSCore`.

## Overview

`CatbirdMLSCore` is the thin Swift host layer over the Rust `catbird-mls` SDK (UniFFI `CatbirdMlsClient`, hybrid OpenMLS suite `0x0010` `MLKEM768X25519`), shared by the Catbird app and its Notification Service Extension (NSE). Rust owns MLS/OpenMLS state, the SQLCipher database, sync, Circles crypto, the 5-plane decoupled Partridge (`labyrinth` crate, `blue.catbird.partridge.*`, `CB-44`–`CB-48`) archive, and push decryption. This package supplies only what needs Apple APIs: Keychain, App Group paths and file protection, the Petrel-backed HTTP transport, `CatbirdNetGuard` SSRF/DNS/redirect hardening, stateless QR Partridge handoff (`MLSQrRendezvousClient`), NSE entry points and Darwin notifications. There is no GRDB, no Swift MLS state and no Swift-side database schema.

For this checkout’s remote dependencies, read [Package.swift](Package.swift) and [Package.resolved](Package.resolved). The [release receipt](Scripts/ffi-release-inputs.json) identifies the native framework tag, source commits and SHA-256 digests for the archive and generated Swift interface. Petrel's Swift revision may differ from its Rust counterpart; PetrelCatbird's Swift and Rust revisions must match, and the release preflight refuses a split pair. See the [FFI workflow](#ffi-workflow) when changing native sources.

## Commands

Export `CTL_AGENT` with your registered agent name before running these commands.

```bash
# Build/test against exact sibling checkouts (verifies graph + framework manifest, writes provenance)
~/.cargo/bin/ctl run --slot xcode -- \
  DevelopmentIntegration/run-local.sh swift test --scratch-path .build-local-integration

~/.cargo/bin/ctl run --slot xcode -- \
  DevelopmentIntegration/run-local.sh swift test --scratch-path .build-local-integration --filter AppGroupAndKeychainInvariantsTests

# Use the native archive and remote SDK revisions selected in Package.swift
unset CATBIRD_MLS_FFI_PATH
CATBIRD_MLS_LOCAL_INTEGRATION=0 ~/.cargo/bin/ctl run --slot xcode -- swift build

# Rebuild local 7-target Apple XCFramework + UniFFI Swift bindings
CMAKE_POLICY_VERSION_MINIMUM=3.5 ~/.cargo/bin/ctl run --slot xcode -- ./Scripts/rebuild-ffi.sh

# Tooling tests
python3 -m unittest discover -s Scripts/tests -v
python3 -m unittest discover -s DevelopmentIntegration/tests -v
```

Never boot or touch the `iPhone 18 Pro Max` simulator (`51D953A5-461C-42C0-A947-C13930EE1BE2`); use `iPhone 17 Pro` or a scratch simulator.

## Module structure

- `Sources/CatbirdMLS/CatbirdMLS.swift`: the package's single generated UniFFI interface. Never edit by hand.
- `Sources/CatbirdMLSFFI.xcframework`: locally built native framework (gitignored); its `labyrinth-space-protocol.json` marker gates selection.
- `Sources/CatbirdNetGuard/`: standalone `NetGuardAddressPolicy`, `NetGuardBoundedSession`, `NetGuardDNSResolver`, and `NetGuardSessionDelegate` target (`#89`) enforcing public-address validation, redirect blocking, and bounded transfers.
- `Sources/CatbirdMLSCore/Client/`: `MLSAppGroupStorage` (paths, DID hashing, file protection, required `blue.catbird.partridge.*` scopes), `MLSPushExtensionProcessor` (NSE entry point), `MLSClientCoordinator` (`@MainActor @Observable` coordinator wrapping one `CatbirdMlsClient`), `MLSRealtimeStreamController`, `MLSBackgroundAssertion`, `MLSBackupFlushFailureLog`, `MLSConversationMemberCache`.
- `Sources/CatbirdMLSCore/KeyStore/KeychainPlatformKeyStore.swift`: `PlatformKeyStore` + `PushKeystore`.
- `Sources/CatbirdMLSCore/Transport/PetrelPlatformTransport.swift`: `PlatformTransport` + `PushFetchTransport`. Sends `blue.catbird.chat.*` straight to the home `mls-ds` with a `getServiceAuth` token (never through Nest), retries idempotent `GET` requests once with a freshly minted `getServiceAuth` token when the server returns HTTP 401 `ReplayDetected` (`#88`), forwards `Atproto-Space-Mac`, `Atproto-Space-Credential`, and `catbird-space-read-cap+jwt` headers verbatim to PDSes / `#atproto_spaces`, routes `#labyrinth_witness` and `#labyrinth_recovery` XRPCs, and blocks redirects.
- `Sources/CatbirdMLSCore/Service/`: `MLSOutboundHTTPValidator`, `MLSPublicAddressPolicy`, `MLSWebSocketAddressGuard`, `MLSPublicPDSReader`, `MLSChatCapabilityResolver`, `MLSQrRendezvousClient` (`#94` P2 stateless QR Partridge handoff), `BlobCrypto`, `CircleCrypto`.
- `Sources/CatbirdMLSCore/Models/`, `Extensions/`: `MLSMessagePayload`, `MLSReplyReference` (`#90` quoted replies), `MLSMessageReaction`, `MLSPresentationTypes`, `LabyrinthErasureCapability`, hex helpers.

## Shared app and NSE database

- **One file per account.** `MLSAppGroupStorage.databaseURL` is `<container of group.blue.catbird.shared>/catbird-mls/<accountDidHash>.db`, where the hash is of the canonicalized DID (`I8`). Raw DIDs never appear in paths or Keychain keys. `prepareStorageRoot` wipes pre-cutover `.sqlite`, `.lease` and `accounts.json` files and applies excluded-from-backup and complete-until-first-auth protection.
- **Both processes write it.** The app (`MLSClientCoordinator`) and the NSE (`MLSPushExtensionProcessor.process`/`processAsync`, which call Rust `processPushNotification`) open the same file. Rust's `MlsAccountDb::write_tx` checks `PRAGMA data_version` inside `BEGIN IMMEDIATE` and reloads cached groups when the other process committed (`I7`). Under Workstream C (`#95`), NSE inline commit handling defers safely on gaps or unverified sequences so foreground `sync()` never contends on partially observed state.
- **Format gate.** Opening a non-empty database without the current storage-format row throws `MlsError.LocalStateFormatUnsupported(message:)` before coordinator state or transport work; the message names the found and required versions. There is no local format migration: the app must wipe MLS storage and re-enrol.
- **Wake-ups.** After a receipt-verified decrypt (not a fallback, unsequenced inline preview, or cache hit) the NSE posts the Darwin notification `blue.catbird.mls.nseDidCommit`. The coordinator counts it (`darwinWakeupCount`) and calls `handleDarwinPushWakeup()`; resulting change events bump `changeRevision` and call `onChangeCallback` (`I11`).
- **No OAuth in the NSE.** The NSE uses only the cached chat DPoP/service-auth token (`loadCachedChatDpopToken` returns `nil` when missing or expired) and falls back to the generic body `"New encrypted message"` within 2 s (`I10`). `decodePushWakePayload` reads Nest's APNs envelope (`aps` + `catbird`, including `wakeKind`, `DeviceAdded` push routing `#94`, and `fetchRequired`). Inline ciphertext is capped at 2,200 bytes (`I12`); unsequenced offline previews (`receiptVerified == false`) roll back their write transaction and must be labeled unconfirmed.
- **Backgrounding.** `prepareForBackground()` suspends admissions, runs `PRAGMA wal_checkpoint(PASSIVE)`, closes the connection and returns a `BackgroundCheckpointReport` (`I9`, avoids `0xdead10cc`). `resumeFromBackground()` reopens; `close()`, `retireCurrentDevice()` and `signOutAndWipe()` unregister the Darwin observer (plain account sign-out preserves the local chat identity; `retireCurrentDevice()` explicitly revokes and wipes).
- **Creation recovery.** `pendingGroupCreations`, `pendingGroupCreationStatus`, `retryPendingGroupCreation`, and `cancelPendingGroupCreation` are the public coordinator controls for a retained group creation, executing off-main via `runOffMain`.
- **Keychain.** `KeychainPlatformKeyStore` (service `blue.catbird.mls.clean-slate`) creates items with `kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly`, keyed by `sha256(normalized_did)`, in the shared access group resolved at runtime.
- **Device IDs.** Device IDs must be canonical UUIDv4. The verified native `LabyrinthSession` archive fails closed and rejects anything else.

## Spaces eligibility and OAuth scopes

Use `MLSAppGroupStorage.requiredSpacesScopes` in [MLSClientCoordinator.swift](Sources/CatbirdMLSCore/Client/MLSClientCoordinator.swift) for the exact grants. Check the full list, including `atproto`, blob access, mailbox keys, the `action=create` grants for both `blue.catbird.chat.device` and `blue.catbird.chat.deviceRevocation`, and the explicit `blue.catbird.partridge.*` Space actions and collections. The mailbox collection list includes `blue.catbird.partridge.inviteLinkSecret`. Keep the Swift list, Rust’s `REQUIRED_LABYRINTH_OAUTH_SCOPES`, Nest, Android and Catmos synchronized when the contract changes.

Use `MLSClientCoordinator.evaluateEligibility(...)` with known host support or `checkSpacesEligibility(grantedScopes:)` on a running client. Inspect the result’s `reason`. A host without Spaces support yields `.pdsDoesNotSupportSpaces`. Missing grants on a supported host yield `.missingOAuthScopes(missingScopes:)`. Retired `blue.catbird.labyrinth.*` scopes and default-action Space grants alone are insufficient. Request the missing grants through Nest’s `/auth/upgrade` flow.

## Outbound request rules

`MLSOutboundHTTPValidator` (backed by `CatbirdNetGuard`) allows XRPC calls under `blue.catbird.chat.`, `blue.catbird.mlsChat.`, `blue.catbird.mls.`, `blue.catbird.partridge.`, `blue.catbird.push.`, and `com.atproto.space.`, plus `com.atproto.identity.resolveDid` (against the signed-in account's own PDS), `com.atproto.sync.getRecord`, and `com.atproto.repo.{uploadBlob,putRecord,getRecord,listRecords,deleteRecord}` (`deleteRecord` restricted to `blue.catbird.partridge.mailboxKeys` `self` or 12-digit epoch purges with non-empty `swapRecord` on the account's own PDS). DID-derived endpoints must be public HTTPS on port 443; loopback is allowed only under explicit test exemptions (`MLSAddressPolicyExemption`).

## FFI workflow

1. Change Rust in `../catbird-mls`, `../catbird-atproto` or `../labyrinth`, then commit or checkpoint it; the receipt records published commits, not dirty working copies.
2. Run `CMAKE_POLICY_VERSION_MINIMUM=3.5 ~/.cargo/bin/ctl run --slot xcode -- ./Scripts/rebuild-ffi.sh` to build all seven Apple targets with `CATBIRD_MLS_FEATURES=labyrinth` (it refuses a build without `labyrinth`). It preserves the previous framework and interface under `_trash/ffi-rebuild/<UTC>/`, installs `Sources/CatbirdMLSFFI.xcframework` and `Sources/CatbirdMLS/CatbirdMLS.swift`, and writes `labyrinth-space-protocol.json` only after proving `catbird-mls`, `catbird-atproto` and the complete `labyrinth` workspace stayed unchanged.
3. Regenerate and verify `DevelopmentIntegration/spaces-apple-artifact-manifest.json` (commands in [DevelopmentIntegration/README.md](DevelopmentIntegration/README.md)).
4. Run tests through `DevelopmentIntegration/run-local.sh` inside `ctl run --slot xcode`.

The [package manifest](Package.swift) selects the native framework in this order.

1. An explicit `CATBIRD_MLS_FFI_PATH` must point to a verified full, simulator-only or device-only framework in this package. The device-only candidate requires explicit selection and cannot qualify a release.
2. Unless `CATBIRD_MLS_LOCAL_INTEGRATION=0`, the manifest checks for `Sources/CatbirdMLSFFI.xcframework` first, then `Sources/CatbirdMLSFFISimulator.xcframework`. A failed verification stops selection.
3. Without a local selection, the manifest uses the archive URL and checksum from `Package.swift`. In the checkout it checks the generated binding hash, tag and digest against [the release receipt](Scripts/ffi-release-inputs.json), and the native source commits against [the artifact manifest](DevelopmentIntegration/spaces-apple-artifact-manifest.json). SwiftPM verifies the downloaded archive checksum.

A change to the generated interface requires a matching immutable framework release, the CI Swift tests and Josh’s approval.

## Deterministic coverage (`catbird-sim`)

Cross-process and crash cases that XCTest cannot reach run in `../catbird-sim` (the Hydrostatic Pressure Tank). Its full-stack harness runs two real delivery services (`ds-a`, `did:web`; `ds-b`, `did:plc`) with strict-home clients and S2S routers, decoupled Space hosts (`atproto-spacesd`), `#labyrinth_witness`, `#labyrinth_recovery`, an NSE twin (`alice_nse`) sharing `alice_app`'s exact `.db` file, and `catbird-crash-vfs` / `TornWriteVfs` cutting power mid-WAL-write beneath SQLCipher.

```bash
cargo run --offline --release --bin catbird-sim -- replay --seed <N> --full-stack [--steps <M>] [--shrink] [--traces]
cargo run --offline --release --bin catbird-sim -- batch --start <N> --count <C> --full-stack [--steps <M>]
```

## Tests

`Tests/CatbirdMLSCoreTests/` and `Tests/CatbirdNetGuardTests/`: `AppGroupAndKeychainInvariantsTests`, `PushExtensionIntegrationTests` (`I10`/`I11`/`I12`), `PartridgeHardeningAndQRTests` (`#94`–`#96` Partridge cutover, S4 security events, `DeviceAdded` push routing, QR rendezvous, Workstream D), `MLSLabyrinthOutboxAndRestoreE2ETests`, `PetrelPlatformTransportBoundAccountTests` & `ForegroundReadServiceAuthWarmTests` (including 401 `ReplayDetected` single GET retry `#88`), `MLSConcurrencyFaultLineTests`, `MLSMessagePayloadTests` (`MLSReplyReference` `#90`), `CircleCryptoTests`, `CatbirdNetGuardAddressTests`, and `CatbirdNetGuardSessionTests`.

## Security notes

- Never commit secrets, tokens or keys. SQLCipher and device keys stay in the Keychain.
- Never log ciphertext, keys or raw DIDs.
- Red holds: no production deploys, production DB migrations, or pushes/merges to `main` without Josh's explicit approval.
